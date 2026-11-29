"""The client of agent-runs::

    runs = RunsClient()          # RUNS_URL and TRELLIS_API_KEY; or RunsClient(url, api_key=...)
    record = await runs.start(RunStart(tenant_id="acme", agent_id="triage", input={...}))
    await runs.pause(interrupt, checkpoint={...})        # waits for a person
    async for waiting in runs.iterate(status=RunStatus.PAUSED, assignee="role:procurement"):
        ...                                                # an inbox
    await runs.resume(resolution, tenant="acme")
    await runs.finish(record.run_id, RunStatus.SUCCESS, output={...}, tenant="acme")

Method names are the API's operation ids (``runs.start`` is :meth:`RunsClient.start`,
``schedules.fire`` is ``runs.schedules.fire``), so the SDK, the harness and the HTTP API share
one vocabulary. Reads by id answer ``None`` for a record that does not exist; writes raise
(``trellis.runs.errors``).

The tenant is explicit: a call whose body names it (a start, a pause, a schedule) sends that
one; any other call sends its ``tenant=`` argument, else the client's ``tenant``. A tenant key
needs neither (it names its tenant); a platform key needs one on every call.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Sequence
from typing import Any, Final, Self
from urllib.parse import quote

import httpx
from trellis.contracts.errors import AgentError
from trellis.contracts.runs import (
    Interrupt,
    InterruptResolution,
    RunEvent,
    RunRecord,
    RunStart,
    RunStatus,
)
from trellis.runs import _transport
from trellis.runs._transport import (
    NO_CONTENT,
    PAGE_LIMIT,
    RETRIES,
    TIMEOUT_SECONDS,
    Transport,
    backoff,
    worker_params,
)
from trellis.runs.artifacts import ArtifactsAPI
from trellis.runs.errors import (
    ConflictError,
    DependencyUnavailableError,
    LeaseLostError,
    NotFoundError,
    RunsError,
    SessionsUnsupportedError,
    ValidationError,
)
from trellis.runs.models import (
    Claimed,
    EventsAppended,
    FinishedRun,
    Lease,
    Page,
    ResolutionEntry,
    RunEventEntry,
    RunSummary,
)
from trellis.runs.payloads import SESSION_MISS, ConversationSession, SessionWrite
from trellis.runs.schedules import SchedulesAPI
from trellis.runs.webhooks import WebhooksAPI

#: Where the service is when ``base_url`` is not passed, and the key when ``api_key`` is
#: not: the platform's shared names, the ones the harness reads too.
ENV_URL: Final = "RUNS_URL"
ENV_API_KEY: Final = "TRELLIS_API_KEY"
#: The local stack's address (docker compose), for a laptop with neither set.
DEFAULT_URL: Final = "http://localhost:8090"
#: A lease's length when the caller names none: the service's default.
LEASE_SECONDS: Final = 60


def _refused_the_session_field(error: RunsError) -> bool:
    """Did a finish's 422 refuse ``session`` as a field the service does not know (a service
    older than sessions forbids unknown fields)?"""
    return any(
        isinstance(problem, dict)
        and problem.get("type") == "extra_forbidden"
        and list(problem.get("loc") or [])[-1:] == ["session"]
        for problem in error.details.get("errors") or []
    )


def _unsupported(error: RunsError, what: str) -> SessionsUnsupportedError:
    return SessionsUnsupportedError(
        f"agent-runs {what} (it is older than 0.5.0): {error.message}",
        code="SESSIONS_UNSUPPORTED",
        status=error.status,
        request_id=error.request_id,
        details=error.details,
    )


class RunsClient:
    """One per process. ``base_url`` defaults to ``$RUNS_URL`` (else the local stack's
    ``http://localhost:8090``) and ``api_key`` to ``$TRELLIS_API_KEY``. ``tenant`` is the
    tenant a platform key acts for when a call names none. ``timeout`` bounds each attempt;
    ``max_retries`` is how many times a call that failed on the way is sent again.
    ``http_client`` replaces the client this one would open (and is not closed by it)."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        api_key: str | None = None,
        tenant: str | None = None,
        timeout: float = TIMEOUT_SECONDS,
        max_retries: int = RETRIES,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._transport = Transport(
            base_url or os.environ.get(ENV_URL) or DEFAULT_URL,
            api_key=api_key or os.environ.get(ENV_API_KEY) or None,
            tenant=tenant,
            timeout=timeout,
            max_retries=max_retries,
            client=http_client,
        )
        #: ``artifacts.upload`` / ``artifacts.download``: payloads too large for a run's row
        self.artifacts = ArtifactsAPI(self._transport)
        #: ``schedules.create`` / ``list`` / ``get`` / ``update`` / ``delete`` / ``fire``
        self.schedules = SchedulesAPI(self._transport)
        #: ``webhooks.create`` / ``list`` / ``get`` / ``delete``: the tenant's subscriptions
        self.webhooks = WebhooksAPI(self._transport)

    # ------------------------------------------------------------------ runs
    async def start(self, start: RunStart, *, queue: bool = False) -> RunRecord:
        """Record a run ``RUNNING`` in the caller's process, or with ``queue=True`` put it
        ``QUEUED`` for a worker. Idempotent: the same ``run_id`` or ``idempotency_key``
        answers the run that exists."""
        body = {**start.model_dump(mode="json"), "queue": queue}
        data = await self._transport.json("POST", "/v1/runs", tenant=start.tenant_id, json=body)
        return RunRecord.read(data)

    async def claim(
        self,
        worker_id: str,
        agent_ids: Sequence[str],
        *,
        lease_seconds: int = LEASE_SECONDS,
        tenant: str | None = None,
    ) -> Claimed | None:
        """Lease the next queued run of ``agent_ids`` to ``worker_id`` (it is now
        ``RUNNING``), or None when none may run now: the highest ``priority``, then the
        oldest, among the runs with room under their ``concurrency_key``. A platform key with
        no ``tenant`` (here or on the client) claims from every tenant's queue, the tenant
        whose workers hold the fewest runs first; the run names its tenant."""
        body = {"worker_id": worker_id, "agent_ids": [*agent_ids], "lease_seconds": lease_seconds}
        response = await self._transport.send("POST", "/v1/runs/claim", tenant=tenant, json=body)
        if response.status_code == NO_CONTENT:
            return None
        return Claimed.model_validate(response.json())

    async def heartbeat(
        self,
        run_id: str,
        worker_id: str,
        *,
        lease_seconds: int = LEASE_SECONDS,
        checkpoint: dict[str, Any] | None = None,
        events: Sequence[RunEvent] | None = None,
        tenant: str | None = None,
    ) -> Lease:
        """Extend the lease; with ``checkpoint``, also save it as the run's progress (it
        replaces the run's checkpoint; without, the one there is kept), and with ``events``
        add them to the run's log in the same transaction (as :meth:`append_events` does: one
        already logged is skipped), so a crash keeps both or neither. Any ``409`` raises
        :class:`LeaseLostError`: this worker does not hold a running lease on the run. On a
        run kept in the caller's process (started, never queued) it holds the run for
        ``worker_id`` instead: agent-runs ends the run ``ERROR`` once the hold lapses."""
        body: dict[str, Any] = {"worker_id": worker_id, "lease_seconds": lease_seconds}
        if checkpoint is not None:
            body["checkpoint"] = checkpoint
        if events:
            body["events"] = [event.model_dump(mode="json") for event in events]
        try:
            data = await self._transport.json(
                "POST", f"/v1/runs/{run_id}/heartbeat", tenant=tenant, json=body
            )
        except ConflictError as exc:
            raise LeaseLostError(
                exc.message,
                code="LEASE_LOST",
                status=exc.status,
                request_id=exc.request_id,
                details=exc.details,
            ) from exc
        return Lease.model_validate(data)

    async def release(
        self,
        run_id: str,
        worker_id: str,
        *,
        checkpoint: dict[str, Any] | None = None,
        tenant: str | None = None,
    ) -> RunRecord:
        """Let go of a run this worker holds (it is stopping): the run goes back on the queue
        at once as its next attempt, for another worker, without counting a lapsed lease;
        ``checkpoint`` saves the progress made so far first. A run whose cancel was asked
        for ends ``CANCELLED`` instead. :class:`LeaseLostError` when this worker no longer
        holds it."""
        body: dict[str, Any] = {"worker_id": worker_id}
        if checkpoint is not None:
            body["checkpoint"] = checkpoint
        data = await self._transport.json(
            "POST", f"/v1/runs/{run_id}/release", tenant=tenant, json=body
        )
        return RunRecord.read(data)

    async def pause(
        self,
        interrupt: Interrupt,
        *,
        checkpoint: dict[str, Any] | None = None,
        worker_id: str | None = None,
    ) -> RunRecord:
        """The run (``interrupt.run_id``) waits on ``interrupt``, keeping ``checkpoint`` for
        whichever worker resumes it. ``worker_id`` fences the write to the lease holder."""
        body = {"interrupt": interrupt.model_dump(mode="json"), "checkpoint": checkpoint}
        data = await self._transport.json(
            "POST",
            f"/v1/runs/{interrupt.run_id}/pause",
            tenant=interrupt.tenant_id,
            json=body,
            params=worker_params(worker_id),
        )
        return RunRecord.read(data)

    async def resume(
        self, resolution: InterruptResolution, *, tenant: str | None = None
    ) -> RunRecord:
        """Answer the interrupt the run waits on: ``CANCEL`` ends it, any other decision
        continues it as its next attempt. A key restricted to listed people answers only as
        one of them (``resolution.reviewer``), and only a run assigned to that person or to
        nobody: anything else raises :class:`AuthorizationError` saying why. An answer that
        does not fit the question (:mod:`trellis.runs.answers`) raises
        :class:`ValidationError` saying what does not fit. Safe to retry:
        the same ``resolution`` again answers the run as it is now; another resolution for
        an interrupt already answered (a second click) raises :class:`ConflictError`."""
        data = await self._transport.json(
            "POST",
            f"/v1/runs/{resolution.run_id}/resume",
            tenant=tenant,
            json=resolution.model_dump(mode="json"),
        )
        return RunRecord.read(data)

    async def cancel(
        self,
        run_id: str,
        *,
        reason: str | None = None,
        tenant: str | None = None,
        keep_checkpoint: bool = False,
    ) -> RunRecord:
        """Cancel the run, whatever its status, keeping ``reason`` with it. A queued or
        waiting run (or one in its caller's process) is ``CANCELLED`` at once; a run a worker
        holds stays ``RUNNING`` until its worker stops (its next heartbeat says
        ``cancel_requested``; :class:`Worker` cancels the handler and finishes the run
        ``CANCELLED``), or agent-runs cancels it when the lease runs out. The keys that may
        answer a run may cancel it (:class:`AuthorizationError` otherwise); an ended run
        raises :class:`ConflictError`. Safe to retry. ``keep_checkpoint`` keeps the run's
        checkpoint past the cancel (for a caller that rewinds ended runs)."""
        body: dict[str, Any] = {"reason": reason}
        if keep_checkpoint:
            body["keep_checkpoint"] = True
        data = await self._transport.json(
            "POST", f"/v1/runs/{run_id}/cancel", tenant=tenant, json=body
        )
        return RunRecord.read(data)

    async def finish(
        self,
        run_id: str,
        status: RunStatus,
        *,
        output: Any = None,
        error: AgentError | None = None,
        worker_id: str | None = None,
        tenant: str | None = None,
        keep_checkpoint: bool = False,
        checkpoint: dict[str, Any] | None = None,
        session: SessionWrite | None = None,
    ) -> FinishedRun:
        """End the run with ``status`` (an ending). The same finish repeated answers the
        stored run. ``worker_id`` fences the write to the lease holder. ``keep_checkpoint``
        keeps the run's checkpoint past its end — ``checkpoint``, its last, when given — for
        a caller that rewinds ended runs; it is cleared with the ending otherwise.

        ``session`` also writes the conversation's session (:class:`SessionWrite`), keyed by
        the run's own ``agent_id`` and ``concurrency_key``, in the transaction that ends the
        run, whatever the ending (a failed, timed-out or cancelled turn writes its session
        too). The answer's ``session`` (:class:`~trellis.runs.payloads.SessionOutcome`)
        says whether it was written: a stale ``base_version``, an object not stored, or
        segments too large leave the session as it is while the run still ends. A run with
        no ``concurrency_key`` cannot write one (:class:`ValidationError`, nothing changed).
        A service older than sessions refuses the field: :class:`SessionsUnsupportedError`,
        nothing changed (the run is not ended; finish it again without ``session``). Without
        ``session`` the request is exactly what it always was and the answer's ``session``
        is ``None``."""
        body: dict[str, Any] = {"status": status.value, "output": output}
        if error is not None:
            body["error"] = error.model_dump(mode="json")
        if keep_checkpoint:
            body["keep_checkpoint"] = True
            if checkpoint is not None:
                body["checkpoint"] = checkpoint
        if session is not None:
            body["session"] = session.model_dump(mode="json")
        try:
            data = await self._transport.json(
                "POST",
                f"/v1/runs/{run_id}/finish",
                tenant=tenant,
                json=body,
                params=worker_params(worker_id),
            )
        except ValidationError as exc:
            if session is not None and _refused_the_session_field(exc):
                raise _unsupported(exc, "does not know conversation sessions") from exc
            raise
        return FinishedRun.read(data)

    async def get_session(
        self, key: str, *, agent_id: str, tenant: str | None = None
    ) -> ConversationSession | None:
        """The session (:class:`ConversationSession`) of agent ``agent_id`` in the
        conversation ``key`` (the ``concurrency_key`` its runs share) for the tenant, or
        ``None`` when there is none yet (or it went with the conversation's last run of that
        agent). Two agents on one conversation each have their own. A service older than
        sessions raises :class:`SessionsUnsupportedError`, never ``None``: "too old" and "no
        session yet" are told apart."""
        path = f"/v1/sessions/{quote(agent_id, safe='')}/{quote(key, safe='')}"
        try:
            data = await self._transport.json("GET", path, tenant=tenant)
        except NotFoundError as exc:
            if SESSION_MISS in exc.details:
                return None
            raise _unsupported(exc, "has no conversation sessions") from exc
        return ConversationSession.model_validate(data)

    async def get(self, run_id: str, *, tenant: str | None = None) -> RunRecord | None:
        """The full record (input, output, error, checkpoint), or None when there is none."""
        data = await self._transport.found("GET", f"/v1/runs/{run_id}", tenant=tenant)
        return None if data is None else RunRecord.read(data)

    async def list(
        self,
        *,
        status: RunStatus | None = None,
        assignee: str | None = None,
        agent_id: str | None = None,
        thread_id: str | None = None,
        concurrency_key: str | None = None,
        parent_run_id: str | None = None,
        top_level: bool = False,
        cursor: str | None = None,
        limit: int = PAGE_LIMIT,
        tenant: str | None = None,
    ) -> Page[RunSummary]:
        """One page of the tenant's runs, newest first. ``status=PAUSED`` with ``assignee``
        is the inbox of a person or role; ``top_level=True`` leaves out the runs other runs
        started (a paused sub-agent shows as its parent only); ``concurrency_key`` with
        ``status`` ``RUNNING`` or ``QUEUED`` is that key's line (each run's ``placed_at`` its
        place in it)."""
        filters = {
            "status": status.value if status is not None else None,
            "assignee": assignee,
            "agent_id": agent_id,
            "thread_id": thread_id,
            "concurrency_key": concurrency_key,
            "parent_run_id": parent_run_id,
            "top_level": "true" if top_level else None,
            "cursor": cursor,
        }
        params = {name: value for name, value in filters.items() if value is not None}
        rows, after = await self._transport.page(
            "/v1/runs", tenant=tenant, params={**params, "limit": limit}
        )
        return Page[RunSummary](
            items=[RunSummary.model_validate(row) for row in rows], next_cursor=after
        )

    async def iterate(
        self,
        *,
        status: RunStatus | None = None,
        assignee: str | None = None,
        agent_id: str | None = None,
        thread_id: str | None = None,
        concurrency_key: str | None = None,
        parent_run_id: str | None = None,
        top_level: bool = False,
        limit: int = PAGE_LIMIT,
        tenant: str | None = None,
        max_pages: int | None = None,
    ) -> AsyncIterator[RunSummary]:
        """Every run :meth:`list` would page through, page after page; at most
        ``max_pages`` pages when given."""
        cursor: str | None = None
        pages = 0
        while True:
            page = await self.list(
                status=status,
                assignee=assignee,
                agent_id=agent_id,
                thread_id=thread_id,
                concurrency_key=concurrency_key,
                parent_run_id=parent_run_id,
                top_level=top_level,
                cursor=cursor,
                limit=limit,
                tenant=tenant,
            )
            for summary in page.items:
                yield summary
            pages += 1
            cursor = page.next_cursor
            if cursor is None or (max_pages is not None and pages >= max_pages):
                return

    async def resolutions(
        self,
        run_id: str,
        *,
        cursor: str | None = None,
        limit: int = PAGE_LIMIT,
        tenant: str | None = None,
    ) -> Page[ResolutionEntry]:
        """One page of every interrupt the run paused on and how it was answered, oldest
        first (append-only)."""
        params: dict[str, Any] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        rows, after = await self._transport.page(
            f"/v1/runs/{run_id}/resolutions", tenant=tenant, params=params
        )
        return Page[ResolutionEntry](
            items=[ResolutionEntry.model_validate(row) for row in rows], next_cursor=after
        )

    # ------------------------------------------------------------------ events
    async def append_events(
        self,
        run_id: str,
        events: Sequence[RunEvent],
        *,
        worker_id: str | None = None,
        tenant: str | None = None,
    ) -> EventsAppended:
        """Add the run's events to its log, in order, while it runs. ``worker_id`` fences the
        write to the lease holder (:class:`LeaseLostError` otherwise); a run in the caller's
        own process names none. Safe to retry: an event already logged (its ``attempt`` and
        ``sequence``) is not added again. Append before pausing or finishing the run."""
        body = {"events": [event.model_dump(mode="json") for event in events]}
        data = await self._transport.json(
            "POST",
            f"/v1/runs/{run_id}/events",
            tenant=tenant,
            json=body,
            params=worker_params(worker_id),
        )
        return EventsAppended.model_validate(data)

    async def events(
        self,
        run_id: str,
        *,
        after: int = 0,
        limit: int = PAGE_LIMIT,
        tenant: str | None = None,
    ) -> list[RunEventEntry]:
        """The run's events past position ``after``, oldest first, at most ``limit``; pass the
        last ``position`` back as ``after`` for the next ones."""
        data = await self._transport.json(
            "GET",
            f"/v1/runs/{run_id}/events",
            tenant=tenant,
            params={"after": after, "limit": limit},
        )
        return [RunEventEntry.model_validate(entry) for entry in data]

    async def stream_events(
        self, run_id: str, *, after: int = 0, tenant: str | None = None
    ) -> AsyncIterator[RunEventEntry]:
        """Every event of the run past ``after``, then each one as it is appended (from
        whichever replica), until the run has ended and its last event came. A dropped
        connection, or a stream the service ended to bound its length, is opened again from
        the last position yielded; ``max_retries`` connection failures in a row raise
        :class:`DependencyUnavailableError`."""
        failures = 0
        while True:
            try:
                async for name, data in self._transport.events(
                    f"/v1/runs/{run_id}/events/stream", tenant=tenant, params={"after": after}
                ):
                    if name == "end":
                        return
                    entry = RunEventEntry.model_validate_json(data)
                    after, failures = entry.position, 0
                    yield entry
            except httpx.TransportError as exc:
                if failures >= self._transport.max_retries:
                    raise DependencyUnavailableError(
                        f"agent-runs events of {run_id} unreachable: {type(exc).__name__}: {exc}",
                        code="DEPENDENCY_UNAVAILABLE",
                        status=0,
                        retryable=True,
                    ) from exc
                await _transport._sleep(backoff(failures, None))
                failures += 1

    # ------------------------------------------------------------------ ops
    async def live(self) -> dict[str, str]:
        """The process is up (asks no dependency)."""
        return await self._transport.json("GET", "/health/live")

    async def ready(self) -> dict[str, str]:
        """The database answers; a :class:`~trellis.runs.errors.DependencyUnavailableError`
        when it does not."""
        return await self._transport.json("GET", "/health/ready")

    async def metrics(self) -> str:
        """The Prometheus exposition of the worker process that answered, as text."""
        return (await self._transport.send("GET", "/metrics")).text

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()
