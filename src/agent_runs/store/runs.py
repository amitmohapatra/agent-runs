"""Reading and writing runs. Every state change is checked by the contracts' one rule,
``RunStatus.can_become``, under a row lock, because the failures that matter are concurrent:
a worker finishing a run a person just cancelled, two clicks resuming one pause, two workers
claiming one queued run.

Nothing here reads the clock: ``now`` is a parameter, so a lapsed lease, an overdue
interrupt or a run that worked too long is a test rather than a wait.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

from pydantic import ValidationError
from sqlalchemy import Select, case, delete, func, literal, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from trellis.contracts.errors import AgentError, ErrorCategory
from trellis.contracts.ids import stable_id
from trellis.contracts.runs import (
    Interrupt,
    InterruptDecision,
    InterruptResolution,
    RunEvent,
    RunRecord,
    RunStart,
    RunStatus,
)
from trellis.runs.answers import answer_problem, schema_problem
from trellis.runs.payloads import (
    SEGMENTS,
    PayloadRef,
    SessionNotWritten,
    SessionOutcome,
    owned_by,
)

from agent_runs.answering import require_may_answer, require_may_cancel, require_may_hold
from agent_runs.blob.payloads import PayloadStore, payloads_of
from agent_runs.config.constants import (
    DEFAULT_LEASE_SECONDS,
    DEFAULT_PAGE,
    ERROR_RETRY_BASE,
    ERROR_RETRY_CAP,
    EVENT_CHUNK,
    LAPSE_RETRY_BASE,
    LAPSE_RETRY_CAP,
    MAX_ERROR_RETRIES,
    MAX_LEASE_LAPSES,
    PAUSED_ARTIFACT_ROLE,
    RESUME_GRACE,
)
from agent_runs.config.settings import LimitsSettings
from agent_runs.domain.errors import Conflict, Forbidden, LeaseLost, NotFound, Unprocessable
from agent_runs.domain.runs import (
    Claimed,
    ClaimRequest,
    EventsAppend,
    EventsAppended,
    HeartbeatRequest,
    Lease,
    ReleaseRequest,
    ResolutionEntry,
    RunCancel,
    RunEventEntry,
    RunFinish,
    RunFinished,
    RunPause,
    RunSummary,
)
from agent_runs.keys import KeyInfo
from agent_runs.retry import backoff, jittered
from agent_runs.store.artifacts import ArtifactStore
from agent_runs.store.paging import Page, page_of
from agent_runs.store.sessions import SessionStore
from agent_runs.store.tables import (
    ArtifactRow,
    PayloadBlobRow,
    ResolutionRow,
    RunEventRow,
    RunPayloadRow,
    RunRow,
)
from agent_runs.store.webhooks import WebhookStore

#: A record's columns; its payloads are read by reference (``_REFS``).
_RECORD_FIELDS = (
    "run_id",
    "tenant_id",
    "agent_id",
    "status",
    "parent_run_id",
    "thread_id",
    "user_id",
    "workspace_id",
    "on_behalf_of",
    "error",
    "awaiting",
    "attempt",
    "deadline",
    "timeout_seconds",
    "idempotency_key",
    "agent_version",
    "priority",
    "concurrency_key",
    "created_at",
    "updated_at",
)


#: A summary's columns (its ``placed_at`` is computed: :func:`_placed_at`).
_SUMMARY_COLUMNS = tuple(
    getattr(RunRow, name) for name in RunSummary.model_fields if name != "placed_at"
)

#: A run a worker holds: what fair share and the per-tenant cap count.
_LEASED = (RunRow.status == RunStatus.RUNNING.value, RunRow.lease_owner.is_not(None))

#: The statuses a run ends in, as ``ix_runs_ended`` names them: the runs retention deletes.
_ENDED = tuple(status.value for status in RunStatus if status.final)

#: How far after the latest of a key's running runs a run kept in its caller's process is
#: placed when the clock would put it before (``_placed``): PostgreSQL keeps microseconds.
_AFTER = timedelta(microseconds=1)

#: The longest one heartbeat holds a run kept in its caller's process (a worker's lease may
#: last ``MAX_LEASE_SECONDS``): five default leases.
MAX_HOLD = timedelta(seconds=5 * DEFAULT_LEASE_SECONDS)

#: The statuses of the runs in a key's line: running, or queued for a worker (``_placed``).
_IN_LINE = (RunStatus.RUNNING.value, RunStatus.QUEUED.value)

#: The statuses a run can still move on from, as ``ix_runs_deadline`` names them: the runs a
#: deadline can still catch.
_UNENDED = tuple(status.value for status in RunStatus if not status.final)

#: What a start asks for, compared when an ``idempotency_key`` finds an earlier run: the
#: same key with a different request is a client bug to surface, not a run to hand back.
#: ``run_id`` is not compared (the contracts mint one when none is sent, so a retry that
#: sent none differs there by construction), nor is ``agent_version`` (a retry from a newer
#: deploy asks for the same run).
_START_FIELDS = frozenset(
    {
        "agent_id",
        "parent_run_id",
        "thread_id",
        "user_id",
        "workspace_id",
        "on_behalf_of",
        "input",
        "deadline",
        "timeout_seconds",
        "priority",
        "concurrency_key",
        "metadata",
    }
)


def _worked(row: RunRow, now: datetime) -> float:
    """The run's working time at ``now``: its RUNNING stretches that ended, and the one going
    on."""
    if row.running_since is None:
        return row.worked_seconds
    return row.worked_seconds + max(0.0, (now - row.running_since).total_seconds())


#: A run's payload references, by the record field each stands for.
_REFS = {
    "input": "input_ref",
    "output": "output_ref",
    "last_resolution": "last_resolution_ref",
    "checkpoint": "checkpoint_ref",
}


def _fields(row: RunRow, now: datetime, places: Mapping[str, datetime]) -> dict[str, Any]:
    """A record's fields as the row alone gives them, placed as ``places`` says (by run id;
    none for a run with no key): no payload, each of which the row keeps by reference."""
    fields: dict[str, Any] = {name: getattr(row, name) for name in _RECORD_FIELDS}
    fields["placed_at"] = places.get(row.run_id)
    fields["metadata"] = row.run_metadata or {}
    fields["worked_seconds"] = _worked(row, now)
    if row.checkpoint_segments is not None:
        fields["checkpoint"] = {SEGMENTS: row.checkpoint_segments}
    if row.awaiting is not None:
        fields["awaiting"] = dict(row.awaiting)
    return fields


async def _records(
    payloads: PayloadStore,
    rows: Sequence[RunRow],
    now: datetime,
    places: Mapping[str, datetime],
) -> list[RunRecord]:
    """The runs' records, every payload the rows refer to read in (all at once)."""
    wanted: list[tuple[dict[str, Any], str, dict[str, Any]]] = []
    records: list[dict[str, Any]] = []
    for row in rows:
        fields = _fields(row, now, places)
        for name, column in _REFS.items():
            if (ref := getattr(row, column)) is not None:
                wanted.append((fields, name, ref))
        if row.awaiting_ref is not None and row.awaiting is not None:
            wanted.append((fields["awaiting"], "payload", row.awaiting_ref))
        records.append(fields)
    values = await payloads.get_many(ref for _, _, ref in wanted)
    for (into, name, _), value in zip(wanted, values, strict=True):
        into[name] = value
    return [RunRecord.read(fields) for fields in records]


#: What a payload object is to a run (``run_payloads.kind``).
_INPUT, _OUTPUT, _AWAITING, _ANSWER, _CHECKPOINT, _EVENTS = (
    "input",
    "output",
    "awaiting",
    "answer",
    "checkpoint",
    "events",
)


#: In ``events_ref``, the objects of a compacted event log, oldest first: the last position
#: each holds (``through``) and its reference (``ref``).
_CHUNKS = "chunks"


def _chunks(events_ref: dict[str, Any] | None) -> list[tuple[int, dict[str, Any]]]:
    """A compacted event log's objects as ``(last position, reference)``, oldest first; none
    for a log not compacted. A log compacted before logs were chunked is one object, the
    reference itself, holding every event."""
    if events_ref is None:
        return []
    if _CHUNKS not in events_ref:
        return [(sys.maxsize, events_ref)]
    return [(chunk["through"], chunk["ref"]) for chunk in events_ref[_CHUNKS]]


def _dumped(ref: PayloadRef | None) -> dict[str, Any] | None:
    return None if ref is None else ref.model_dump()


def _asked_without_payload(interrupt: Interrupt) -> tuple[dict[str, Any], Any]:
    """The interrupt as the row keeps it (``awaiting``), and its payload, kept by reference."""
    awaiting = interrupt.awaiting()
    return awaiting, awaiting.pop("payload", None)


def _json(model: Any) -> dict[str, Any] | None:
    return model.model_dump(mode="json", exclude_none=True) if model is not None else None


def _timed_out(code: str, message: str) -> dict[str, Any] | None:
    """The error of a run a ticker's sweep ended, as its row keeps it. ``retryable`` is false
    as a directly built ``AgentError``'s is anyway, said here because ``TIMEOUT`` is a
    category callers otherwise take for retryable."""
    return _json(
        AgentError(
            code=code,
            category=ErrorCategory.TIMEOUT,
            message=message,
            retryable=False,
            source="agent-runs",
        )
    )


def _differing(existing: RunRecord, start: RunStart, *, queue: bool, queued: bool) -> list[str]:
    """The fields in which a repeated start asks for something other than the run it found."""
    asked = start.model_dump(mode="json", include=set(_START_FIELDS))
    kept = existing.model_dump(mode="json", include=set(_START_FIELDS))
    differing = sorted(name for name in _START_FIELDS if asked.get(name) != kept.get(name))
    return [*differing, "queue"] if queue != queued else differing


def _move(row: RunRow, to: RunStatus, now: datetime, *, keep_checkpoint: bool = False) -> None:
    """The one transition check. Leaving RUNNING adds the stretch to the working time and
    clears the lease and the hold (a pause keeps who held it: ``resume``); leaving PAUSED
    clears what it waited on; an ending clears the checkpoint, which only a run that may still
    continue needs — unless its caller keeps it (``keep_checkpoint``: it rewinds ended runs).
    Whoever settled the old state did not settle the new one."""
    if not RunStatus(row.status).can_become(to):
        raise Conflict(f"run {row.run_id} cannot move from {row.status} to {to.value}")
    row.worked_seconds = _worked(row, now)
    row.running_since = now if to is RunStatus.RUNNING else None
    row.status = to.value
    row.updated_at = now
    row.settled_by = None
    if to is not RunStatus.QUEUED:
        row.available_at = None
    if to is not RunStatus.RUNNING:
        row.lease_owner = row.lease_expires_at = row.cancel_requested_at = None
        row.held_until = None
        if to is not RunStatus.PAUSED:
            row.holder = None
    if to is not RunStatus.PAUSED:
        row.awaiting = row.awaiting_ref = row.assignee = row.awaiting_deadline = None
    if to.final and not keep_checkpoint:
        row.checkpoint_ref = row.checkpoint_segments = None


def _fence(row: RunRow, worker_id: str | None) -> None:
    """A worker's write (``worker_id``) is taken only while it still holds the run's lease:
    a worker whose lease lapsed must not write over the run another worker has since
    claimed."""
    if worker_id is not None and row.lease_owner != worker_id:
        raise LeaseLost(f"worker {worker_id} does not hold the lease on run {row.run_id}")


def _held_by(row: RunRow, worker_id: str | None) -> None:
    """A running run is written by the worker holding its lease (``worker_id``), or, when no
    worker holds it (it runs in its caller's process), by a caller that names none."""
    if worker_id is None and row.lease_owner is not None:
        raise Conflict(f"run {row.run_id} is leased: only its lease holder writes to it")
    if worker_id != row.lease_owner:
        raise LeaseLost(f"worker {worker_id} does not hold the lease on run {row.run_id}")


def _settled(row: RunRow, status: RunStatus, worker_id: str | None) -> bool:
    """Is the run already in ``status``, put there by this caller? Then a pause or finish
    to it is a repeat: the caller never saw the answer to the first one."""
    return row.status == status.value and row.settled_by == worker_id


def _resolution_id(resolution: InterruptResolution) -> str:
    """The one id an interrupt's answer is kept under: an interrupt is answered once."""
    return stable_id(resolution.run_id, resolution.interrupt_id, prefix="res_")


def _requeue(row: RunRow, now: datetime, *, wait: timedelta | None = None) -> None:
    """Back on the queue for a worker, as the next attempt; claimed only once ``wait`` (a
    retry's backoff) has passed."""
    _move(row, RunStatus.QUEUED, now)
    row.attempt += 1
    row.queued_at = now
    row.available_at = None if wait is None else now + wait


def _retried(row: RunRow, ending: RunFinish) -> bool:
    """Does this ending put the run back on the queue instead? It does for a durable run (one
    a worker took from the queue) that failed with a retryable error, ``MAX_ERROR_RETRIES``
    times at most. A run kept in its caller's process is never retried here."""
    error = ending.error
    return (
        ending.status is RunStatus.ERROR
        and error is not None
        and error.retryable
        and row.status == RunStatus.RUNNING
        and _durable(row)
        and row.error_retries < MAX_ERROR_RETRIES
        and row.cancel_requested_at is None
    )


def _cancelled_instead(row: RunRow, now: datetime) -> bool:
    """A running run whose cancel was asked for ends ``CANCELLED`` where it would otherwise
    pause or go back on the queue: a worker that lets go of it lets go for good."""
    if row.cancel_requested_at is None:
        return False
    _move(row, RunStatus.CANCELLED, now)
    return True


def _place(table: Any) -> Any:
    """A run's place among the runs sharing its key (``table``'s row): when it was started, or
    when its latest answer was recorded (it took its place again then)."""
    answered = (
        select(func.max(ResolutionRow.recorded_at))
        .where(ResolutionRow.tenant_id == table.tenant_id, ResolutionRow.run_id == table.run_id)
        .correlate(table)
        .scalar_subquery()
    )
    return func.greatest(table.created_at, answered)


def _placed_at(table: Any) -> Any:
    """``placed_at`` as clients read it: the run's place (:func:`_place`) when it shares a
    key, else null."""
    return case((table.concurrency_key.is_not(None), _place(table))).label("placed_at")


def _holds_before(table: Any, place: Any, run_id: Any) -> Any:
    """Whether ``table``'s running row holds its key ahead of a run placed at ``place``: it
    runs on a worker, or it runs in its caller's process placed before it."""
    return or_(
        table.lease_owner.is_not(None), tuple_(_place(table), table.run_id) < tuple_(place, run_id)
    )


def _after_the_line(tenant_id: str, key: str, now: datetime, *, but: str = "") -> Any:
    """When a run takes its place among the runs sharing ``key``, as an expression: ``now``,
    or just after the latest change of one of them running or queued (``but`` the run itself)
    when that is later. ``ix_runs_concurrency`` serves it."""
    others = aliased(RunRow)
    latest = (
        select(func.max(others.updated_at))
        .where(
            others.tenant_id == tenant_id,
            others.concurrency_key == key,
            others.status.in_(_IN_LINE),
            others.run_id != but,
        )
        .scalar_subquery()
    )
    clock = literal(now, type_=RunRow.updated_at.type)
    return func.greatest(clock, latest + _AFTER, type_=RunRow.updated_at.type)


def _durable(row: RunRow) -> bool:
    """Whether the run is a durable one: it went through the queue, so a worker runs it and
    it can go back on the queue."""
    return row.queued_at is not None


def _in_callers_process(row: RunRow) -> bool:
    """Whether the run is kept in its caller's process: never queued, so no worker leases it
    and its caller may hold it instead."""
    return row.lease_owner is None and not _durable(row)


def _lock_id(*names: str) -> Any:
    """The transaction lock of a key's or a tenant's room (``names``), as one number."""
    return func.hashtextextended("\x1f".join(names), 0)


#: Why a finish that put its run back on the queue wrote no session.
_NOT_ENDED = (
    SessionNotWritten.RUN_NOT_ENDED,
    "the finish put the run back on the queue (a retryable ERROR): no ending to write with",
)


def _with_session(record: RunRecord, outcome: SessionOutcome) -> RunFinished:
    """The finish's answer: the run, and what was done with its session."""
    return RunFinished.model_validate({**dict(record), "session": outcome})


def _counted(error: AgentError | None, retries: int) -> AgentError | None:
    """The error a run ends with, saying how often agent-runs retried the run before it."""
    if error is None or not retries:
        return error
    retried = f"(after {retries} of {MAX_ERROR_RETRIES} retries)"
    return error.model_copy(update={"message": f"{error.message} {retried}"})


class RunStore:
    """Every run operation, in one place. The caller commits, the run's change and the
    webhook event it causes (written to the outbox with it) together. ``limits`` are the
    deployment's (``RUNS__LIMITS__*``), which every store is built with: ``max_run_seconds``
    is the service's maximum working time (a run's own ``timeout_seconds`` may only be
    shorter); ``concurrency_per_key`` and ``max_running_per_tenant`` bound what a claim may
    take."""

    def __init__(self, session: AsyncSession, limits: LimitsSettings) -> None:
        self._session = session
        self._payloads = payloads_of(session)
        self._webhooks = WebhookStore(session)
        self.limits = limits
        self._max_run_seconds = limits.max_run_seconds
        self._per_key = limits.concurrency_per_key
        self._per_tenant = limits.max_running_per_tenant

    def _limit(self, row: RunRow) -> float | None:
        """The most working time the run may take: its own limit or the service's, the
        lesser; ``None`` when neither is set."""
        limits = [s for s in (row.timeout_seconds, self._max_run_seconds) if s is not None]
        return min(limits, default=None)

    # ------------------------------------------------------------------ starting
    async def start(
        self, start: RunStart, *, queue: bool, now: datetime, strict: bool = True
    ) -> tuple[RunRecord, bool]:
        """Record a run as ``RUNNING``, or ``QUEUED`` for a worker. Returns ``(run, created)``.

        Idempotent on the run id and on ``(tenant, idempotency_key)``: a repeat returns the
        run the first start made. ``ON CONFLICT DO NOTHING`` makes that hold under
        concurrency too: the loser of two simultaneous starts waits on the unique index and
        then reads the winner's row. ``strict``: a key repeated with a different request is
        a ``Conflict`` (a schedule's fire is not strict: its key is the tick, and the
        schedule may have been edited since the tick's first fire).

        A run id held by another tenant is a ``Conflict`` that says nothing about who holds
        it, or that anyone does.

        A run that shares a ``concurrency_key`` is created in its place among the runs sharing
        it: under the key's lock (:meth:`_key_locked`), in the one statement that follows it,
        its ``created_at`` is set after theirs (:func:`_after_the_line`) and never changes. One
        kept in its caller's process is born to be held: its caller holds it within
        ``RESUME_GRACE``, or the ticker ends it (:meth:`end_abandoned`) — a process that died
        before its first heartbeat leaves no run its key's line waits behind.
        """
        status = RunStatus.QUEUED if queue else RunStatus.RUNNING
        record = RunRecord.from_start(start, status=status)
        input_ref = await self._put(record.tenant_id, record.input)
        at: Any = now
        if record.concurrency_key is not None:
            await self._key_locked(record.tenant_id, record.concurrency_key)
            at = _after_the_line(record.tenant_id, record.concurrency_key, now)
        born_held = not queue and record.concurrency_key is not None
        run = (
            insert(RunRow)
            .values(
                run_id=record.run_id,
                tenant_id=record.tenant_id,
                agent_id=record.agent_id,
                status=status.value,
                parent_run_id=record.parent_run_id,
                thread_id=record.thread_id,
                user_id=record.user_id,
                workspace_id=record.workspace_id,
                on_behalf_of=record.on_behalf_of,
                input_ref=_dumped(input_ref),
                deadline=record.deadline,
                timeout_seconds=record.timeout_seconds,
                running_since=None if queue else at,
                idempotency_key=record.idempotency_key,
                agent_version=record.agent_version,
                priority=record.priority,
                concurrency_key=record.concurrency_key,
                run_metadata=record.metadata or None,
                attempt=1,
                queued_at=at if queue else None,
                held_until=at + RESUME_GRACE if born_held else None,
                created_at=at,
                updated_at=at,
            )
            .on_conflict_do_nothing()
            .returning(RunRow.created_at)
            .cte("run")
        )
        started = select(run.c.created_at)
        if input_ref is not None:  # the run refers to its input: kept while it does
            linked = (
                insert(RunPayloadRow)
                .from_select(
                    ["run_id", "key", "kind"],
                    select(literal(record.run_id), literal(input_ref.ref), literal(_INPUT)).where(
                        select(run.c.created_at).exists()
                    ),
                )
                .on_conflict_do_nothing()
                .cte("linked")
            )
            started = started.add_cte(linked)
        placed_at = await self._session.scalar(started)
        if placed_at is not None:
            placed = {"created_at": placed_at, "updated_at": placed_at}
            if record.concurrency_key is not None:  # its place: when it took it, just now
                placed["placed_at"] = placed_at
            return record.model_copy(update=placed), True
        if start.idempotency_key:
            keyed = await self._one(
                RunRow.tenant_id == start.tenant_id,
                RunRow.idempotency_key == start.idempotency_key,
            )
            if keyed is not None:
                found = await self._record(keyed, now)
                queued = keyed.queued_at is not None
                differing = _differing(found, start, queue=queue, queued=queued)
                if strict and differing:
                    raise Conflict(
                        f"idempotency_key {start.idempotency_key!r} started a different run: "
                        f"{', '.join(differing)} differ",
                        details={"differing": differing},
                    )
                return found, False
        existing = await self._one(
            RunRow.tenant_id == start.tenant_id, RunRow.run_id == start.run_id
        )
        if existing is None:
            raise Conflict("this run_id cannot be used: send another, or none and one is minted")
        return await self._record(existing, now), False

    # ------------------------------------------------------------------ transitions
    async def pause(
        self,
        tenant_id: str,
        run_id: str,
        pause: RunPause,
        *,
        worker_id: str | None,
        now: datetime,
    ) -> tuple[RunRecord, bool]:
        """The run waits on ``pause.interrupt``, whose ``expects`` must be a JSON Schema
        (``Unprocessable`` otherwise: a question nobody could answer fails where it is
        asked); a run whose cancel was asked for ends ``CANCELLED`` instead. Returns ``(run,
        paused)``: a repeat of the pause that made the current state (the same caller, the
        same interrupt) answers the stored run with ``paused`` false, changing nothing."""
        interrupt = pause.interrupt
        if (interrupt.tenant_id, interrupt.run_id) != (tenant_id, run_id):
            raise Unprocessable("the interrupt belongs to another run")
        if problem := schema_problem(interrupt.expects):
            raise Unprocessable(problem)
        checkpoint = await self._checkpoint(tenant_id, pause.checkpoint)
        awaiting, payload = _asked_without_payload(interrupt)
        payload_ref = await self._put(tenant_id, payload)
        row = await self._locked(tenant_id, run_id, worker_id=None)
        waiting_on = (row.awaiting or {}).get("interrupt_id")
        if _settled(row, RunStatus.PAUSED, worker_id) and waiting_on == interrupt.interrupt_id:
            return await self._record(row, now), False
        _fence(row, worker_id)
        if _cancelled_instead(row, now):
            row.settled_by = worker_id
            await self._ended([row], now)
            return await self._flushed(row, now), True
        _move(row, RunStatus.PAUSED, now)
        await self._keep_checkpoint(row, checkpoint)
        row.awaiting, row.awaiting_ref = awaiting, _dumped(payload_ref)
        await self._link(run_id, _AWAITING, payload_ref)
        row.assignee = interrupt.assignee
        row.awaiting_deadline = interrupt.deadline
        row.settled_by = worker_id
        return await self._flushed(row, now), True

    async def resume(
        self,
        tenant_id: str,
        run_id: str,
        resolution: InterruptResolution,
        *,
        answerer: KeyInfo,
        now: datetime,
    ) -> tuple[RunRecord, bool]:
        """Answer the interrupt a paused run waits on, as ``answerer`` may
        (``answering.py``: checked against the run's assignee now) and with an answer that
        fits the question (``trellis.runs.answers``: an ``ANSWER`` fits ``expects`` or is one
        of ``options``, an ``EDIT`` of a question fits ``expects``; ``Unprocessable``
        otherwise), both before anything is written. ``CANCEL`` ends the run; any other
        decision continues it as the next attempt: back on the queue when the run is durable
        (it was ever queued, so a worker resumes it), else ``RUNNING`` in the caller's
        process — which, when the run was held before it paused, must hold it again within
        ``RESUME_GRACE`` (:meth:`end_abandoned`). One that shares a ``concurrency_key`` takes
        its place again among the runs sharing it (:meth:`_placed`): the answer's
        ``recorded_at`` is after theirs.

        Returns ``(run, resumed)``: a repeat of the resume that answered the interrupt (the
        very same resolution, as a client retries it after losing the answer) answers the
        run as it is now with ``resumed`` false, changing nothing. Any other answer to an
        interrupt the run no longer waits on is a ``Conflict``: a second click must not
        continue the run twice."""
        if resolution.run_id != run_id:
            raise Unprocessable("the resolution answers another run")
        row = await self._locked(tenant_id, run_id, worker_id=None)
        if (row.awaiting or {}).get("interrupt_id") != resolution.interrupt_id:
            if await self._answered_by(tenant_id, resolution):
                return await self._record(row, now), False
            if row.status != RunStatus.PAUSED:
                raise Conflict(f"run {run_id} is {row.status}, not waiting on an answer")
            raise Conflict(f"run {run_id} is waiting on another interrupt")
        asked = await self._asked(row)
        require_may_answer(answerer, asked.assignee, resolution.reviewer)
        if problem := answer_problem(asked, resolution):
            raise Unprocessable(problem)
        answer = await self._payloads.put(tenant_id, _json(resolution))
        question = await self._payloads.put(tenant_id, _json(asked))
        await self._link(run_id, _ANSWER, answer, question)
        row.last_resolution_ref = answer.model_dump()
        self._session.add(
            ResolutionRow(
                resolution_id=_resolution_id(resolution),
                run_id=run_id,
                tenant_id=tenant_id,
                interrupt_id=resolution.interrupt_id,
                decision=resolution.decision.value,
                reviewer=resolution.reviewer,
                interrupt_ref=question.model_dump(),
                resolution_ref=answer.model_dump(),
                attempt=row.attempt,
                resolved_at=resolution.resolved_at,
                recorded_at=now,
            )
        )
        if resolution.decision is InterruptDecision.CANCEL:
            _move(row, RunStatus.CANCELLED, now)
        elif _durable(row):
            _requeue(row, now)
        else:
            _move(row, RunStatus.RUNNING, now)
            row.attempt += 1
            if row.holder is not None:  # held before it paused: whoever continues it holds it
                row.holder, row.held_until = None, now + RESUME_GRACE
        await self._ended([row], now)
        continued = await self._flushed(row, now)
        if resolution.decision is not InterruptDecision.CANCEL and row.concurrency_key is not None:
            at = await self._placed_again(row, now, _resolution_id(resolution))
            continued = continued.model_copy(update={"updated_at": at, "placed_at": at})
        return continued, True

    async def _answered_by(self, tenant_id: str, resolution: InterruptResolution) -> bool:
        """Did this very resolution answer its interrupt? Its ``resolved_at`` is set once,
        when the answer is made, so a retried resume sends the same JSON and a second
        answer (another click, another person) never does."""
        ref = await self._session.scalar(
            select(ResolutionRow.resolution_ref).where(
                ResolutionRow.tenant_id == tenant_id,
                ResolutionRow.resolution_id == _resolution_id(resolution),
            )
        )
        return ref is not None and await self._payloads.get(ref) == _json(resolution)

    async def cancel(
        self,
        tenant_id: str,
        run_id: str,
        cancel: RunCancel,
        *,
        canceller: KeyInfo,
        now: datetime,
    ) -> tuple[RunRecord, bool]:
        """Cancel the run, whatever its status, as ``canceller`` may: a key that may answer
        it (``answering.py``, against its assignee now), checked before anything is
        written. Why and who asked are kept with the run.

        A queued or waiting run, and a running one no worker holds (kept in its caller's
        process), ends ``CANCELLED`` at once. A run a worker holds is asked to stop
        (``cancel_requested_at``): from then on its heartbeats say ``cancel_requested`` and
        no longer extend the lease, the worker finishes it ``CANCELLED``, and if it has not
        when the lease runs out, the ticker cancels it (``requeue_lapsed``).

        Returns ``(run, changed)``: a cancel already asked for, or the run already cancelled
        by the same principal for the same reason (a retried request), answers the run as it
        is with ``changed`` false. An ended run is otherwise a ``Conflict``."""
        row = await self._locked(tenant_id, run_id, worker_id=None)
        require_may_cancel(canceller, row.assignee)
        asked = (row.cancelled_by, row.cancel_reason) == (canceller.principal, cancel.reason)
        if row.cancel_requested_at is not None or (row.status == RunStatus.CANCELLED and asked):
            return await self._record(row, now), False
        if row.status == RunStatus.RUNNING and row.lease_owner is not None:
            row.cancel_requested_at = row.updated_at = now
        else:
            _move(row, RunStatus.CANCELLED, now, keep_checkpoint=cancel.keep_checkpoint)
            await self._ended([row], now)
        row.cancel_reason, row.cancelled_by = cancel.reason, canceller.principal
        return await self._flushed(row, now), True

    async def finish(
        self,
        tenant_id: str,
        run_id: str,
        ending: RunFinish,
        *,
        worker_id: str | None,
        now: datetime,
    ) -> tuple[RunRecord, bool]:
        """End the run. Returns ``(run, ended)``: a repeat of the finish that ended it (the
        same caller, the same status) answers the stored run with ``ended`` false, changing
        nothing, so a worker that never saw the answer may retry.

        A durable run its worker ends ``ERROR`` with a retryable error goes back on the queue
        instead (``_retried``), as the next attempt after a jittered backoff; its
        ``MAX_ERROR_RETRIES``-th such error stands, saying how often the run was retried. A
        worker's repeat of that finish answers the requeued run.

        With ``ending.session``, the session of the run's agent in its conversation (its
        ``concurrency_key``) is written in this same transaction, whatever the ending
        (``SessionStore.write``: only if it is still at the write's ``base_version``), and
        the run is answered as a ``RunFinished`` saying what was done with it. A session that
        does not apply never keeps the run from ending; a run with no key cannot write one
        (``Unprocessable``, nothing written)."""
        output_ref = await self._put(tenant_id, ending.output)
        kept = (
            await self._checkpoint(tenant_id, ending.checkpoint) if ending.keep_checkpoint else None
        )
        row = await self._locked(tenant_id, run_id, worker_id=None)
        session = ending.session
        if session is not None and row.concurrency_key is None:
            raise Unprocessable(
                f"run {run_id} has no concurrency_key, the key a conversation's session is kept "
                "under: it cannot write a session"
            )
        sessions = SessionStore(self._session)
        identity = (tenant_id, row.agent_id, row.concurrency_key or "")
        requeued = (
            ending.status is RunStatus.ERROR
            and worker_id is not None
            and _settled(row, RunStatus.QUEUED, worker_id)
        )
        if _settled(row, ending.status, worker_id) or requeued:
            record = await self._record(row, now)
            if session is None:
                return record, False
            if requeued:
                outcome = await sessions.refused(identity, *_NOT_ENDED)
            else:
                outcome = await sessions.repeated(identity, row.session_version)
            return _with_session(record, outcome), False
        _fence(row, worker_id)
        if _retried(row, ending):
            row.error_retries += 1
            wait = backoff(ERROR_RETRY_BASE, row.error_retries, cap=ERROR_RETRY_CAP)
            _requeue(row, now, wait=jittered(wait))
            row.settled_by = worker_id
            record = await self._flushed(row, now)
            if session is None:
                return record, True
            return _with_session(record, await sessions.refused(identity, *_NOT_ENDED)), True
        _move(row, ending.status, now, keep_checkpoint=ending.keep_checkpoint)
        if kept is not None:
            await self._keep_checkpoint(row, kept)
        row.output_ref = _dumped(output_ref)
        await self._link(run_id, _OUTPUT, output_ref)
        row.error = _json(_counted(ending.error, row.error_retries))
        row.settled_by = worker_id
        await self._ended([row], now)
        record = await self._flushed(row, now)
        if session is None:
            return record, True
        outcome = await sessions.write(identity, run_id, session, now=now)
        if outcome.written:
            row.session_version = outcome.version  # written at the commit, with the ending
        return _with_session(record, outcome), True

    # ------------------------------------------------------------------ the queue
    async def claim(
        self, tenant_id: str | None, request: ClaimRequest, *, now: datetime
    ) -> Claimed | None:
        """The next queued run of the worker's agents, leased to it; ``None`` when there is
        none it may take. ``tenant_id`` is the tenant's queue; ``None`` (a platform key that
        names no tenant) is every tenant's.

        The next run is available (no retry's backoff still holding it back) and has room:
        fewer than ``concurrency_per_key`` RUNNING runs hold its ``concurrency_key`` (a worker's,
        or one kept in its caller's process placed before it: :meth:`_key_has_room`), and
        its tenant's workers hold fewer than ``max_running_per_tenant`` runs. Among those,
        the tenant whose workers hold the fewest runs of these agents comes first (the fair
        share: a tenant takes more of a shared fleet only while no tenant with fewer waits),
        then the highest ``priority``, then the oldest.

        ``SKIP LOCKED`` lets many workers claim at once without two of them ever getting one
        run: a row another claim holds is passed over, not waited on. The room is counted
        again under a transaction lock on the key (and on the tenant, when capped), so two
        claims at once cannot both take the last place; a key or tenant another claim is
        counting right now is passed over the same way, for this claim."""
        passed: list[Any] = []
        while (
            row := await self._session.scalar(self._next_queued(tenant_id, request, now, passed))
        ) is not None:
            if not await self._tenant_has_room(row):
                passed.append(RunRow.tenant_id != row.tenant_id)
            elif not await self._key_has_room(row):
                passed.append(
                    or_(
                        RunRow.tenant_id != row.tenant_id,
                        RunRow.concurrency_key.is_distinct_from(row.concurrency_key),
                    )
                )
            else:
                _move(row, RunStatus.RUNNING, now)
                lease = self._lease(row, request.worker_id, request.lease_seconds, now)
                return Claimed(run=await self._flushed(row, now), lease=lease)
        return None

    def _next_queued(
        self, tenant_id: str | None, request: ClaimRequest, now: datetime, passed: list[Any]
    ) -> Select[tuple[RunRow]]:
        """The query for the next run a claim may take, in claim order, locked. A tenant's
        claim is ordered by priority and age alone (the fair share is between tenants), which
        is the order ``ix_runs_queue`` holds: for one agent it reads the first run with room
        and stops, whatever the queue's depth. A claim across tenants, or for several agents,
        sorts every queued run it may take."""
        sharing = aliased(RunRow)
        running_with_key = (
            select(func.count())
            .where(
                sharing.status == RunStatus.RUNNING.value,
                sharing.tenant_id == RunRow.tenant_id,
                sharing.concurrency_key == RunRow.concurrency_key,
                _holds_before(sharing, _place(RunRow), RunRow.run_id),
            )
            .scalar_subquery()
        )
        query = select(RunRow).where(
            RunRow.status == RunStatus.QUEUED.value,
            RunRow.agent_id.in_(request.agent_ids),
            or_(RunRow.available_at.is_(None), RunRow.available_at <= now),
            or_(RunRow.concurrency_key.is_(None), running_with_key < self._per_key),
            *passed,
        )
        order = (RunRow.priority.desc(), RunRow.queued_at)
        if tenant_id is not None:
            query = query.where(RunRow.tenant_id == tenant_id).order_by(*order)
        else:
            held = (
                select(RunRow.tenant_id, func.count().label("runs"))
                .where(*_LEASED, RunRow.agent_id.in_(request.agent_ids))
                .group_by(RunRow.tenant_id)
                .subquery()
            )
            query = query.outerjoin(held, held.c.tenant_id == RunRow.tenant_id).order_by(
                func.coalesce(held.c.runs, 0), *order
            )
        return query.limit(1).with_for_update(of=RunRow, skip_locked=True)

    async def _tenant_has_room(self, row: RunRow) -> bool:
        """Do the run's tenant's workers hold fewer runs than the cap (always, uncapped)?"""
        if self._per_tenant is None:
            return True
        if not await self._locked_for_claim("tenant", row.tenant_id):
            return False
        held = await self._session.scalar(
            select(func.count()).where(*_LEASED, RunRow.tenant_id == row.tenant_id)
        )
        return (held or 0) < self._per_tenant

    async def _key_has_room(self, row: RunRow) -> bool:
        """Do fewer runs than allowed hold the run's concurrency key (always, with none)? A
        run holds it while it runs on a worker, or runs in its caller's process placed before
        this one (:func:`_place`): one placed after it waits for it there, in its line."""
        if row.concurrency_key is None:
            return True
        if not await self._locked_for_claim("key", row.tenant_id, row.concurrency_key):
            return False
        place = await self._session.scalar(
            select(_place(RunRow)).where(RunRow.run_id == row.run_id)
        )
        holding = select(func.count()).where(
            RunRow.status == RunStatus.RUNNING.value,
            RunRow.tenant_id == row.tenant_id,
            RunRow.concurrency_key == row.concurrency_key,
            _holds_before(RunRow, literal(place), literal(row.run_id)),
        )
        return (await self._session.scalar(holding) or 0) < self._per_key

    async def _locked_for_claim(self, *names: str) -> bool:
        """Take the transaction lock claims count a key's or a tenant's room under, unless
        another claim holds it (then pass over, as ``SKIP LOCKED`` passes over a row). The
        count after it sees every claim committed before it."""
        lock = func.pg_try_advisory_xact_lock(_lock_id(*names))
        return bool(await self._session.scalar(select(lock)))

    async def _key_locked(self, tenant_id: str, key: str) -> None:
        """Take the transaction lock of the concurrency ``key`` (a claim counts the key's room
        under it too), a statement of its own: the one statement that follows — it places a
        run among the key's runs, and is the transaction's last before its commit — reads the
        runs committed while this one waited. Of two runs placed at once the one that commits
        second is so placed after the first, whatever their clocks: once a caller reads its run
        back, every run placed before it is there to read."""
        lock = func.pg_advisory_xact_lock(_lock_id("key", tenant_id, key))
        await self._session.execute(select(lock))

    async def _placed_again(self, row: RunRow, now: datetime, answered: str) -> datetime:
        """The run continues after the answer ``answered`` (its resolution's id) and takes its
        place again among the runs sharing its ``concurrency_key``: after them
        (:func:`_after_the_line`), under the key's lock, in one statement that sets when it
        runs (or is queued) again and when its answer was recorded. Its ``created_at`` stays."""
        assert row.concurrency_key is not None
        await self._key_locked(row.tenant_id, row.concurrency_key)
        after = _after_the_line(row.tenant_id, row.concurrency_key, now, but=row.run_id)
        place = select(after.label("at")).cte("place")
        at = select(place.c.at).scalar_subquery()
        recorded = (
            update(ResolutionRow)
            .where(
                ResolutionRow.tenant_id == row.tenant_id, ResolutionRow.resolution_id == answered
            )
            .values(recorded_at=at)
            .cte("answered")
        )
        placing = (
            update(RunRow)
            .where(RunRow.run_id == row.run_id)
            .values(
                updated_at=at,
                running_since=case((RunRow.running_since.is_not(None), at)),
                queued_at=case((RunRow.queued_at.is_not(None), at)),
            )
            .returning(RunRow.updated_at)
            .execution_options(synchronize_session=False)
            .add_cte(recorded)
        )
        return (await self._session.execute(placing)).scalar_one()

    async def heartbeat(
        self,
        tenant_id: str,
        run_id: str,
        request: HeartbeatRequest,
        *,
        caller: KeyInfo,
        now: datetime,
    ) -> Lease:
        """Extend the caller's lease, saving its progress checkpoint when it sends one. A 409
        means the lease is gone (it lapsed and the run was re-queued, or the run was
        cancelled or finished): the worker must stop, and nothing is saved.

        A run kept in its caller's process (started ``RUNNING``, never queued) has no worker's
        lease: a heartbeat holds it instead (:meth:`_hold`)."""
        checkpoint = await self._checkpoint(tenant_id, request.checkpoint)
        row = await self._locked(tenant_id, run_id, worker_id=None)
        if row.status != RunStatus.RUNNING:
            raise LeaseLost(f"run {run_id} is {row.status}: no lease to extend")
        in_process = _in_callers_process(row)
        if not in_process:
            _fence(row, request.worker_id)
        if checkpoint is not None:
            await self._keep_checkpoint(row, checkpoint)
            row.updated_at = now
        if request.events:  # in the checkpoint's transaction: saved with it, or not at all
            await self._logged(row, request.events)
        if in_process:
            require_may_hold(caller, row.on_behalf_of or row.user_id)
            lease = self._hold(row, request.worker_id, request.lease_seconds, now)
        else:
            lease = self._lease(row, request.worker_id, request.lease_seconds, now)
        await self._session.flush()
        return lease

    def _hold(self, row: RunRow, holder: str, seconds: int, now: datetime) -> Lease:
        """Hold a run kept in its caller's process for ``holder`` (the process that runs it)
        for ``seconds``: once the hold lapses, the ticker ends the run ``ERROR``
        (:meth:`end_abandoned`), as nothing else can run it. Unlike a worker's lease it fences
        nothing (the caller writes to the run without a ``worker_id``, as before), takes no
        worker's place and never puts the run on the queue; a pause lets go of it. Another
        holder's hold in force is ``LeaseLost`` (which does not name it: its name is what lets
        a caller extend or drop its hold). A hold lasts at most :data:`MAX_HOLD`, whatever was
        asked: its lapse is how a dead process's run ends."""
        if row.holder not in (None, holder) and row.held_until and row.held_until >= now:
            raise LeaseLost(f"run {row.run_id} is held by another process")
        expires_at = now + min(timedelta(seconds=seconds), MAX_HOLD)
        row.holder, row.held_until = holder, expires_at
        return Lease(
            run_id=row.run_id,
            worker_id=holder,
            expires_at=expires_at,
            remaining_seconds=self._remaining(row, now),
        )

    async def release(
        self,
        tenant_id: str,
        run_id: str,
        request: ReleaseRequest,
        *,
        caller: KeyInfo,
        now: datetime,
    ) -> tuple[RunRecord, bool]:
        """The worker holding the run lets go of it (it is stopping): back on the queue at
        once as the next attempt, for another worker, keeping ``request.checkpoint`` as its
        progress when sent. No lapse is counted: nothing crashed. A run whose cancel was
        asked for ends ``CANCELLED`` instead. Returns ``(run, released)``: the worker's repeat
        answers the run as it is with ``released`` false; any other worker is ``LeaseLost``.

        A run kept in its caller's process is never queued: its holder (:meth:`_hold`) lets go
        of the hold, and the run goes on ``RUNNING``, unheld."""
        checkpoint = await self._checkpoint(tenant_id, request.checkpoint)
        row = await self._locked(tenant_id, run_id, worker_id=None)
        if _settled(row, RunStatus.QUEUED, request.worker_id):
            return await self._record(row, now), False
        if row.status == RunStatus.RUNNING and _in_callers_process(row):
            # kept in its caller's process: its holder lets go of it, and it goes on unheld
            require_may_hold(caller, row.on_behalf_of or row.user_id)
            if row.holder != request.worker_id:
                raise LeaseLost(f"{request.worker_id} does not hold run {run_id}")
            if checkpoint is not None:
                await self._keep_checkpoint(row, checkpoint)
            row.holder = row.held_until = None
            return await self._flushed(row, now), True
        _fence(row, request.worker_id)
        if _cancelled_instead(row, now):
            await self._ended([row], now)
        else:
            _requeue(row, now)
            if checkpoint is not None:
                await self._keep_checkpoint(row, checkpoint)
        row.settled_by = request.worker_id
        return await self._flushed(row, now), True

    def _lease(self, row: RunRow, worker_id: str, seconds: int, now: datetime) -> Lease:
        """Lease the run to ``worker_id`` for ``seconds``, telling it the working time left,
        and whether it was asked to cancel the run: then the lease runs from the request, not
        from now, so the run is cancelled within one lease even by a worker that ignores
        it."""
        cancelling = row.cancel_requested_at
        expires_at = (cancelling or now) + timedelta(seconds=seconds)
        row.lease_owner, row.lease_expires_at = worker_id, expires_at
        return Lease(
            run_id=row.run_id,
            worker_id=worker_id,
            expires_at=expires_at,
            remaining_seconds=self._remaining(row, now),
            cancel_requested=cancelling is not None,
        )

    def _remaining(self, row: RunRow, now: datetime) -> float | None:
        """The working time the run has left (``None``: no limit)."""
        limit = self._limit(row)
        return None if limit is None else max(0.0, limit - _worked(row, now))

    # ------------------------------------------------------------------ the ticker's sweeps
    async def time_out_past_deadline(self, *, now: datetime, limit: int) -> list[RunRecord]:
        """Runs not yet ended past their own ``deadline`` (``RunStart.deadline``) end as
        ``TIMEOUT``, queued, running or paused alike: a deadline is when the run must be
        done by, so time waiting for a worker or a person counts. A worker still running
        one has lost it: its next heartbeat or write is ``LeaseLost``. Returns every run
        ended."""
        rows = await self._sweep(
            RunRow.status.in_(_UNENDED),
            RunRow.deadline < now,
            order=RunRow.deadline,
            limit=limit,
        )
        for row in rows:
            _move(row, RunStatus.TIMEOUT, now)
            # not retryable: a retry would only be later
            row.error = _timed_out(
                "run_deadline", f"the run did not end by its deadline, {row.deadline}"
            )
        return await self._swept(rows, now)

    async def time_out_overworked(self, *, now: datetime, limit: int) -> list[RunRecord]:
        """Running runs whose working time passed their limit (``_limit``: their own
        ``timeout_seconds`` or the service's maximum, the lesser) end as ``TIMEOUT``. Only
        time RUNNING counts, across attempts: not time queued or waiting for a person. A
        worker still running one has lost it: its next heartbeat or write is ``LeaseLost``.
        Returns every run ended."""
        allowed: Any = RunRow.timeout_seconds
        if self._max_run_seconds is not None:
            # LEAST ignores a NULL: a run with no limit of its own gets the service's
            allowed = func.least(RunRow.timeout_seconds, self._max_run_seconds)
        working = RunRow.worked_seconds + func.extract("epoch", now - RunRow.running_since)
        rows = await self._sweep(
            RunRow.status == RunStatus.RUNNING.value,
            working > allowed,
            order=RunRow.running_since,
            limit=limit,
        )
        for row in rows:
            _move(row, RunStatus.TIMEOUT, now)
            # not retryable: a retry would only run as long
            row.error = _timed_out(
                "run_timeout",
                f"the run worked {row.worked_seconds:.0f} s, past its limit of "
                f"{self._limit(row):g} s",
            )
        return await self._swept(rows, now)

    async def requeue_lapsed(self, *, now: datetime, limit: int) -> list[RunRecord]:
        """Runs whose worker stopped heartbeating go back on the queue as the next attempt,
        after a short backoff growing with each lapse; one whose lease has now lapsed
        ``MAX_LEASE_LAPSES`` times ends as ``ERROR`` instead, and one whose cancel was asked
        for ends ``CANCELLED``. Only lapses count: a person's answer starts an attempt too,
        and is no crash. Returns every run moved."""
        rows = await self._sweep(
            RunRow.status == RunStatus.RUNNING.value,
            RunRow.lease_expires_at < now,
            order=RunRow.lease_expires_at,
            limit=limit,
        )
        for row in rows:
            if _cancelled_instead(row, now):
                continue
            row.lease_lapses += 1
            if row.lease_lapses >= MAX_LEASE_LAPSES:
                _move(row, RunStatus.ERROR, now)
                row.error = _timed_out(
                    "lease_expired",
                    f"the lease lapsed {row.lease_lapses} times: every worker "
                    "that claimed the run stopped heartbeating",
                )
            else:
                wait = backoff(LAPSE_RETRY_BASE, row.lease_lapses, cap=LAPSE_RETRY_CAP)
                _requeue(row, now, wait=jittered(wait))
        return await self._swept(rows, now)

    async def end_abandoned(self, *, now: datetime, limit: int) -> list[RunRecord]:
        """Runs kept in their caller's process whose hold lapsed (:meth:`_hold`: the process
        holding one stopped heartbeating — it crashed or was killed), and answered ones held
        before they paused that nobody took up within ``RESUME_GRACE`` (:meth:`resume`), end
        as ``ERROR``: only that process could run them, so they are never put on the queue. A
        run never held is never ended here. Returns every run ended."""
        rows = await self._sweep(
            RunRow.status == RunStatus.RUNNING.value,
            RunRow.held_until < now,
            order=RunRow.held_until,
            limit=limit,
        )
        for row in rows:
            holder, held_until = row.holder, row.held_until
            _move(row, RunStatus.ERROR, now)
            stopped = (
                f"its holder stopped: {holder} kept the run in its own process and stopped "
                f"heartbeating (held until {held_until}), so nothing runs it"
                if holder is not None
                else "nobody took the run up after its answer: it ran in its caller's process, "
                f"and nothing held it by {held_until} (the process that ran it before it paused "
                "stopped while it waited)"
            )
            # nothing could retry it: the work was in the process that stopped
            row.error = _timed_out("holder_lost", stopped)
        return await self._swept(rows, now)

    async def escalate_overdue(self, *, now: datetime, limit: int) -> list[RunRecord]:
        """Paused runs past their interrupt's deadline go to ``escalate_to`` (once: the new
        interrupt has no deadline), or end as ``TIMEOUT`` when nobody is named. One whose
        stored interrupt cannot be read (a newer build wrote it) ends ``TIMEOUT`` too,
        ``interrupt_unreadable``: there is nobody to read ``escalate_to`` from, and it must
        not fail the sweep for the runs after it."""
        rows = await self._sweep(
            RunRow.status == RunStatus.PAUSED.value,
            RunRow.awaiting_deadline < now,
            order=RunRow.awaiting_deadline,
            limit=limit,
        )
        for row in rows:
            try:
                interrupt = Interrupt.model_validate(row.awaiting)
            except ValidationError as exc:
                _move(row, RunStatus.TIMEOUT, now)
                row.error = _timed_out(
                    "interrupt_unreadable",
                    "nobody answered by the interrupt's deadline, and the stored interrupt "
                    f"cannot be read to escalate it ({exc.error_count()} validation errors)",
                )
                continue
            if interrupt.escalate_to:
                escalated = interrupt.model_copy(
                    update={
                        "assignee": interrupt.escalate_to,
                        "escalate_to": None,
                        "deadline": None,
                    }
                )
                row.awaiting = escalated.awaiting()
                row.assignee = escalated.assignee
                row.awaiting_deadline = None
                row.updated_at = now
            else:
                _move(row, RunStatus.TIMEOUT, now)
                row.error = _timed_out(
                    "interrupt_deadline", f"nobody answered by {interrupt.deadline}"
                )
        return await self._swept(rows, now)

    async def purge_ended(self, *, before: datetime, limit: int) -> int:
        """Delete the runs that ended before ``before``, with their resolutions and their
        events (``ON DELETE CASCADE``); a run whose artifacts are still kept waits until the
        artifact sweep has deleted them. An agent's session in a conversation goes in the same
        transaction as the last run of that agent with that ``concurrency_key``; the session's
        objects are then orphans for the sweep. Returns how many runs went."""
        kept = select(ArtifactRow.artifact_id).where(ArtifactRow.run_id == RunRow.run_id)
        rows = (
            await self._session.execute(
                select(RunRow.run_id, RunRow.tenant_id, RunRow.agent_id, RunRow.concurrency_key)
                .where(RunRow.status.in_(_ENDED), RunRow.updated_at < before, ~kept.exists())
                .order_by(RunRow.updated_at)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        gone = [row.run_id for row in rows]
        if gone:
            await self._session.execute(delete(ResolutionRow).where(ResolutionRow.run_id.in_(gone)))
            await self._session.execute(delete(RunRow).where(RunRow.run_id.in_(gone)))
            # a conversation whose last run just went takes its session with it
            await SessionStore(self._session).drop_unused(
                [
                    (row.tenant_id, row.agent_id, row.concurrency_key)
                    for row in rows
                    if row.concurrency_key
                ]
            )
        return len(gone)

    async def _swept(self, rows: Sequence[RunRow], now: datetime) -> list[RunRecord]:
        """What every sweep ends with: the rows it moved, written and announced (one a
        sweep leaves ``PAUSED`` was escalated; a requeue announces nothing), as records
        without their payloads (input, output, answer, checkpoint, the question's payload).
        Announcing takes none of them: a batch is not read from the blob store."""
        await self._ended(rows, now)
        await self._session.flush()
        places = await self._places(rows)
        moved = [RunRecord.read(_fields(row, now, places)) for row in rows]
        await self._webhooks.announce(*moved, escalated=True, now=now)
        return moved

    async def _sweep(self, *conditions: Any, order: Any, limit: int) -> Sequence[RunRow]:
        query = (
            select(RunRow)
            .where(*conditions)
            .order_by(order)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self._session.scalars(query)).all()

    # ------------------------------------------------------------------ artifacts
    async def check_artifact_writer(
        self,
        tenant_id: str,
        run_id: str,
        *,
        worker_id: str | None,
        role: str,
        lock: bool,
    ) -> None:
        """May this caller add an artifact to the run now? While ``RUNNING``, only the
        worker holding the lease (``worker_id``) when the run is leased; a run in the
        caller's own process has no lease and takes no ``worker_id``. While ``PAUSED``, only
        the tenant's service principal (``PAUSED_ARTIFACT_ROLE``), e.g. a reviewer's
        corrected table uploaded by the UI backend. Never otherwise (409). ``lock`` holds
        the row until the transaction ends, so the run cannot end between this check and
        the artifact's insert."""
        query = select(RunRow).where(RunRow.tenant_id == tenant_id, RunRow.run_id == run_id)
        row = await self._session.scalar(query.with_for_update() if lock else query)
        if row is None:
            raise NotFound(f"no run {run_id}")
        if row.status == RunStatus.RUNNING:
            _held_by(row, worker_id)
        elif row.status == RunStatus.PAUSED:
            if role != PAUSED_ARTIFACT_ROLE:
                raise Forbidden(f"only a {PAUSED_ARTIFACT_ROLE} key adds to a paused run")
        elif worker_id is not None:
            raise LeaseLost(f"run {run_id} is {row.status}; worker {worker_id} holds no lease")
        else:
            raise Conflict(f"run {run_id} is {row.status}; artifacts are added while it runs")

    # ------------------------------------------------------------------ events
    async def append_events(
        self, tenant_id: str, run_id: str, append: EventsAppend, *, worker_id: str | None
    ) -> EventsAppended:
        """Add events to the run's log, each at the next position. Only while the run is
        ``RUNNING``, by the worker holding its lease or, when none does, by its caller (as a
        heartbeat is fenced); never otherwise (409). Every event names this run and tenant
        (``Unprocessable`` otherwise); one already logged (its attempt and sequence) is
        skipped, so a retried append adds nothing. The run's row lock orders the positions:
        two appends to one run never interleave."""
        row = await self._locked(tenant_id, run_id, worker_id=None)
        if row.status != RunStatus.RUNNING:
            if worker_id is not None:
                raise LeaseLost(f"run {run_id} is {row.status}; worker {worker_id} holds no lease")
            raise Conflict(f"run {run_id} is {row.status}; events are appended while it runs")
        _held_by(row, worker_id)
        return await self._logged(row, append.events)

    async def _logged(self, row: RunRow, events: Sequence[RunEvent]) -> EventsAppended:
        """``events`` added to the log of ``row``'s run (locked, running), each at the next
        position; one already logged (its attempt and sequence) is skipped. Every event names
        this run and tenant (``Unprocessable`` otherwise)."""
        tenant_id, run_id = row.tenant_id, row.run_id
        if any((e.tenant_id, e.run_id) != (tenant_id, run_id) for e in events):
            raise Unprocessable("an event names another run")
        asked = [(event.attempt, event.sequence) for event in events]
        logged = select(RunEventRow.attempt, RunEventRow.sequence).where(
            RunEventRow.run_id == run_id,
            tuple_(RunEventRow.attempt, RunEventRow.sequence).in_(asked),
        )
        seen = {(attempt, sequence) for attempt, sequence in await self._session.execute(logged)}
        last = await self._session.scalar(
            select(func.coalesce(func.max(RunEventRow.position), 0)).where(
                RunEventRow.run_id == run_id
            )
        )
        position = int(last or 0)
        added = 0
        for event in events:
            if (event.attempt, event.sequence) in seen:
                continue
            seen.add((event.attempt, event.sequence))
            position += 1
            added += 1
            self._session.add(
                RunEventRow(
                    run_id=run_id,
                    position=position,
                    tenant_id=tenant_id,
                    attempt=event.attempt,
                    sequence=event.sequence,
                    event=event.model_dump(mode="json"),
                )
            )
        await self._session.flush()
        return EventsAppended(appended=added, position=position)

    async def events(
        self, tenant_id: str, run_id: str, *, after: int, limit: int
    ) -> tuple[list[RunEventEntry], RunStatus]:
        """The run's events past position ``after``, oldest first, at most ``limit``, and the
        run's status read before them: when it has ended, no event comes after these."""
        status = RunStatus((await self._found(tenant_id, run_id)).status)
        rows = await self._session.scalars(
            select(RunEventRow)
            .where(RunEventRow.run_id == run_id, RunEventRow.position > after)
            .order_by(RunEventRow.position)
            .limit(limit)
        )
        entries = [
            RunEventEntry(position=r.position, event=RunEvent.model_validate(r.event)) for r in rows
        ]
        if not entries and status.final:
            entries = await self._compacted_events(run_id, after=after, limit=limit)
        return entries, status

    async def _compacted_events(
        self, run_id: str, *, after: int, limit: int
    ) -> list[RunEventEntry]:
        """An ended run's events from its compacted log (objects of ``[[position, event],
        ...]``), read after the rows came back empty: a compaction that committed in between
        is seen. Only the objects the page spans are read: the one holding the first
        position past ``after``, and those after it until the page is full."""
        logged = await self._session.scalar(
            select(RunRow.events_ref).where(RunRow.run_id == run_id)
        )
        entries: list[RunEventEntry] = []
        for through, ref in _chunks(logged):
            if len(entries) >= limit:
                break
            if through > after:
                entries += [
                    RunEventEntry(position=position, event=RunEvent.model_validate(event))
                    for position, event in await self._payloads.get(ref)
                    if position > after
                ]
        return entries[:limit]

    async def _ended(self, rows: Sequence[RunRow], now: datetime) -> None:
        """Runs that just ended start their artifacts' retention, and let go of their
        checkpoints (the sweep deletes what nothing else refers to) — except one its caller
        kept past the end (``_move``'s ``keep_checkpoint``): the run still refers to it."""
        over = [row for row in rows if RunStatus(row.status).final]
        retention = self._payloads.retention
        await ArtifactStore(self._session).expire_with(
            [row.run_id for row in over], at=now + retention
        )
        let_go = [
            row.run_id for row in over if row.checkpoint_ref is None and not row.checkpoint_segments
        ]
        if let_go:
            await self._session.execute(
                delete(RunPayloadRow).where(
                    RunPayloadRow.run_id.in_(let_go), RunPayloadRow.kind == _CHECKPOINT
                )
            )

    # ------------------------------------------------------------------ reads
    async def resolutions(
        self,
        tenant_id: str,
        run_id: str,
        *,
        limit: int = DEFAULT_PAGE,
        after: Mapping[str, Any] | None = None,
    ) -> Page[ResolutionEntry]:
        """Every interrupt the run was asked and how it was answered, oldest first, a page
        at a time (keyset ``recorded_at, resolution_id``)."""
        await self._found(tenant_id, run_id)  # 404 for another tenant's run, as everywhere
        order = (ResolutionRow.recorded_at, ResolutionRow.resolution_id)
        query = select(ResolutionRow).where(
            ResolutionRow.tenant_id == tenant_id, ResolutionRow.run_id == run_id
        )
        if after is not None:
            query = query.where(tuple_(*order) > (after["recorded_at"], after["resolution_id"]))
        rows = (await self._session.scalars(query.order_by(*order).limit(limit + 1))).all()
        refs = (ref for r in rows for ref in (r.interrupt_ref, r.resolution_ref))
        read = iter(await self._payloads.get_many(refs))
        kept = {r.resolution_id: (next(read), next(read)) for r in rows}
        return page_of(
            rows,
            limit=limit,
            item=lambda r: ResolutionEntry(
                interrupt=Interrupt.model_validate(kept[r.resolution_id][0]),
                resolution=InterruptResolution.model_validate(kept[r.resolution_id][1]),
                attempt=r.attempt,
                recorded_at=r.recorded_at,
            ),
            position=lambda r: {"recorded_at": r.recorded_at, "resolution_id": r.resolution_id},
        )

    async def get(self, tenant_id: str, run_id: str, *, now: datetime) -> RunRecord:
        """The run as it is at ``now`` (its working time counts the stretch going on)."""
        return await self._record(await self._found(tenant_id, run_id), now)

    async def list(
        self,
        tenant_id: str,
        *,
        status: RunStatus | None = None,
        assignee: str | None = None,
        agent_id: str | None = None,
        thread_id: str | None = None,
        concurrency_key: str | None = None,
        parent_run_id: str | None = None,
        top_level: bool = False,
        limit: int = DEFAULT_PAGE,
        after: Mapping[str, Any] | None = None,
    ) -> Page[RunSummary]:
        """This tenant's runs, newest first, as summaries (only the summary's columns are
        read, and each keyed run's place), a page at a time (keyset ``created_at, run_id``,
        both descending: ``created_at`` is written once, so a run never moves between pages).
        ``status=PAUSED`` with ``assignee`` is the inbox of one person or role, served by
        ``ix_runs_inbox``; ``concurrency_key`` with ``status`` ``RUNNING`` or ``QUEUED`` is
        the key's line, served by ``ix_runs_concurrency``; ``top_level`` keeps only the runs
        no other run started."""
        newest = self._listing(
            tenant_id,
            status=status,
            assignee=assignee,
            agent_id=agent_id,
            thread_id=thread_id,
            concurrency_key=concurrency_key,
            parent_run_id=parent_run_id,
            top_level=top_level,
            limit=limit,
            after=after,
        )
        rows = (await self._session.execute(newest)).all()
        waiting = [row for row in rows if row.awaiting_ref is not None and row.awaiting]
        payloads = await self._payloads.get_many(row.awaiting_ref for row in waiting)
        asked = {
            row.run_id: {**row.awaiting, "payload": payload}
            for row, payload in zip(waiting, payloads, strict=True)
        }

        def summary(row: Any) -> RunSummary:
            fields = dict(row._mapping)
            fields["awaiting"] = asked.get(row.run_id, row.awaiting)
            return RunSummary.model_validate(fields)

        return page_of(
            rows,
            limit=limit,
            item=summary,
            position=lambda row: {"created_at": row.created_at, "run_id": row.run_id},
        )

    def _listing(
        self,
        tenant_id: str,
        *,
        status: RunStatus | None = None,
        assignee: str | None = None,
        agent_id: str | None = None,
        thread_id: str | None = None,
        concurrency_key: str | None = None,
        parent_run_id: str | None = None,
        top_level: bool = False,
        limit: int = DEFAULT_PAGE,
        after: Mapping[str, Any] | None = None,
    ) -> Select[Any]:
        """The statement of one page of :meth:`list`."""
        order = (RunRow.created_at, RunRow.run_id)
        query = select(
            *_SUMMARY_COLUMNS, _placed_at(RunRow), RunRow.created_at, RunRow.awaiting_ref
        ).where(RunRow.tenant_id == tenant_id)
        if after is not None:
            query = query.where(tuple_(*order) < (after["created_at"], after["run_id"]))
        filters: dict[Any, Any] = {
            RunRow.status: status.value if status else None,
            RunRow.assignee: assignee,
            RunRow.agent_id: agent_id,
            RunRow.thread_id: thread_id,
            RunRow.concurrency_key: concurrency_key,
            RunRow.parent_run_id: parent_run_id,
        }
        for column, value in filters.items():
            if value is not None:
                query = query.where(column == value)
        if top_level:
            query = query.where(RunRow.parent_run_id.is_(None))
        return query.order_by(*(column.desc() for column in order)).limit(limit + 1)

    # ------------------------------------------------------------------ internals
    async def _one(self, *conditions: Any) -> RunRow | None:
        return await self._session.scalar(select(RunRow).where(*conditions))

    async def _found(self, tenant_id: str, run_id: str) -> RunRow:
        row = await self._one(RunRow.tenant_id == tenant_id, RunRow.run_id == run_id)
        if row is None:
            raise NotFound(f"no run {run_id}")
        return row

    async def _locked(self, tenant_id: str, run_id: str, *, worker_id: str | None) -> RunRow:
        """The row, locked for this transaction. With ``worker_id``, only while that worker
        still holds the run's lease: a worker whose lease lapsed must not write over the run
        another worker has since claimed."""
        row = await self._session.scalar(
            select(RunRow)
            .where(RunRow.tenant_id == tenant_id, RunRow.run_id == run_id)
            .with_for_update()
        )
        if row is None:
            raise NotFound(f"no run {run_id}")
        _fence(row, worker_id)
        return row

    async def _flushed(self, row: RunRow, now: datetime) -> RunRecord:
        """What every change of one run ends with: the row written, and what its status now
        announces (a pause, an ending; nothing otherwise) written to the outbox of its
        tenant's subscriptions, in the change's own transaction. Its record."""
        if row.awaiting_ref is None:  # not paused (any more): its question's payload let go
            await self._session.execute(
                delete(RunPayloadRow).where(
                    RunPayloadRow.run_id == row.run_id, RunPayloadRow.kind == _AWAITING
                )
            )
        await self._session.flush()
        record = await self._record(row, now)
        await self._webhooks.announce(record, now=now)
        return record

    async def _record(self, row: RunRow, now: datetime) -> RunRecord:
        return (await self._records([row], now))[0]

    async def _records(self, rows: Sequence[RunRow], now: datetime) -> list[RunRecord]:
        return await _records(self._payloads, rows, now, await self._places(rows))

    async def _places(self, rows: Sequence[RunRow]) -> dict[str, datetime]:
        """The places of the rows that share a key, by run id, read in one statement."""
        keyed = [row.run_id for row in rows if row.concurrency_key is not None]
        if not keyed:
            return {}
        placed = select(RunRow.run_id, _placed_at(RunRow)).where(RunRow.run_id.in_(keyed))
        return dict((await self._session.execute(placed)).tuples().all())

    # ------------------------------------------------------------------ payloads
    async def _put(self, tenant_id: str, value: Any) -> PayloadRef | None:
        """``value`` in the blob store, durable before any row refers to it; ``None`` stays
        ``None``."""
        return None if value is None else await self._payloads.put(tenant_id, value)

    async def _link(self, run_id: str, kind: str, *refs: PayloadRef | None) -> None:
        """The run refers to these objects as ``kind``: they are kept while it does."""
        keys = {ref.ref for ref in refs if ref is not None}
        if keys:
            with self._session.no_autoflush:  # the run's row is written once, at the flush
                await self._session.execute(
                    insert(RunPayloadRow)
                    .values([{"run_id": run_id, "key": key, "kind": kind} for key in keys])
                    .on_conflict_do_nothing()
                )

    async def _checkpoint(
        self, tenant_id: str, checkpoint: dict[str, Any] | None
    ) -> list[PayloadRef] | PayloadRef | None:
        """What a checkpoint is kept as: its segments (``{SEGMENTS: [ref, ...]}``, objects
        the worker uploaded, each this tenant's and stored), or the whole checkpoint, stored
        as one object."""
        if checkpoint is None:
            return None
        if set(checkpoint) != {SEGMENTS}:
            return await self._payloads.put(tenant_id, checkpoint)
        try:
            segments = [PayloadRef.model_validate(ref) for ref in checkpoint[SEGMENTS]]
        except (TypeError, ValueError) as exc:
            raise Unprocessable(f"{SEGMENTS} lists payload references: {exc}") from exc
        if not all(owned_by(ref, tenant_id) for ref in segments):
            raise Unprocessable(f"{SEGMENTS} names objects that are not this tenant's")
        return segments

    async def _keep_checkpoint(
        self, row: RunRow, checkpoint: list[PayloadRef] | PayloadRef | None
    ) -> None:
        """The run's checkpoint is now ``checkpoint`` (none: it has none). Only what changed
        since the last one is written: the objects it names anew are checked to be stored
        (422 otherwise) and linked, the ones it no longer names let go. A save that appends a
        segment is one statement for its link, however many segments the run has."""
        before = {r["ref"] for r in row.checkpoint_segments or ()}
        if row.checkpoint_ref is not None:
            before.add(row.checkpoint_ref["ref"])
        refs = checkpoint if isinstance(checkpoint, list) else [checkpoint] if checkpoint else []
        keys = {r.ref for r in refs}
        added = keys - before
        # the links first, the row after: the row is written once, with the lease, at the flush
        with self._session.no_autoflush:
            if gone := before - keys:
                await self._session.execute(
                    delete(RunPayloadRow).where(
                        RunPayloadRow.run_id == row.run_id,
                        RunPayloadRow.kind == _CHECKPOINT,
                        RunPayloadRow.key.in_(gone),
                    )
                )
            if added:
                # one statement: link the new objects that are stored; one not stored is
                # not linked, and a segment never uploaded is refused
                linked = await self._session.scalars(
                    insert(RunPayloadRow)
                    .from_select(
                        ["run_id", "key", "kind"],
                        select(literal(row.run_id), PayloadBlobRow.key, literal(_CHECKPOINT)).where(
                            PayloadBlobRow.key.in_(added)
                        ),
                    )
                    .on_conflict_do_update(
                        index_elements=["run_id", "key", "kind"], set_={"kind": _CHECKPOINT}
                    )
                    .returning(RunPayloadRow.key)
                )
                if len(linked.all()) != len(added):
                    raise Unprocessable(f"{SEGMENTS} names objects that were never uploaded")
        if checkpoint is None:
            row.checkpoint_ref = row.checkpoint_segments = None
        elif isinstance(checkpoint, list):
            row.checkpoint_ref, row.checkpoint_segments = None, [r.model_dump() for r in refs]
        else:
            row.checkpoint_ref, row.checkpoint_segments = checkpoint.model_dump(), None

    async def _asked(self, row: RunRow) -> Interrupt:
        """The interrupt the run waits on, its payload read in when kept by reference."""
        awaiting = dict(row.awaiting or {})
        if row.awaiting_ref is not None:
            awaiting["payload"] = await self._payloads.get(row.awaiting_ref)
        return Interrupt.model_validate(awaiting)

    # ------------------------------------------------------------------ event compaction
    async def ended_uncompacted(self, *, limit: int) -> list[tuple[str, str]]:
        """Ended runs whose event log is still rows: ``(tenant_id, run_id)``, oldest first."""
        rows = await self._session.execute(
            select(RunRow.tenant_id, RunRow.run_id)
            .where(RunRow.status.in_(_ENDED), RunRow.events_ref.is_(None))
            .order_by(RunRow.updated_at)
            .limit(limit)
        )
        return [(tenant, run) for tenant, run in rows.all()]

    async def compact_events(self, tenant_id: str, run_id: str) -> bool:
        """Move an ended run's event log, every event at its position, into objects of
        ``EVENT_CHUNK`` events each (``events_ref`` lists them: :func:`_chunks`) and delete
        its rows. Nothing appends to an ended run, so the log read first is the whole log;
        the run's row is locked only to swap the rows for the references. Returns whether
        this call compacted it (another ticker may have)."""
        logged = (
            await self._session.execute(
                select(RunEventRow.position, RunEventRow.event)
                .where(RunEventRow.run_id == run_id)
                .order_by(RunEventRow.position)
            )
        ).all()
        chunks = [logged[at : at + EVENT_CHUNK] for at in range(0, len(logged), EVENT_CHUNK)]
        refs = [await self._payloads.put(tenant_id, [[p, e] for p, e in chunk]) for chunk in chunks]
        row = await self._session.scalar(
            select(RunRow)
            .where(RunRow.run_id == run_id, RunRow.events_ref.is_(None))
            .with_for_update(skip_locked=True)
        )
        if row is None:
            return False
        row.events_ref = {
            _CHUNKS: [
                {"through": chunk[-1].position, "ref": ref.model_dump()}
                for chunk, ref in zip(chunks, refs, strict=True)
            ]
        }
        await self._link(run_id, _EVENTS, *refs)
        await self._session.execute(delete(RunEventRow).where(RunEventRow.run_id == run_id))
        return True
