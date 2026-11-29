"""Conversation sessions: one row per agent in a conversation (``conversation_sessions``),
keyed by the tenant, the agent and the ``concurrency_key`` its runs share, holding the
references to the session's payload objects.

A session is written only inside the transaction that ends a run (``RunStore.finish``), so a
turn's ending and its session commit together or not at all. The write is a compare-and-set
on ``version`` under the row's lock: it applies only if the row is still at the version the
turn started from (no row for 0). Anything that keeps it from applying (the row moved on, an
object not stored, a list too large) leaves the session as it is and is said in the answer;
it never fails the finish. A database error fails the whole transaction, the run's ending
with it.

The orphan sweep (``PayloadStore.sweep``) deletes an object no row refers to once its
``touched_at`` is a day old. A write therefore touches, in its own transaction, every object
it lists, by updating its ``touched_at`` (a real row update, not a lock alone: while the
write is not committed the sweep skips the locked row; once it is, a sweep that read its
candidates earlier re-checks the updated row before locking it and finds it young; a sweep
already deleting the row holds it first, and the write's update then finds it gone and
refuses the object), and every object the new list drops (a day's grace from
the moment it stops being referenced, for a reader still fetching the list it read).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime

from sqlalchemy import ColumnElement, delete, exists, func, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from trellis.runs.payloads import (
    ConversationSession,
    PayloadRef,
    SessionNotWritten,
    SessionOutcome,
    SessionWrite,
    owned_by,
)

from agent_runs.blob.payloads import PayloadLost, payloads_of
from agent_runs.config.constants import MAX_PAYLOAD_DECODED_BYTES
from agent_runs.store.tables import ConversationSessionRow, PayloadBlobRow, RunRow

#: The statuses ``ix_runs_concurrency`` covers; ``ix_runs_key`` covers the others.
_IN_LINE = ("RUNNING", "QUEUED")
#: A conversation session's identity: tenant, agent, conversation key.
Identity = tuple[str, str, str]


class _Refused(Exception):
    """Why a write cannot apply, before the version is even compared."""

    def __init__(self, reason: SessionNotWritten, detail: str) -> None:
        super().__init__(detail)
        self.reason, self.detail = reason, detail


def _where(identity: Identity) -> tuple[ColumnElement[bool], ...]:
    tenant_id, agent_id, key = identity
    return (
        ConversationSessionRow.tenant_id == tenant_id,
        ConversationSessionRow.agent_id == agent_id,
        ConversationSessionRow.key == key,
    )


class SessionStore:
    """A tenant's conversation sessions, in the caller's transaction (the caller commits)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._payloads = payloads_of(session)

    # ------------------------------------------------------------------ reads
    async def get(self, identity: Identity) -> ConversationSession | None:
        """The session of ``(tenant_id, agent_id, key)``, or ``None``."""
        row = await self._session.scalar(select(ConversationSessionRow).where(*_where(identity)))
        return None if row is None else _read(row)

    async def _version(self, identity: Identity) -> int | None:
        return await self._session.scalar(
            select(ConversationSessionRow.version).where(*_where(identity))
        )

    # ------------------------------------------------------------------ writes
    async def write(
        self, identity: Identity, run_id: str, write: SessionWrite, *, now: datetime
    ) -> SessionOutcome:
        """Write ``write`` as the session of ``identity`` by ``run_id``'s ending: inserted
        at version 1 when ``base_version`` is 0 and there is no row, else the row's list
        replaced and its version raised by one, only if it is at ``base_version`` (the row
        locked first, so two finishes for one conversation are applied one after the other
        and the second finds it moved on). Every object it lists must be registered for the
        tenant with the size its reference says, and together they decompress to at most
        ``MAX_PAYLOAD_DECODED_BYTES``."""
        try:
            await self._check(identity[0], write.segments)
        except _Refused as refused:
            return await self.refused(identity, refused.reason, refused.detail)
        segments = [ref.model_dump(mode="json") for ref in write.segments]
        current = await self._session.scalar(
            select(ConversationSessionRow).where(*_where(identity)).with_for_update()
        )
        version: int | None = None
        if write.base_version == 0 and current is None:
            tenant_id, agent_id, key = identity
            version = await self._session.scalar(
                insert(ConversationSessionRow)
                .values(
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    key=key,
                    version=1,
                    segments=segments,
                    written_by_run=run_id,
                    updated_at=now,
                )
                .on_conflict_do_nothing(index_elements=["tenant_id", "agent_id", "key"])
                .returning(ConversationSessionRow.version)
            )
        elif current is not None and current.version == write.base_version:
            dropped = {r["ref"] for r in current.segments} - {r.ref for r in write.segments}
            version = await self._session.scalar(
                update(ConversationSessionRow)
                .where(*_where(identity))
                .values(
                    segments=segments,
                    version=ConversationSessionRow.version + 1,
                    written_by_run=run_id,
                    updated_at=now,
                )
                .returning(ConversationSessionRow.version)
            )
            await self._touch(identity[0], dropped)
        if version is not None:
            return SessionOutcome(written=True, version=version)
        stored = await self._version(identity)
        seen = "no session" if stored is None else f"version {stored}"
        return SessionOutcome(
            written=False,
            version=stored,
            reason=SessionNotWritten.STALE,
            detail=f"the write starts from version {write.base_version}; the session is at "
            f"{seen}: read it again",
        )

    async def refused(
        self, identity: Identity, reason: SessionNotWritten, detail: str
    ) -> SessionOutcome:
        """The answer of a write that does not apply, with the session's version as it is."""
        return SessionOutcome(
            written=False, version=await self._version(identity), reason=reason, detail=detail
        )

    async def repeated(self, identity: Identity, wrote: int | None) -> SessionOutcome:
        """The answer of a finish that changed nothing because the run had already ended. A
        repeat of the finish that wrote the session answers it written, with the version it
        made (``wrote``, kept on the run: right even after a later run wrote the session
        again); anything else wrote nothing."""
        if wrote is not None:
            return SessionOutcome(written=True, version=wrote)
        return await self.refused(
            identity,
            SessionNotWritten.ALREADY_ENDED,
            "the run had already ended before this finish: nothing was written",
        )

    async def _touch(self, tenant_id: str, keys: Iterable[str]) -> None:
        """The objects' ``touched_at`` is now: the sweep leaves them a day from here."""
        if keys := sorted(set(keys)):
            await self._session.execute(
                update(PayloadBlobRow)
                .where(PayloadBlobRow.key.in_(keys), PayloadBlobRow.tenant_id == tenant_id)
                .values(touched_at=func.now())
            )

    async def _check(self, tenant_id: str, segments: Sequence[PayloadRef]) -> None:
        """Every object is the tenant's and stored as its reference says, each touched (see
        the module), and together they decompress to at most the bound."""
        if not all(owned_by(ref, tenant_id) for ref in segments):
            raise _Refused(
                SessionNotWritten.UNKNOWN_REFERENCE, "a segment names an object not this tenant's"
            )
        keys = sorted({ref.ref for ref in segments})
        if not keys:
            return
        touched = await self._session.execute(
            update(PayloadBlobRow)
            .where(PayloadBlobRow.key.in_(keys), PayloadBlobRow.tenant_id == tenant_id)
            .values(touched_at=func.now())
            .returning(PayloadBlobRow.key, PayloadBlobRow.size, PayloadBlobRow.decoded_size)
        )
        stored = {row.key: row for row in touched.all()}
        unknown = [
            ref for ref in segments if ref.ref not in stored or stored[ref.ref].size != ref.size
        ]
        if unknown:
            raise _Refused(
                SessionNotWritten.UNKNOWN_REFERENCE,
                f"{len(unknown)} segment(s) name objects never stored for this tenant (or with "
                f"another size), first {unknown[0].sha256}",
            )
        sizes: dict[str, int] = {}
        for ref in segments:
            if ref.ref not in sizes:
                known = stored[ref.ref].decoded_size
                sizes[ref.ref] = known if known is not None else await self._decoded(ref)
        total = sum(sizes[ref.ref] for ref in segments)
        if total > MAX_PAYLOAD_DECODED_BYTES:
            raise _Refused(
                SessionNotWritten.TOO_LARGE,
                f"the segments decompress to {total} bytes together; a session keeps at most "
                f"{MAX_PAYLOAD_DECODED_BYTES}",
            )

    async def _decoded(self, ref: PayloadRef) -> int:
        """An object registered before decoded sizes were kept: its header, read."""
        try:
            return await self._payloads.decoded_size(ref)
        except PayloadLost as lost:
            raise _Refused(SessionNotWritten.UNKNOWN_REFERENCE, str(lost)) from lost

    # ------------------------------------------------------------------ retention
    async def drop_unused(self, conversations: Sequence[Identity]) -> int:
        """Delete the sessions of these ``(tenant_id, agent_id, key)`` that no run of that
        agent with that key is left for (a probe of ``ix_runs_concurrency`` and one of
        ``ix_runs_key`` each); their objects'
        ``touched_at`` is set to now, so the sweep deletes them a day from here. Returns how
        many went."""
        if not conversations:
            return 0
        same = (
            RunRow.tenant_id == ConversationSessionRow.tenant_id,
            RunRow.concurrency_key == ConversationSessionRow.key,
            RunRow.agent_id == ConversationSessionRow.agent_id,
        )
        in_line = RunRow.status.in_(_IN_LINE)
        # two probes, each answered by its partial index: ix_runs_concurrency for the
        # running and queued runs, ix_runs_key for the paused and ended ones
        running = exists().where(*same, in_line, RunRow.concurrency_key.is_not(None))
        others = exists().where(*same, ~in_line, RunRow.concurrency_key.is_not(None))
        gone = (
            await self._session.execute(
                delete(ConversationSessionRow)
                .where(
                    tuple_(
                        ConversationSessionRow.tenant_id,
                        ConversationSessionRow.agent_id,
                        ConversationSessionRow.key,
                    ).in_(sorted(set(conversations))),
                    ~running,
                    ~others,
                )
                .returning(ConversationSessionRow.tenant_id, ConversationSessionRow.segments)
            )
        ).all()
        for tenant_id, segments in gone:
            await self._touch(tenant_id, (ref["ref"] for ref in segments))
        return len(gone)


def _read(row: ConversationSessionRow) -> ConversationSession:
    return ConversationSession(
        agent_id=row.agent_id,
        key=row.key,
        version=row.version,
        segments=[PayloadRef.model_validate(ref) for ref in row.segments],
        written_by_run=row.written_by_run,
        updated_at=row.updated_at,
    )
