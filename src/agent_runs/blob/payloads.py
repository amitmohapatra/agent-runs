"""Run payloads in the blob store, by reference (``trellis.runs.payloads`` is the format).

A write registers the object's key (``payload_blobs``, in its own short transaction on the
registry's own pool: the writer's session may hold a connection and a row lock) before
it writes the bytes, and returns the :class:`PayloadRef` the caller's row then holds: the
bytes are durable before any row refers to them, and an object whose row never committed
(a crash, a lost lease) is an orphan the ticker deletes a day later (:meth:`sweep`). Writes
are create-only and keyed by content, so the same content is stored once and a second
write of it (two workers, a retry) is skipped.

A read verifies the bytes against the reference's size and SHA-256: a missing or corrupt
object is :class:`PayloadLost`, never wrong data; a store that does not answer is
``Unavailable`` (retryable). Several references read at once, a bounded number at a time.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any, Final

from google.api_core import exceptions as gexc
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from trellis.runs.blob import BlobCorrupt, BlobExists, BlobNotFound, BlobStore, read_whole
from trellis.runs.payloads import (
    MEDIA_TYPE,
    PayloadRef,
    adecode,
    aencode,
    decoded_size,
    ref_of,
)

from agent_runs.config.constants import ARTIFACT_RETENTION
from agent_runs.domain.errors import ServiceError, Unavailable
from agent_runs.store.tables import (
    ConversationSessionRow,
    PayloadBlobRow,
    RunPayloadRow,
    WebhookDeliveryRow,
)

#: Objects read at once by one :meth:`PayloadStore.get_many` (a resume's segments, a page's
#: payloads): enough to hide a store's latency, few enough not to flood it.
PARALLEL_READS: Final = 16
#: How long an object no row refers to is kept before the sweep deletes it: far longer than
#: any write takes between registering an object and committing the row that refers to it.
ORPHAN_AGE: Final = timedelta(hours=24)

#: What a store raises when it cannot be reached (disk, network, the provider's 5xx).
_UNREACHABLE = (OSError, gexc.ServerError, gexc.TooManyRequests, gexc.RetryError)

Sessions = async_sessionmaker[AsyncSession]
#: Where a session carries the payload store its stores read and write through.
_PAYLOADS: Final = "payloads"


#: The most bytes a zstd frame header takes (magic, descriptor, window, dictionary id and the
#: content size): what :meth:`PayloadStore.decoded_size` reads of an object.
_FRAME_HEADER: Final = 18


def _decoded(data: bytes) -> int | None:
    """What stored bytes say they decompress to (their header), or ``None`` when they do not."""
    try:
        return decoded_size(data)
    except ValueError:
        return None


class PayloadLost(ServiceError):
    """A payload a row refers to is missing from the store or does not match its checksum."""


class PayloadStore:
    """The blob store's payload objects, and their registry."""

    def __init__(
        self, blobs: BlobStore, sessions: Sessions, *, retention: timedelta = ARTIFACT_RETENTION
    ) -> None:
        self._blobs = blobs
        self._sessions = sessions
        #: how long an ended run's artifacts are kept (``RUNS__BLOB__RETENTION_DAYS``)
        self.retention = retention

    # ------------------------------------------------------------------ writes
    async def put(self, tenant_id: str, value: Any) -> PayloadRef:
        """Store a JSON value for ``tenant_id``; its reference."""
        return await self.put_encoded(tenant_id, await aencode(value))

    async def put_encoded(self, tenant_id: str, data: bytes) -> PayloadRef:
        """Store bytes already in the payload format (an uploaded segment); their reference."""
        ref = ref_of(tenant_id, data)
        await self._register(tenant_id, ref, _decoded(data))
        try:
            await self._blobs.put(ref.ref, data, content_type=MEDIA_TYPE)
        except BlobExists:
            pass  # the same content, already stored: a key names its bytes
        except _UNREACHABLE as exc:
            raise Unavailable("the payload store is unavailable") from exc
        return ref

    async def _register(self, tenant_id: str, ref: PayloadRef, decoded: int | None) -> None:
        """Mark the object as just written, committed before its bytes are: the sweep
        leaves it for :data:`ORPHAN_AGE`, and a sweep deleting it right now finishes before
        this returns (the row lock), so the write that follows stores it again. What it
        decompresses to (``decoded``, from its header) is kept with it."""
        async with self._sessions() as db:
            upsert = insert(PayloadBlobRow).values(
                key=ref.ref, tenant_id=tenant_id, size=ref.size, decoded_size=decoded
            )
            await db.execute(
                upsert.on_conflict_do_update(
                    index_elements=[PayloadBlobRow.key],
                    set_={
                        "touched_at": func.now(),
                        "decoded_size": func.coalesce(
                            upsert.excluded.decoded_size, PayloadBlobRow.decoded_size
                        ),
                    },
                )
            )
            await db.commit()

    # ------------------------------------------------------------------ reads
    async def get(self, ref: PayloadRef | dict[str, Any]) -> Any:
        """The JSON value ``ref`` names, verified."""
        return await adecode(await self.get_encoded(PayloadRef.model_validate(ref)))

    async def get_encoded(self, ref: PayloadRef) -> bytes:
        """The stored bytes ``ref`` names, verified."""
        try:
            return await read_whole(self._blobs, ref.ref, sha256=ref.sha256, size=ref.size)
        except (BlobNotFound, BlobCorrupt) as exc:
            raise PayloadLost(f"payload {ref.ref} is missing or corrupt") from exc
        except _UNREACHABLE as exc:
            raise Unavailable("the payload store is unavailable") from exc

    async def get_many(self, refs: Iterable[PayloadRef | dict[str, Any]]) -> list[Any]:
        """The values of ``refs``, in their order, read :data:`PARALLEL_READS` at a time."""
        stored = await self.get_many_encoded([PayloadRef.model_validate(r) for r in refs])
        return [await adecode(data) for data in stored]

    async def get_many_encoded(self, refs: Sequence[PayloadRef]) -> list[bytes]:
        """The stored bytes of ``refs``, verified, in their order, read
        :data:`PARALLEL_READS` at a time."""
        gate = asyncio.Semaphore(PARALLEL_READS)

        async def one(ref: PayloadRef) -> bytes:
            async with gate:
                return await self.get_encoded(ref)

        return list(await asyncio.gather(*(one(ref) for ref in refs)))

    async def decoded_size(self, ref: PayloadRef) -> int:
        """What the object ``ref`` names decompresses to, read from its header alone (the
        first bytes the store sends): :class:`PayloadLost` when it is missing or says
        nothing."""
        head = b""
        try:
            chunks = self._blobs.chunks(ref.ref)
            async for chunk in chunks:
                head += chunk
                if len(head) >= _FRAME_HEADER:
                    break
            if (close := getattr(chunks, "aclose", None)) is not None:
                await close()  # stop the read: the header is all it needs
        except BlobNotFound as exc:
            raise PayloadLost(f"payload {ref.ref} is missing") from exc
        except _UNREACHABLE as exc:
            raise Unavailable("the payload store is unavailable") from exc
        if (size := _decoded(head)) is None:
            raise PayloadLost(f"payload {ref.ref} does not say what it decompresses to")
        return size

    async def get_each(self, refs: Iterable[PayloadRef | dict[str, Any]]) -> list[Any]:
        """As :meth:`get_many`, but a missing or corrupt object is its :class:`PayloadLost`,
        in its place: one lost object does not fail the read of the others."""
        gate = asyncio.Semaphore(PARALLEL_READS)

        async def one(ref: PayloadRef | dict[str, Any]) -> Any:
            async with gate:
                try:
                    return await self.get(ref)
                except PayloadLost as lost:
                    return lost

        return list(await asyncio.gather(*(one(ref) for ref in refs)))

    # ------------------------------------------------------------------ the sweep
    async def sweep(self, *, now: datetime, limit: int) -> int:
        """Delete up to ``limit`` objects no run, no webhook delivery and no conversation
        session refers to, registered more than :data:`ORPHAN_AGE` ago: each object, then
        its registry row (a failed delete is tried again next time). Returns how many went.

        A session lists its objects in a JSONB array; "does any session list this key" is
        ``segments @> [{"ref": key}]``, one probe of ``ix_conversation_sessions_segments``
        (GIN, ``jsonb_path_ops``) per candidate. The candidates are locked (``FOR UPDATE
        SKIP LOCKED``). A finish that lists an object updates its registry row's
        ``touched_at`` in its own transaction (``store.sessions``): while that is not
        committed the row is locked and the sweep skips it; once committed, a sweep that read
        its candidates earlier re-checks the updated row before locking it and finds it
        young; and a finish whose update waits for a sweep already deleting the row finds it
        gone, and refuses the object."""
        linked = select(RunPayloadRow.key).where(RunPayloadRow.key == PayloadBlobRow.key)
        sent = select(WebhookDeliveryRow.delivery_id).where(
            WebhookDeliveryRow.payload_ref["ref"].astext == PayloadBlobRow.key
        )
        listed = select(ConversationSessionRow.key).where(
            ConversationSessionRow.segments.contains(
                func.jsonb_build_array(func.jsonb_build_object("ref", PayloadBlobRow.key))
            )
        )
        async with self._sessions() as db:
            keys = (
                await db.scalars(
                    select(PayloadBlobRow.key)
                    .where(
                        PayloadBlobRow.touched_at < now - ORPHAN_AGE,
                        ~linked.exists(),
                        ~sent.exists(),
                        ~listed.exists(),
                    )
                    .order_by(PayloadBlobRow.touched_at)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            ).all()
            gone: list[str] = []
            for key in keys:
                try:
                    await self._blobs.delete(key)
                except _UNREACHABLE:
                    continue
                gone.append(key)
            if gone:
                await db.execute(delete(PayloadBlobRow).where(PayloadBlobRow.key.in_(gone)))
            await db.commit()
        return len(gone)


def bind(
    sessions: Sessions,
    blobs: BlobStore,
    *,
    registry: Sessions,
    retention: timedelta = ARTIFACT_RETENTION,
) -> PayloadStore:
    """The payload store over ``blobs``, carried by every session ``sessions`` opens. Its
    registry is written through ``registry``, sessions on a pool of their own
    (``store.database.registry_engine``), never one of ``sessions``'s connections."""
    store = PayloadStore(blobs, registry, retention=retention)
    sessions.configure(info={_PAYLOADS: store})
    return store


def payloads_of(session: AsyncSession) -> PayloadStore:
    """The payload store ``session``'s maker was bound to (:func:`bind`)."""
    return session.info[_PAYLOADS]
