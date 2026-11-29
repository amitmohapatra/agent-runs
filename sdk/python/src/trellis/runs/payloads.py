"""Run payloads by reference (the claim-check pattern): a run's input, output, the payload it
waits on, its answers, its checkpoint and its event log are stored as immutable,
content-addressed objects, and the run's row holds only a :class:`PayloadRef` to each.

One format for every store (the service's blob store, on GCS or disk, and a local runner's
folder): compact JSON, its object keys in PostgreSQL ``jsonb`` order (the order of the run's
other ``jsonb`` fields, so every response orders keys one way), compressed with zstd at level 3.
The key is the stored bytes' SHA-256 under the tenant, sharded by the tenant's hash so no one
prefix is hot, as the Memory Service lays out its archive
(``tenant-shard=<n>/tenant=<t>/blobs/sha256=<hex>.json.zst``): the same content is stored
once, and a put of a key that exists is skipped.

A checkpoint may be a list of segments instead of one object: ``{SEGMENTS: [ref, ...]}``,
oldest first, each segment holding what changed since the one before (a resume journal saved
as it grows). Whoever wrote the segments reads and applies them.

A conversation's session (:class:`ConversationSession`) is kept the same way, once per
conversation: one row holding the references to its objects, replaced whole by the finish
that ends each turn (:class:`SessionWrite`), which says what it did (:class:`SessionOutcome`).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime
from enum import StrEnum
from typing import Any, Final

import zstandard
from pydantic import BaseModel, ConfigDict, Field
from trellis.runs.blob import sha256_hex

#: What a payload object is: JSON, zstd-compressed.
MEDIA_TYPE: Final = "application/vnd.trellis.payload+json+zstd"
#: Several payload objects in one answer: each after its length, 8 bytes big-endian.
FRAMED_MEDIA_TYPE: Final = "application/vnd.trellis.payloads"
#: zstd's default level: measured on resume journals of 0.1-12 MiB it stores 4-9 % of the
#: JSON at ~10x gzip's speed (benchmark/payloads.md).
ZSTD_LEVEL: Final = 3
#: Payloads past this many bytes are compressed and decompressed in a thread, off the event
#: loop (zstd at level 3 does ~1 MiB in ~1 ms; a thread hop costs ~50 us).
OFFLOAD_BYTES: Final = 256 * 1024
#: The checkpoint key that lists a checkpoint's segments.
SEGMENTS: Final = "trellis_segments"
#: The length of a SHA-256 in hex.
SHA256_HEX: Final = 64
#: Key prefixes a tenant's objects are spread over (the Memory Service's ``tenant_shards``).
TENANT_SHARDS: Final = 64
#: A payload object's file name ends in this.
SUFFIX: Final = ".json.zst"
#: The most a payload may decompress to: a frame claiming more is refused, not allocated.
MAX_DECODED_BYTES: Final = 512 * 1024 * 1024
#: The most objects one framed read answers (``POST /v1/payloads/read``), and the most bytes
#: of them together, an object asked for twice counted twice (413 past it): what the service
#: holds for one answer is bounded. A reader asks for more in several requests.
MAX_READ_OBJECTS: Final = 256
MAX_READ_BYTES: Final = 64 * 1024 * 1024
#: The most segments one conversation session lists (``SessionWrite.segments``).
MAX_SESSION_SEGMENTS: Final = 1024
#: The ``details`` member of the 404 that ``GET /v1/sessions/{key}`` answers for a missing
#: session (it holds the key): what tells "no session yet" from a service with no such route.
SESSION_MISS: Final = "session_key"


class PayloadRef(BaseModel):
    """Where a payload is and what it must read back as: the store key, the stored size, the
    SHA-256 (hex) of the stored bytes, and the media type."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    ref: str
    size: int
    sha256: str
    media_type: str = MEDIA_TYPE


class ConversationSession(BaseModel):
    """A conversation's session as agent-runs keeps it: one row per conversation, holding
    references to the session's payload objects (its framework state: messages, tool calls,
    results), never the bytes.

    A session is one agent's in one conversation: ``agent_id`` is the agent whose runs write
    it (two agents on one conversation keep two sessions), and ``key`` is the conversation's
    key, the ``concurrency_key`` its runs share, under the caller's tenant. ``version`` is 1
    after the first write and one more after each write since. ``segments`` are the
    session's objects in the order their writer gave them, oldest first (one whole snapshot
    is the expected shape); whoever wrote them reads and applies them (agent-runs never
    looks inside).
    ``written_by_run`` is the run whose finish wrote this version, and ``updated_at`` when.
    Read with ``RunsClient.get_session``; written only by ``RunsClient.finish(...,
    session=SessionWrite(...))``, in the transaction that ends that run."""

    model_config = ConfigDict(frozen=True)

    agent_id: str
    key: str
    version: int
    segments: list[PayloadRef]
    written_by_run: str
    updated_at: datetime


class SessionWrite(BaseModel):
    """A finish's write of its conversation's session (``RunsClient.finish(...,
    session=...)``), keyed by the finishing run's own ``agent_id`` and ``concurrency_key``.

    ``base_version`` is the version the turn started from (``ConversationSession.version``
    as read at the turn's start), 0 when there was no session. ``segments`` is the COMPLETE
    new list of references, oldest first, replacing the stored one: agent-runs does not
    merge or understand deltas (a list of one, a whole snapshot replaced each turn, is the
    expected shape). Each object must already be stored for the tenant (uploaded
    with ``POST /v1/runs/{run_id}/payloads``, or written by a run), so its bytes are durable
    before the row refers to them.

    It rides on EVERY ending a finish reports, whatever its status: ``SUCCESS``, ``PARTIAL``,
    ``ERROR``, ``TIMEOUT``, ``CANCELLED`` or ``REJECTED``, written in that ending's own
    transaction. A turn that failed, timed out or was cancelled writes what it had started and
    that it did not finish, so the next turn does not start the work again. A worker asked to
    cancel (its heartbeat says ``cancel_requested``) still holds its lease and ends the run
    itself with ``finish(..., RunStatus.CANCELLED, session=...)``: the session rides on that.

    The write applies only if the stored session is still at ``base_version`` (no session
    when 0); otherwise the run still ends exactly as it would without it, the session is left
    as it is, and the finish's ``session`` answer (:class:`SessionOutcome`) says why. A finish
    that finds the run already ended by someone else (a cancel that ended a run no worker
    leased, a ticker's timeout) writes nothing: ``already_ended``."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    base_version: int = Field(ge=0)
    segments: list[PayloadRef] = Field(max_length=MAX_SESSION_SEGMENTS)


class SessionNotWritten(StrEnum):
    """Why a finish did not write its session (``SessionOutcome.reason``).

    ``stale``: the stored session is not at the write's ``base_version`` (another turn wrote
    it first, or one exists when ``base_version`` was 0, or none exists when it was not):
    read it again. ``too_large``: the segments together decompress to more than the service
    keeps for one session (64 MiB). ``unknown_reference``: a segment names an object that is
    not stored for this tenant. ``run_not_ended``: the finish did not end the run (a
    retryable ``ERROR`` put it back on the queue), so there was no ending to write with.
    ``already_ended``: the run had already ended before this finish (someone else ended it:
    a cancel, the ticker; or this is a repeat of a finish whose session did not apply), so
    nothing was written. A repeat of the finish that did write the session answers it
    ``written`` again."""

    STALE = "stale"
    TOO_LARGE = "too_large"
    UNKNOWN_REFERENCE = "unknown_reference"
    RUN_NOT_ENDED = "run_not_ended"
    ALREADY_ENDED = "already_ended"


class SessionOutcome(BaseModel):
    """What a finish that carried a :class:`SessionWrite` did with it: the finish answer's
    ``session`` field (absent from a finish that carried none).

    ``written``: the session is now this run's write. ``version``: the stored session's
    version after this finish, written or not (``None``: there is no session); for a repeat
    of the finish that wrote it, the version that write made. ``reason`` and ``detail``: why
    it was not written (``None`` when it was). A repeat of the finish that wrote it answers
    ``written`` again, also after a later run has written the session since (the run keeps
    what its finish wrote)."""

    model_config = ConfigDict(frozen=True)

    written: bool
    version: int | None = None
    reason: SessionNotWritten | None = None
    detail: str | None = None


def jsonb_order(value: Any) -> Any:
    """``value`` with every object's keys in the order PostgreSQL ``jsonb`` keeps them:
    shorter keys first, then by their UTF-8 bytes."""
    if isinstance(value, dict):
        keys = sorted(value, key=lambda k: (len(k.encode()), k.encode()))
        return {k: jsonb_order(value[k]) for k in keys}
    if isinstance(value, list | tuple):
        return [jsonb_order(item) for item in value]
    return value


def _dump(value: Any) -> bytes:
    """Compact JSON (``ValueError`` for what JSON cannot hold: ``jsonb`` refuses NaN and
    infinities too)."""
    text = json.dumps(
        jsonb_order(value), separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    return text.encode()


def _compress(data: bytes) -> bytes:
    return zstandard.ZstdCompressor(level=ZSTD_LEVEL).compress(data)


def encode(value: Any) -> bytes:
    """The stored bytes of a JSON value."""
    return _compress(_dump(value))


def decoded_size(data: bytes) -> int:
    """The bytes stored bytes say they decompress to, read from their header: nothing is
    decompressed (``ValueError`` when they are not a payload, or do not say)."""
    try:
        size = zstandard.frame_content_size(data)
    except zstandard.ZstdError as exc:
        raise ValueError(f"not a payload object: {exc}") from exc
    if size < 0:
        raise ValueError("not a payload object: it does not say what it decompresses to")
    return size


def decode(data: bytes) -> Any:
    """The JSON value of stored bytes (``ValueError`` when they are not a payload)."""
    if decoded_size(data) > MAX_DECODED_BYTES:
        raise ValueError(f"a payload object decodes to at most {MAX_DECODED_BYTES} bytes")
    try:
        return json.loads(zstandard.ZstdDecompressor().decompress(data))
    except zstandard.ZstdError as exc:
        raise ValueError(f"not a payload object: {exc}") from exc


async def aencode(value: Any) -> bytes:
    """:func:`encode`, compressing a large payload in a thread."""
    raw = _dump(value)
    return await asyncio.to_thread(_compress, raw) if len(raw) > OFFLOAD_BYTES else _compress(raw)


async def adecode(data: bytes) -> Any:
    """:func:`decode`, a large payload in a thread (compressed ~10x: a tenth of the bound)."""
    return (
        await asyncio.to_thread(decode, data) if len(data) > OFFLOAD_BYTES // 10 else decode(data)
    )


def tenant_shard(tenant_id: str) -> int:
    """The shard a tenant's keys start with (the Memory Service's ``tenant_shard``)."""
    return int(hashlib.sha256(tenant_id.encode()).hexdigest()[:8], 16) % TENANT_SHARDS


def _prefix(tenant_id: str) -> str:
    return f"tenant-shard={tenant_shard(tenant_id):03d}/tenant={tenant_id}/blobs/sha256="


def key_of(tenant_id: str, sha256: str) -> str:
    """The key of ``tenant_id``'s object whose bytes have this SHA-256."""
    return f"{_prefix(tenant_id)}{sha256}{SUFFIX}"


def ref_of(tenant_id: str, data: bytes) -> PayloadRef:
    """The reference ``data`` is stored under for ``tenant_id``: its content's address."""
    digest = sha256_hex(data)
    return PayloadRef(ref=key_of(tenant_id, digest), size=len(data), sha256=digest)


def owned_by(ref: PayloadRef, tenant_id: str) -> bool:
    """Is ``ref`` one of ``tenant_id``'s payload objects (its well-formed key)?"""
    return ref.ref == key_of(tenant_id, ref.sha256) and len(ref.sha256) == SHA256_HEX


def frames(data: bytes) -> list[bytes]:
    """The objects of a :data:`FRAMED_MEDIA_TYPE` answer, in order (``ValueError`` when it
    is cut short)."""
    found, at = [], 0
    while at < len(data):
        size = int.from_bytes(data[at : at + 8], "big")
        at += 8
        if at + size > len(data):
            raise ValueError("payload objects cut short")
        found.append(data[at : at + size])
        at += size
    return found
