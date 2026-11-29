"""The tables this service owns. The schema itself is the Alembic migrations; these
mappings must agree with them (a test compares the two)."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


#: A reference column (``PayloadRef``): ``None`` is SQL ``NULL``, never JSON ``null``.
_REF = JSONB(none_as_null=True)


def _created() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class RunRow(Base):
    __tablename__ = "agent_runs"

    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128))
    agent_id: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(32))
    parent_run_id: Mapped[str | None] = mapped_column(String(64))
    thread_id: Mapped[str | None] = mapped_column(String(128))
    user_id: Mapped[str | None] = mapped_column(String(128))
    workspace_id: Mapped[str | None] = mapped_column(String(128))
    on_behalf_of: Mapped[str | None] = mapped_column(String(128))
    error: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    #: the Interrupt a PAUSED run waits on
    awaiting: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    #: the run's payloads, by reference to the blob store (``PayloadRef``s,
    #: ``agent_runs.blob.payloads``): its input, output, last answer, the interrupt's
    #: ``payload`` (``awaiting_ref``), a whole checkpoint or its segments (cleared when the run
    #: ends), and an ended run's compacted event log (``events_ref``: its objects' references)
    input_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    output_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    awaiting_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    last_resolution_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    checkpoint_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    checkpoint_segments: Mapped[list[dict[str, Any]] | None] = mapped_column(_REF)
    events_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    #: denormalised from ``awaiting`` for the inbox and the escalation sweep
    assignee: Mapped[str | None] = mapped_column(String(256))
    awaiting_deadline: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: executions: the first, then one more for each resume that continues the run and each
    #: requeue after a lapsed lease
    attempt: Mapped[int] = mapped_column(Integer, default=1)
    #: the times the run's lease lapsed (its worker stopped heartbeating), which alone decide
    #: when the ticker gives up on it (``MAX_LEASE_LAPSES``)
    lease_lapses: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    #: the times the run went back on the queue after its worker ended it ERROR with a
    #: retryable error (``MAX_ERROR_RETRIES``)
    error_retries: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    #: the run's own deadline (RunStart.deadline)
    deadline: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: the most working time the run may take (RunStart.timeout_seconds)
    timeout_seconds: Mapped[float | None] = mapped_column(Float)
    #: the working time of the RUNNING stretches that ended; the one going on is counted from
    #: ``running_since``
    worked_seconds: Mapped[float] = mapped_column(Float, server_default=text("0"))
    #: when the run last became RUNNING; set exactly while it is
    running_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: the version of the agent's code that started the run (RunStart.agent_version)
    agent_version: Mapped[str | None] = mapped_column(String(128))
    #: claim order among the tenant's queued runs, higher first (RunStart.priority)
    priority: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    #: the tenant's runs sharing it run a few at a time (RunStart.concurrency_key)
    concurrency_key: Mapped[str | None] = mapped_column(String(200))
    idempotency_key: Mapped[str | None] = mapped_column(String(255))
    run_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    #: when it last entered the queue; set once a run is durable (queued at least once)
    queued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: a QUEUED run is not claimed before this (a retry's backoff); null: at once
    available_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_owner: Mapped[str | None] = mapped_column(String(200))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: who holds a run kept in its caller's process (a heartbeat's ``worker_id``), and until
    #: when: past it the ticker ends the run ERROR (``end_abandoned``). Set only while RUNNING
    holder: Mapped[str | None] = mapped_column(String(200))
    held_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: the worker_id whose pause or finish made the current state (null: no worker), so a
    #: repeat of that call answers the stored run instead of a conflict
    settled_by: Mapped[str | None] = mapped_column(String(200))
    #: when someone asked to cancel the run while a worker held it; set only while RUNNING
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: why the run was cancelled (POST /v1/runs/{run_id}/cancel), and the principal who asked
    cancel_reason: Mapped[str | None] = mapped_column(String(1000))
    cancelled_by: Mapped[str | None] = mapped_column(String(256))
    #: the version of its conversation's session this run's finish wrote (null: none), so a
    #: repeat of that finish answers it written whatever was written since
    session_version: Mapped[int | None] = mapped_column(Integer)
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _created()

    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_runs_tenant_idempotency"),
        Index("ix_runs_tenant_created", "tenant_id", "created_at"),
        Index("ix_runs_parent", "parent_run_id"),
        # the listings by one filter, newest first: a user's runs, a thread's runs
        Index("ix_runs_user", "tenant_id", "user_id", "created_at"),
        Index("ix_runs_thread", "tenant_id", "thread_id", "created_at"),
        # the inbox: this tenant's PAUSED runs for an assignee, newest first
        Index("ix_runs_inbox", "tenant_id", "status", "assignee", "created_at"),
        # the claim: a tenant's QUEUED runs of the worker's agent, in claim order (the
        # highest priority, then the oldest)
        Index(
            "ix_runs_queue",
            "tenant_id",
            "agent_id",
            text("priority DESC"),
            "queued_at",
            postgresql_where=text("status = 'QUEUED'"),
        ),
        # the lease sweep: RUNNING runs whose lease lapsed
        Index(
            "ix_runs_lease",
            "status",
            "lease_expires_at",
            postgresql_where=text("lease_expires_at IS NOT NULL"),
        ),
        # the hold sweep: RUNNING runs kept in their caller's process whose hold lapsed
        Index(
            "ix_runs_held",
            "held_until",
            postgresql_where=text("status = 'RUNNING' AND held_until IS NOT NULL"),
        ),
        # the escalation sweep: PAUSED runs past the interrupt's deadline
        Index(
            "ix_runs_escalation",
            "awaiting_deadline",
            postgresql_where=text("status = 'PAUSED' AND awaiting_deadline IS NOT NULL"),
        ),
        # the deadline sweep: runs not yet ended past their own deadline
        Index(
            "ix_runs_deadline",
            "deadline",
            postgresql_where=text(
                "status IN ('QUEUED', 'RUNNING', 'PAUSED') AND deadline IS NOT NULL"
            ),
        ),
        # the working-time sweep: RUNNING runs, by how long they have been running
        Index(
            "ix_runs_working",
            "running_since",
            postgresql_where=text("status = 'RUNNING'"),
        ),
        # the retention sweep: ended runs, by when they ended
        Index(
            "ix_runs_ended",
            "updated_at",
            postgresql_where=text(
                "status IN ('SUCCESS', 'PARTIAL', 'ERROR', 'TIMEOUT', 'CANCELLED', 'REJECTED')"
            ),
        ),
        # the ticker: ended runs whose event log is not compacted yet
        Index(
            "ix_runs_events_uncompacted",
            "updated_at",
            postgresql_where=text(
                "events_ref IS NULL AND status IN "
                "('SUCCESS', 'PARTIAL', 'ERROR', 'TIMEOUT', 'CANCELLED', 'REJECTED')"
            ),
        ),
        # a concurrency key's line: its RUNNING runs (the claim counts them) and QUEUED ones
        # (a run is placed after them all)
        Index(
            "ix_runs_concurrency",
            "tenant_id",
            "concurrency_key",
            postgresql_where=text(
                "status IN ('RUNNING', 'QUEUED') AND concurrency_key IS NOT NULL"
            ),
        ),
        # retention: is any run of an agent in a conversation (its concurrency key) left
        # before its session goes: the paused and ended ones here, the running and queued
        # ones in ix_runs_concurrency (partial on the other statuses, so a key's line is
        # never read from this one)
        Index(
            "ix_runs_key",
            "tenant_id",
            "agent_id",
            "concurrency_key",
            postgresql_where=text(
                "concurrency_key IS NOT NULL AND status NOT IN ('RUNNING', 'QUEUED')"
            ),
        ),
        # the claim: each tenant's runs held by workers (fair share, the per-tenant cap)
        Index(
            "ix_runs_leased",
            "tenant_id",
            "agent_id",
            postgresql_where=text("status = 'RUNNING' AND lease_owner IS NOT NULL"),
        ),
    )


class ScheduleRow(Base):
    __tablename__ = "agent_schedules"

    schedule_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128))
    agent_id: Mapped[str] = mapped_column(String(128))
    name: Mapped[str] = mapped_column(String(200))
    cadence: Mapped[str] = mapped_column(String(128))
    timezone: Mapped[str] = mapped_column(String(64), default="UTC")
    input: Mapped[Any] = mapped_column(JSONB, nullable=True)
    #: SHA-256 of the input as canonical JSON: part of the schedule's identity
    input_sha256: Mapped[str] = mapped_column(String(64))
    #: NOT NULL: a schedule with no identity is a run nobody authorised
    on_behalf_of: Mapped[str] = mapped_column(String(128))
    workspace_id: Mapped[str | None] = mapped_column(String(128))
    created_by: Mapped[str | None] = mapped_column(String(128))
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    #: copied into every fired run's RunStart (ScheduleSpec.timeout_seconds, agent_version)
    timeout_seconds: Mapped[float | None] = mapped_column(Float)
    agent_version: Mapped[str | None] = mapped_column(String(128))
    #: copied into every fired run's RunStart (ScheduleSpec.priority, concurrency_key)
    priority: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    concurrency_key: Mapped[str | None] = mapped_column(String(200))
    next_fire_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_fired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_run_id: Mapped[str | None] = mapped_column(String(64))
    consecutive_failures: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    #: the backoff gate after a retryable failed fire; ``next_fire_at`` stays the tick owed
    retry_after: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: nothing fires at or after it (ScheduleSpec.end_at); null: it never ends
    end_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    schedule_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _created()

    __table_args__ = (
        # the identity a create upserts on
        UniqueConstraint(
            "tenant_id",
            "agent_id",
            "on_behalf_of",
            "cadence",
            "input_sha256",
            name="uq_schedules_identity",
        ),
        Index("ix_schedules_tenant_created", "tenant_id", "created_at"),
        # the ticker: enabled schedules by next fire
        Index("ix_schedules_due", "next_fire_at", postgresql_where=text("enabled")),
    )


class ScheduleFireCountRow(Base):
    """How many runs a tenant's schedules fired in one UTC day, kept only while
    ``RUNS__SCHEDULES__MAX_FIRES_PER_DAY`` is set: the counter a fire takes from, under its
    row lock, so replicas firing at once never pass the limit. A tenant's earlier days are
    dropped as it fires."""

    __tablename__ = "schedule_fire_counts"

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    fires: Mapped[int] = mapped_column(Integer)


class WebhookRow(Base):
    """A tenant's subscription: a URL, the events it wants, the secret that signs them."""

    __tablename__ = "webhooks"

    webhook_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128))
    url: Mapped[str] = mapped_column(String(2048))
    events: Mapped[list[str]] = mapped_column(ARRAY(String(32)))
    secret: Mapped[str] = mapped_column(String(128))
    #: the secret a rotation replaced, which also signs deliveries until it expires
    previous_secret: Mapped[str | None] = mapped_column(String(128))
    previous_secret_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_by: Mapped[str] = mapped_column(String(128))
    created_at: Mapped[datetime] = _created()

    __table_args__ = (Index("ix_webhooks_tenant", "tenant_id"),)


class WebhookDeliveryRow(Base):
    """The outbox: one event owed to one subscription, until it is accepted; one given up on
    stays, dead, to be listed and redelivered, until its retention ends."""

    __tablename__ = "webhook_deliveries"

    #: derived from the event and the subscription, so a repeated write is one row
    delivery_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    webhook_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("webhooks.webhook_id", ondelete="CASCADE")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    #: the run's interrupt payload the body carries (``data.run.awaiting.payload``), by
    #: reference: put back in when the delivery is sent
    payload_ref: Mapped[dict[str, Any] | None] = mapped_column(_REF)
    attempts: Mapped[int] = mapped_column(Integer)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    #: why the last attempt failed (a status, an unreachable host, a refused address)
    last_error: Mapped[str | None] = mapped_column(Text)
    #: when it was given up on; null while it is still owed
    dead_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = _created()

    __table_args__ = (
        # the ticker: deliveries still owed, by when they are due
        Index(
            "ix_webhook_deliveries_due",
            "next_attempt_at",
            postgresql_where=text("dead_at IS NULL"),
        ),
        Index("ix_webhook_deliveries_webhook", "webhook_id"),
        # the ticker: dead deliveries, by when their retention ends
        Index(
            "ix_webhook_deliveries_dead",
            "dead_at",
            postgresql_where=text("dead_at IS NOT NULL"),
        ),
        # the orphan sweep: is a payload object still in a delivery's body
        Index(
            "ix_webhook_deliveries_payload_ref",
            text("(payload_ref ->> 'ref')"),
            postgresql_where=text("payload_ref IS NOT NULL"),
        ),
    )


class ResolutionRow(Base):
    """Every answer a run's interrupts got, append-only: who decided what about which question
    and when. ``agent_runs.last_resolution`` keeps only the latest, and HITL decisions are
    audit records. Written in the resume's own transaction, so a row exists exactly when the
    resume took effect."""

    __tablename__ = "run_resolutions"

    #: stable_id(run_id, interrupt_id): an interrupt is answered once
    resolution_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), ForeignKey("agent_runs.run_id"))
    tenant_id: Mapped[str] = mapped_column(String(128))
    interrupt_id: Mapped[str] = mapped_column(String(64))
    decision: Mapped[str] = mapped_column(String(16))
    reviewer: Mapped[str | None] = mapped_column(String(256))
    #: the Interrupt as it was asked (question, tool call) and the InterruptResolution, by
    #: reference (``PayloadRef``)
    interrupt_ref: Mapped[dict[str, Any]] = mapped_column(_REF)
    resolution_ref: Mapped[dict[str, Any]] = mapped_column(_REF)
    #: the attempt that paused on it
    attempt: Mapped[int] = mapped_column(Integer)
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (Index("ix_run_resolutions_run", "tenant_id", "run_id", "recorded_at"),)


class RunEventRow(Base):
    """One event of a run's log, at its ``position`` (1, 2, ...): assigned under the run's
    row lock, so positions are never committed out of order. ``event`` is the
    ``RunEvent``."""

    __tablename__ = "run_events"

    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("agent_runs.run_id", ondelete="CASCADE"), primary_key=True
    )
    position: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128))
    #: what the event says it is: a repeated append of it is stored once
    attempt: Mapped[int] = mapped_column(Integer)
    sequence: Mapped[int] = mapped_column(Integer)
    event: Mapped[dict[str, Any]] = mapped_column(JSONB)
    recorded_at: Mapped[datetime] = _created()

    __table_args__ = (
        UniqueConstraint("run_id", "attempt", "sequence", name="uq_run_events_sequence"),
    )


class RateLimitRow(Base):
    """A tenant's request budget (``api/ratelimit.py``), shared by every replica: the instant
    it would be full again."""

    __tablename__ = "rate_limit_buckets"

    #: the tenant (or ``key:<key_id>``, a platform key claiming across tenants)
    bucket: Mapped[str] = mapped_column(String(256), primary_key=True)
    tat: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ArtifactRow(Base):
    """A run artifact: what it is and whose; the bytes are in the blob store at ``blob_key``.
    ``expires_at`` is set when the run ends; the ticker deletes the artifact after it."""

    __tablename__ = "run_artifacts"

    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), ForeignKey("agent_runs.run_id"))
    tenant_id: Mapped[str] = mapped_column(String(128))
    blob_key: Mapped[str] = mapped_column(String(512))
    mime: Mapped[str] = mapped_column(String(255))
    size: Mapped[int] = mapped_column(BigInteger)
    #: ``sha256:<hex>`` of the bytes
    checksum: Mapped[str] = mapped_column(String(80))
    created_at: Mapped[datetime] = _created()
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        # one artifact per content per run: a retried upload is the same artifact
        UniqueConstraint("run_id", "checksum", name="uq_run_artifacts_content"),
        # the ticker: artifacts of ended runs, by when they go
        Index(
            "ix_run_artifacts_expiry",
            "expires_at",
            postgresql_where=text("expires_at IS NOT NULL"),
        ),
    )


class PayloadBlobRow(Base):
    """A payload object in the blob store (``agent_runs.blob.payloads``), by key. Registered
    (``touched_at`` now) before every write of it, so the orphan sweep, which deletes objects
    no row refers to once ``touched_at`` is a day old, never races a write."""

    __tablename__ = "payload_blobs"

    key: Mapped[str] = mapped_column(String(512), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128))
    size: Mapped[int] = mapped_column(BigInteger)
    #: what the object decompresses to, read from its header when it is registered (null for
    #: one registered before it was kept, or whose header does not say): a conversation
    #: session's bound is a sum of these
    decoded_size: Mapped[int | None] = mapped_column(BigInteger)
    touched_at: Mapped[datetime] = _created()

    __table_args__ = (Index("ix_payload_blobs_touched", "touched_at"),)


class RunPayloadRow(Base):
    """A run refers to a payload object as its input, a checkpoint segment, an answer...: the
    object is kept while any run does. Deleted with the run, or when the run lets go of it
    (an ended run's checkpoint)."""

    __tablename__ = "run_payloads"

    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("agent_runs.run_id", ondelete="CASCADE"), primary_key=True
    )
    key: Mapped[str] = mapped_column(String(512), primary_key=True)
    #: what the object is to the run (``store.runs``' kinds: its input, output, checkpoint, ...)
    kind: Mapped[str] = mapped_column(String(16), primary_key=True)

    __table_args__ = (Index("ix_run_payloads_key", "key"),)


class ConversationSessionRow(Base):
    """An agent's session in a conversation (``trellis.runs.payloads.ConversationSession``):
    one row per tenant, agent and the ``concurrency_key`` the conversation's runs share,
    holding the references to the session's payload objects (``segments``, oldest first),
    never the bytes. Written only in the transaction that ends a run (``RunStore.finish``),
    at ``version`` 1 and one more on every write; deleted with the agent's last run in the
    conversation (``RunStore.purge_ended``). The orphan sweep keeps every object a row
    lists."""

    __tablename__ = "conversation_sessions"

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    version: Mapped[int] = mapped_column(Integer)
    segments: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)
    written_by_run: Mapped[str] = mapped_column(String(64))
    updated_at: Mapped[datetime] = _created()

    __table_args__ = (
        # the orphan sweep: does any session list this object (``segments @> [{"ref": k}]``)
        Index(
            "ix_conversation_sessions_segments",
            "segments",
            postgresql_using="gin",
            postgresql_ops={"segments": "jsonb_path_ops"},
        ),
    )
