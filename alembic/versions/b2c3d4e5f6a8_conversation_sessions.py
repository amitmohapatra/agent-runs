"""conversation sessions: one row per agent in a conversation, its objects by reference

- ``conversation_sessions``: an agent's session in a conversation (its framework state), one
  row per ``(tenant_id, agent_id, key)``, the key being the ``concurrency_key`` its runs share
  (two agents on one conversation keep two): a version,
  raised by one on every write, the ordered list of its objects' references (``segments``,
  ``PayloadRef``s, JSONB), the run whose finish wrote it and when. Written in the transaction
  that ends a run; read by key. ``ix_conversation_sessions_segments`` (GIN,
  ``jsonb_path_ops``) answers the orphan sweep's "does any session list this object".
- ``payload_blobs.decoded_size``: what the object decompresses to, read from its header when
  it is registered, so a session's bound is a sum over rows and never a read of the objects.
  Null for an object registered before this revision (its header is read when one is listed).
- ``agent_runs.session_version``: the version of its conversation's session this run's finish
  wrote (null: none), so a repeat of that finish answers it written whatever came after.
- ``ix_runs_key``: a tenant's runs by agent and ``concurrency_key`` that are neither running
  nor queued (paused, or ended): with ``ix_runs_concurrency`` (the running and queued ones),
  retention asks whether any run of that agent in the conversation is left before it deletes
  the session. Partial on the other statuses, so a key's line is still read from
  ``ix_runs_concurrency``.

Revision ID: b2c3d4e5f6a8
Revises: a1b2c3d4e5f7
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "b2c3d4e5f6a8"
down_revision = "a1b2c3d4e5f7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "conversation_sessions",
        sa.Column("tenant_id", sa.String(length=128), primary_key=True),
        sa.Column("agent_id", sa.String(length=128), primary_key=True),
        sa.Column("key", sa.String(length=200), primary_key=True),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("segments", postgresql.JSONB(), nullable=False),
        sa.Column("written_by_run", sa.String(length=64), nullable=False),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
    )
    op.create_index(
        "ix_conversation_sessions_segments",
        "conversation_sessions",
        ["segments"],
        postgresql_using="gin",
        postgresql_ops={"segments": "jsonb_path_ops"},
    )
    op.add_column("payload_blobs", sa.Column("decoded_size", sa.BigInteger(), nullable=True))
    op.add_column("agent_runs", sa.Column("session_version", sa.Integer(), nullable=True))
    op.create_index(
        "ix_runs_key",
        "agent_runs",
        ["tenant_id", "agent_id", "concurrency_key"],
        postgresql_where=sa.text(
            "concurrency_key IS NOT NULL AND status NOT IN ('RUNNING', 'QUEUED')"
        ),
    )


def downgrade() -> None:
    op.drop_index("ix_runs_key", table_name="agent_runs")
    op.drop_column("agent_runs", "session_version")
    op.drop_column("payload_blobs", "decoded_size")
    op.drop_index("ix_conversation_sessions_segments", table_name="conversation_sessions")
    op.drop_table("conversation_sessions")
