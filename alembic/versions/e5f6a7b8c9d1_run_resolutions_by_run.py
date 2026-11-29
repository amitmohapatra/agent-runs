"""runs: a run's answers are found by its run_id alone

Retention deletes an ended run's answers by ``run_id`` alone, and the foreign key from each run
it deletes is checked by ``run_id`` alone. ``ix_run_resolutions_run`` led with ``tenant_id``, so
neither could seek by ``run_id`` (measured: the delete read the whole index, once per batch; the
check runs once per deleted run). It now leads with ``run_id``. Every other statement on it
filters ``tenant_id`` and ``run_id`` alike (a run's place, the resolutions listing), so it
serves them as before.

Revision ID: e5f6a7b8c9d1
Revises: a1b2c3d4e5f7
"""

from __future__ import annotations

from alembic import op

revision = "e5f6a7b8c9d1"
down_revision = "a1b2c3d4e5f7"
branch_labels = None
depends_on = None

_TABLE = "run_resolutions"
_INDEX = "ix_run_resolutions_run"


def upgrade() -> None:
    op.drop_index(_INDEX, table_name=_TABLE)
    op.create_index(_INDEX, _TABLE, ["run_id", "tenant_id", "recorded_at"])


def downgrade() -> None:
    op.drop_index(_INDEX, table_name=_TABLE)
    op.create_index(_INDEX, _TABLE, ["tenant_id", "run_id", "recorded_at"])
