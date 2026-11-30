"""runs: an index for listing one user's runs, their scheduled ones included

``GET /v1/runs?user=`` keeps the runs whose ``user_id`` is that user or, with no ``user_id``
(a scheduled run, which acts ``on_behalf_of`` its user), whose ``on_behalf_of`` is:
``COALESCE(user_id, on_behalf_of)``. Neither ``ix_runs_user`` (``user_id`` alone) nor any other
index holds that expression, so the listing read the tenant's runs newest first through
``ix_runs_tenant_created`` and dropped every other user's (measured on 50,000 runs over 500
users: 44,950 rows read and dropped for one user's page of 50, 5.8 ms).
``ix_runs_user_or_on_behalf_of`` leads with the tenant and the expression, in the listing's
order, so a page reads only that user's runs (50 rows, 0.4 ms).

Revision ID: f7a8b9c0d1e2
Revises: e5f6a7b8c9d1
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "f7a8b9c0d1e2"
down_revision = "e5f6a7b8c9d1"
branch_labels = None
depends_on = None

_TABLE = "agent_runs"
_INDEX = "ix_runs_user_or_on_behalf_of"


def upgrade() -> None:
    op.create_index(
        _INDEX,
        _TABLE,
        ["tenant_id", sa.text("COALESCE(user_id, on_behalf_of)"), "created_at"],
    )


def downgrade() -> None:
    op.drop_index(_INDEX, table_name=_TABLE)
