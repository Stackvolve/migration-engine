"""Job claims (worker and lease) and ESXi import permits.

Revision ID: 0002
Revises: 0001
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# Unfinished states a worker may have been running when it stopped.
_RUNNING = ("IMPORTING", "SATA_BOOT", "DRIVER_CHECK", "SCSI_SWAP", "HORIZON_CONFIG", "EFI_REDO")


def upgrade() -> None:
    with op.batch_alter_table("jobs") as batch:
        batch.add_column(sa.Column("worker_id", sa.String(200), nullable=True))
        batch.add_column(sa.Column("lease_until", sa.String(40), nullable=True))
    op.create_index("ix_jobs_worker_id", "jobs", ["worker_id"])
    op.create_table(
        "import_permits",
        sa.Column("bucket", sa.String(200), primary_key=True),
        sa.Column("job_id", sa.String(64), primary_key=True),
        sa.Column("worker_id", sa.String(200), nullable=False),
        sa.Column("lease_until", sa.String(40), nullable=False),
    )
    # Jobs left running by the worker that ran before this upgrade get a
    # lapsed claim, so restart recovery handles them.
    jobs = sa.table("jobs", sa.column("state"), sa.column("worker_id"), sa.column("lease_until"))
    op.execute(
        jobs.update()
        .where(jobs.c.state.in_(_RUNNING))
        .values(worker_id="upgrade", lease_until="1970-01-01T00:00:00+00:00")
    )


def downgrade() -> None:
    op.drop_table("import_permits")
    op.drop_index("ix_jobs_worker_id", "jobs")
    with op.batch_alter_table("jobs") as batch:
        batch.drop_column("lease_until")
        batch.drop_column("worker_id")
