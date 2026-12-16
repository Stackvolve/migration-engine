"""SQL tables (SQLAlchemy Core). Change them only together with a migration."""

from __future__ import annotations

from sqlalchemy import JSON, Column, ForeignKey, Integer, MetaData, String, Table, Text

metadata = MetaData()

# Migration jobs. Every field of the former Redis hash is a row in job_fields,
# so concurrent writers (worker progress, an API stop request) never overwrite
# each other. The columns here mirror the fields that queries need.
jobs = Table(
    "jobs",
    metadata,
    Column("id", String(64), primary_key=True),
    Column("state", String(20), nullable=False, index=True),
    Column("vm_name", String(500), nullable=False, index=True),
    Column("created_at", String(40), nullable=False, index=True),
    Column("updated_at", String(40), nullable=False),
    # The worker running the job and until when its claim holds; a worker
    # renews its claims while alive, so a lapsed claim means it went away.
    Column("worker_id", String(200), nullable=True, index=True),
    Column("lease_until", String(40), nullable=True),
)

# ESXi import permits: one row per job holding a slot in a bucket. A row
# whose lease lapsed (its worker went away) no longer counts.
import_permits = Table(
    "import_permits",
    metadata,
    Column("bucket", String(200), primary_key=True),
    Column("job_id", String(64), primary_key=True),
    Column("worker_id", String(200), nullable=False),
    Column("lease_until", String(40), nullable=False),
)

job_fields = Table(
    "job_fields",
    metadata,
    Column("job_id", String(64), ForeignKey("jobs.id", ondelete="CASCADE"), primary_key=True),
    Column("name", String(64), primary_key=True),
    Column("value", Text, nullable=False),
)

job_logs = Table(
    "job_logs",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("job_id", String(64), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True),
    Column("entry", Text, nullable=False),
)

# Operator actions, newest first by (ts, id). Written from the release that
# adds API tokens and the audit log; created now so that release needs no
# second migration step for it.
audit_events = Table(
    "audit_events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("ts", String(40), nullable=False, index=True),
    Column("action", String(200), nullable=False),
    Column("actor", String(200), nullable=False),
    Column("detail", JSON, nullable=False),
)

# One row per kind of record copied from Redis, so each is imported once.
redis_imports = Table(
    "redis_imports",
    metadata,
    Column("kind", String(40), primary_key=True),
    Column("imported_at", String(40), nullable=False),
    Column("count", Integer, nullable=False),
)
