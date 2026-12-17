"""Migration jobs and their logs in the SQL store.

A job is a set of string fields, as the Redis hash was: ``update_fields``
sets some fields and leaves the others, and two writers touching different
fields (worker progress, an API stop request) never overwrite each other.
Jobs are kept until deleted, as the Redis hashes were (they had no expiry).

Claims: a worker *claims* a job before running it (``claim``) and renews its
claims while it is alive (``renew``). A worker that crashes stops renewing,
so its claims lapse; ``expired_claims`` lists those jobs for app.worker's
restart recovery.

Import permits: at most N jobs per ESXi bucket import at once. A permit is a
row held by a job with a lease the worker renews, so a crashed worker's
permit frees itself when the lease lapses.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

from sqlalchemy import and_, delete, func, insert, or_, select, text, update

from app import db
from app.tables import import_permits, job_fields, job_logs, jobs

TERMINAL_STATES = ("COMPLETED", "FAILED", "CANCELLED")

# Job fields that are also columns of the jobs table.
_COLUMNS = ("state", "vm_name", "created_at", "updated_at")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iso_in(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _str(value: Any) -> str:
    return "" if value is None else str(value)


# --- fields --------------------------------------------------------------------


def _ensure_job(conn: Any, job_id: str, values: dict[str, str]) -> bool:
    """Create the jobs row if missing. Returns True when it was created."""
    if conn.execute(select(jobs.c.id).where(jobs.c.id == job_id)).first():
        return False
    stamp = values.get("updated_at") or values.get("created_at") or now_iso()
    row = {c: values.get(c, "") for c in _COLUMNS}
    row["created_at"] = values.get("created_at") or stamp
    row["updated_at"] = values.get("updated_at") or stamp
    conn.execute(insert(jobs).values(id=job_id, **row))
    return True


def _write_fields(conn: Any, job_id: str, fields: dict[str, Any]) -> None:
    values = {str(k): _str(v) for k, v in fields.items()}
    created = _ensure_job(conn, job_id, values)
    cols = {c: values[c] for c in _COLUMNS if c in values}
    if cols and not created:
        conn.execute(update(jobs).where(jobs.c.id == job_id).values(**cols))
    for name, value in values.items():
        db.upsert(conn, job_fields, {"job_id": job_id, "name": name, "value": value})


def update_fields(cfg: dict[str, Any], job_id: str, fields: dict[str, Any]) -> None:
    """Set some fields of a job, creating it if missing (as HSET did)."""
    if not fields:
        return
    with db.begin(cfg) as conn:
        _write_fields(conn, str(job_id), fields)


def delete_field(cfg: dict[str, Any], job_id: str, name: str) -> None:
    """Remove one field (as HDEL did). A column field is not removable."""
    if name in _COLUMNS:
        raise ValueError(f"{name} can't be removed from a job")
    with db.begin(cfg) as conn:
        conn.execute(delete(job_fields).where(job_fields.c.job_id == str(job_id), job_fields.c.name == name))


def _fields_of(conn: Any, ids: list[str]) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {i: {} for i in ids}
    # Chunk to stay under parameter limits on large lists.
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        rows = conn.execute(
            select(job_fields.c.job_id, job_fields.c.name, job_fields.c.value).where(job_fields.c.job_id.in_(chunk))
        )
        for row in rows:
            out[row.job_id][row.name] = row.value
    for job_id, fields in out.items():
        if fields:
            fields.setdefault("job_id", job_id)
    return out


def get(cfg: dict[str, Any], job_id: str) -> dict[str, str]:
    """All fields of a job; {} when it does not exist (as HGETALL)."""
    job_id = str(job_id)
    with db.engine(cfg).connect() as conn:
        return _fields_of(conn, [job_id])[job_id]


def get_field(cfg: dict[str, Any], job_id: str, name: str) -> str | None:
    """One field of a job, or None (as HGET)."""
    with db.engine(cfg).connect() as conn:
        row = conn.execute(
            select(job_fields.c.value).where(job_fields.c.job_id == str(job_id), job_fields.c.name == name)
        ).first()
    return row.value if row else None


def list_jobs(cfg: dict[str, Any], *, states: Iterable[str] | None = None) -> list[dict[str, str]]:
    """Fields of every job, oldest first, optionally only those in ``states``."""
    query = select(jobs.c.id).order_by(jobs.c.created_at, jobs.c.id)
    if states is not None:
        query = query.where(jobs.c.state.in_(list(states)))
    with db.engine(cfg).connect() as conn:
        ids = [str(v) for v in conn.execute(query).scalars()]
        found = _fields_of(conn, ids)
    return [found[i] for i in ids if found[i]]


def delete_jobs(cfg: dict[str, Any], job_ids: Iterable[str]) -> int:
    ids = [str(i) for i in job_ids]
    if not ids:
        return 0
    deleted = 0
    with db.begin(cfg) as conn:
        for start in range(0, len(ids), 500):
            chunk = ids[start : start + 500]
            # Explicit deletes: not every SQLite build enforces ON DELETE CASCADE.
            conn.execute(delete(job_logs).where(job_logs.c.job_id.in_(chunk)))
            conn.execute(delete(import_permits).where(import_permits.c.job_id.in_(chunk)))
            conn.execute(delete(job_fields).where(job_fields.c.job_id.in_(chunk)))
            deleted += int(conn.execute(delete(jobs).where(jobs.c.id.in_(chunk))).rowcount or 0)
    return deleted


# --- logs ----------------------------------------------------------------------


def append_log(cfg: dict[str, Any], job_id: str, entry: dict[str, Any]) -> None:
    with db.begin(cfg) as conn:
        _ensure_job(conn, str(job_id), {})
        conn.execute(insert(job_logs).values(job_id=str(job_id), entry=json.dumps(entry)))


def read_log(cfg: dict[str, Any], job_id: str, *, limit: int = 200) -> list[str]:
    """The newest ``limit`` log entries (JSON strings), oldest first."""
    with db.engine(cfg).connect() as conn:
        rows = conn.execute(
            select(job_logs.c.entry)
            .where(job_logs.c.job_id == str(job_id))
            .order_by(job_logs.c.id.desc())
            .limit(max(1, int(limit)))
        ).scalars()
        return list(reversed(list(rows)))


# --- claims --------------------------------------------------------------------


def _serialize(conn: Any, key: int) -> None:
    """Serialize this transaction with others that take the same key."""
    if conn.dialect.name == "postgresql":
        conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": key})
    else:
        # pysqlite begins the transaction at the first write; this no-op write
        # takes SQLite's write lock before anything is read.
        conn.execute(text("UPDATE jobs SET worker_id = worker_id WHERE 1 = 0"))


def claim(cfg: dict[str, Any], job_id: str, worker_id: str, *, lease_sec: float) -> str:
    """Claim a job for this worker.

    Returns ``claimed``, or ``gone`` when the job is missing, finished, or
    held by another worker whose claim has not lapsed.
    """
    now = now_iso()
    with db.begin(cfg) as conn:
        _serialize(conn, 737002)
        row = conn.execute(select(jobs.c.state, jobs.c.worker_id, jobs.c.lease_until).where(jobs.c.id == str(job_id))).first()
        if row is None or row.state in TERMINAL_STATES:
            return "gone"
        if row.worker_id and row.worker_id != worker_id and (row.lease_until or "") > now:
            return "gone"
        conn.execute(update(jobs).where(jobs.c.id == str(job_id)).values(worker_id=worker_id, lease_until=_iso_in(lease_sec)))
    return "claimed"


def renew(cfg: dict[str, Any], worker_id: str, *, lease_sec: float) -> int:
    """Extend this worker's claims on unfinished jobs and its import permits.

    Returns how many job claims were renewed.
    """
    until = _iso_in(lease_sec)
    with db.begin(cfg) as conn:
        result = conn.execute(
            update(jobs)
            .where(jobs.c.worker_id == worker_id, jobs.c.state.not_in(TERMINAL_STATES))
            .values(lease_until=until)
        )
        conn.execute(update(import_permits).where(import_permits.c.worker_id == worker_id).values(lease_until=until))
        return int(result.rowcount or 0)


def release(cfg: dict[str, Any], job_id: str, worker_id: str) -> None:
    """Drop this worker's claim on a job (it finished, or was handed back)."""
    with db.begin(cfg) as conn:
        conn.execute(
            update(jobs)
            .where(jobs.c.id == str(job_id), jobs.c.worker_id == worker_id)
            .values(worker_id=None, lease_until=None)
        )


def expired_claims(cfg: dict[str, Any]) -> list[str]:
    """Unfinished jobs whose worker stopped renewing its claim, oldest first."""
    now = now_iso()
    with db.engine(cfg).connect() as conn:
        return [
            str(v)
            for v in conn.execute(
                select(jobs.c.id)
                .where(
                    jobs.c.state.not_in(TERMINAL_STATES),
                    jobs.c.worker_id.is_not(None),
                    or_(jobs.c.lease_until.is_(None), jobs.c.lease_until <= now),
                )
                .order_by(jobs.c.created_at, jobs.c.id)
            ).scalars()
        ]


def unclaimed_pending(cfg: dict[str, Any], *, older_than_sec: float) -> list[str]:
    """PENDING jobs no worker holds, last updated more than ``older_than_sec`` ago."""
    cutoff = _iso_in(-older_than_sec)
    with db.engine(cfg).connect() as conn:
        return [
            str(v)
            for v in conn.execute(
                select(jobs.c.id)
                .where(jobs.c.state == "PENDING", jobs.c.worker_id.is_(None), jobs.c.updated_at < cutoff)
                .order_by(jobs.c.created_at, jobs.c.id)
            ).scalars()
        ]


# --- import permits ------------------------------------------------------------


def take_permit(cfg: dict[str, Any], bucket: str, job_id: str, worker_id: str, *, limit: int, lease_sec: float) -> bool:
    """Take an import permit in ``bucket`` for a job, if fewer than ``limit`` are held.

    Lapsed permits are removed and do not count, except those of a job still
    in IMPORTING: its worker went away, but the Proxmox import task it started
    may still be copying from this ESXi storage. Restart recovery stops that
    task and then drops the permit (``drop_job_permits``). A job that already
    holds a permit in the bucket keeps it (the lease is renewed). Returns True
    when the job holds a permit.
    """
    now = now_iso()
    until = _iso_in(lease_sec)
    with db.begin(cfg) as conn:
        _serialize(conn, 737003)
        importing = select(jobs.c.id).where(jobs.c.state == "IMPORTING")
        conn.execute(
            delete(import_permits).where(
                import_permits.c.bucket == bucket,
                import_permits.c.lease_until <= now,
                import_permits.c.job_id.not_in(importing),
            )
        )
        mine = and_(import_permits.c.bucket == bucket, import_permits.c.job_id == str(job_id))
        if conn.execute(select(import_permits.c.job_id).where(mine)).first():
            conn.execute(update(import_permits).where(mine).values(worker_id=worker_id, lease_until=until))
            return True
        held = conn.execute(select(func.count()).select_from(import_permits).where(import_permits.c.bucket == bucket)).scalar_one()
        if int(held) >= max(1, int(limit)):
            return False
        conn.execute(insert(import_permits).values(bucket=bucket, job_id=str(job_id), worker_id=worker_id, lease_until=until))
    return True


def drop_permit(cfg: dict[str, Any], bucket: str, job_id: str) -> None:
    with db.begin(cfg) as conn:
        conn.execute(delete(import_permits).where(import_permits.c.bucket == bucket, import_permits.c.job_id == str(job_id)))


def drop_job_permits(cfg: dict[str, Any], job_id: str) -> int:
    """Drop every import permit a job holds, in any bucket. Returns how many."""
    with db.begin(cfg) as conn:
        return int(conn.execute(delete(import_permits).where(import_permits.c.job_id == str(job_id))).rowcount or 0)


def permits_held(cfg: dict[str, Any], bucket: str) -> list[str]:
    """Jobs holding a live permit in ``bucket``."""
    now = now_iso()
    with db.engine(cfg).connect() as conn:
        return [
            str(v)
            for v in conn.execute(
                select(import_permits.c.job_id)
                .where(import_permits.c.bucket == bucket, import_permits.c.lease_until > now)
                .order_by(import_permits.c.job_id)
            ).scalars()
        ]
