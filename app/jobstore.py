"""Migration jobs and their logs in the SQL store.

A job is a set of string fields, as the Redis hash was: ``update_fields``
sets some fields and leaves the others, and two writers touching different
fields (worker progress, an API stop request) never overwrite each other.
Jobs are kept until deleted, as the Redis hashes were (they had no expiry).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Iterable

from sqlalchemy import delete, insert, select, update

from app import db
from app.tables import job_fields, job_logs, jobs

# Job fields that are also columns of the jobs table.
_COLUMNS = ("state", "vm_name", "created_at", "updated_at")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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
