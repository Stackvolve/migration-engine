"""Copy records that 2.x kept in Redis into the SQL store, once.

Each kind is copied in one transaction together with its row in
``redis_imports``, so a kind is either fully imported or not at all, and is
never imported twice. The Redis keys are left in place.

Callers hold ``db._setup_lock`` so the API and workers never import at once.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Callable

from sqlalchemy import insert, select

from app import db
from app.tables import job_fields, job_logs, jobs, redis_imports

log = logging.getLogger("migration-db")


_FINISHED = ("COMPLETED", "FAILED", "CANCELLED")
_LAPSED = "1970-01-01T00:00:00+00:00"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _jobs(r: Any, cfg: dict[str, Any], conn: Any) -> int:
    """Job hashes and their logs, as they are.

    Jobs still queued stay in the Redis queue and run as before. A job a 2.x
    worker was running when it stopped gets a lapsed claim, so the worker's
    restart recovery queues it again or fails it (``worker.on_restart``).
    """
    redis_cfg = cfg.get("redis") or {}
    prefix = str(redis_cfg.get("job_key_prefix") or "migration:job:")
    suffix = str(redis_cfg.get("job_log_suffix") or ":log")
    have = set(conn.execute(select(jobs.c.id)).scalars())
    count = 0
    for key in sorted(r.scan_iter(f"{prefix}*", count=200)):
        key = str(key)
        if key.endswith(suffix):
            continue
        try:
            raw = {str(k): str(v) for k, v in (r.hgetall(key) or {}).items()}
        except Exception:
            continue  # not a job hash
        # 2.x listed only hashes with a job_id field; keep to that.
        job_id = (raw.get("job_id") or "").strip()
        if not job_id or job_id in have:
            continue
        stamp = raw.get("updated_at") or raw.get("created_at") or _now()
        state = raw.get("state") or "PENDING"
        interrupted = state not in ("PENDING", *_FINISHED)
        conn.execute(
            insert(jobs).values(
                id=job_id,
                state=state,
                vm_name=raw.get("vm_name", ""),
                created_at=raw.get("created_at") or stamp,
                updated_at=stamp,
                worker_id="redis-import" if interrupted else None,
                lease_until=_LAPSED if interrupted else None,
            )
        )
        conn.execute(insert(job_fields), [{"job_id": job_id, "name": k, "value": v} for k, v in raw.items()])
        entries = [str(e) for e in (r.lrange(f"{key}{suffix}", 0, -1) or [])]
        if entries:
            conn.execute(insert(job_logs), [{"job_id": job_id, "entry": e} for e in entries])
        have.add(job_id)
        count += 1
    return count


# Order matters once later kinds refer to earlier ones.
IMPORTERS: dict[str, Callable[[Any, dict[str, Any], Any], int]] = {
    "jobs": _jobs,
}


def imported(cfg: dict[str, Any]) -> dict[str, dict[str, Any]]:
    with db.engine(cfg).connect() as conn:
        return {row.kind: dict(row._mapping) for row in conn.execute(select(redis_imports))}


def import_all(r: Any, cfg: dict[str, Any]) -> dict[str, int]:
    """Import every kind not imported before. Returns {kind: records} for this run."""
    done = imported(cfg)
    result: dict[str, int] = {}
    for kind, importer in IMPORTERS.items():
        if kind in done:
            continue
        with db.begin(cfg) as conn:
            count = importer(r, cfg, conn)
            conn.execute(insert(redis_imports).values(kind=kind, imported_at=_now(), count=count))
        result[kind] = count
    return result
