"""SQL store: choosing the database, migrations, and the one-time import from Redis."""

from __future__ import annotations

import json
from typing import Any

import fakeredis
import pytest

from app import db, jobstore, redis_import

REDIS_CFG = {"redis": {"job_key_prefix": "migration:job:", "job_log_suffix": ":log"}}


def _job(job_id: str, vm: str, state: str, created: str, **extra: str) -> dict[str, str]:
    return {
        "job_id": job_id,
        "vm_name": vm,
        "state": state,
        "created_at": created,
        "updated_at": created,
        "proxmox_vmid": "3501",
        **extra,
    }


def _redis_2x() -> fakeredis.FakeStrictRedis:
    """Records as a 2.x install left them in Redis."""
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    r.hset("migration:job:a", mapping=_job("a", "Web01", "COMPLETED", "2026-12-01T10:00:00+00:00"))
    r.hset("migration:job:b", mapping=_job("b", "Db01", "PENDING", "2026-12-01T11:00:00+00:00", cancel_requested="1"))
    for i in range(3):
        r.rpush("migration:job:a:log", json.dumps({"ts": f"t{i}", "level": "INFO", "stage": "IMPORTING", "message": f"m{i}"}))
    # 2.x skipped hashes without a job_id field; so does the import.
    r.hset("migration:job:orphan", mapping={"state": "FAILED"})
    # Other keys are not jobs.
    r.rpush("migration:queue:", "b")
    r.set("migration:import_permit:x:size", "2")
    return r


# --- choosing the database ---------------------------------------------------


def test_env_url_wins_over_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MIGRATION_ENGINE_DATABASE_URL", "sqlite:////tmp/env.db")
    assert db.database_url({"database": {"url": "sqlite:////tmp/cfg.db"}}) == "sqlite:////tmp/env.db"


def test_config_url_then_default_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    monkeypatch.delenv("MIGRATION_ENGINE_DATABASE_URL", raising=False)
    monkeypatch.delenv("MIGRATION_ENGINE_DATA_DIR", raising=False)
    assert db.database_url({"database": {"url": "sqlite:////tmp/cfg.db"}}) == "sqlite:////tmp/cfg.db"
    assert db.database_url({"database": {"data_dir": str(tmp_path)}}) == f"sqlite:///{tmp_path}/migration-engine.db"
    monkeypatch.setenv("MIGRATION_ENGINE_DATA_DIR", "/srv/me")
    assert db.database_url({}) == "sqlite:////srv/me/migration-engine.db"


def test_postgres_urls_use_psycopg3_and_hide_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MIGRATION_ENGINE_DATABASE_URL", raising=False)
    for given in ("postgresql://me:s3cret@db:5432/me", "postgres://me:s3cret@db:5432/me"):
        url = db.database_url({"database": {"url": given}})
        assert url == "postgresql+psycopg://me:s3cret@db:5432/me"
        assert "s3cret" not in db.safe_url(url)


# --- migrations --------------------------------------------------------------


def test_upgrade_is_idempotent_and_reports_revision() -> None:
    db.upgrade({})
    db.upgrade({})
    assert db.current_revision({}) == "0002"


def test_new_database_is_created_in_data_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    monkeypatch.delenv("MIGRATION_ENGINE_DATABASE_URL", raising=False)
    cfg = {"database": {"data_dir": str(tmp_path / "data")}}
    jobstore.update_fields(cfg, "j1", {"state": "PENDING", "vm_name": "x"})
    assert (tmp_path / "data" / "migration-engine.db").is_file()
    assert jobstore.get(cfg, "j1")["vm_name"] == "x"


def test_config_validation_accepts_a_database_section() -> None:
    from app.config_validate import validate_loaded_config

    raw = {
        "ui": {"password": "x" * 12, "session_secret": "s" * 32},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:"},
        "proxmox": {"host": "pve"},
        "database": {"url": "postgresql://me@db/me"},
    }
    assert validate_loaded_config(raw)["database"]["url"] == "postgresql://me@db/me"


# --- import from Redis -------------------------------------------------------


def test_import_copies_jobs_and_logs_once() -> None:
    r = _redis_2x()
    assert redis_import.import_all(r, REDIS_CFG) == {"jobs": 2}
    a = jobstore.get(REDIS_CFG, "a")
    assert a["vm_name"] == "Web01" and a["state"] == "COMPLETED"
    assert [json.loads(e)["message"] for e in jobstore.read_log(REDIS_CFG, "a")] == ["m0", "m1", "m2"]
    # Fields come across as they were, including a pending stop request.
    assert jobstore.get_field(REDIS_CFG, "b", "cancel_requested") == "1"
    assert jobstore.get(REDIS_CFG, "orphan") == {}
    # The Redis keys stay, and a second run imports nothing.
    assert r.exists("migration:job:a")
    r.hset("migration:job:c", mapping=_job("c", "Late", "PENDING", "2026-12-02T00:00:00+00:00"))
    assert redis_import.import_all(r, REDIS_CFG) == {}
    assert jobstore.get(REDIS_CFG, "c") == {}
    assert redis_import.imported(REDIS_CFG)["jobs"]["count"] == 2


def test_failed_import_leaves_nothing_and_is_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(r: Any, cfg: Any, conn: Any) -> int:
        redis_import._jobs(r, cfg, conn)
        raise RuntimeError("Redis went away")

    monkeypatch.setitem(redis_import.IMPORTERS, "jobs", broken)
    with pytest.raises(RuntimeError):
        redis_import.import_all(_redis_2x(), REDIS_CFG)
    assert jobstore.get(REDIS_CFG, "a") == {}
    assert redis_import.imported(REDIS_CFG) == {}

    monkeypatch.setitem(redis_import.IMPORTERS, "jobs", redis_import._jobs)
    assert redis_import.import_all(_redis_2x(), REDIS_CFG) == {"jobs": 2}


def test_import_skips_jobs_created_meanwhile() -> None:
    jobstore.update_fields(REDIS_CFG, "a", {"state": "FAILED", "vm_name": "Web01", "job_id": "a"})
    assert redis_import.import_all(_redis_2x(), REDIS_CFG) == {"jobs": 1}
    assert jobstore.get(REDIS_CFG, "a")["state"] == "FAILED"


def test_prepare_survives_unreachable_redis(capsys: pytest.CaptureFixture[str]) -> None:
    class Down:
        def scan_iter(self, *a: Any, **kw: Any) -> Any:
            raise ConnectionError("connection refused")

    db.prepare(REDIS_CFG, Down())
    err = capsys.readouterr().err
    # The startup line names the database in use (SQLite here, Postgres in CI).
    assert f"migration-engine: database {db.safe_url(db.database_url(REDIS_CFG))}" in err
    assert "will be retried" in err
    assert redis_import.imported(REDIS_CFG) == {}
    jobstore.update_fields(REDIS_CFG, "x", {"state": "PENDING"})
    assert jobstore.get(REDIS_CFG, "x")["state"] == "PENDING"


def test_prepare_reports_what_it_imported(capsys: pytest.CaptureFixture[str]) -> None:
    db.prepare(REDIS_CFG, _redis_2x())
    assert "imported 2 jobs record(s) from Redis" in capsys.readouterr().err


def test_setup_lock_is_reentrant_within_a_thread(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """A migration requested while the import holds the lock must not wait on itself."""
    import threading

    monkeypatch.setenv("MIGRATION_ENGINE_DATABASE_URL", f"sqlite:///{tmp_path / 'fresh.db'}")
    db.dispose_all()
    finished = threading.Event()

    def run() -> None:
        with db._setup_lock({}):
            db.upgrade({})
            jobstore.update_fields({}, "inside", {"state": "PENDING"})
        finished.set()

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout=20)
    assert finished.is_set(), "setup lock deadlocked on itself"


def test_command_line_upgrade_and_import(tmp_path: Any) -> None:
    """python -m app.db works from the repo root and fails cleanly without Redis."""
    import os
    import subprocess
    import sys

    cfg = tmp_path / "cfg.yaml"
    # Nothing listens on port 9; the import fails fast after migrating.
    cfg.write_text(f"redis:\n  url: redis://127.0.0.1:9/0\ndatabase:\n  data_dir: {tmp_path}\n")
    env = {k: v for k, v in os.environ.items() if k != "MIGRATION_ENGINE_DATABASE_URL"}
    env["MIGRATION_ENGINE_CONFIG"] = str(cfg)
    out = subprocess.run(
        [sys.executable, "-m", "app.db", "upgrade"], env=env, capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert "revision 0002" in out.stdout
    out = subprocess.run(
        [sys.executable, "-m", "app.db", "import-redis"], env=env, capture_output=True, text=True, timeout=60
    )
    assert out.returncode != 0 and "Connection" in (out.stderr + out.stdout)


def test_sqlite_on_container_layer_warns_only_without_a_volume(monkeypatch: pytest.MonkeyPatch) -> None:
    url = "sqlite:////app/data/migration-engine.db"
    mounts: set[str] = set()
    monkeypatch.setattr(db.os.path, "ismount", lambda p: str(p) in mounts)
    assert not db.sqlite_on_container_layer(url, in_container=False)
    assert db.sqlite_on_container_layer(url, in_container=True)
    mounts.add("/app/data")
    assert not db.sqlite_on_container_layer(url, in_container=True)
    mounts.clear()
    mounts.add("/app")
    assert not db.sqlite_on_container_layer(url, in_container=True)
    assert not db.sqlite_on_container_layer("postgresql+psycopg://u@h/d", in_container=True)
