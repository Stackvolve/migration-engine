"""Job claims, import permits as leases, and restart recovery."""

from __future__ import annotations

import json
import threading
from typing import Any

import fakeredis
import pytest
from sqlalchemy import select

from app import db, jobstore, redis_import, worker
from app.tables import jobs

QUEUE = "migration:queue"
CFG: dict[str, Any] = {
    "redis": {"queue_key": QUEUE, "job_key_prefix": "migration:job:", "job_log_suffix": ":log"},
    "worker": {},
}


def _job(job_id: str, state: str, **extra: str) -> None:
    jobstore.update_fields(
        CFG,
        job_id,
        {
            "job_id": job_id,
            "state": state,
            "vm_name": f"vm-{job_id}",
            "proxmox_vmid": "3501",
            "proxmox_node": "pve1",
            "created_at": "2026-12-01T10:00:00+00:00",
            "updated_at": "2026-12-01T10:00:00+00:00",
            **extra,
        },
    )


def _lapsed(job_id: str, worker_id: str = "dead-worker") -> None:
    """A claim whose worker stopped renewing it."""
    assert jobstore.claim(CFG, job_id, worker_id, lease_sec=-1) == "claimed"


def _cfg(**worker_cfg: Any) -> dict[str, Any]:
    return {**CFG, "worker": worker_cfg}


def _logs(job_id: str) -> list[str]:
    return [json.loads(e)["message"] for e in jobstore.read_log(CFG, job_id)]


# --- claims ------------------------------------------------------------------


def test_claim_is_exclusive_until_the_lease_lapses() -> None:
    _job("j1", "IMPORTING")
    assert jobstore.claim(CFG, "missing", "w1", lease_sec=60) == "gone"
    assert jobstore.claim(CFG, "j1", "w1", lease_sec=60) == "claimed"
    # The same worker may claim again; another worker may not.
    assert jobstore.claim(CFG, "j1", "w1", lease_sec=60) == "claimed"
    assert jobstore.claim(CFG, "j1", "w2", lease_sec=60) == "gone"
    assert jobstore.expired_claims(CFG) == []
    _lapsed("j1", "w1")
    assert jobstore.expired_claims(CFG) == ["j1"]
    assert jobstore.claim(CFG, "j1", "w2", lease_sec=60) == "claimed"
    jobstore.release(CFG, "j1", "w1")  # not w1's any more: no effect
    assert jobstore.claim(CFG, "j1", "w1", lease_sec=60) == "gone"
    jobstore.release(CFG, "j1", "w2")
    assert jobstore.claim(CFG, "j1", "w1", lease_sec=60) == "claimed"


def test_finished_jobs_cannot_be_claimed() -> None:
    for state in ("COMPLETED", "FAILED", "CANCELLED"):
        _job(state, state)
        assert jobstore.claim(CFG, state, "w1", lease_sec=60) == "gone"


def test_renew_extends_claims_and_permits_of_one_worker() -> None:
    _job("j1", "IMPORTING")
    _job("j2", "IMPORTING")
    _lapsed("j1", "w1")
    _lapsed("j2", "w2")
    assert jobstore.take_permit(CFG, "sh12", "j1", "w1", limit=1, lease_sec=-1)
    assert jobstore.renew(CFG, "w1", lease_sec=60) == 1
    assert jobstore.expired_claims(CFG) == ["j2"]
    assert jobstore.permits_held(CFG, "sh12") == ["j1"]


def test_only_one_of_two_racing_workers_gets_a_claim() -> None:
    _job("j1", "PENDING")
    results: list[str] = []

    def take(worker_id: str) -> None:
        results.append(jobstore.claim(CFG, "j1", worker_id, lease_sec=60))

    threads = [threading.Thread(target=take, args=(f"w{i}",)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(results) == ["claimed", "gone", "gone", "gone"]


# --- import permits ----------------------------------------------------------


def test_permits_cap_each_bucket() -> None:
    assert jobstore.take_permit(CFG, "sh12", "a", "w1", limit=2, lease_sec=60)
    assert jobstore.take_permit(CFG, "sh12", "b", "w1", limit=2, lease_sec=60)
    assert not jobstore.take_permit(CFG, "sh12", "c", "w2", limit=2, lease_sec=60)
    # Another bucket is independent; a holder taking again keeps its permit.
    assert jobstore.take_permit(CFG, "sh13", "c", "w2", limit=2, lease_sec=60)
    assert jobstore.take_permit(CFG, "sh12", "a", "w1", limit=2, lease_sec=60)
    jobstore.drop_permit(CFG, "sh12", "a")
    assert jobstore.take_permit(CFG, "sh12", "c", "w2", limit=2, lease_sec=60)
    assert jobstore.permits_held(CFG, "sh12") == ["b", "c"]


def test_a_crashed_workers_permit_frees_itself() -> None:
    assert jobstore.take_permit(CFG, "sh12", "a", "dead", limit=1, lease_sec=-1)
    assert jobstore.permits_held(CFG, "sh12") == []
    assert jobstore.take_permit(CFG, "sh12", "b", "w1", limit=1, lease_sec=60)
    assert jobstore.permits_held(CFG, "sh12") == ["b"]


def test_deleting_a_job_drops_its_permit() -> None:
    _job("a", "IMPORTING")
    assert jobstore.take_permit(CFG, "sh12", "a", "w1", limit=1, lease_sec=60)
    jobstore.delete_jobs(CFG, ["a"])
    assert jobstore.permits_held(CFG, "sh12") == []


def test_worker_waits_for_a_permit_and_stops_on_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("a", "IMPORTING")
    _job("b", "IMPORTING")
    worker.acquire_esxi_import_permit(r, CFG, "sh12", "a", "IMPORTING", limit=1, worker_id="w1")
    polls = {"n": 0}

    def fake_sleep(_sec: float) -> None:
        polls["n"] += 1
        if polls["n"] == 2:
            worker.release_esxi_import_permit(CFG, "sh12", "a")

    monkeypatch.setattr(worker.time, "sleep", fake_sleep)
    worker.acquire_esxi_import_permit(r, CFG, "sh12", "b", "IMPORTING", limit=1, worker_id="w1")
    assert jobstore.permits_held(CFG, "sh12") == ["b"]

    _job("c", "IMPORTING", cancel_requested="1")
    with pytest.raises(worker.MigrationAborted):
        worker.acquire_esxi_import_permit(r, CFG, "sh12", "c", "IMPORTING", limit=1, worker_id="w1")
    assert jobstore.get_field(CFG, "c", "state") == "CANCELLED"


# --- restart recovery --------------------------------------------------------


def test_resume_queues_safe_jobs_again_and_fails_interrupted_imports() -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("pending", "PENDING")
    _job("waiting", "IMPORTING", import_permit_state="WAITING")
    _job("importing", "IMPORTING", import_permit_state="ACQUIRED")
    _job("boot", "PREPARE_BOOT")
    _job("legacy", "SATA_BOOT")  # old name of PREPARE_BOOT, stored before 3.0
    _job("driver", "DRIVER_CHECK")
    _job("efi", "EFI_REDO")
    for job_id in ("pending", "waiting", "importing", "boot", "legacy", "driver", "efi"):
        _lapsed(job_id)
    r.rpush(QUEUE, "boot")  # already queued: not queued twice

    done = worker.recover_interrupted_jobs(r, _cfg(), "w-new")

    assert done == {"requeued": 2, "resumed": 4, "failed": 1}
    assert sorted(r.lrange(QUEUE, 0, -1)) == ["boot", "driver", "efi", "legacy", "pending", "waiting"]
    failed = jobstore.get(CFG, "importing")
    assert failed["state"] == "FAILED" and "check VMID 3501 on node pve1" in failed["error"]
    assert failed["last_failed_stage"] == "IMPORTING"
    assert jobstore.get_field(CFG, "boot", "state") == "PREPARE_BOOT"
    assert "continuing from that step" in _logs("boot")[-1]
    # Every claim is released, so the next worker to pop a job can claim it.
    assert jobstore.expired_claims(CFG) == []
    with db.engine(CFG).connect() as conn:
        assert set(conn.execute(select(jobs.c.worker_id)).scalars()) == {None}


def test_fail_mode_fails_every_interrupted_job() -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("pending", "PENDING")
    _job("boot", "SATA_BOOT")
    _lapsed("pending")
    _lapsed("boot")
    done = worker.recover_interrupted_jobs(r, _cfg(on_restart="fail"), "w-new")
    assert done == {"requeued": 0, "resumed": 0, "failed": 2}
    assert r.llen(QUEUE) == 0
    assert "worker.on_restart: fail" in jobstore.get(CFG, "boot")["error"]


def test_recovery_leaves_live_and_finished_jobs_alone() -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("live", "IMPORTING", import_permit_state="ACQUIRED")
    assert jobstore.claim(CFG, "live", "w-other", lease_sec=60) == "claimed"
    _job("done", "COMPLETED")
    assert worker.recover_interrupted_jobs(r, _cfg(), "w-new") == {"requeued": 0, "resumed": 0, "failed": 0}
    assert jobstore.get_field(CFG, "live", "state") == "IMPORTING"


def test_pending_jobs_missing_from_the_queue_are_queued_again() -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("lost", "PENDING")
    _job("queued", "PENDING")
    _job("fresh", "PENDING", updated_at=jobstore.now_iso())
    _job("held", "PENDING")
    assert jobstore.claim(CFG, "held", "w-other", lease_sec=60) == "claimed"
    r.rpush(QUEUE, "queued")
    done = worker.recover_interrupted_jobs(r, _cfg(), "w-new")
    # "fresh" was just created (its API call may not have queued it yet);
    # "held" is with a live worker.
    assert done["requeued"] == 1
    assert r.lrange(QUEUE, 0, -1) == ["queued", "lost"]
    worker.recover_interrupted_jobs(r, _cfg(), "w-new")
    assert r.lrange(QUEUE, 0, -1) == ["queued", "lost"]


def test_config_accepts_the_restart_settings() -> None:
    from pydantic import ValidationError

    from app.config_validate import validate_loaded_config

    raw = {
        "ui": {"password": "x" * 12, "session_secret": "s" * 32},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:"},
        "proxmox": {"host": "pve"},
    }
    got = validate_loaded_config(raw)["worker"]
    assert got["on_restart"] == "resume" and got["claim_lease_sec"] == 90
    assert worker.on_restart_mode(validate_loaded_config({**raw, "worker": {"on_restart": "fail"}})) == "fail"
    with pytest.raises(ValidationError):
        validate_loaded_config({**raw, "worker": {"on_restart": "retry"}})
    with pytest.raises(ValidationError):
        validate_loaded_config({**raw, "worker": {"claim_lease_sec": 5}})


# --- upgrades ----------------------------------------------------------------


def test_jobs_running_under_2x_get_a_lapsed_claim_on_import() -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    for job_id, state in (("p", "PENDING"), ("i", "IMPORTING"), ("c", "COMPLETED")):
        r.hset(f"migration:job:{job_id}", mapping={"job_id": job_id, "state": state, "vm_name": job_id})
    assert redis_import.import_all(r, CFG) == {"jobs": 3}
    assert jobstore.expired_claims(CFG) == ["i"]


def test_migration_0002_gives_running_jobs_a_lapsed_claim() -> None:
    from alembic import command

    url = db.database_url(CFG)
    eng = db.engine(CFG)
    with eng.begin() as conn:
        acfg = db._alembic_config(url)
        acfg.attributes["connection"] = conn
        command.downgrade(acfg, "0001")
    with eng.begin() as conn:
        for job_id, state in (("p", "PENDING"), ("b", "SATA_BOOT"), ("c", "COMPLETED")):
            conn.exec_driver_sql(
                "INSERT INTO jobs (id, state, vm_name, created_at, updated_at) VALUES (%s, %s, 'x', '2026-12-01T10:00:00+00:00', '2026-12-01T10:00:00+00:00')"
                % (repr(job_id), repr(state))
            )
    db.dispose_all()
    db._migrated.clear()
    db.upgrade(CFG)
    assert db.current_revision(CFG) == "0002"
    assert jobstore.expired_claims(CFG) == ["b"]
    assert jobstore.unclaimed_pending(CFG, older_than_sec=0) == ["p"]


def test_an_escaped_error_fails_the_job_and_releases_the_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("j1", "SATA_BOOT")
    assert jobstore.claim(CFG, "j1", "w1", lease_sec=60) == "claimed"

    def broken(_r: Any, _job_id: str) -> None:
        raise ValueError("Proxmox: set api_token_id/api_token_secret or user/password in config.yaml")

    monkeypatch.setattr(worker, "process_job", broken)
    worker.run_claimed_job(r, CFG, "j1", "w1")
    got = jobstore.get(CFG, "j1")
    assert got["state"] == "FAILED" and "api_token_id" in got["error"]
    assert got["last_failed_stage"] == "SATA_BOOT"
    assert jobstore.claim(CFG, "j1", "w2", lease_sec=60) == "gone"  # finished
    with db.engine(CFG).connect() as conn:
        assert conn.execute(select(jobs.c.worker_id).where(jobs.c.id == "j1")).scalar_one() is None


def test_job_stored_as_sata_boot_runs_as_prepare_boot(monkeypatch: pytest.MonkeyPatch) -> None:
    """SATA_BOOT is the old name of PREPARE_BOOT: such a job runs that stage, then DRIVER_CHECK."""
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("old", "SATA_BOOT", vmdk_path_on_node="esxi:dc/ds/vm/vm.vmdk", proxmox_storage="local-lvm")
    ran: list[str] = []
    monkeypatch.setattr(worker, "load_config", lambda: _cfg())
    monkeypatch.setattr(worker, "connect_proxmox", lambda cfg: object())
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)
    monkeypatch.setattr(worker, "_resolve_job_firmware_profile", lambda data, cfg: ("seabios", "linux", False))

    def prepare(*a: Any, **k: Any) -> None:
        ran.append("prepare:" + jobstore.get_field(CFG, "old", "state"))

    monkeypatch.setattr(worker, "stage_prepare_boot", prepare)
    monkeypatch.setattr(worker, "stage_driver_check_agent_ip", lambda *a, **k: ran.append("driver_check"))
    monkeypatch.setattr(worker, "_finish_migration_success", lambda *a, **k: ran.append("finish"))

    worker.process_job(r, "old")

    assert ran == ["prepare:PREPARE_BOOT", "driver_check", "finish"]
    assert jobstore.get_field(CFG, "old", "state") == "DRIVER_CHECK"
