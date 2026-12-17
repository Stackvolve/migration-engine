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

    # EFI_REDO (workflow removed in 3.0.0) is no longer resumed.
    assert done == {"requeued": 2, "resumed": 3, "failed": 2}
    assert sorted(r.lrange(QUEUE, 0, -1)) == ["boot", "driver", "legacy", "pending", "waiting"]
    assert jobstore.get_field(CFG, "efi", "state") == "FAILED"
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


# --- permits held until the Proxmox import task ends ---------------------------

PVE_CFG: dict[str, Any] = {
    **CFG,
    "proxmox": {"api_token_id": "migration@pve!engine", "api_token_secret": "x" * 36},
    "worker": {"import_task_stop_wait_sec": 30, "task_poll_interval_sec": 2},
}


class FakeTasks:
    """Proxmox /nodes/{node}/tasks: a task list; DELETE ends a task after ``stop_after`` polls."""

    def __init__(self, tasks: list[dict[str, Any]], *, stop_after: int | None = 1) -> None:
        self.tasks = tasks
        self.stop_after = stop_after
        self.stopping: dict[str, int] = {}
        self.deleted: list[str] = []
        self._upid: str | None = None

    def get(self, **_kw: Any) -> list[dict[str, Any]]:
        for upid in list(self.stopping):
            self.stopping[upid] -= 1
            if self.stop_after is not None and self.stopping[upid] <= 0:
                self.tasks = [t for t in self.tasks if t["upid"] != upid]
                del self.stopping[upid]
        return [dict(t) for t in self.tasks]

    def delete(self) -> None:
        assert self._upid
        self.deleted.append(self._upid)
        self.stopping[self._upid] = self.stop_after or 1


class _TasksEndpoint:
    def __init__(self, fake: FakeTasks) -> None:
        self.fake = fake

    def get(self, **kw: Any) -> list[dict[str, Any]]:
        return self.fake.get(**kw)

    def __call__(self, upid: str) -> FakeTasks:
        self.fake._upid = upid
        return self.fake


class FakeProxmox:
    def __init__(self, fake: FakeTasks) -> None:
        self.fake = fake

    def nodes(self, _node: str) -> Any:
        fake = self.fake

        class _Node:
            tasks = _TasksEndpoint(fake)

        return _Node()


def _task(upid: str, vmid: int, typ: str = "qmconfig", user: str = "migration@pve!engine") -> dict[str, Any]:
    return {"upid": upid, "id": str(vmid), "type": typ, "user": user}


class _Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def sleep(self, sec: float) -> None:
        self.t += sec


def test_expired_permit_of_an_importing_job_still_counts() -> None:
    # The worker died mid-import: its Proxmox task may still be copying.
    _job("a", "IMPORTING")
    assert jobstore.take_permit(CFG, "sh12", "a", "dead", limit=1, lease_sec=-1)
    assert not jobstore.take_permit(CFG, "sh12", "b", "w1", limit=1, lease_sec=60)
    # Once the job is no longer importing (recovery failed it), the permit lapses as before.
    jobstore.update_fields(CFG, "a", {"state": "FAILED"})
    assert jobstore.take_permit(CFG, "sh12", "b", "w1", limit=1, lease_sec=60)


def test_drop_job_permits_drops_every_bucket() -> None:
    assert jobstore.take_permit(CFG, "sh12", "a", "w1", limit=2, lease_sec=60)
    assert jobstore.take_permit(CFG, "sh13", "a", "w1", limit=2, lease_sec=60)
    assert jobstore.drop_job_permits(CFG, "a") == 2
    assert jobstore.permits_held(CFG, "sh12") == [] and jobstore.permits_held(CFG, "sh13") == []


def test_stop_vm_import_tasks_stops_only_the_engines_import_for_that_vm() -> None:
    fake = FakeTasks(
        [
            _task("UPID:import", 9006),
            _task("UPID:console", 9006, typ="vncproxy"),
            _task("UPID:someone-else", 9006, user="root@pam"),
            _task("UPID:other-vm", 9007),
        ]
    )
    clock, logs = _Clock(), []
    ok = worker.stop_vm_import_tasks(
        FakeProxmox(fake), PVE_CFG, "pve", 9006, log=lambda lv, m: logs.append(m), clock=clock, sleep=clock.sleep
    )
    assert ok is True
    assert fake.deleted == ["UPID:import"]
    assert any("stopping the Proxmox qmconfig task for VM 9006" in m for m in logs)
    assert logs[-1] == "the Proxmox import task for VM 9006 has ended"


def test_stop_vm_import_tasks_gives_up_after_the_wait() -> None:
    fake = FakeTasks([_task("UPID:import", 9006)], stop_after=None)
    clock, logs = _Clock(), []
    ok = worker.stop_vm_import_tasks(
        FakeProxmox(fake), PVE_CFG, "pve", 9006, log=lambda lv, m: logs.append(m), clock=clock, sleep=clock.sleep
    )
    assert ok is False
    assert "still running after 30 s" in logs[-1]


def test_stop_vm_import_tasks_with_nothing_running_does_nothing() -> None:
    fake = FakeTasks([])
    assert worker.stop_vm_import_tasks(FakeProxmox(fake), PVE_CFG, "pve", 9006, log=lambda *a: None) is True
    assert fake.deleted == []


def test_recovery_stops_the_import_task_before_freeing_the_permit(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("imp", "IMPORTING", import_permit_state="ACQUIRED", proxmox_vmid="9006", proxmox_node="pve")
    assert jobstore.take_permit(CFG, "sh12", "imp", "dead-worker", limit=1, lease_sec=-1)
    _lapsed("imp")
    order: list[str] = []
    fake = FakeTasks([_task("UPID:import", 9006)])

    def stop(*a: Any, **k: Any) -> bool:
        order.append("stop:" + ",".join(jobstore.permits_held(CFG, "sh12") or ["(lapsed, still counted)"]))
        return worker.__dict__["_real_stop"](*a, **k)

    monkeypatch.setitem(worker.__dict__, "_real_stop", worker.stop_vm_import_tasks)
    monkeypatch.setattr(worker, "stop_vm_import_tasks", stop)
    monkeypatch.setattr(worker, "connect_proxmox", lambda cfg: FakeProxmox(fake))
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)

    done = worker.recover_interrupted_jobs(r, {**PVE_CFG}, "w-new")

    assert done["failed"] == 1
    assert order == ["stop:(lapsed, still counted)"]
    assert fake.deleted == ["UPID:import"]
    got = jobstore.get(CFG, "imp")
    assert got["state"] == "FAILED" and got["import_permit_state"] == "RELEASED"
    assert jobstore.take_permit(CFG, "sh12", "next", "w1", limit=1, lease_sec=60)
    msgs = _logs("imp")
    assert msgs.index("the Proxmox import task for VM 9006 has ended") < msgs.index(
        "released ESXi import permit (slot available for another job on this bucket)"
    )


def test_stop_during_import_ends_the_proxmox_task_before_the_permit(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job(
        "stopme",
        "PENDING",
        vmdk_path_on_node="sh12:ha-datacenter/ds/vm/vm.vmdk",
        proxmox_storage="local-lvm",
    )
    events: list[str] = []
    cfg = {**PVE_CFG, "proxmox": {**PVE_CFG["proxmox"], "storage": "local-lvm"}}
    monkeypatch.setattr(worker, "load_config", lambda: cfg)
    monkeypatch.setattr(worker, "connect_proxmox", lambda c: object())
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)
    monkeypatch.setattr(worker, "_resolve_job_firmware_profile", lambda d, c: ("seabios", "linux", False))
    monkeypatch.setattr(worker, "resolve_esxi_import_permit_bucket", lambda c, p: "sh12")

    def import_then_stop(*a: Any, **k: Any) -> None:
        events.append("import started")
        jobstore.update_fields(CFG, "stopme", {"cancel_requested": "1"})
        worker.check_job_cancelled(r, CFG, "stopme", "IMPORTING")

    monkeypatch.setattr(worker, "stage_import_vmdk_scsi0", import_then_stop)
    monkeypatch.setattr(
        worker,
        "stop_vm_import_tasks",
        lambda *a, **k: events.append("stop task, permit held=" + str(jobstore.permits_held(CFG, "sh12") == ["stopme"])),
    )

    try:
        worker.process_job(r, "stopme")
    except worker.MigrationAborted:
        pass

    assert events == ["import started", "stop task, permit held=True"]
    assert jobstore.permits_held(CFG, "sh12") == []
    got = jobstore.get(CFG, "stopme")
    assert got["state"] == "CANCELLED" and got["import_permit_state"] == "RELEASED"


# --- end-state VM tags ----------------------------------------------------------


def _record_tags(monkeypatch: pytest.MonkeyPatch, events: list[str]) -> None:
    monkeypatch.setattr(
        worker,
        "apply_status_tags",
        lambda px, cfg, node, vmid, status, **k: events.append(f"tag {vmid} {status}"),
    )


def test_stopped_import_tags_the_vm_cancelled_after_the_task_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("stopme", "PENDING", vmdk_path_on_node="sh12:dc/ds/vm/vm.vmdk", proxmox_storage="local-lvm",
         proxmox_vmid="9020", proxmox_node="pve")
    events: list[str] = []
    monkeypatch.setattr(worker, "load_config", lambda: PVE_CFG)
    monkeypatch.setattr(worker, "connect_proxmox", lambda c: object())
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)
    monkeypatch.setattr(worker, "_resolve_job_firmware_profile", lambda d, c: ("seabios", "linux", False))
    monkeypatch.setattr(worker, "resolve_esxi_import_permit_bucket", lambda c, p: "sh12")

    def import_then_stop(*a: Any, **k: Any) -> None:
        jobstore.update_fields(CFG, "stopme", {"vm_created": "1", "cancel_requested": "1"})
        worker.check_job_cancelled(r, CFG, "stopme", "IMPORTING")

    monkeypatch.setattr(worker, "stage_import_vmdk_scsi0", import_then_stop)
    monkeypatch.setattr(worker, "stop_vm_import_tasks", lambda *a, **k: events.append("stop task"))
    _record_tags(monkeypatch, events)

    worker.process_job(r, "stopme")

    assert events == ["stop task", "tag 9020 cancelled"]


def test_failure_before_the_vm_exists_tags_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("early", "PENDING", vmdk_path_on_node="sh12:dc/ds/vm/vm.vmdk", proxmox_storage="local-lvm",
         proxmox_vmid="9021", proxmox_node="pve")
    events: list[str] = []
    monkeypatch.setattr(worker, "load_config", lambda: PVE_CFG)
    monkeypatch.setattr(worker, "connect_proxmox", lambda c: object())
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)
    monkeypatch.setattr(worker, "_resolve_job_firmware_profile", lambda d, c: ("seabios", "linux", False))
    monkeypatch.setattr(worker, "resolve_esxi_import_permit_bucket", lambda c, p: "sh12")

    def vmid_taken(*a: Any, **k: Any) -> None:
        worker.fail_job(r, CFG, "early", "IMPORTING", RuntimeError("VM 9021 already exists"))
        raise worker.MigrationAborted

    monkeypatch.setattr(worker, "stage_import_vmdk_scsi0", vmid_taken)
    monkeypatch.setattr(worker, "stop_vm_import_tasks", lambda *a, **k: None)
    _record_tags(monkeypatch, events)

    worker.process_job(r, "early")

    assert jobstore.get_field(CFG, "early", "state") == "FAILED"
    assert events == []  # someone else's VM 9021 is not tagged


def test_interrupted_import_tags_the_vm_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("imp", "IMPORTING", import_permit_state="ACQUIRED", proxmox_vmid="9022", proxmox_node="pve", vm_created="1")
    _lapsed("imp")
    events: list[str] = []
    monkeypatch.setattr(worker, "connect_proxmox", lambda cfg: object())
    monkeypatch.setattr(worker, "stop_vm_import_tasks", lambda *a, **k: events.append("stop task"))
    _record_tags(monkeypatch, events)

    assert worker.recover_interrupted_jobs(r, {**PVE_CFG}, "w-new")["failed"] == 1

    assert events == ["stop task", "tag 9022 failed"]


def test_queued_efi_redo_job_fails_without_touching_the_vm(monkeypatch: pytest.MonkeyPatch) -> None:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    _job("efi", "PENDING", job_kind="efi_redo", proxmox_vmid="9023", proxmox_node="pve",
         vmdk_path_on_node="efi-redo:tagged", proxmox_storage="local-lvm")
    monkeypatch.setattr(worker, "load_config", lambda: PVE_CFG)
    monkeypatch.setattr(worker, "connect_proxmox", lambda c: object())  # any call on it would fail
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)

    worker.process_job(r, "efi")

    got = jobstore.get(CFG, "efi")
    assert got["state"] == "FAILED" and "EFI redo workflow was removed" in got["error"]
