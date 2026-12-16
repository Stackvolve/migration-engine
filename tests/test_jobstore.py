"""Migration jobs and logs in the SQL store, and the API and worker paths that use them."""

from __future__ import annotations

import json
import threading
from typing import Any

import fakeredis
import pytest
from starlette.testclient import TestClient

from app import jobstore

CFG: dict[str, Any] = {}


def test_fields_behave_like_a_redis_hash() -> None:
    assert jobstore.get(CFG, "j1") == {}
    assert jobstore.get_field(CFG, "j1", "state") is None
    jobstore.update_fields(CFG, "j1", {"job_id": "j1", "state": "PENDING", "vm_name": "Web01", "cores": 4})
    jobstore.update_fields(CFG, "j1", {"state": "IMPORTING", "guest_ip": None})
    got = jobstore.get(CFG, "j1")
    assert got["state"] == "IMPORTING" and got["vm_name"] == "Web01"
    # Values are strings, as Redis returned them; None becomes "".
    assert got["cores"] == "4" and got["guest_ip"] == ""
    jobstore.update_fields(CFG, "j1", {"cancel_requested": "1"})
    jobstore.delete_field(CFG, "j1", "cancel_requested")
    assert "cancel_requested" not in jobstore.get(CFG, "j1")
    jobstore.delete_field(CFG, "j1", "never_set")
    with pytest.raises(ValueError):
        jobstore.delete_field(CFG, "j1", "state")


def test_list_is_oldest_first_and_filters_by_state() -> None:
    jobstore.update_fields(CFG, "b", {"state": "FAILED", "vm_name": "B", "created_at": "2026-12-02T00:00:00+00:00"})
    jobstore.update_fields(CFG, "a", {"state": "PENDING", "vm_name": "A", "created_at": "2026-12-01T00:00:00+00:00"})
    assert [j["job_id"] for j in jobstore.list_jobs(CFG)] == ["a", "b"]
    assert [j["job_id"] for j in jobstore.list_jobs(CFG, states=["FAILED"])] == ["b"]
    assert jobstore.delete_jobs(CFG, ["a", "nope"]) == 1
    assert [j["job_id"] for j in jobstore.list_jobs(CFG)] == ["b"]


def test_log_returns_the_newest_entries_oldest_first() -> None:
    for i in range(5):
        jobstore.append_log(CFG, "j1", {"message": f"m{i}"})
    assert [json.loads(e)["message"] for e in jobstore.read_log(CFG, "j1", limit=3)] == ["m2", "m3", "m4"]
    # A log written before any field (as RPUSH allowed) does not make the job visible.
    assert jobstore.get(CFG, "j1") == {}
    assert jobstore.list_jobs(CFG) == []


def test_concurrent_writers_keep_each_others_fields() -> None:
    jobstore.update_fields(CFG, "j1", {"state": "IMPORTING", "vm_name": "x"})
    errors: list[BaseException] = []

    def write(prefix: str) -> None:
        try:
            for i in range(20):
                jobstore.update_fields(CFG, "j1", {f"{prefix}{i}": str(i)})
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=write, args=(p,)) for p in ("w", "a")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    got = jobstore.get(CFG, "j1")
    assert all(f"w{i}" in got and f"a{i}" in got for i in range(20))


# --- worker helpers ------------------------------------------------------------


def test_worker_state_log_and_failure_go_to_the_store() -> None:
    from app import worker
    from app.states import MigrationState

    r = fakeredis.FakeStrictRedis(decode_responses=True)
    worker.set_state(r, CFG, "j1", MigrationState.IMPORTING, vm_name="Web01")
    worker.append_log(r, CFG, "j1", "INFO", "IMPORTING", "started")
    worker.fail_job(r, CFG, "j1", "IMPORTING", RuntimeError("disk full"))
    got = jobstore.get(CFG, "j1")
    assert got["state"] == "FAILED" and got["last_failed_stage"] == "IMPORTING"
    assert "disk full" in got["error"]
    assert [json.loads(e)["level"] for e in jobstore.read_log(CFG, "j1")] == ["INFO", "ERROR"]
    # Nothing about jobs is written to Redis any more.
    assert r.keys("*") == []


def test_worker_stops_a_job_flagged_by_the_operator() -> None:
    from app import worker

    r = fakeredis.FakeStrictRedis(decode_responses=True)
    jobstore.update_fields(CFG, "j1", {"state": "IMPORTING", "vm_name": "x"})
    worker.check_job_cancelled(r, CFG, "j1", "IMPORTING")  # no flag: carries on
    jobstore.update_fields(CFG, "j1", {"cancel_requested": "1"})
    with pytest.raises(worker.MigrationAborted):
        worker.check_job_cancelled(r, CFG, "j1", "IMPORTING")
    got = jobstore.get(CFG, "j1")
    assert got["state"] == "CANCELLED" and "cancel_requested" not in got


# --- API -----------------------------------------------------------------------


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch, main_module: Any) -> tuple[TestClient, fakeredis.FakeStrictRedis]:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    monkeypatch.setattr(main_module, "redis_client", lambda: r)
    client = TestClient(main_module.app)
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    return client, r


def _seed(job_id: str, state: str, created: str) -> None:
    jobstore.update_fields(
        CFG,
        job_id,
        {
            "job_id": job_id,
            "state": state,
            "vm_name": f"vm-{job_id}",
            "proxmox_vmid": "3501",
            "proxmox_node": "pve",
            "vmdk_path_on_node": "store:dc/ds/x/x.vmdk",
            "created_at": created,
            "updated_at": created,
        },
    )


def test_api_lists_gets_and_reads_logs_from_the_store(api: Any) -> None:
    client, _r = api
    _seed("b", "FAILED", "2026-12-02T00:00:00+00:00")
    _seed("a", "COMPLETED", "2026-12-01T00:00:00+00:00")
    jobstore.append_log(CFG, "a", {"message": "done"})
    assert [j["job_id"] for j in client.get("/jobs").json()] == ["a", "b"]
    assert [j["job_id"] for j in client.get("/jobs", params={"state": "FAILED"}).json()] == ["b"]
    assert client.get("/jobs/a").json()["state"] == "COMPLETED"
    assert client.get("/jobs/nope").status_code == 404
    assert client.get("/jobs/a/log").json() == [{"message": "done"}]


def test_api_stop_cancels_a_queued_job_and_flags_a_running_one(api: Any, main_module: Any) -> None:
    client, r = api
    q = main_module.load_config()["redis"]["queue_key"]
    _seed("queued", "PENDING", "2026-12-01T00:00:00+00:00")
    r.rpush(q, "queued")
    _seed("running", "IMPORTING", "2026-12-01T00:00:00+00:00")
    assert client.post("/jobs/queued/stop").json()["state"] == "CANCELLED"
    assert r.llen(q) == 0
    assert client.post("/jobs/running/stop").json()["state"] == "IMPORTING"
    assert jobstore.get_field(CFG, "running", "cancel_requested") == "1"
    _seed("done", "COMPLETED", "2026-12-01T00:00:00+00:00")
    jobstore.update_fields(CFG, "done", {"cancel_requested": "1"})
    assert client.post("/jobs/done/stop").json()["state"] == "COMPLETED"
    assert jobstore.get_field(CFG, "done", "cancel_requested") is None
