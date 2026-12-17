"""Authenticated ``/jobs`` flows with Redis mocked via fakeredis."""

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import MagicMock

import fakeredis
import pytest
from starlette.testclient import TestClient

from app import jobstore


@pytest.fixture
def client(main_module: Any) -> TestClient:
    return TestClient(main_module.app)


@pytest.fixture
def fake_redis(monkeypatch: pytest.MonkeyPatch, main_module: Any) -> fakeredis.FakeStrictRedis:
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    monkeypatch.setattr(main_module, "redis_client", lambda: r)
    return r


@pytest.fixture
def authed_client(client: TestClient) -> TestClient:
    r = client.post("/api/auth/login", json={"password": "test-dashboard-secret"})
    assert r.status_code == 200
    return client


def test_post_jobs_with_explicit_vmdk_enqueues_and_writes_hash(
    authed_client: TestClient,
    fake_redis: fakeredis.FakeStrictRedis,
    monkeypatch: pytest.MonkeyPatch,
    main_module: Any,
) -> None:
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: {999})
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_on_node", lambda prox, node: {999})
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)
    monkeypatch.setattr(
        main_module.ui_module,
        "resolve_guest_import_hints",
        lambda cfg, node, names: {
            n: {
                "firmware": "uefi",
                "guest_profile": "windows",
                "enable_vtpm_suggested": True,
                "source": "test",
            }
            for n in names
        },
    )

    resp = authed_client.post(
        "/jobs",
        json={
            "vm_name": "ApiGuest",
            "proxmox_vmid": 3501,
            "proxmox_node": "pve",
            "proxmox_storage": "local-lvm",
            "vmdk_path_on_node": "esxiStore:dc/ds/ApiGuest/ApiGuest.vmdk",
            "preimported_disk_mode": False,
            "take_snapshot": True,
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["vm_name"] == "ApiGuest"
    assert body["state"] == "PENDING"
    assert body["proxmox_vmid"] == 3501
    assert body.get("firmware") == "uefi"
    assert body.get("guest_profile") == "windows"
    assert body.get("enable_vtpm") is True

    cfg = main_module.load_config()
    q = cfg["redis"]["queue_key"]
    assert fake_redis.llen(q) == 1
    queued = fake_redis.lpop(q)
    assert queued == body["job_id"]
    stored = jobstore.get(cfg, body["job_id"])
    assert stored["vm_name"] == "ApiGuest"
    assert stored["firmware"] == "uefi"


def test_post_jobs_409_when_proxmox_vmid_already_in_use(
    authed_client: TestClient,
    fake_redis: fakeredis.FakeStrictRedis,
    monkeypatch: pytest.MonkeyPatch,
    main_module: Any,
) -> None:
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: {3501, 3502})
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_on_node", lambda prox, node: {3501, 3502})
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)
    monkeypatch.setattr(
        main_module.ui_module,
        "resolve_guest_import_hints",
        lambda cfg, node, names: {n: {} for n in names},
    )

    resp = authed_client.post(
        "/jobs",
        json={
            "vm_name": "InUse",
            "proxmox_vmid": 3501,
            "proxmox_node": "pve",
            "proxmox_storage": "local-lvm",
            "vmdk_path_on_node": "esxiStore:dc/ds/InUse/InUse.vmdk",
            "preimported_disk_mode": False,
            "take_snapshot": True,
        },
    )
    assert resp.status_code == 409
    assert "already in use" in resp.json()["detail"].lower()
    assert "3503" in resp.json()["detail"] or "proxmox_vmid=" in resp.json()["detail"]


def test_migrate_selected_409_when_guest_has_active_job(
    authed_client: TestClient,
    fake_redis: fakeredis.FakeStrictRedis,
    monkeypatch: pytest.MonkeyPatch,
    main_module: Any,
) -> None:
    cfg = main_module.load_config()
    jid = str(uuid.uuid4())
    jobstore.update_fields(
        cfg,
        jid,
        {
            "job_id": jid,
            "vm_name": "BlockedGuest",
            "state": "IMPORTING",
            "created_at": "2026-01-01T00:00:00",
            "updated_at": "2026-01-02T00:00:00",
            "proxmox_vmid": "3501",
            "proxmox_node": "pve",
            "vmdk_path_on_node": "esxiStore:dc/ds/BlockedGuest/BlockedGuest.vmdk",
            "guest_ip": "",
            "error": "",
            "last_failed_stage": "",
        },
    )

    monkeypatch.setattr(
        main_module.ui_module,
        "enumerate_guests_from_pve_esxi",
        lambda c, n: [
            {
                "name": "BlockedGuest",
                "esxi_import_uri": "esxiStore:dc/ds/BlockedGuest/BlockedGuest.vmdk",
                "esxi_storage_ids": ["esxiStore"],
            }
        ],
    )
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: set())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_on_node", lambda prox, node: set())
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)

    resp = authed_client.post(
        "/jobs/migrate-selected",
        json={
            "vm_names": ["BlockedGuest"],
            "proxmox_vmid_start": 3502,
            "proxmox_storage": "local-lvm",
            "memory_mb": 8192,
            "cores": 4,
            "firmware_mode": "importer",
        },
    )
    assert resp.status_code == 409
    assert "already in progress" in resp.json()["detail"].lower()


def test_migrate_selected_override_writes_per_vm_firmware(
    authed_client: TestClient,
    fake_redis: fakeredis.FakeStrictRedis,
    monkeypatch: pytest.MonkeyPatch,
    main_module: Any,
) -> None:
    monkeypatch.setattr(
        main_module.ui_module,
        "enumerate_guests_from_pve_esxi",
        lambda c, n: [
            {
                "name": "WinVDI",
                "esxi_import_uri": "store:a/WinVDI/WinVDI.vmdk",
                "esxi_storage_ids": ["store"],
            },
            {
                "name": "LinuxDB",
                "esxi_import_uri": "store:a/LinuxDB/LinuxDB.vmdk",
                "esxi_storage_ids": ["store"],
            },
        ],
    )
    monkeypatch.setattr(
        main_module.ui_module,
        "resolve_guest_import_hints",
        lambda cfg, node, names: {
            "WinVDI": {
                "firmware": "uefi",
                "guest_profile": "windows",
                "enable_vtpm_suggested": True,
                "source": "import-metadata",
            },
            "LinuxDB": {
                "firmware": "seabios",
                "guest_profile": "linux",
                "enable_vtpm_suggested": False,
                "source": "import-metadata",
            },
        },
    )
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: set())
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)

    resp = authed_client.post(
        "/jobs/migrate-selected",
        json={
            "vm_names": ["WinVDI", "LinuxDB"],
            "proxmox_vmid_start": 3510,
            "proxmox_storage": "local-lvm",
            "memory_mb": 8192,
            "cores": 4,
            "firmware_mode": "override",
            "vm_overrides": {
                "WinVDI": {
                    "guest_profile": "windows",
                    "firmware": "uefi",
                    "enable_vtpm": True,
                    "memory_mb": 12288,
                    "cores": 6,
                    "vlan": 100,
                },
                "LinuxDB": {
                    "guest_profile": "linux",
                    "firmware": "uefi",
                    "enable_vtpm": False,
                    "memory_mb": 4096,
                    "cores": 2,
                    "vlan": None,
                },
            },
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["enqueued"] == 2
    cfg = main_module.load_config()
    jobs = {}
    for jid in body["job_ids"]:
        key = jid
        jobs[jobstore.get_field(cfg, key, "vm_name")] = {
            "firmware": jobstore.get_field(cfg, key, "firmware"),
            "guest_profile": jobstore.get_field(cfg, key, "guest_profile"),
            "enable_vtpm": jobstore.get_field(cfg, key, "enable_vtpm"),
            "memory_mb": jobstore.get_field(cfg, key, "memory_mb"),
            "cores": jobstore.get_field(cfg, key, "cores"),
            "vlan": jobstore.get_field(cfg, key, "vlan"),
        }
    assert jobs["WinVDI"] == {
        "firmware": "uefi",
        "guest_profile": "windows",
        "enable_vtpm": "1",
        "memory_mb": "12288",
        "cores": "6",
        "vlan": "100",
    }
    assert jobs["LinuxDB"] == {
        "firmware": "uefi",
        "guest_profile": "linux",
        "enable_vtpm": "0",
        "memory_mb": "4096",
        "cores": "2",
        "vlan": None,
    }


def test_migration_defaults_contains_expected_keys(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    main_module: Any,
) -> None:
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: {3500, 3501})
    r = authed_client.get("/migration-defaults")
    assert r.status_code == 200
    data = r.json()
    assert "storage" in data
    assert "default_node" in data
    assert "net_mtu" in data
    assert data.get("default_firmware") == "uefi"
    assert data.get("default_guest_profile") == "windows"
    assert "simulated_import_default" not in data
