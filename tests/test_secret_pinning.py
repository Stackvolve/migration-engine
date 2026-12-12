"""Saved secrets are only reused for the host and port they were saved for.

Before this fix, ``/api/ui/test/vmware`` and ``/api/ui/test/proxmox`` filled a
missing password from the saved config while taking ``host`` from the request,
so the saved vCenter or Proxmox credentials could be sent to any server.
Saving settings had the same gap.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml
from starlette.testclient import TestClient


@pytest.fixture
def client(main_module: Any) -> TestClient:
    return TestClient(main_module.app)


@pytest.fixture
def cfg_path(client: TestClient, ui_module: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    path = tmp_path / "config.yaml"
    cfg = yaml.safe_load(Path(ui_module.CONFIG_PATH).read_text())
    cfg["vmware"].update({"host": "vcenter.corp", "port": 443, "user": "svc@vsphere.local", "password": "vc-secret"})
    path.write_text(yaml.safe_dump(cfg))
    monkeypatch.setattr(ui_module, "CONFIG_PATH", path)
    return path


class _Recorder:
    def __init__(self) -> None:
        self.seen: list[dict[str, Any]] = []


@pytest.fixture
def vc_calls(ui_module: Any, monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()

    class _Ctx:
        def __init__(self, vc: dict[str, Any]) -> None:
            rec.seen.append(dict(vc))

        def __enter__(self) -> Any:
            class _SI:
                def RetrieveContent(self) -> Any:  # noqa: N802 - pyVmomi name
                    return type("C", (), {"rootFolder": type("F", (), {"name": "root"})()})()

            return _SI()

        def __exit__(self, *exc: Any) -> None:
            return None

    monkeypatch.setattr(ui_module, "_vc_from_dict", _Ctx)
    return rec


@pytest.fixture
def px_calls(ui_module: Any, monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()

    def fake(px: dict[str, Any]) -> Any:
        rec.seen.append(dict(px))
        return type("A", (), {"version": type("V", (), {"get": staticmethod(lambda: {"version": "9"})})()})()

    monkeypatch.setattr(ui_module, "_proxmox_from_dict", fake)
    return rec


def test_vmware_test_new_host_does_not_send_saved_password(
    client: TestClient, cfg_path: Path, vc_calls: _Recorder
) -> None:
    r = client.post("/api/ui/test/vmware", json={"host": "attacker.example"})
    assert r.status_code == 400
    assert "enter the credentials again" in r.json()["detail"]
    assert vc_calls.seen == []


def test_vmware_test_masked_password_new_host_is_refused(
    client: TestClient, cfg_path: Path, ui_module: Any, vc_calls: _Recorder
) -> None:
    r = client.post("/api/ui/test/vmware", json={"host": "attacker.example", "password": ui_module.MASK})
    assert r.status_code == 400
    assert vc_calls.seen == []


def test_vmware_test_same_host_uses_saved_password(client: TestClient, cfg_path: Path, vc_calls: _Recorder) -> None:
    r = client.post("/api/ui/test/vmware", json={"host": "VCENTER.corp", "port": 443, "insecure": True})
    assert r.status_code == 200
    assert vc_calls.seen[0]["password"] == "vc-secret"


def test_vmware_test_new_host_with_typed_password_is_allowed(
    client: TestClient, cfg_path: Path, vc_calls: _Recorder
) -> None:
    r = client.post("/api/ui/test/vmware", json={"host": "vc2.corp", "password": "typed-now"})
    assert r.status_code == 200
    assert vc_calls.seen[0]["host"] == "vc2.corp"
    assert vc_calls.seen[0]["password"] == "typed-now"


def test_proxmox_test_new_host_does_not_send_saved_secret(
    client: TestClient, cfg_path: Path, px_calls: _Recorder
) -> None:
    r = client.post("/api/ui/test/proxmox", json={"host": "attacker.example"})
    assert r.status_code == 400
    assert px_calls.seen == []


def test_proxmox_test_new_port_counts_as_new_endpoint(
    client: TestClient, cfg_path: Path, px_calls: _Recorder
) -> None:
    r = client.post("/api/ui/test/proxmox", json={"host": "127.0.0.1", "port": 9443})
    assert r.status_code == 400
    assert px_calls.seen == []


def test_proxmox_test_same_host_uses_saved_secret(client: TestClient, cfg_path: Path, px_calls: _Recorder) -> None:
    r = client.post("/api/ui/test/proxmox", json={"host": "127.0.0.1", "verify_ssl": False})
    assert r.status_code == 200
    assert px_calls.seen[0]["api_token_secret"] == "unused-in-tests"


def test_save_vmware_new_host_without_password_is_refused(client: TestClient, cfg_path: Path) -> None:
    r = client.put("/api/ui/credentials", json={"vmware": {"host": "attacker.example"}})
    assert r.status_code == 400
    assert yaml.safe_load(cfg_path.read_text())["vmware"]["host"] == "vcenter.corp"


def test_save_vmware_masked_password_same_host_keeps_it(
    client: TestClient, cfg_path: Path, ui_module: Any
) -> None:
    """Regression: the mask used to hit a double ``del`` and return 500."""
    r = client.put(
        "/api/ui/credentials",
        json={"vmware": {"host": "vcenter.corp", "user": "other@vsphere.local", "password": ui_module.MASK}},
    )
    assert r.status_code == 200
    vm = yaml.safe_load(cfg_path.read_text())["vmware"]
    assert vm["password"] == "vc-secret"
    assert vm["user"] == "other@vsphere.local"


def test_save_vmware_empty_password_clears_it(client: TestClient, cfg_path: Path) -> None:
    r = client.put("/api/ui/credentials", json={"vmware": {"password": ""}})
    assert r.status_code == 200
    assert yaml.safe_load(cfg_path.read_text())["vmware"]["password"] == ""


def test_save_proxmox_new_host_without_secret_is_refused(client: TestClient, cfg_path: Path) -> None:
    r = client.put("/api/ui/credentials", json={"proxmox": {"host": "attacker.example", "storage": "x"}})
    assert r.status_code == 400
    assert yaml.safe_load(cfg_path.read_text())["proxmox"]["host"] == "127.0.0.1"


def test_save_proxmox_new_host_with_new_secret_drops_old_password(
    client: TestClient, cfg_path: Path
) -> None:
    cfg = yaml.safe_load(cfg_path.read_text())
    cfg["proxmox"]["password"] = "old-host-password"
    cfg_path.write_text(yaml.safe_dump(cfg))
    r = client.put(
        "/api/ui/credentials",
        json={"proxmox": {"host": "pve-new.lab", "api_token_id": "root@pam!new", "api_token_secret": "new-secret"}},
    )
    assert r.status_code == 200
    px = yaml.safe_load(cfg_path.read_text())["proxmox"]
    assert px["host"] == "pve-new.lab"
    assert px["api_token_secret"] == "new-secret"
    assert px["password"] == ""


def test_save_proxmox_same_host_omitted_secrets_are_kept(client: TestClient, cfg_path: Path) -> None:
    r = client.put("/api/ui/credentials", json={"proxmox": {"host": "127.0.0.1", "port": 8006, "storage": "ceph"}})
    assert r.status_code == 200
    px = yaml.safe_load(cfg_path.read_text())["proxmox"]
    assert px["storage"] == "ceph"
    assert px["api_token_secret"] == "unused-in-tests"
