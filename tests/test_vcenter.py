"""vCenter connections: time limit, placeholder detection, short failure memory."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from pathlib import Path
from typing import Any, Iterator

import pytest
import yaml
from starlette.testclient import TestClient

from app import vcenter
from app.config_validate import validate_loaded_config as validate_config

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "minimal_config.yaml"
REAL = {"host": "vc.lab", "port": 443, "user": "svc-migrate@vsphere.local", "password": "s3cret-pw"}


@pytest.fixture(autouse=True)
def _fresh() -> Iterator[None]:
    vcenter.clear_failures()
    yield
    vcenter.clear_failures()


@pytest.fixture
def silent_server() -> Iterator[int]:
    """A TCP port that accepts connections and never answers (a stuck vCenter)."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    held: list[socket.socket] = []
    stop = threading.Event()

    def _accept() -> None:
        srv.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
                held.append(conn)
            except OSError:
                continue

    t = threading.Thread(target=_accept, daemon=True)
    t.start()
    yield srv.getsockname()[1]
    stop.set()
    t.join(2)
    for c in held:
        c.close()
    srv.close()


class _Recorder:
    def __init__(self, fail: bool = False) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail

    def __call__(self, **kwargs: Any) -> object:
        self.calls.append(kwargs)
        if self.fail:
            raise OSError("connection refused")
        return object()


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()
    monkeypatch.setattr(vcenter, "SmartConnect", rec)
    monkeypatch.setattr(vcenter, "Disconnect", lambda si: None)
    return rec


@pytest.mark.parametrize(
    "vc, expected",
    [
        (REAL, True),
        ({**REAL, "password": "CHANGE_ME"}, False),
        ({**REAL, "user": "user@example.local"}, False),
        ({**REAL, "host": ""}, False),
        ({**REAL, "password": "  "}, False),
        ({}, False),
        (None, False),
    ],
)
def test_is_configured(vc: Any, expected: bool) -> None:
    assert vcenter.is_configured(vc) is expected


def test_example_config_vmware_section_is_not_configured() -> None:
    example = yaml.safe_load((FIXTURE.parent.parent.parent / "config.docker.example.yaml").read_text())
    assert vcenter.is_configured(example["vmware"]) is False


def test_timeout_reaches_pyvmomi(recorder: _Recorder) -> None:
    with vcenter.connect(REAL):
        pass
    with vcenter.connect({**REAL, "timeout_sec": 7}):
        pass
    with vcenter.connect({**REAL, "timeout_sec": 1}):
        pass
    assert [c["httpConnectionTimeout"] for c in recorder.calls] == [15, 7, 3]


def test_config_accepts_timeout_and_rejects_too_small() -> None:
    cfg = yaml.safe_load(FIXTURE.read_text())
    cfg["vmware"]["timeout_sec"] = 20
    assert validate_config(cfg)["vmware"]["timeout_sec"] == 20
    cfg["vmware"]["timeout_sec"] = 1
    with pytest.raises(Exception, match="timeout_sec"):
        validate_config(cfg)


def test_stuck_vcenter_fails_within_timeout(silent_server: int) -> None:
    vc = {"host": "127.0.0.1", "port": silent_server, "user": "u", "password": "p", "insecure": True, "timeout_sec": 3}
    start = time.monotonic()
    with pytest.raises(vcenter.VCenterError, match="did not answer within 3 s"):
        with vcenter.connect(vc):
            pass
    # pyVmomi may retry once; either way far below the OS's ~75 s TCP wait.
    assert time.monotonic() - start < 15


def test_failure_is_remembered_for_background_views(monkeypatch: pytest.MonkeyPatch) -> None:
    rec = _Recorder(fail=True)
    monkeypatch.setattr(vcenter, "SmartConnect", rec)
    with pytest.raises(vcenter.VCenterError):
        with vcenter.connect(REAL):
            pass
    assert len(rec.calls) == 1

    # Background view: skipped at once, no new connect.
    with pytest.raises(vcenter.VCenterUnavailable, match="retrying in under"):
        with vcenter.connect(REAL, skip_recent_failure=True):
            pass
    assert len(rec.calls) == 1

    # Explicit action (Test button, enqueue): always tries again.
    with pytest.raises(vcenter.VCenterError):
        with vcenter.connect(REAL):
            pass
    assert len(rec.calls) == 2

    # New credentials are tried at once, even by background views.
    with pytest.raises(vcenter.VCenterError):
        with vcenter.connect({**REAL, "password": "new-pw"}, skip_recent_failure=True):
            pass
    assert len(rec.calls) == 3


def test_failure_memory_expires_and_success_clears(monkeypatch: pytest.MonkeyPatch) -> None:
    rec = _Recorder(fail=True)
    monkeypatch.setattr(vcenter, "SmartConnect", rec)
    monkeypatch.setattr(vcenter, "Disconnect", lambda si: None)
    with pytest.raises(vcenter.VCenterError):
        with vcenter.connect(REAL):
            pass
    assert vcenter.recent_failure(REAL) is not None

    now = time.monotonic()
    monkeypatch.setattr(vcenter.time, "monotonic", lambda: now + vcenter.FAILURE_SKIP_SEC + 1)
    assert vcenter.recent_failure(REAL) is None

    monkeypatch.setattr(vcenter.time, "monotonic", lambda: now)
    with pytest.raises(vcenter.VCenterError):
        with vcenter.connect(REAL):
            pass
    rec.fail = False
    with vcenter.connect(REAL):
        pass
    assert vcenter.recent_failure(REAL) is None


def test_failure_message_has_no_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(vcenter, "SmartConnect", _Recorder(fail=True))
    with pytest.raises(vcenter.VCenterError) as info:
        with vcenter.connect(REAL):
            pass
    assert REAL["password"] not in str(info.value)
    assert REAL["password"] not in (vcenter.recent_failure(REAL) or "")


def test_health_uses_failure_memory(monkeypatch: pytest.MonkeyPatch, ui_module: Any) -> None:
    rec = _Recorder(fail=True)
    monkeypatch.setattr(vcenter, "SmartConnect", rec)
    cfg = {"vmware": dict(REAL)}
    first = ui_module.health_vmware_component(cfg)
    second = ui_module.health_vmware_component(cfg)
    assert first["ok"] is False and second["ok"] is False
    assert len(rec.calls) == 1
    assert "retrying in under" in second["detail"]


def test_placeholder_vmware_is_never_contacted(monkeypatch: pytest.MonkeyPatch, ui_module: Any) -> None:
    rec = _Recorder(fail=True)
    monkeypatch.setattr(vcenter, "SmartConnect", rec)
    cfg = {"vmware": {"host": "10.0.0.1", "user": "user@example.local", "password": "CHANGE_ME"}}
    assert ui_module.health_vmware_component(cfg)["detail"] == "not configured (optional)"
    assert rec.calls == []


def test_vcenter_error_maps_to_503(main_module: Any) -> None:
    handler = main_module.app.exception_handlers[vcenter.VCenterError]
    resp = asyncio.run(handler(None, vcenter.VCenterError("vCenter vc.lab did not answer within 15 s")))
    assert resp.status_code == 503
    assert json.loads(resp.body) == {"detail": "vCenter vc.lab did not answer within 15 s"}


def test_test_button_returns_within_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, main_module: Any, silent_server: int
) -> None:
    from app.extensions import registry

    cfg = yaml.safe_load(FIXTURE.read_text())
    token = "t" * 8 + "Q9xZ" * 6
    cfg["ui"]["api_tokens"] = [{"name": "admin-bot", "token": token, "role": "admin"}]
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(cfg))
    monkeypatch.setattr(main_module, "CONFIG_PATH", path)
    monkeypatch.setattr(main_module.ui_module, "CONFIG_PATH", path)
    registry.reset()
    try:
        client = TestClient(main_module.app)
        body = {"host": "127.0.0.1", "port": silent_server, "user": "u", "password": "p", "insecure": True}
        # Saved timeout applies to the test as well.
        cfg["vmware"]["timeout_sec"] = 3
        path.write_text(yaml.safe_dump(cfg))
        start = time.monotonic()
        r = client.post("/api/ui/test/vmware", json=body, headers={"Authorization": f"Bearer {token}"})
        assert r.status_code == 200, r.text
        assert r.json()["ok"] is False
        assert "did not answer within 3 s" in r.json()["message"]
        assert time.monotonic() - start < 15
    finally:
        registry.reset()
