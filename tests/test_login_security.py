"""Password hash login, login throttling, gated API docs and /health exposure."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError
from starlette.testclient import TestClient

from app.config_validate import validate_loaded_config
from app.login_security import LoginThrottle, hash_password


def _raw(ui: dict) -> dict:
    return {
        "ui": ui,
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": "h"},
    }


SECRET = "q8Zr1-unique-random-secret-value"


def test_config_accepts_hash_without_plain_password() -> None:
    out = validate_loaded_config(_raw({"password_hash": hash_password("dashboard-pass-1"), "session_secret": SECRET}))
    assert out["ui"]["password_hash"].startswith("scrypt$")
    assert out["ui"]["secure_cookie"] is False


def test_config_requires_some_password() -> None:
    with pytest.raises(ValidationError, match="password_hash"):
        validate_loaded_config(_raw({"session_secret": SECRET}))


def test_config_rejects_malformed_hash() -> None:
    with pytest.raises(ValidationError, match="not a valid hash"):
        validate_loaded_config(_raw({"password_hash": "nope", "session_secret": SECRET}))


@pytest.fixture
def client(main_module: Any) -> TestClient:
    return TestClient(main_module.app)


@pytest.fixture
def small_throttle(ui_module: Any, monkeypatch: pytest.MonkeyPatch) -> LoginThrottle:
    t = LoginThrottle(max_failures=3, window_sec=300)
    monkeypatch.setattr(ui_module, "LOGIN_THROTTLE", t)
    return t


def test_login_throttled_after_repeated_failures(client: TestClient, small_throttle: LoginThrottle) -> None:
    for _ in range(3):
        assert client.post("/api/auth/login", json={"password": "wrong"}).status_code == 401
    r = client.post("/api/auth/login", json={"password": "test-dashboard-secret"})
    assert r.status_code == 429
    assert int(r.headers["Retry-After"]) > 0


def test_login_with_password_hash(
    client: TestClient, ui_module: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "config.yaml"
    cfg = yaml.safe_load(Path(ui_module.CONFIG_PATH).read_text())
    cfg["ui"].pop("password", None)
    cfg["ui"]["password_hash"] = hash_password("hashed-dashboard-pass")
    path.write_text(yaml.safe_dump(cfg))
    monkeypatch.setattr(ui_module, "CONFIG_PATH", path)
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 401
    assert client.post("/api/auth/login", json={"password": "hashed-dashboard-pass"}).status_code == 200


@pytest.mark.parametrize("path", ["/openapi.json", "/docs", "/redoc"])
def test_api_docs_need_sign_in(client: TestClient, path: str) -> None:
    assert client.get(path).status_code in (401, 404)


def test_api_docs_available_when_signed_in(client: TestClient) -> None:
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    r = client.get("/openapi.json")
    assert r.status_code == 200
    assert r.json()["paths"]
    assert client.get("/docs").status_code == 200


class _FakeRedis:
    def ping(self) -> bool:
        return True


def test_health_anonymous_does_not_probe_backends(
    client: TestClient, main_module: Any, ui_module: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    probes: list[str] = []
    monkeypatch.setattr(main_module, "redis_client", lambda: _FakeRedis())
    monkeypatch.setattr(ui_module, "health_proxmox_component", lambda c: probes.append("pve") or {"ok": True})
    monkeypatch.setattr(ui_module, "health_vmware_component", lambda c: probes.append("vc") or {"ok": True})
    main_module._reset_health_cache()
    r = client.get("/health")
    assert r.status_code == 200
    assert set(r.json()["components"]) == {"redis"}
    assert probes == []


def test_health_signed_in_probes_once_then_caches(
    client: TestClient, main_module: Any, ui_module: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    probes: list[str] = []
    monkeypatch.setattr(main_module, "redis_client", lambda: _FakeRedis())
    monkeypatch.setattr(ui_module, "health_proxmox_component", lambda c: probes.append("pve") or {"ok": True, "detail": "x"})
    monkeypatch.setattr(ui_module, "health_vmware_component", lambda c: {"ok": True, "detail": "x", "optional": True})
    main_module._reset_health_cache()
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    for _ in range(4):
        body = client.get("/health").json()
    assert {"config", "redis", "proxmox", "vmware"} <= set(body["components"])
    assert probes == ["pve"]
    main_module._reset_health_cache()
