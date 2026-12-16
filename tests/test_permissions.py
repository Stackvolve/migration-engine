"""API tokens, roles, per-route permissions and the audit log."""

from __future__ import annotations

import secrets
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import fakeredis
import pytest
import yaml
from fastapi.routing import APIRoute
from starlette.testclient import TestClient

from app import audit, auth, jobstore
from app.extensions import Principal, registry

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "minimal_config.yaml"

# Routes anyone may call: sign-in, liveness, version, the page itself.
PUBLIC = {
    ("GET", "/"),
    ("GET", "/version"),
    ("GET", "/health"),
    ("GET", "/api/auth/status"),
    ("GET", "/api/auth/gate"),
    ("POST", "/api/auth/login"),
    ("POST", "/api/auth/logout"),
}


@pytest.fixture
def tokens() -> dict[str, str]:
    return {role: secrets.token_urlsafe(32) for role in ("admin", "operator", "viewer")}


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, main_module: Any, tokens: dict[str, str]) -> Any:
    cfg = yaml.safe_load(FIXTURE.read_text())
    cfg["ui"]["api_tokens"] = [{"name": f"{role}-bot", "token": t, "role": role} for role, t in tokens.items()]
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(cfg))
    monkeypatch.setattr(main_module, "CONFIG_PATH", path)
    monkeypatch.setattr(main_module.ui_module, "CONFIG_PATH", path)
    r = fakeredis.FakeStrictRedis(decode_responses=True)
    monkeypatch.setattr(main_module, "redis_client", lambda: r)
    registry.reset()
    yield TestClient(main_module.app), path
    registry.reset()


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _seed(job_id: str, state: str = "FAILED") -> None:
    jobstore.update_fields(
        {},
        job_id,
        {
            "job_id": job_id,
            "state": state,
            "vm_name": f"vm-{job_id}",
            "proxmox_vmid": "3501",
            "proxmox_node": "pve",
            "vmdk_path_on_node": "store:dc/ds/x/x.vmdk",
            "created_at": "2026-12-01T00:00:00+00:00",
            "updated_at": "2026-12-01T00:00:00+00:00",
        },
    )


# --- every route declares a permission ---------------------------------------


def test_every_protected_route_declares_a_known_permission(main_module: Any) -> None:
    missing = []
    for route in main_module.app.routes:
        if not isinstance(route, APIRoute):
            continue
        for method in route.methods - {"HEAD", "OPTIONS"}:
            if (method, route.path) in PUBLIC:
                continue
            perm = auth.route_permission(route.dependencies)
            if perm is None:
                missing.append(f"{method} {route.path}")
            else:
                assert registry.is_permission(perm), (route.path, perm)
    assert missing == []


def test_roles_hold_the_documented_permissions() -> None:
    assert auth.ROLE_PERMISSIONS["admin"] == frozenset(auth.PERMISSIONS)
    assert auth.SETTINGS_EDIT not in auth.ROLE_PERMISSIONS["operator"]
    assert auth.MIGRATE_RUN in auth.ROLE_PERMISSIONS["operator"]
    assert auth.ROLE_PERMISSIONS["viewer"] == {auth.VIEW, auth.AUDIT_VIEW, auth.SETTINGS_VIEW}


# --- tokens and roles --------------------------------------------------------


def test_requests_without_a_valid_caller_get_401(env: Any) -> None:
    client, _path = env
    assert client.get("/jobs").status_code == 401
    assert client.get("/jobs", headers=_bearer("x" * 40)).status_code == 401
    assert client.get("/jobs", headers={"Authorization": "Basic abc"}).status_code == 401
    assert client.get("/docs").status_code == 401


def test_viewer_reads_but_cannot_change(env: Any, tokens: dict[str, str]) -> None:
    client, _path = env
    _seed("j1", "IMPORTING")
    h = _bearer(tokens["viewer"])
    assert client.get("/jobs", headers=h).status_code == 200
    assert client.get("/jobs/j1/log", headers=h).status_code == 200
    assert client.get("/audit", headers=h).status_code == 200
    got = client.get("/api/ui/credentials", headers=h)
    assert got.status_code == 200 and got.json()["proxmox"]["api_token_secret"] == "********"
    stop = client.post("/jobs/j1/stop", headers=h)
    assert stop.status_code == 403 and "migrate.run" in stop.json()["detail"]
    assert client.put("/api/ui/credentials", headers=h, json={}).status_code == 403
    assert jobstore.get_field({}, "j1", "cancel_requested") is None


def test_operator_runs_migrations_but_cannot_edit_settings(env: Any, tokens: dict[str, str]) -> None:
    client, _path = env
    _seed("j1", "IMPORTING")
    h = _bearer(tokens["operator"])
    assert client.post("/jobs/j1/stop", headers=h).status_code == 200
    assert jobstore.get_field({}, "j1", "cancel_requested") == "1"
    assert client.put("/api/ui/credentials", headers=h, json={"proxmox": {"default_node": "pve2"}}).status_code == 403
    assert client.post("/api/ui/test/proxmox", headers=h, json={}).status_code == 403


def test_admin_token_edits_settings_and_tokens_survive_the_save(env: Any, tokens: dict[str, str]) -> None:
    client, path = env
    h = _bearer(tokens["admin"])
    assert client.put("/api/ui/credentials", headers=h, json={"proxmox": {"default_node": "pve2"}}).status_code == 200
    saved = yaml.safe_load(path.read_text())
    assert saved["proxmox"]["default_node"] == "pve2"
    # Saving settings rewrites the file; the tokens must still be there.
    assert {t["name"] for t in saved["ui"]["api_tokens"]} == {"admin-bot", "operator-bot", "viewer-bot"}
    assert client.get("/jobs", headers=_bearer(tokens["viewer"])).status_code == 200


def test_ui_session_is_admin_and_status_lists_its_permissions(env: Any) -> None:
    client, _path = env
    anon = client.get("/api/auth/status").json()
    assert anon["authenticated"] is False and "permissions" not in anon
    assert anon["login"]["fields"] == ["password"]
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    st = client.get("/api/auth/status").json()
    assert st["authenticated"] is True and st["actor"] == "ui-session"
    assert st["permissions"] == sorted(auth.PERMISSIONS)


def test_sessions_signed_before_principals_still_work() -> None:
    request = MagicMock()
    request.session = {"ui_authenticated": True}
    assert auth.session_principal(request) == auth.UI_SESSION
    request.session = {}
    assert auth.session_principal(request) is None


def test_health_details_need_view(env: Any, tokens: dict[str, str], main_module: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client, _path = env
    monkeypatch.setattr(main_module, "_full_health", lambda: {"status": "ok", "components": {"config": {"ok": True}}})
    main_module._health_cache.update(at=0.0, body=None)
    anon = client.get("/health").json()
    assert anon["detail"] == "sign in for component details"
    detail = client.get("/health", headers=_bearer(tokens["viewer"])).json()
    assert "config" in detail["components"]


# --- the authorizer hook -----------------------------------------------------


def test_a_replaced_authorizer_decides_and_failures_deny(env: Any, tokens: dict[str, str]) -> None:
    client, _path = env
    h = _bearer(tokens["admin"])
    registry.set_authorizer(lambda principal, permission: permission == auth.VIEW)
    assert client.get("/jobs", headers=h).status_code == 200
    assert client.get("/audit", headers=h).status_code == 403

    def broken(principal: Principal, permission: str) -> bool:
        raise RuntimeError("directory down")

    registry.set_authorizer(broken)
    assert client.get("/jobs", headers=h).status_code == 403
    registry.set_authorizer(lambda principal, permission: "yes")  # only True grants
    assert client.get("/jobs", headers=h).status_code == 403
    registry.set_authorizer(None)
    assert client.get("/audit", headers=h).status_code == 200


def test_permissions_are_validated() -> None:
    with pytest.raises(ValueError):
        auth.requires("no.such.permission")
    with pytest.raises(ValueError):
        registry.add_permission(auth.VIEW, "core")
    with pytest.raises(ValueError):
        registry.add_permission("Bad Name", "x")
    registry.add_permission("reports.export", "Export reports")
    try:
        assert auth.requires("reports.export").permission == "reports.export"  # type: ignore[attr-defined]
        assert auth.granted(auth.UI_SESSION)[-1] == "view"
        assert "reports.export" not in auth.granted(auth.UI_SESSION)
    finally:
        registry.reset()


# --- audit log ---------------------------------------------------------------


def test_actions_are_audited_with_the_caller_and_no_secrets(env: Any, tokens: dict[str, str]) -> None:
    client, _path = env
    _seed("j1", "IMPORTING")
    seen: list[dict[str, Any]] = []
    registry.add_audit_sink(seen.append)
    assert client.post("/jobs/j1/stop", headers=_bearer(tokens["operator"])).status_code == 200
    secret = secrets.token_urlsafe(16)
    assert (
        client.put(
            "/api/ui/credentials",
            headers=_bearer(tokens["admin"]),
            json={"proxmox": {"default_node": "pve2", "api_token_secret": secret, "port": 8006, "host": "127.0.0.1"}},
        ).status_code
        == 200
    )
    items = client.get("/audit", headers=_bearer(tokens["viewer"])).json()["items"]
    assert [(i["action"], i["actor"]) for i in items] == [
        ("settings.credentials", "token:admin-bot"),
        ("job.stop", "token:operator-bot"),
    ]
    assert items[1]["detail"] == {"job_id": "j1", "state": "IMPORTING"}
    assert items[0]["detail"] == {"changed": {"proxmox": ["api_token_secret", "default_node"]}}
    assert secret not in str(items) and tokens["admin"] not in str(items)
    assert [e["action"] for e in seen] == ["job.stop", "settings.credentials"]


def test_create_job_is_audited_for_a_ui_session(env: Any, main_module: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client, _path = env
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: MagicMock())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda prox: set())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_on_node", lambda prox, node: set())
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)
    monkeypatch.setattr(
        main_module.ui_module,
        "resolve_guest_import_hints",
        lambda cfg, node, names: {n: {"firmware": "uefi", "guest_profile": "windows", "enable_vtpm_suggested": True, "source": "test"} for n in names},
    )
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    resp = client.post(
        "/jobs",
        json={"vm_name": "Web01", "proxmox_vmid": 4100, "vmdk_path_on_node": "sh12:dc/ds/Web01/Web01.vmdk"},
    )
    assert resp.status_code == 200, resp.text
    entry = audit.list_audit({}, limit=1)[0]
    assert entry["action"] == "job.create" and entry["actor"] == "ui-session"
    assert entry["detail"] == {"job_id": resp.json()["job_id"], "vm_name": "Web01", "proxmox_vmid": 4100}


def test_audit_log_keeps_the_newest_entries() -> None:
    cfg = {"worker": {"audit_retain": 100}}
    for i in range(105):
        audit.append_audit(cfg, action=f"a{i}", actor="t")
    items = audit.list_audit(cfg, limit=500)
    assert len(items) == 100 and items[0]["action"] == "a104"


# --- config ------------------------------------------------------------------


@pytest.mark.parametrize(
    "entry, message",
    [
        ({"name": "bot", "token": "short"}, "at least 24"),
        ({"name": "bot", "token": "change-me-" + "x" * 30}, "placeholder"),
        ({"name": "bot", "token": "y" * 32, "role": "veiwer"}, "role"),
        ({"name": "has space", "token": "y" * 32}, "name"),
        ({"name": "bot", "token": "y" * 32, "extra": 1}, "extra"),
    ],
)
def test_config_rejects_bad_tokens(entry: dict[str, Any], message: str) -> None:
    from pydantic import ValidationError

    from app.config_validate import validate_loaded_config

    cfg = yaml.safe_load(FIXTURE.read_text())
    cfg["ui"]["api_tokens"] = [entry]
    with pytest.raises(ValidationError, match=message):
        validate_loaded_config(cfg)


def test_config_rejects_duplicate_token_names_and_values() -> None:
    from pydantic import ValidationError

    from app.config_validate import validate_loaded_config

    cfg = yaml.safe_load(FIXTURE.read_text())
    cfg["ui"]["api_tokens"] = [{"name": "a", "token": "y" * 32}, {"name": "a", "token": "z" * 32}]
    with pytest.raises(ValidationError, match="names must be unique"):
        validate_loaded_config(cfg)
    cfg["ui"]["api_tokens"] = [{"name": "a", "token": "y" * 32}, {"name": "b", "token": "y" * 32}]
    with pytest.raises(ValidationError, match="tokens must be unique"):
        validate_loaded_config(cfg)
