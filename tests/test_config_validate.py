from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.config_validate import validate_loaded_config


def test_validate_minimal_fixture_structure() -> None:
    """Fixture used by pytest must stay valid after schema changes."""
    raw = {
        "ui": {
            "password": "x",
            "session_secret": "1234567890123456",
        },
        "redis": {
            "url": "redis://127.0.0.1:6379/0",
            "queue_key": "q",
            "job_key_prefix": "j:",
            "job_log_suffix": ":log",
        },
        "proxmox": {"host": "127.0.0.1"},
        "vmware": {},
        "worker": {},
    }
    out = validate_loaded_config(raw)
    assert out["redis"]["url"] == "redis://127.0.0.1:6379/0"
    assert "winrm" not in out
    assert "horizon" not in out


def test_validate_rejects_short_session_secret() -> None:
    raw = {
        "ui": {"password": "p", "session_secret": "short"},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": "h"},
    }
    with pytest.raises(ValidationError):
        validate_loaded_config(raw)


def test_validate_preserves_unknown_top_level_keys() -> None:
    raw = {
        "ui": {"password": "p", "session_secret": "1234567890123456"},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": "h"},
        "future_feature_flag": {"x": 1},
    }
    out = validate_loaded_config(raw)
    assert out.get("future_feature_flag") == {"x": 1}


def test_validate_strips_removed_winrm_horizon_sections() -> None:
    raw = {
        "ui": {"password": "p", "session_secret": "1234567890123456"},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": "h"},
        "winrm": {"port": 5985},
        "horizon": {"powershell_script": "Write-Host hi"},
    }
    out = validate_loaded_config(raw)
    assert "winrm" not in out
    assert "horizon" not in out


def test_validate_rejects_empty_proxmox_host() -> None:
    raw = {
        "ui": {"password": "p", "session_secret": "1234567890123456"},
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": ""},
    }
    with pytest.raises(ValidationError):
        validate_loaded_config(raw)


def _raw(ui: dict) -> dict:
    return {
        "ui": ui,
        "redis": {"url": "redis://x", "queue_key": "q", "job_key_prefix": "j:", "job_log_suffix": ":log"},
        "proxmox": {"host": "h"},
    }


def test_validate_rejects_example_config_placeholders() -> None:
    """The shipped example config must never start: its secret is public."""
    from pathlib import Path

    import yaml

    example = Path(__file__).resolve().parent.parent / "config.docker.example.yaml"
    with pytest.raises(ValidationError, match="placeholder"):
        validate_loaded_config(yaml.safe_load(example.read_text(encoding="utf-8")))


@pytest.mark.parametrize(
    "secret",
    [
        "change-me-use-a-long-random-string-at-least-32-chars",
        "CHANGEME-CHANGEME-CHANGEME",
        "replace-me-with-a-random-value",
    ],
)
def test_validate_rejects_placeholder_session_secret(secret: str) -> None:
    with pytest.raises(ValidationError, match="session_secret"):
        validate_loaded_config(_raw({"password": "real-password", "session_secret": secret}))


def test_validate_rejects_placeholder_password() -> None:
    with pytest.raises(ValidationError, match="ui.password"):
        validate_loaded_config(_raw({"password": "change-me-dashboard", "session_secret": "q8Zr1-unique-random-secret"}))
