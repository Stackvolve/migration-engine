"""
Validate ``config.yaml`` after YAML load so typos and missing required keys fail at startup.

Used by the API process, the worker, and the dashboard credential loader. Unknown top-level keys
are ignored; unknown keys under ``proxmox``, ``vmware``, and ``worker`` are preserved.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.login_security import is_password_hash

# Text that marks a value copied from an example config. Example values are
# public, so a session secret built from one lets anyone forge a login cookie.
_PLACEHOLDER_MARKERS = ("change-me", "changeme", "change_me", "replace-me", "example")


def is_placeholder(value: str) -> bool:
    lowered = (value or "").strip().lower()
    return any(marker in lowered for marker in _PLACEHOLDER_MARKERS)


class ApiTokenConfig(BaseModel):
    """One ``ui.api_tokens`` entry: callers send ``Authorization: Bearer <token>``."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_.@-]+$")
    token: str = Field(min_length=24, max_length=4096)
    role: Literal["admin", "operator", "viewer"] = "operator"

    @field_validator("token")
    @classmethod
    def _token_not_placeholder(cls, value: str) -> str:
        if is_placeholder(value) or value != value.strip():
            raise ValueError(
                "ui.api_tokens token is a placeholder or has surrounding spaces; generate one with "
                'python -c "import secrets; print(secrets.token_urlsafe(32))"'
            )
        return value


class UiConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    password: str = Field(default="", description="Dashboard password in plain text (prefer password_hash)")
    password_hash: str = Field(default="", description="scrypt hash from scripts/hash-password.py")
    secure_cookie: bool = Field(default=False, description="Mark the session cookie Secure (HTTPS only)")
    session_secret: str = Field(
        min_length=16,
        max_length=4096,
        description="Secret for signed browser sessions (use a long random string)",
    )

    api_tokens: list[ApiTokenConfig] = Field(
        default_factory=list, description="API tokens for scripts and agents (name, token, role)"
    )

    @field_validator("api_tokens")
    @classmethod
    def _tokens_unique(cls, value: list[ApiTokenConfig]) -> list[ApiTokenConfig]:
        names = [t.name for t in value]
        if len(set(names)) != len(names):
            raise ValueError("ui.api_tokens names must be unique (the name is what the audit log shows)")
        if len({t.token for t in value}) != len(value):
            raise ValueError("ui.api_tokens tokens must be unique")
        return value

    @field_validator("session_secret")
    @classmethod
    def _secret_not_placeholder(cls, value: str) -> str:
        if is_placeholder(value):
            raise ValueError(
                "ui.session_secret is still a placeholder from the example config; set a unique "
                'random value, e.g. python -c "import secrets; print(secrets.token_urlsafe(48))"'
            )
        return value

    @field_validator("password")
    @classmethod
    def _password_not_placeholder(cls, value: str) -> str:
        if is_placeholder(value):
            raise ValueError("ui.password is still a placeholder from the example config; set your own password")
        return value

    @field_validator("password_hash")
    @classmethod
    def _hash_well_formed(cls, value: str) -> str:
        if value.strip() and not is_password_hash(value):
            raise ValueError("ui.password_hash is not a valid hash; generate one with: python scripts/hash-password.py")
        return value.strip()

    @model_validator(mode="after")
    def _has_a_password(self) -> "UiConfig":
        if not self.password and not self.password_hash:
            raise ValueError("set ui.password_hash (python scripts/hash-password.py) or ui.password")
        return self


class RedisConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    url: str = Field(min_length=1)
    queue_key: str = Field(min_length=1)
    job_key_prefix: str = Field(min_length=1)
    job_log_suffix: str = Field(min_length=1, default=":log")


class VmwareConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    host: str = ""
    port: int = 443
    user: str = ""
    password: str = ""
    insecure: bool = False
    # Seconds to wait for vCenter to connect and for each reply (app.vcenter).
    timeout_sec: int = Field(default=15, ge=3, le=600)


class ProxmoxConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    host: str = Field(min_length=1)
    port: int = Field(default=8006, ge=1, le=65535)
    api_timeout_sec: int = Field(default=30, ge=5, le=600)
    verify_ssl: bool = False
    default_node: str = ""
    api_token_id: str = ""
    api_token_secret: str = ""
    user: str = ""
    password: str = ""


class WorkerConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    max_concurrent_imports_per_esxi_storage: int = Field(default=1, ge=1, le=256)
    job_thread_pool_size: int = Field(default=24, ge=1, le=4096)
    # Jobs a crashed worker was running: queue them again where safe (resume) or fail them.
    on_restart: Literal["resume", "fail"] = "resume"
    # How long a job claim or import permit lasts without renewal by its worker.
    claim_lease_sec: int = Field(default=90, ge=15, le=3600)
    # DRIVER_CHECK passes once qemu-guest-agent answers; then wait this long for
    # an IPv4 and continue without one (app.worker._wait_guest_agent).
    guest_agent_ipv4_grace_sec: int = Field(default=120, ge=0, le=86400)
    # true: no IPv4 before guest_agent_ip_timeout_sec fails the job (the 2.x rule).
    require_guest_ipv4: bool = False
    # Stopped or interrupted import: wait this long for the Proxmox import task to end
    # before freeing the ESXi import permit anyway (app.worker.stop_vm_import_tasks).
    import_task_stop_wait_sec: int = Field(default=600, ge=0, le=86400)


class MigrationEngineConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    ui: UiConfig
    redis: RedisConfig
    proxmox: ProxmoxConfig
    vmware: VmwareConfig = Field(default_factory=VmwareConfig)
    worker: WorkerConfig = Field(default_factory=WorkerConfig)


def validate_loaded_config(data: Any) -> dict[str, Any]:
    """
    Parse and validate a config mapping loaded from YAML.

    :raises pydantic.ValidationError: on invalid structure or out-of-range values
    :returns: A plain dict suitable for existing code paths (nested dicts, extra proxmox/worker keys)
    """
    if not isinstance(data, dict):
        raise TypeError(f"config root must be a mapping, got {type(data).__name__}")
    merged: dict[str, Any] = dict(data)
    # Drop removed top-level sections if present in older config.yaml files.
    merged.pop("winrm", None)
    merged.pop("horizon", None)
    if "worker" not in merged or merged["worker"] is None:
        merged["worker"] = {}
    if "vmware" not in merged or merged["vmware"] is None:
        merged["vmware"] = {}
    model = MigrationEngineConfig.model_validate(merged)
    return model.model_dump(mode="python")
