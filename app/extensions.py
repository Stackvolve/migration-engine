"""Extension registry: the hook points an optional add-on can replace.

The registry holds the sign-in backend, the authorizer, add-on permissions
and audit sinks. Community uses the defaults: ``SinglePasswordBackend`` (the
UI password plus ``ui.api_tokens``) and ``role_authorizer`` (the admin,
operator and viewer roles), both in ``app.auth``. Loading add-on packages
into the registry comes with the extension seam; the hook names follow
restore-engine's and GuestOS's ``app/extensions.py``.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional, Protocol

_PERMISSION_NAME = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")

log = logging.getLogger("migration-extensions")


# --- hook interfaces -------------------------------------------------------------


@dataclass(frozen=True)
class Principal:
    """The caller of a request, as seen by the authorizer.

    ``kind`` is ``session`` (signed in to the UI) or ``token`` (an API token).
    ``actor`` names the caller in the audit log (``ui-session``,
    ``token:<name>``, or what an auth backend chooses, e.g. ``user:alice``);
    a token's value is never part of it. ``role`` is what the Community
    authorizer reads. ``claims`` carries anything else an auth backend wants
    its authorizer to see; keep it JSON-serializable, because a session
    stores it.
    """

    actor: str
    role: str
    kind: str
    claims: Mapping[str, Any] = field(default_factory=dict, compare=False, hash=False)

    def to_session(self) -> dict[str, Any]:
        return {"actor": self.actor, "role": self.role, "kind": self.kind, "claims": dict(self.claims)}

    @classmethod
    def from_session(cls, data: Any) -> Optional["Principal"]:
        if not isinstance(data, dict) or not data.get("actor"):
            return None
        claims = data.get("claims") if isinstance(data.get("claims"), dict) else {}
        return cls(
            actor=str(data["actor"]),
            role=str(data.get("role") or ""),
            kind=str(data.get("kind") or "session"),
            claims=claims,
        )


Authorizer = Callable[[Principal, str], bool]


class AuthBackend(Protocol):
    """Who can sign in, and how.

    ``login_form`` tells the sign-in page what to show:
    ``{"fields": ["password"], "hint": "...", "sso_url": None}``.
    """

    name: str
    login_form: Mapping[str, Any]

    def authenticate(self, cfg: dict[str, Any], credentials: dict[str, Any]) -> Optional[Principal]:
        """Principal for the submitted sign-in form, or None when it fails.

        Raise ``app.auth.SignInUnavailable`` when sign-in is not configured.
        """

    def token_principal(self, cfg: dict[str, Any], token: str) -> Optional[Principal]:
        """Principal for an ``Authorization: Bearer`` token, or None."""


AuditSink = Callable[[dict[str, Any]], None]


# --- registry --------------------------------------------------------------------


class Registry:
    """What the core asks of add-ons. One instance: ``registry``."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        # None means the Community built-in (resolved lazily, see app.auth).
        self._auth_backend: Optional[AuthBackend] = None
        self._authorizer: Optional[Authorizer] = None
        self.permissions: dict[str, str] = {}
        self.audit_sinks: list[AuditSink] = []

    # --- sign-in -----------------------------------------------------------------
    @property
    def auth_backend(self) -> AuthBackend:
        if self._auth_backend is not None:
            return self._auth_backend
        from app.auth import SinglePasswordBackend

        return SinglePasswordBackend()

    def set_auth_backend(self, backend: AuthBackend) -> None:
        """Replace sign-in (UI form and API tokens). The last call wins."""
        if backend is None:
            raise ValueError("an auth backend is required")
        for method in ("authenticate", "token_principal"):
            if not callable(getattr(backend, method, None)):
                raise ValueError(f"auth backend needs a {method}() method")
        self._auth_backend = backend

    # --- permissions ---------------------------------------------------------------
    @property
    def authorizer(self) -> Authorizer:
        if self._authorizer is not None:
            return self._authorizer
        from app.auth import role_authorizer

        return role_authorizer

    def set_authorizer(self, authorizer: Optional[Authorizer]) -> None:
        """Replace the permission check: ``authorizer(principal, permission) -> bool``.

        ``None`` restores the Community role-based authorizer.
        """
        if authorizer is not None and not callable(authorizer):
            raise ValueError("authorizer must be callable")
        self._authorizer = authorizer

    def add_permission(self, name: str, description: str) -> None:
        """Add a permission for an add-on's own routes, e.g. ``users.manage``.

        Core permissions cannot be redefined.
        """
        from app.auth import PERMISSIONS

        if not isinstance(name, str) or not _PERMISSION_NAME.match(name):
            raise ValueError(f"invalid permission name {name!r}; use dotted lowercase, e.g. users.manage")
        if name in PERMISSIONS:
            raise ValueError(f"{name!r} is a core permission")
        if not str(description or "").strip():
            raise ValueError(f"permission {name!r} needs a description")
        self.permissions[name] = str(description).strip()

    def is_permission(self, name: str) -> bool:
        from app.auth import PERMISSIONS

        return name in PERMISSIONS or name in self.permissions

    def all_permissions(self) -> dict[str, str]:
        from app.auth import PERMISSION_DESCRIPTIONS

        return {**PERMISSION_DESCRIPTIONS, **self.permissions}

    def authorize(self, principal: Optional[Principal], permission: str) -> bool:
        """True when ``principal`` holds ``permission``. Fails closed: no caller,
        an unknown permission, an authorizer error, or any answer but True deny."""
        if principal is None or not self.is_permission(permission):
            return False
        try:
            return self.authorizer(principal, permission) is True
        except Exception:
            log.exception("authorizer failed for %s on %s; denied", principal.actor, permission)
            return False

    # --- audit ---------------------------------------------------------------------
    def add_audit_sink(self, sink: AuditSink) -> None:
        """Call ``sink(entry)`` after each audit entry is stored (e.g. to forward it
        to a SIEM). A sink that raises is logged; it never fails the request."""
        if not callable(sink):
            raise ValueError("audit sink must be callable")
        self.audit_sinks.append(sink)

    def emit_audit(self, entry: dict[str, Any]) -> None:
        for sink in list(self.audit_sinks):
            try:
                sink(dict(entry))
            except Exception:
                log.exception("audit sink %r failed", getattr(sink, "__name__", sink))


registry = Registry()
