"""vCenter connections with a time limit.

Without a limit, an unreachable vCenter (wrong address, firewall) makes every
call wait for the operating system's TCP timeout, about 75 seconds, and the
dashboard button that started it looks frozen.

- ``vmware.timeout_sec`` (default 15) bounds the connect and each read.
- Values left from the example config (``CHANGE_ME``, ``user@example.local``)
  do not count as configured, so an untouched config never tries vCenter.
- After a failed connect, background views (VM list, /health) skip vCenter
  for ``FAILURE_SKIP_SEC`` instead of waiting again on every refresh.
  Explicit actions (Test, onboarding check, enqueue) always try again.
"""

from __future__ import annotations

import hashlib
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator

import pyVim.connect as _pyvim_connect
from pyVim.connect import Disconnect, SmartConnect

from app.config_validate import is_placeholder

DEFAULT_TIMEOUT_SEC = 15
FAILURE_SKIP_SEC = 60

_lock = threading.Lock()
# connection key -> (monotonic time until which to skip, error message)
_failures: dict[str, tuple[float, str]] = {}


# SmartConnect first asks the server which API versions it speaks, over its
# own HTTP(S) connection that ignores httpConnectionTimeout (pyVmomi 9.1).
# A host that accepts TCP but never answers TLS would hang there forever.
# Probe connections opened without a timeout take the limit of the connect()
# call on the same thread; nothing else in pyVim.connect opens connections.
_probe = threading.local()


def _with_probe_timeout(base: type) -> type:
    class _Bounded(base):  # type: ignore[misc, valid-type]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            limit = getattr(_probe, "timeout", None)
            if limit and "timeout" not in kwargs:
                kwargs["timeout"] = limit
            super().__init__(*args, **kwargs)

    _Bounded.__name__ = base.__name__
    _Bounded._stackvolve_bounded = True  # type: ignore[attr-defined]
    return _Bounded


for _name in ("HTTPSConnection", "HTTPConnection"):
    _cls = getattr(_pyvim_connect, _name)
    if not getattr(_cls, "_stackvolve_bounded", False):
        setattr(_pyvim_connect, _name, _with_probe_timeout(_cls))


class VCenterError(ConnectionError):
    """vCenter could not be reached or refused the login; the API answers 503."""


class VCenterUnavailable(VCenterError):
    """A recent connect to this vCenter failed; it is skipped for a short while."""


def is_configured(vc: dict[str, Any] | None) -> bool:
    """True when host, user and password are set and are not example placeholders."""
    vc = vc or {}
    host, user, pwd = (str(vc.get(k) or "").strip() for k in ("host", "user", "password"))
    if not (host and user and pwd):
        return False
    return not (is_placeholder(user) or is_placeholder(pwd))


def timeout_sec(vc: dict[str, Any] | None) -> int:
    try:
        value = int((vc or {}).get("timeout_sec") or DEFAULT_TIMEOUT_SEC)
    except (TypeError, ValueError):
        return DEFAULT_TIMEOUT_SEC
    return max(3, min(value, 600))


def _key(vc: dict[str, Any]) -> str:
    # The password is part of the key so new credentials are tried at once;
    # only a digest is kept, in memory.
    raw = "\0".join(str(vc.get(k) or "") for k in ("host", "port", "user", "password"))
    return hashlib.sha256(raw.encode()).hexdigest()


def recent_failure(vc: dict[str, Any]) -> str | None:
    """The error of a failed connect within the last FAILURE_SKIP_SEC, if any."""
    with _lock:
        entry = _failures.get(_key(vc))
        if entry is None:
            return None
        until, msg = entry
        if time.monotonic() >= until:
            _failures.pop(_key(vc), None)
            return None
        return msg


def clear_failures() -> None:
    with _lock:
        _failures.clear()


def _short_error(exc: BaseException, host: str, timeout: int) -> str:
    text = str(exc) or exc.__class__.__name__
    if isinstance(exc, TimeoutError) or "timed out" in text.lower():
        return f"vCenter {host} did not answer within {timeout} s (check vmware.host and the network)"
    return f"vCenter {host}: {text}"


@contextmanager
def connect(vc: dict[str, Any], *, skip_recent_failure: bool = False) -> Iterator[Any]:
    """Yield a vCenter service instance; raises within ``timeout_sec`` if unreachable.

    ``skip_recent_failure`` raises ``VCenterUnavailable`` right away when the
    last connect to the same vCenter failed less than FAILURE_SKIP_SEC ago.
    """
    host = str(vc.get("host") or "")
    limit = timeout_sec(vc)
    if skip_recent_failure:
        recent = recent_failure(vc)
        if recent is not None:
            raise VCenterUnavailable(f"{recent} (retrying in under {FAILURE_SKIP_SEC} s)")
    _probe.timeout = limit
    try:
        si = SmartConnect(
            host=host,
            user=vc["user"],
            pwd=vc["password"],
            port=int(vc.get("port", 443)),
            disableSslCertValidation=bool(vc.get("insecure", False)),
            httpConnectionTimeout=limit,
        )
    except Exception as exc:
        msg = _short_error(exc, host, limit)
        with _lock:
            _failures[_key(vc)] = (time.monotonic() + FAILURE_SKIP_SEC, msg)
        raise VCenterError(msg) from exc
    finally:
        _probe.timeout = None
    with _lock:
        _failures.pop(_key(vc), None)
    try:
        yield si
    finally:
        try:
            Disconnect(si)
        except Exception:
            pass
