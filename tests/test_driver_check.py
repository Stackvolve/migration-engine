"""DRIVER_CHECK: the guest agent answering passes; an IPv4 is waited for briefly."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from app import worker
from app.config_validate import validate_loaded_config

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "minimal_config.yaml"

NO_IP = {
    "result": [
        {"name": "lo", "ip-addresses": [{"ip-address-type": "ipv4", "ip-address": "127.0.0.1"}]},
        {"name": "enp6s18", "hardware-address": "bc:24:11:c9:3e:92"},
    ]
}
WITH_IP = {
    "result": [
        {"name": "lo", "ip-addresses": [{"ip-address-type": "ipv4", "ip-address": "127.0.0.1"}]},
        {"name": "enp6s18", "ip-addresses": [{"ip-address-type": "ipv4", "ip-address": "10.1.2.3"}]},
    ]
}

# Windows guest whose new NIC got no DHCP lease: only a self-assigned address.
WINDOWS_APIPA = {
    "result": [
        {
            "name": "Ethernet 2",
            "ip-addresses": [
                {"ip-address-type": "ipv6", "ip-address": "fe80::1c2d:3e4f:5a6b:7c8d"},
                {"ip-address-type": "ipv4", "ip-address": "169.254.184.81"},
            ],
        },
        {
            "name": "Loopback Pseudo-Interface 1",
            "ip-addresses": [{"ip-address-type": "ipv4", "ip-address": "127.0.0.1"}],
        },
    ]
}


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def sleep(self, sec: float) -> None:
        self.t += sec


class FakeProxmox:
    """Answers network-get-interfaces from a script; an Exception entry is raised."""

    def __init__(self, script: list[Any], then: Any) -> None:
        self.script = list(script)
        self.then = then
        self.calls = 0

    def nodes(self, _node: str) -> "FakeProxmox":
        return self

    def qemu(self, _vmid: int) -> "FakeProxmox":
        return self

    def agent(self, _cmd: str) -> "FakeProxmox":
        return self

    def get(self) -> Any:
        self.calls += 1
        item = self.script.pop(0) if self.script else self.then
        if isinstance(item, Exception):
            raise item
        return item


@pytest.fixture
def logs(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    monkeypatch.setattr(worker, "append_log", lambda r, cfg, job_id, level, stage, msg, *a: out.append((level, msg)))
    monkeypatch.setattr(worker, "check_job_cancelled", lambda *a, **k: None)
    return out


def _cfg(**worker_cfg: Any) -> dict[str, Any]:
    base = {"guest_agent_poll_interval_sec": 5, "guest_agent_ip_timeout_sec": 1800}
    base.update(worker_cfg)
    return {"worker": base}


def _wait(cfg: dict[str, Any], px: FakeProxmox, clock: Clock) -> str | None:
    return worker._wait_guest_agent(None, cfg, "j1", "DRIVER_CHECK", px, "pve", 9005, clock=clock, sleep=clock.sleep)


def not_running() -> Exception:
    return RuntimeError("500 Internal Server Error: QEMU guest agent is not running")


def test_returns_ip_when_agent_reports_one(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([not_running(), not_running(), NO_IP], then=WITH_IP)
    assert _wait(_cfg(), px, clock) == "10.1.2.3"
    # The same error is logged once, not on every poll.
    assert [m for _, m in logs if "not answering" in m] == [
        "guest agent not answering yet: 500 Internal Server Error: QEMU guest agent is not running"
    ]
    assert any("guest agent is up; waiting up to 120 s" in m for _, m in logs)


def test_agent_up_without_ipv4_continues_after_grace(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([not_running()], then=NO_IP)
    start = clock.t
    assert _wait(_cfg(), px, clock) is None
    # Agent answered at +5 s; grace of 120 s from then.
    assert clock.t - start == pytest.approx(125, abs=5)
    level, msg = logs[-1]
    assert level == "WARNING"
    assert "no IPv4 address on enp6s18" in msg
    assert "Continuing without a guest IP" in msg


def test_grace_zero_continues_at_once(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=NO_IP)
    assert _wait(_cfg(guest_agent_ipv4_grace_sec=0), px, clock) is None
    assert px.calls == 1


def test_require_ipv4_keeps_the_old_rule(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=NO_IP)
    with pytest.raises(TimeoutError, match="require_guest_ipv4.*enp6s18"):
        _wait(_cfg(require_guest_ipv4=True, guest_agent_ip_timeout_sec=300), px, clock)
    assert any("worker.require_guest_ipv4" in m for _, m in logs)


def test_agent_never_answers_fails_with_hint(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=not_running())
    with pytest.raises(TimeoutError, match="did not answer within 300 s.*installed and running"):
        _wait(_cfg(guest_agent_ip_timeout_sec=300), px, clock)


def test_progress_line_every_minute(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=not_running())
    with pytest.raises(TimeoutError):
        _wait(_cfg(guest_agent_ip_timeout_sec=200), px, clock)
    progress = [m for _, m in logs if m.startswith("still waiting for the guest agent")]
    assert progress == [
        "still waiting for the guest agent (60 s of 200 s)",
        "still waiting for the guest agent (120 s of 200 s)",
        "still waiting for the guest agent (180 s of 200 s)",
    ]


def test_progress_line_names_interfaces_once_agent_is_up(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=NO_IP)
    _wait(_cfg(guest_agent_ipv4_grace_sec=150), px, clock)
    assert "guest agent is up; no IPv4 yet on enp6s18 (60 s)" in [m for _, m in logs]


def test_interfaces_without_ipv4() -> None:
    assert worker.guest_interfaces_without_ipv4(NO_IP) == ["enp6s18"]
    assert worker.guest_interfaces_without_ipv4(WITH_IP) == []
    assert worker.guest_interfaces_without_ipv4({"data": NO_IP}) == ["enp6s18"]
    assert worker.guest_interfaces_without_ipv4(None) == []


def test_stage_without_ip_does_not_fail_or_store_ip(monkeypatch: pytest.MonkeyPatch, logs: list[tuple[str, str]]) -> None:
    updates: list[dict[str, Any]] = []
    monkeypatch.setattr(worker, "hardware_change", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_wait_guest_agent", lambda *a, **k: None)
    monkeypatch.setattr(worker.jobstore, "update_fields", lambda cfg, job_id, fields: updates.append(fields))
    monkeypatch.setattr(worker, "_sleep_with_cancel", lambda *a, **k: None)
    failed: list[Any] = []
    monkeypatch.setattr(worker, "fail_job", lambda *a, **k: failed.append(a))
    assert worker.stage_driver_check_agent_ip(None, _cfg(), None, "j1", "pve", 9005) is None
    assert updates == [] and failed == []


def test_config_accepts_new_settings() -> None:
    cfg = yaml.safe_load(FIXTURE.read_text())
    cfg.setdefault("worker", {})
    cfg["worker"].update(guest_agent_ipv4_grace_sec=30, require_guest_ipv4=True)
    out = validate_loaded_config(cfg)["worker"]
    assert out["guest_agent_ipv4_grace_sec"] == 30 and out["require_guest_ipv4"] is True
    cfg["worker"]["guest_agent_ipv4_grace_sec"] = -1
    with pytest.raises(Exception, match="guest_agent_ipv4_grace_sec"):
        validate_loaded_config(cfg)


def test_link_local_is_not_a_guest_ip() -> None:
    assert worker.extract_guest_ipv4(WINDOWS_APIPA) is None
    assert worker.guest_interfaces_without_ipv4(WINDOWS_APIPA) == ["Ethernet 2"]
    assert worker.guest_link_local_ipv4s(WINDOWS_APIPA) == ["169.254.184.81"]
    mixed = {
        "result": [
            {"name": "eth0", "ip-addresses": [
                {"ip-address-type": "ipv4", "ip-address": "169.254.1.2"},
                {"ip-address-type": "ipv4", "ip-address": "10.1.2.3"},
            ]},
        ]
    }
    assert worker.extract_guest_ipv4(mixed) == "10.1.2.3"
    assert worker.guest_interfaces_without_ipv4(mixed) == []


def test_usable_ipv4() -> None:
    assert worker.usable_ipv4("10.1.2.3")
    assert worker.usable_ipv4("192.168.1.10/24")
    assert not worker.usable_ipv4("127.0.0.1")
    assert not worker.usable_ipv4("169.254.184.81")
    assert not worker.usable_ipv4("0.0.0.0")
    assert not worker.usable_ipv4("not-an-ip")


def test_link_local_only_warns_and_continues(logs: list[tuple[str, str]]) -> None:
    clock = Clock()
    px = FakeProxmox([], then=WINDOWS_APIPA)
    assert _wait(_cfg(), px, clock) is None
    level, msg = logs[-1]
    assert level == "WARNING"
    assert "no IPv4 address on Ethernet 2" in msg
    assert "only self-assigned 169.254.184.81" in msg


def test_agent_up_time_is_recorded_even_when_the_ip_is_there_at_once() -> None:
    clock = Clock()
    up: list[float] = []
    px = FakeProxmox([not_running()], then=WITH_IP)
    worker._wait_guest_agent(None, _cfg(), "j1", "DRIVER_CHECK", px, "pve", 9005, clock=clock, sleep=clock.sleep, agent_up=up)
    assert up == [1005.0]


def _stage(monkeypatch: pytest.MonkeyPatch, *, up_ago: float, ip: str | None) -> list[float]:
    """Run the stage with the agent first answering ``up_ago`` seconds before it returns."""
    slept: list[float] = []
    monkeypatch.setattr(worker, "hardware_change", lambda *a, **k: None)
    monkeypatch.setattr(worker.jobstore, "update_fields", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_sleep_with_cancel", lambda r, cfg, job_id, stage, sec: slept.append(sec))
    monkeypatch.setattr(worker.time, "monotonic", lambda: 5000.0)

    def wait(*a: Any, agent_up: list[float], **k: Any) -> str | None:
        agent_up.append(5000.0 - up_ago)
        return ip

    monkeypatch.setattr(worker, "_wait_guest_agent", wait)
    worker.stage_driver_check_agent_ip(None, _cfg(post_first_boot_agent_grace_sec=60), None, "j1", "pve", 9005)
    return slept


def test_no_stabilization_wait_after_the_ipv4_grace(monkeypatch: pytest.MonkeyPatch, logs: list[tuple[str, str]]) -> None:
    # No IPv4: the agent has already been up for the 120 s grace, longer than the 60 s stabilization.
    assert _stage(monkeypatch, up_ago=125, ip=None) == []
    assert logs[-1] == ("INFO", "guest agent has been up 125 s (stabilization time 60 s); no further wait")


def test_stabilization_waits_only_the_rest(monkeypatch: pytest.MonkeyPatch, logs: list[tuple[str, str]]) -> None:
    # The IPv4 came 15 s after the agent: 45 s of the 60 s remain.
    assert _stage(monkeypatch, up_ago=15, ip="10.1.2.3") == [45.0]
    assert logs[-1] == ("INFO", "guest agent is up; waiting 45 s more for driver/services stabilization (60 s from first answer)")
