"""VM tags: ``migration-engine`` plus one end-state tag; extra tags on completion."""

from __future__ import annotations

from typing import Any

import pytest

from app import worker
from app.worker import _normalize_pve_tags, _post_migration_tags, merge_status_tags


class _Config:
    def __init__(self, vm: "FakeVm") -> None:
        self.vm = vm

    def get(self) -> dict[str, Any]:
        if self.vm.fail_get:
            raise RuntimeError("500 VM is locked")
        return {"tags": self.vm.tags} if self.vm.tags else {}

    def post(self, **kw: Any) -> None:
        self.vm.posts.append(kw)
        self.vm.tags = kw.get("tags", self.vm.tags)
        return None


class FakeVm:
    def __init__(self, tags: str = "", fail_get: bool = False) -> None:
        self.tags = tags
        self.fail_get = fail_get
        self.posts: list[dict[str, Any]] = []
        self.config = _Config(self)


class FakeProxmox:
    def __init__(self, vm: FakeVm) -> None:
        self.vm = vm

    def nodes(self, node: str) -> "FakeProxmox":
        return self

    def qemu(self, vmid: int) -> FakeVm:
        return self.vm


def _apply(vm: FakeVm, status: str, cfg: dict[str, Any] | None = None, extra: list[str] | None = None) -> list[tuple[str, str]]:
    logs: list[tuple[str, str]] = []
    worker.apply_status_tags(
        FakeProxmox(vm), cfg or {"proxmox": {}}, "pve", 9001, status,
        log=lambda level, msg: logs.append((level, msg)), extra=extra,
    )
    return logs


def test_normalize_pve_tags_splits_and_deduplicates() -> None:
    assert _normalize_pve_tags("a;b, a  qa") == ["a", "b", "qa"]


def test_post_migrate_tags_are_extra_and_default_to_none() -> None:
    assert _post_migration_tags({"proxmox": {}}) == []
    assert _post_migration_tags({"proxmox": {"post_migrate_tags": ""}}) == []
    assert _post_migration_tags({"proxmox": {"post_migrate_tags": "wave-1;qa"}}) == ["wave-1", "qa"]


def test_merge_replaces_only_the_engine_status_tag() -> None:
    assert merge_status_tags([], "completed") == ["migration-engine", "migration-engine-completed"]
    assert merge_status_tags(
        ["prod", "migration-engine", "migration-engine-failed"], "completed", ["wave-1"]
    ) == ["prod", "migration-engine", "migration-engine-completed", "wave-1"]
    # Old 2.x tags and the operator's own tags are kept.
    assert merge_status_tags(["migrated", "efi-redo-pending"], "failed") == [
        "migrated", "efi-redo-pending", "migration-engine", "migration-engine-failed",
    ]


def test_apply_sets_tags_and_logs() -> None:
    vm = FakeVm("migration-engine")
    logs = _apply(vm, "cancelled")
    assert vm.tags == "migration-engine;migration-engine-cancelled"
    assert logs == [("INFO", "VM 9001 tags: migration-engine;migration-engine-cancelled")]


def test_apply_skips_write_when_unchanged() -> None:
    vm = FakeVm("migration-engine;migration-engine-completed")
    assert _apply(vm, "completed") == []
    assert vm.posts == []


def test_apply_failure_is_a_warning_not_an_error() -> None:
    logs = _apply(FakeVm(fail_get=True), "failed")
    assert logs and logs[0][0] == "WARNING" and "continuing" in logs[0][1]


@pytest.mark.parametrize("value", [False, "false", "off", "0"])
def test_status_tags_off(value: Any) -> None:
    cfg = {"proxmox": {"status_tags": value}}
    assert worker.status_tags_enabled(cfg) is False
    vm = FakeVm("prod")
    _apply(vm, "completed", cfg)
    assert vm.posts == []
    # Extra tags still apply on completion.
    _apply(vm, "completed", cfg, extra=["wave-1"])
    assert vm.tags == "prod;wave-1"


def test_tag_job_vm_only_for_a_vm_the_job_created(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs: dict[str, dict[str, str]] = {
        "mine": {"vm_created": "1", "proxmox_node": "pve", "proxmox_vmid": "9001", "state": "FAILED"},
        "not-mine": {"proxmox_node": "pve", "proxmox_vmid": "9002", "state": "FAILED"},
    }
    monkeypatch.setattr(worker.jobstore, "get", lambda cfg, job_id: jobs[job_id])
    monkeypatch.setattr(worker, "append_log", lambda *a, **k: None)
    vm = FakeVm("migration-engine")
    worker.tag_job_vm(None, {"proxmox": {}}, FakeProxmox(vm), "not-mine", "failed")  # type: ignore[arg-type]
    assert vm.posts == []
    worker.tag_job_vm(None, {"proxmox": {}}, FakeProxmox(vm), "mine", "failed")  # type: ignore[arg-type]
    assert vm.tags == "migration-engine;migration-engine-failed"
