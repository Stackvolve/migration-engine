"""Every disk of the source VM is copied, or the job says which one is not."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import fakeredis
import pytest
from starlette.testclient import TestClient

from app import jobstore, source_hardware, worker

GIB = 1024**3
BOOT = "sh12:dc/ds1/app01/app01.vmdk"
DATA1 = "sh12:dc/ds1/app01/app01_1.vmdk"
DATA2 = "sh12:dc/ds2/app01/app01_2.vmdk"
CFG: dict[str, Any] = {
    "redis": {"queue_key": "q", "job_key_prefix": "migration:job:", "job_log_suffix": ":log"},
    "worker": {"task_poll_interval_sec": 0},
    "proxmox": {"storage": "local-lvm", "bridge": "vmbr0", "status_tags": False},
}


def _disks(*volids: str) -> list[dict[str, Any]]:
    return [{"source": f"scsi{i}", "volid": v, "size": 10 * GIB} for i, v in enumerate(volids)]


# --- reading what Proxmox reports ------------------------------------------------


def test_disks_come_in_a_fixed_order_without_the_efi_entry() -> None:
    meta = {
        "disks": {
            "sata0": {"volid": DATA2, "size": "5"},
            "scsi10": {"volid": "sh12:dc/ds1/app01/app01_9.vmdk"},
            "efidisk0": 1,
            "scsi2": DATA1,  # older Proxmox: just the volume
            "scsi0": {"volid": BOOT, "size": 10 * GIB},
        }
    }
    got = source_hardware.disks_from_metadata(meta)
    assert got is not None
    assert [d["source"] for d in got] == ["scsi0", "scsi2", "scsi10", "sata0"]
    assert got[0] == {"source": "scsi0", "volid": BOOT, "size": 10 * GIB}
    assert got[1]["volid"] == DATA1 and got[1]["size"] is None
    assert got[3]["size"] == 5


def test_no_disk_list_is_not_the_same_as_no_disks() -> None:
    assert source_hardware.disks_from_metadata({}) is None
    assert source_hardware.disks_from_metadata({"disks": {}}) == []


def test_hints_carry_disks_cards_and_readable_warnings(ui_module: Any) -> None:
    hint = ui_module._hints_from_import_metadata(
        {
            "create-args": {"bios": "ovmf", "ostype": "l26"},
            "disks": {"scsi0": {"volid": BOOT}, "scsi1": {"volid": DATA1}},
            "net": {"net0": {"model": "vmxnet3"}, "net1": {"model": "e1000"}},
            "warnings": [
                {"type": "guest-is-running"},
                {"type": "efi-state-lost", "key": "bios", "value": "ovmf"},
                {"type": "something-new", "key": "k", "value": "v"},
            ],
        },
        {"proxmox": {}},
    )
    assert [d["volid"] for d in hint["disks"]] == [BOOT, DATA1]
    assert hint["network_cards"] == 2
    assert len(hint["warnings"]) == 2
    assert "was running" in hint["warnings"][0]
    assert hint["warnings"][1] == "something-new (k v)"


# --- which disks to copy ---------------------------------------------------------


@pytest.mark.parametrize("boot", [BOOT, "esxi:dc/ds1/app01/app01.vmdk", "sh12:dc/ds1/APP01/app01.vmdk"])
def test_extra_disks_are_all_but_the_boot_disk(boot: str) -> None:
    got = source_hardware.extra_disks(boot, _disks(DATA1, BOOT, DATA2))
    assert [d["volid"] for d in got] == [DATA1, DATA2]


def test_one_disk_needs_no_plan_whatever_its_name() -> None:
    assert source_hardware.extra_disks("sh12:dc/ds1/other/other.vmdk", _disks(BOOT)) == []


def test_unknown_boot_disk_is_refused() -> None:
    with pytest.raises(source_hardware.DiskPlanError, match="is not one of them"):
        source_hardware.extra_disks("sh12:dc/ds1/other/other.vmdk", _disks(BOOT, DATA1))


def test_disks_with_one_file_name_in_two_folders_are_not_mixed_up() -> None:
    twin = "sh12:dc/ds2/app01/app01.vmdk"
    assert [d["volid"] for d in source_hardware.extra_disks(BOOT, _disks(BOOT, twin))] == [twin]
    with pytest.raises(source_hardware.DiskPlanError):
        source_hardware.extra_disks("sh12:dc/ds3/app01/app01.vmdk", _disks(BOOT, twin))


def test_disks_are_never_taken_from_another_host_than_the_boot_disk() -> None:
    other = [v.replace("sh12:", "sh13:") for v in (BOOT, DATA1)]
    assert [d["volid"] for d in source_hardware.extra_disks(BOOT, _disks(*other))] == [DATA1]
    assert source_hardware.other_storage(BOOT, _disks(*other)) == "sh13"


def test_a_storage_name_ending_in_esxi_is_a_storage() -> None:
    boot = "lab-esxi:dc/ds1/app01/app01.vmdk"
    assert source_hardware.storage_id(boot) == "lab-esxi"
    assert source_hardware.extra_disks(boot, _disks(boot, "lab-esxi:dc/ds1/app01/app01_1.vmdk"))[0][
        "volid"
    ] == "lab-esxi:dc/ds1/app01/app01_1.vmdk"


def test_a_same_named_vm_in_another_folder_is_not_taken() -> None:
    other = _disks("sh12:dc/ds2/app01/app01.vmdk", "sh12:dc/ds2/app01/app01_1.vmdk")
    with pytest.raises(source_hardware.DiskPlanError, match="is not one of them"):
        source_hardware.extra_disks(BOOT, other)


def test_a_storage_named_esxi_is_told_apart() -> None:
    mine = "esxi:dc/ds1/app01/app01.vmdk"
    assert source_hardware.other_storage(BOOT, _disks(mine)) == "esxi"
    assert source_hardware.other_storage(mine, _disks(BOOT)) == "sh12"
    named = _disks(mine, "esxi:dc/ds1/app01/app01_1.vmdk")
    assert [d["volid"] for d in source_hardware.extra_disks(BOOT, named)] == [DATA1]


def test_short_listing_form_is_the_same_disk() -> None:
    got = source_hardware.extra_disks("esxi:ds1/app01/app01.vmdk", _disks(BOOT, DATA1))
    assert [d["volid"] for d in got] == [DATA1]


def test_a_snapshot_disk_is_refused_even_alone() -> None:
    with pytest.raises(source_hardware.DiskPlanError, match="snapshot"):
        source_hardware.extra_disks(BOOT, _disks("sh12:dc/ds1/app01/app01-000001.vmdk"))


@pytest.mark.parametrize("path", ["/mnt/a/app01.vmdk", "nfs:import/app01.vmdk", "nfs:100/vm-100-disk-0.qcow2"])
def test_files_and_file_storages_are_not_esxi_paths(path: str) -> None:
    assert not source_hardware.is_esxi_path(path)


def test_unknown_disk_entries_are_named(ui_module: Any) -> None:
    meta = {"disks": {"scsi0": BOOT, "nvme0": {"volid": DATA1}, "scsi1": {"size": 5}, "efidisk0": 1}}
    warnings = ui_module._hints_from_import_metadata(meta, {"proxmox": {}})["warnings"]
    assert [w.split()[1] for w in warnings] == ["nvme0", "scsi1"]


# --- the job ---------------------------------------------------------------------


class FakeVm:
    """A Proxmox node with one VM; an import ends up as a normal disk line."""

    def __init__(self, *, lose: str = "", refuse: str = "") -> None:
        self.conf: dict[str, Any] = {}
        self.imports: list[tuple[str, str]] = []
        self.lose = lose
        self.refuse = refuse
        self.permits: list[list[str]] = []
        vm = SimpleNamespace(
            config=SimpleNamespace(get=lambda: dict(self.conf), post=self._post),
            status=SimpleNamespace(current=SimpleNamespace(get=lambda: {})),
        )
        self._qemu = type("Qemu", (), {"__call__": lambda s, vmid: vm, "post": lambda s, **k: self.conf.update(k),
                                       "get": lambda s: []})()

    def nodes(self, _node: str) -> Any:
        return SimpleNamespace(qemu=self._qemu)

    def _post(self, **kw: Any) -> None:
        if "delete" in kw:
            self.conf.pop(kw.pop("delete"), None)
        for key, value in kw.items():
            if "import-from=" in str(value):
                source = str(value).split("import-from=", 1)[1].split(",", 1)[0]
                self.imports.append((key, source))
                self.permits.append(jobstore.permits_held(CFG, "sh12"))
                if key == self.refuse:
                    raise RuntimeError("unable to read the volume")
                if key == self.lose:
                    continue
                value = f"local-lvm:vm-9100-disk-{len(self.imports)},size=10G"
            self.conf[key] = value


def _run(monkeypatch: pytest.MonkeyPatch, vm: FakeVm, **fields: str) -> dict[str, str]:
    jobstore.update_fields(
        CFG,
        "j",
        {
            "job_id": "j", "state": "PENDING", "vm_name": "app01", "proxmox_vmid": "9100", "proxmox_node": "pve",
            "vmdk_path_on_node": BOOT, "proxmox_storage": "local-lvm", "take_snapshot": "0",
            "firmware": "seabios", "guest_profile": "linux", "enable_vtpm": "0",
            "created_at": "2027-01-01T10:00:00+00:00", "updated_at": "2027-01-01T10:00:00+00:00",
            **fields,
        },
    )  # fmt: skip
    monkeypatch.setattr(worker, "load_config", lambda: CFG)
    monkeypatch.setattr(worker, "connect_proxmox", lambda c: vm)
    monkeypatch.setattr(worker, "validate_job_vmid_and_storage", lambda *a: None)
    monkeypatch.setattr(worker, "_pre_first_boot_guest_resources_post", lambda *a, **k: None)
    monkeypatch.setattr(worker, "stage_driver_check_agent_ip", lambda *a, **k: None)
    monkeypatch.setattr(worker, "stop_vm_import_tasks", lambda *a, **k: True)
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    try:
        worker.process_job(fakeredis.FakeStrictRedis(decode_responses=True), "j")
    except worker.MigrationAborted:
        pass
    return jobstore.get(CFG, "j")


def _source(*volids: str, **more: Any) -> dict[str, str]:
    return source_hardware.job_fields({"disks": _disks(*volids), "network_cards": 1, **more})


def test_every_disk_is_copied_under_one_permit(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    got = _run(monkeypatch, vm, **_source(BOOT, DATA1, DATA2))
    assert got["state"] == "COMPLETED", got.get("error")
    assert vm.imports == [("scsi0", BOOT), ("scsi1", DATA1), ("scsi2", DATA2)]
    assert vm.permits == [["j"], ["j"], ["j"]]
    assert jobstore.permits_held(CFG, "sh12") == []
    assert vm.conf["boot"] == "order=scsi0"
    for slot in ("scsi0", "scsi1", "scsi2"):
        assert "iothread=1" in vm.conf[slot] and "discard=on" in vm.conf[slot]
    assert source_hardware.job_warnings(got) == []


def test_one_disk_runs_as_before(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    got = _run(monkeypatch, vm, **_source(BOOT))
    assert got["state"] == "COMPLETED", got.get("error")
    assert vm.imports == [("scsi0", BOOT)]
    assert source_hardware.job_warnings(got) == []


@pytest.mark.parametrize("how", ["lose", "refuse"])
def test_a_disk_that_does_not_arrive_fails_the_job(monkeypatch: pytest.MonkeyPatch, how: str) -> None:
    vm = FakeVm(**{how: "scsi1"})
    got = _run(monkeypatch, vm, **_source(BOOT, DATA1, DATA2))
    assert got["state"] == "FAILED"
    assert got["last_failed_stage"] == "IMPORTING:import_vmdk_to_scsi1"
    assert [slot for slot, _ in vm.imports] == ["scsi0", "scsi1"]
    assert jobstore.permits_held(CFG, "sh12") == []


def test_unknown_boot_disk_fails_before_a_vm_is_created(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    got = _run(monkeypatch, vm, **_source("sh12:dc/ds1/x/x.vmdk", DATA1))
    assert got["state"] == "FAILED" and "Nothing was copied" in got["error"]
    assert vm.conf == {} and not got.get("vm_created")


def test_job_says_when_the_disks_are_not_known(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    got = _run(monkeypatch, vm)
    assert got["state"] == "COMPLETED", got.get("error")
    assert vm.imports == [("scsi0", BOOT)]
    (note,) = source_hardware.job_warnings(got)
    assert "only the boot disk is copied" in note


@pytest.mark.parametrize(
    ("reported", "words"),
    [((), "no disks"), (("sh12:dc/ds1/x/x.vmdk",), "this job copies"), ((DATA1, BOOT), "not the first disk")],
)
def test_an_odd_boot_disk_is_mentioned(monkeypatch: pytest.MonkeyPatch, reported: tuple[str, ...], words: str) -> None:
    got = _run(monkeypatch, FakeVm(), **_source(*reported))
    assert got["state"] == "COMPLETED", got.get("error")
    (note,) = source_hardware.job_warnings(got)
    assert words in note


def test_file_path_import_lists_the_disks_it_leaves_out(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    got = _run(monkeypatch, vm, **{**_source(BOOT, DATA1), "vmdk_path_on_node": "/mnt/nfs/app01.vmdk"})
    assert got["state"] == "COMPLETED", got.get("error")
    assert vm.imports == [("scsi0", "/mnt/nfs/app01.vmdk")]
    (note,) = source_hardware.job_warnings(got)
    assert DATA1 in note and "by hand" in note


def test_more_network_cards_are_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    got = _run(monkeypatch, FakeVm(), **_source(BOOT, network_cards=3))
    (note,) = source_hardware.job_warnings(got)
    assert "3 network cards" in note


def test_resumed_job_tunes_every_copied_disk(monkeypatch: pytest.MonkeyPatch) -> None:
    vm = FakeVm()
    vm.conf = {"scsi0": "local-lvm:vm-9100-disk-0", "scsi1": "local-lvm:vm-9100-disk-1"}
    got = _run(monkeypatch, vm, state="PREPARE_BOOT", extra_disks_copied="1")
    assert got["state"] == "COMPLETED", got.get("error")
    assert vm.imports == []
    assert "iothread=1" in vm.conf["scsi1"]


# --- the API ---------------------------------------------------------------------


@pytest.mark.parametrize("path", ["/jobs", "/jobs/migrate-selected"])
def test_new_jobs_keep_the_disk_list(main_module: Any, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    hint = {
        **main_module.ui_module._default_guest_import_hints({"proxmox": {}}),
        "disks": _disks(BOOT, DATA1),
        "network_cards": 2,
    }
    monkeypatch.setattr(main_module, "redis_client", lambda: fakeredis.FakeStrictRedis(decode_responses=True))
    monkeypatch.setattr(main_module, "connect_proxmox", lambda c: object())
    monkeypatch.setattr(main_module, "qemu_vmids_in_use_cluster", lambda px: {100})
    monkeypatch.setattr(main_module, "_assert_no_vmware_snapshots_esxi", lambda *a, **k: None)
    monkeypatch.setattr(main_module.ui_module, "resolve_guest_import_hints", lambda c, n, names: {"app01": hint})
    monkeypatch.setattr(
        main_module.ui_module,
        "enumerate_guests_from_pve_esxi",
        lambda c, n: [{"name": "app01", "esxi_import_uri": BOOT}],
    )
    client = TestClient(main_module.app)
    assert client.post("/api/auth/login", json={"password": "test-dashboard-secret"}).status_code == 200
    body: dict[str, Any] = {"proxmox_node": "pve", "proxmox_storage": "local-lvm"}
    if path == "/jobs":
        body.update(vm_name="app01", proxmox_vmid=9100, vmdk_path_on_node=BOOT)
    else:
        body.update(vm_names=["app01"], proxmox_vmid_start=9100, memory_mb=2048, cores=2)
    resp = client.post(path, json=body)
    assert resp.status_code == 200, resp.text
    job_id = resp.json().get("job_id") or resp.json()["job_ids"][0]
    rec = client.get(f"/jobs/{job_id}").json()
    assert [d["volid"] for d in rec["source_disks"]] == [BOOT, DATA1]
    assert rec["source_network_cards"] == 2


def test_job_record_shows_disks_and_warnings(main_module: Any) -> None:
    fields = _source(BOOT, DATA1, network_cards=2, warnings=["note"])
    rec = main_module._hash_to_record({"job_id": "j", **fields})
    assert [d["volid"] for d in rec.source_disks] == [BOOT, DATA1]
    assert rec.source_network_cards == 2 and rec.source_warnings == ["note"]
    old = main_module._hash_to_record({"job_id": "old"})
    assert old.source_disks is None and old.source_warnings == []
    assert json.loads(rec.model_dump_json())["source_disks"][0]["size"] == 10 * GIB
