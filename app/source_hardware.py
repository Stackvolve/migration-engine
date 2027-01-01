"""What the source VM has, as Proxmox reports it in ``import-metadata``.

The engine reads this when a job is created, stores it on the job (JSON in the
``source_disks`` and ``source_warnings`` fields, a count in
``source_network_cards``) and the worker copies every disk in the list.
"""

from __future__ import annotations

import json
import re
from typing import Any

# scsi0 holds the boot disk; Proxmox has scsi0 to scsi30.
MAX_EXTRA_DISKS = 30

_BUS_ORDER = {"scsi": 0, "sata": 1, "ide": 2, "virtio": 3}
_DISK_KEY = re.compile(r"(scsi|sata|ide|virtio)(\d+)")
# Entries that are not disks of the source VM: the engine makes its own.
_NOT_A_DISK = re.compile(r"(efidisk|tpmstate)\d+")
_SNAPSHOT_FILE = re.compile(r"-\d{6}\.vmdk$", re.IGNORECASE)
_NET_KEY = re.compile(r"net\d+")

_WARNING_TEXT = {
    "guest-is-running": (
        "the source VM was running when it was checked: a copy of a running VM is not consistent and misses "
        "later changes; shut it down before the disks are copied"
    ),
    "cdrom-image-ignored": "the CD image in the source VM is not copied",
    "nvme-unsupported": "an NVMe disk is attached as a SCSI disk",
    "serial-port-socket-only": "a serial port of the source VM is not set up on the new VM",
}

# True for nearly every VM and already handled by the engine (fresh EFI disk, VirtIO controller).
_ROUTINE_WARNINGS = {"efi-state-lost", "ovmf-with-lsi-unsupported"}


class DiskPlanError(RuntimeError):
    """The disks to copy can't be worked out safely."""


def warning_text(raw: Any) -> str:
    """One ``import-metadata`` warning (``{type, key, value}`` or a string) as plain text; empty for routine ones."""
    if isinstance(raw, str):
        return raw.strip()
    if not isinstance(raw, dict):
        return ""
    message = str(raw.get("message") or "").strip()
    if message:
        return message
    kind = str(raw.get("type") or "").strip()
    if kind in _ROUTINE_WARNINGS:
        return ""
    text = _WARNING_TEXT.get(kind, kind)
    detail = " ".join(str(raw[k]).strip() for k in ("key", "value") if str(raw.get(k) or "").strip())
    return f"{text} ({detail})" if text and detail else text or detail


def disks_from_metadata(meta: dict[str, Any]) -> list[dict[str, Any]] | None:
    """Disks in a fixed order (scsi0, scsi1, scsi10, sata0, ...), or None when not reported.

    Each item has ``source`` (slot name), ``volid`` and ``size`` (bytes or None).
    Entries without a volume, such as ``efidisk0: 1``, are left out.
    """
    raw = meta.get("disks")
    if not isinstance(raw, dict):
        return None
    found: list[tuple[int, int, dict[str, Any]]] = []
    for key, value in raw.items():
        match = _DISK_KEY.fullmatch(str(key))
        if not match:
            continue
        size: int | None = None
        if isinstance(value, dict):
            volid = str(value.get("volid") or "").strip()
            try:
                size = int(value["size"]) if value.get("size") is not None else None
            except (TypeError, ValueError):
                size = None
        else:
            volid = str(value or "").strip()
        if ":" not in volid:
            continue
        item = {"source": str(key), "volid": volid, "size": size}
        found.append((_BUS_ORDER[match[1]], int(match[2]), item))
    found.sort(key=lambda row: row[:2])
    return [row[2] for row in found]


def unread_disks(meta: dict[str, Any]) -> list[str]:
    """Disk entries this module can't use, so a new kind of entry is never dropped in silence."""
    raw = meta.get("disks")
    if not isinstance(raw, dict):
        return []
    read = {d["source"] for d in disks_from_metadata(meta) or []}
    return sorted(str(k) for k in raw if str(k) not in read and not _NOT_A_DISK.fullmatch(str(k)))


def network_cards_from_metadata(meta: dict[str, Any]) -> int | None:
    raw = meta.get("net")
    if not isinstance(raw, dict):
        return None
    return sum(1 for key in raw if _NET_KEY.fullmatch(str(key)))


def job_fields(hint: dict[str, Any] | None) -> dict[str, str]:
    """The job fields for one VM's hint; empty when Proxmox reported nothing."""
    out: dict[str, str] = {}
    hint = hint or {}
    disks = hint.get("disks")
    if isinstance(disks, list):
        out["source_disks"] = json.dumps(disks)
    cards = hint.get("network_cards")
    if isinstance(cards, int):
        out["source_network_cards"] = str(cards)
    warnings = [str(w) for w in hint.get("warnings") or [] if str(w).strip()]
    if warnings:
        out["source_warnings"] = json.dumps(warnings)
    return out


def _json_list(raw: str | None) -> list[Any] | None:
    if not (raw or "").strip():
        return None
    try:
        value = json.loads(raw or "")
    except ValueError:
        return None
    return value if isinstance(value, list) else None


def job_disks(data: dict[str, str]) -> list[dict[str, Any]] | None:
    """The source VM's disks stored on a job, or None when they are not known."""
    rows = _json_list(data.get("source_disks"))
    if rows is None:
        return None
    return [row for row in rows if isinstance(row, dict) and str(row.get("volid") or "").strip()]


def job_warnings(data: dict[str, str]) -> list[str]:
    return [str(w) for w in _json_list(data.get("source_warnings")) or []]


def is_esxi_path(path: str) -> bool:
    """``esxi:dc/ds/vm/vm.vmdk`` or ``<storage>:dc/ds/vm/vm.vmdk``.

    Not a file path on the node, and not a volume of a file storage, such as
    ``nfs:import/vm.vmdk`` or ``nfs:100/vm-100-disk-0.qcow2``.
    """
    head, _sep, rest = (path or "").strip().partition(":")
    if not head or "/" in head:
        return False
    return head.lower() == "esxi" or rest.strip("/").count("/") >= 2


def storage_id(path: str) -> str:
    """The storage in ``<storage>:dc/...``; empty for a file path.

    ``esxi`` can be a storage of that name or the prefix of an ``esxi:`` path
    that names no storage.
    """
    return (path or "").strip().partition(":")[0] if is_esxi_path(path) else ""


def other_storage(boot_path: str, disks: list[dict[str, Any]] | None) -> str:
    """The storage the disk list was read from, when the boot disk comes from another one."""
    want = storage_id(boot_path)
    found = next((storage_id(str(d["volid"])) for d in disks or []), "")
    return found if want and found and want != found else ""


def _tail(path: str) -> str:
    """The part after the storage name, for comparing the forms one disk can have."""
    raw = (path or "").strip()
    rest = raw.partition(":")[2] if is_esxi_path(raw) else raw
    return re.sub(r"^esxi:", "", rest, flags=re.IGNORECASE).strip("/")


def _is_short_form(want: str, tail: str) -> bool:
    """``ds/vm/vm.vmdk`` or ``dc/vm/vm.vmdk`` for ``dc/ds/vm/vm.vmdk``, as some Proxmox listings have it."""
    short, full = want.lower().split("/"), tail.lower().split("/")
    return len(short) == 3 and len(full) == 4 and short[1:] == full[2:] and short[0] in full[:2]


def find_boot_disk(boot_path: str, disks: list[dict[str, Any]]) -> int | None:
    """Which reported disk the job's boot disk is.

    The same file name in another folder or datastore is not enough: that can
    be another VM with the same name.
    """
    want = _tail(boot_path)
    tails = [_tail(str(d["volid"])) for d in disks]
    same = (
        lambda tail: tail == want,  # first: VMware file systems tell upper and lower case apart
        lambda tail: tail.lower() == want.lower(),
        lambda tail: _is_short_form(want, tail),
    )
    for test in same:
        hits = [i for i, tail in enumerate(tails) if test(tail)]
        if len(hits) == 1:
            return hits[0]
    return None


def boot_disk_note(boot_path: str, disks: list[dict[str, Any]]) -> str:
    """What to check about the boot disk, or an empty string."""
    if not disks:
        return "Proxmox reports no disks for the source VM. Check that the copied boot disk is the right one."
    boot = find_boot_disk(boot_path, disks)
    if boot is None:
        return (
            f"Proxmox reports {disks[0]['volid']} as the disk of the source VM, but this job copies {boot_path}. "
            "Check that it is the right disk."
        )
    if boot > 0:
        return (
            f"the boot disk of this job, {boot_path}, is not the first disk of the source VM "
            f"({disks[0]['volid']}). If the VM does not start, check the boot order."
        )
    return ""


def extra_disks(boot_path: str, disks: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """The disks to copy besides the boot disk, in order.

    Raises DiskPlanError when the VM has several disks and the boot disk is not
    one of them, when it has a VMware snapshot, or when there are more disks
    than Proxmox has slots for.
    """
    snapshot = next((str(d["volid"]) for d in disks or [] if _SNAPSHOT_FILE.search(str(d["volid"]))), "")
    if snapshot:
        raise DiskPlanError(
            f"the source VM runs on a VMware snapshot ({snapshot}), so its base disk is out of date. "
            "Nothing was copied. Remove or consolidate all snapshots, then run it again."
        )
    if not disks or len(disks) < 2:
        return []
    boot = find_boot_disk(boot_path, disks)
    if boot is None:
        names = ", ".join(str(d["volid"]) for d in disks)
        raise DiskPlanError(
            f"the source VM has {len(disks)} disks ({names}), but the boot disk of this job, {boot_path}, "
            "is not one of them. Nothing was copied. Set the boot disk with vmdk_path_on_node (POST /jobs)."
        )
    extra = [d for i, d in enumerate(disks) if i != boot]
    if other_storage(boot_path, disks) and storage_id(boot_path).lower() != "esxi":
        # Two linked hosts can hold a VM with the same name. Never mix their disks:
        # take all of them from where the boot disk is, and fail if one isn't there.
        sid = storage_id(boot_path)
        extra = [{**d, "volid": f"{sid}:{_tail(str(d['volid']))}"} for d in extra]
    if len(extra) > MAX_EXTRA_DISKS:
        raise DiskPlanError(f"the source VM has {len(disks)} disks; at most {MAX_EXTRA_DISKS + 1} can be attached")
    return extra
