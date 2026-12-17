"""Migration job states for VMware → Proxmox moves."""

from __future__ import annotations

from enum import Enum


class MigrationState(str, Enum):
    PENDING = "PENDING"
    IMPORTING = "IMPORTING"
    # Before first boot: snapshot, resources, scsi0 flags, virtio NIC, boot order.
    PREPARE_BOOT = "PREPARE_BOOT"
    # Old name of PREPARE_BOOT (2.x and 3.0 pre-releases; the stage never booted
    # on SATA in the direct-SCSI flow). Stored jobs resume as PREPARE_BOOT.
    SATA_BOOT = "SATA_BOOT"
    DRIVER_CHECK = "DRIVER_CHECK"
    SCSI_SWAP = "SCSI_SWAP"  # legacy resume only
    HORIZON_CONFIG = "HORIZON_CONFIG"  # legacy Redis jobs only; no longer used by the pipeline
    EFI_REDO = "EFI_REDO"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
