# Upgrading migration-engine

## 2.x to the next release: jobs move to a SQL database

Migration jobs, their logs and the ESXi import permits move out of Redis into a SQL database. SQLite is the default and needs no setup; Postgres is optional (see [DOCKER.md](../DOCKER.md#job-store-sqlite-or-postgres)). Redis keeps only the job queue, and Compose now gives it a volume so the queue survives a restart.

Workers also recover from a crash now: a job a crashed or killed worker was running is queued again or marked FAILED (`worker.on_restart`, see [Restart recovery](#restart-recovery)), and an import permit it held frees itself.

### Before you start

1. **Back up your config** (`config.docker.yaml` and `.env`).
2. **Know where your jobs are.** In 2.x the Compose file runs Redis **without a named volume**, so recreating the Redis container loses every job and log. The steps below copy them into the database *before* Redis is recreated. Don't run `docker compose down` or a plain `docker compose up -d` until step 4.
3. **Optional: let running migrations finish.** A job the 2.x worker was still running when it stops is handled by restart recovery after the upgrade: queued again if it hadn't started importing or was past the import, otherwise marked FAILED with the VMID to check (see [Restart recovery](#restart-recovery)).

### Upgrade

1. Get the new files (`git pull`, or unpack the release archive). Keep your `config.docker.yaml` and `.env`.
2. Build or load the new image, then recreate **only the api and the worker**, so the 2.x Redis keeps running with your data:

   ```bash
   docker compose build
   docker compose up -d --no-deps api worker
   ```

   On their first start they create the database in the new `migration-data` volume and copy the job hashes and logs from Redis, once. `docker compose logs api` shows `migration-engine: imported N jobs record(s) from Redis`.
3. Check the import:

   ```bash
   docker compose exec api python -m app.db status
   ```

   It lists `Imported from Redis: jobs (N at ...)`. The jobs page shows the same jobs as before.
4. Recreate Redis with its new volume:

   ```bash
   docker compose up -d
   ```

   The new Redis starts with an empty queue. Within about two minutes the worker queues every PENDING job again, so jobs that were waiting are not lost.

### Restart recovery

Two new `worker` settings, both optional:

```yaml
worker:
  on_restart: resume     # or: fail
  claim_lease_sec: 90
```

- `on_restart: resume` (default): a job interrupted while PENDING, while waiting for an import permit, or after the disk import (PREPARE_BOOT, DRIVER_CHECK) is queued again and continues from its step. A job interrupted during the disk import is marked FAILED with the VMID and node to check, because a half-created VM can't be redone safely.
- `on_restart: fail`: every interrupted job is marked FAILED.
- `claim_lease_sec`: how long after a worker stops a job claim or import permit lapses. Recovery runs about every 30 to 55 s, so an interrupted job is handled within `claim_lease_sec` plus about a minute.

`worker.import_permit_prefix` is no longer used; the old `migration:import_permit:*` keys in Redis can be deleted.

### API tokens, roles and the audit log

Nothing to do for existing installs: the dashboard password still signs in, now as the `admin` role, and sessions from before the upgrade stay signed in. New, all optional:

- `ui.api_tokens` gives scripts and agents their own tokens with a role (`admin`, `operator`, `viewer`); see [API tokens, roles and the audit log](../README.md#api-tokens-roles-and-the-audit-log). A token shorter than 24 characters, a placeholder, an unknown role or a duplicate name stops startup with a message saying which.
- A caller without the permission a route needs gets **403** instead of the result.
- Started and stopped migrations and changed settings go to the audit log (**Audit** page, `GET /audit`).
- Add-on packages (for example the Enterprise add-on) load at startup in the API and the worker; see [EXTENSIONS.md](EXTENSIONS.md). With none installed nothing changes. `MIGRATION_ENGINE_EXTENSIONS=none` turns installed add-ons off. `GET /version` now includes `edition`.

### vCenter time limit

Nothing to do. An unreachable vCenter no longer freezes the dashboard:

- Each vCenter connect and reply waits at most `vmware.timeout_sec` (default 15, 3 to 600). Raise it only for a slow vCenter with a very large inventory.
- `CHANGE_ME` or `user@example.local` left in the `vmware:` section counts as not configured, so vCenter is not contacted at all.
- After a failed connect, the guest list and `/health` skip vCenter for 60 seconds and list guests from the ESXi storage on Proxmox. **Test connection**, the onboarding check and enqueue always try again; changed credentials are tried at once.
- An action that needs vCenter answers **503** with the reason instead of 500.

### DRIVER_CHECK: the guest agent answering is enough

2.x failed a job when the guest had no IPv4 address within `worker.guest_agent_ip_timeout_sec` (30 minutes by default), even though the guest booted fine. Now the job passes once qemu-guest-agent answers, waits `worker.guest_agent_ipv4_grace_sec` (default 120) for an IPv4, and otherwise completes with a warning and no guest IP. The job log shows progress every minute while it waits. To keep the 2.x rule, set `worker.require_guest_ipv4: true`.

### SATA_BOOT is now PREPARE_BOOT

The stage between the disk import and the first boot is renamed. It never booted on SATA in the direct-SCSI flow: it takes the pre-boot snapshot, sets memory and cores, the `scsi0` flags, the virtio NIC and the boot order. A job stored as `SATA_BOOT` (for example interrupted during the upgrade) continues as `PREPARE_BOOT`. Scripts that match on the state name need the new one. The unused settings `worker.pre_scsi_swap_scratch_disk_size` and `worker.post_scsi_swap_guest_agent_timeout_sec` are gone from the example config; leaving them in your config does no harm.

### Stopped or interrupted imports free the datastore only when Proxmox stops copying

Stopping a job, a failed import, or a worker crash used to free the ESXi import permit while the Proxmox import task kept copying, so the next job's import ran beside it on the same datastore. Now the engine stops its own running import task for that VMID (only tasks started by its Proxmox user or token) and frees the permit once the task has ended. After a worker crash, the permit stays held until restart recovery has done this. `worker.import_task_stop_wait_sec` (default 600) bounds the wait.

The Proxmox account needs no new rights: a user may stop its own tasks.

### VM tags: `migration-engine` and a status tag; EFI redo removed

New VMs are tagged `migration-engine`, and `migration-engine-completed`, `-failed` or `-cancelled` when the job ends (README, "VM tags"). The old default tags `migrated` and `efi-redo-pending` are no longer added, and VMs that already carry them are left as they are. `proxmox.post_migrate_tags` now only adds extra tags to completed migrations (default none); if your config sets it to `migrated;efi-redo-pending`, remove it. `proxmox.status_tags: false` turns tagging off.

The EFI redo workflow is gone: the "Enqueue EFI redo (tagged)" button, `POST /jobs/efi-redo-pending`, and the `proxmox.efi_redo_*_tag` settings (now ignored). An EFI redo job still queued from 2.x is marked FAILED when a worker picks it up, without touching the VM.

### Troubleshooting

- **`import from Redis failed ... will be retried at the next start`**: the api or worker couldn't reach Redis. Fix `redis.url`, then restart the api, or run `docker compose exec api python -m app.db import-redis`.
- **`the SQLite database is not on a volume`**: the container runs without the `migration-data` volume (an old Compose file with the new image). The database would be lost when the container is recreated. Use the new `docker-compose.yml`.
- **The old Redis keys are still there.** Expected: the import leaves them in place and the new release no longer reads them.

### Going back to 2.x

2.x reads only Redis. If Redis was not recreated yet, its records are as they were at the upgrade, so everything done since (new jobs, progress, logs) is missing in 2.x. After step 4 Redis no longer holds the 2.x records.
