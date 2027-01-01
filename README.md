# Stackvolve Migration Engine — VMware ESXi to Proxmox VE migration

VMware → Proxmox migration orchestrator: FastAPI dashboard and API plus a Redis-backed **worker** that runs the migration pipeline — disk import directly to the SCSI boot disk, then first-boot guest-agent checks.

## Intended use

Supports **Windows 11**, **Windows Server**, and **Linux** guests equally. Match firmware to the source (UEFI or SeaBIOS); **vTPM** is attached by default only for UEFI + Windows (opt in for other cases). Forcing UEFI on a legacy-BIOS guest will not boot — prefer **importer-resolved** firmware from Proxmox VMX `import-metadata`, or override per VM in the Migrate dialog.

## Features (v2.2+)

- **Real ESXi → Proxmox import** via PVE `import-from` / linked ESXi storage (`auto-esxi` or path templates). Simulated template-clone import was removed.
- **Firmware & guest profile from import-metadata** — the Migrate dialog can use Proxmox VMX `import-metadata` (BIOS type, guest hints, memory/cores) per VM, or **override** firmware/profile/vTPM in a per-VM matrix.
- **Per-VM resources** — RAM (MiB), vCPUs, and optional VLAN are set in the migrate matrix (defaults fall back to import-metadata, then `config.yaml`). Shared batch-only RAM/CPU/VLAN fields were removed from the UI.
- **vTPM policy** — attached by default for UEFI + Windows; SeaBIOS and Linux skip vTPM unless you opt in.
- **Snapshot safety** — refuses import when the source folder still has VMware snapshot deltas (stale base VMDK).
- **Operator feedback** — Migrate opens with an immediate busy state and loading banner while defaults/metadata load; enqueue shows progress while jobs are submitted.
- **No WinRM / Horizon** — guest automation hooks and `pywinrm` were removed; the pipeline ends after guest-agent checks (post-migrate tags applied).
- **Parallel imports** — import permits per ESXi storage bucket (see below).
- **CPU presets** — keep imported CPU by default, or apply advanced `args=` presets (root helper required).

## Screenshot

![Migration Engine UI](docs/img/pic1.png)

## What you need

- **Python** 3.10+ (3.11+ recommended)
- **Redis** (job queue)
- **SQLite** (default, in the data volume) or **Postgres** for jobs, logs and import permits
- **config.yaml** at the default path or pointed to by **`MIGRATION_ENGINE_CONFIG`**
- Network reachability from the API host and the worker to **Proxmox** and (if used) **vCenter**

`config.yaml` is validated at startup (API, worker, and dashboard credential loads). Invalid or incomplete config fails fast with a clear error instead of dying mid-migration.

## Quick start (development)

```bash
cd migration-engine
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt -r requirements-dev.txt
cp config.docker.example.yaml config.yaml   # or start from your own file
# Edit config.yaml: ui.password_hash (python scripts/hash-password.py) or ui.password, ui.session_secret (>=16 random chars; example placeholders are refused at startup), ui.secure_cookie behind HTTPS, redis.url, proxmox.*, etc.

# Terminal 1 - API + static UI (adjust host/port as needed)
uvicorn main:app --host 0.0.0.0 --port 8000

# Terminal 2 - worker (one process; scale with multiple terminals or containers)
python worker.py
```

Open **http://127.0.0.1:8000/** and sign in with `ui.password`. The footer shows **version** (and optional **build** id from `MIGRATION_ENGINE_GIT_REVISION`). Public JSON: `GET /version`, and `GET /health` (Redis only without a session; config, Proxmox and VMware checks when signed in). `/docs` needs sign-in. Ten failed sign-ins within five minutes from one address get **429** for a while.

## API tokens, roles and the audit log

Scripts and agents call the API with a token from `ui.api_tokens` in the config, sent as `Authorization: Bearer <token>`:

```yaml
ui:
  api_tokens:
    - name: automation        # shown in the audit log as token:automation
      token: "<at least 24 random characters>"   # python -c "import secrets; print(secrets.token_urlsafe(32))"
      role: operator          # admin, operator or viewer
```

| Role | Can |
| --- | --- |
| `admin` | everything, including Settings: vCenter and Proxmox credentials, connection tests with new values |
| `operator` | everything except changing Settings: start migrations, stop jobs |
| `viewer` | read guests, jobs, logs and the audit log; see Settings with secrets masked |

The dashboard password signs in as `admin`. Each route needs one permission (`view`, `audit.view`, `migrate.run`, `settings.view`, `settings.edit`); a caller without it gets **403**, and the dashboard hides the controls it can't use. Token names must be unique and tokens at least 24 characters, or the config is refused at startup.

Started and stopped migrations and changed settings are written to the **audit log** (Audit page, `GET /audit`) with who did it: `ui-session` for the dashboard password, `token:<name>` for a token. Changed settings are listed by name, never by value. The newest `worker.audit_retain` entries are kept (default 2000).

Add-on packages can replace sign-in and the permission check, add routes, pages and header links, and forward audit entries: see **[docs/EXTENSIONS.md](docs/EXTENSIONS.md)**. `GET /version` reports the `edition` (`community` unless an add-on sets it).

## Docker

**Container image (GHCR):** [`ghcr.io/stackvolve/migration-engine`](https://github.com/Stackvolve/migration-engine/pkgs/container/migration-engine) (published on each GitHub release).

See **[DOCKER.md](DOCKER.md)** for Compose (Redis + API + worker; jobs and logs in SQLite by default, or Postgres). Upgrading from 2.x: **[docs/UPGRADING.md](docs/UPGRADING.md)**. Scale workers for more dequeue capacity, for example:

```bash
docker compose up -d --scale worker=4
```

Import parallelism is still governed by **`worker.max_concurrent_imports_per_esxi_storage`** and per-storage permit buckets — see **[docs/IMPORT_PARALLELISM.md](docs/IMPORT_PARALLELISM.md)**.

## Worker shutdown (SIGTERM / SIGINT)

The worker stops dequeuing new queue entries after **SIGTERM** or **CTRL+C (SIGINT)**. Any job id already removed from the queue but not yet started is **pushed back** onto the queue. In-flight migrations run to completion on the thread pool before the process exits (Compose `stop_grace_period` should allow enough time for long imports).

## Worker crash or kill (restart recovery)

Each worker claims the jobs it runs and renews the claims while it is alive. If a worker crashes or is killed, its claims and import permits lapse after `worker.claim_lease_sec` (default 90 s), and a running worker (the restarted one, or another replica) picks the jobs up within about a minute after that. What happens is set by `worker.on_restart`:

| State when interrupted | `resume` (default) | `fail` |
|---|---|---|
| PENDING, or IMPORTING still waiting for a permit | queued again | FAILED |
| PREPARE_BOOT, DRIVER_CHECK | queued again; continues from that step | FAILED |
| IMPORTING (VM shell created or disk import running) | FAILED, with the VMID and node to check | FAILED |

A job marked FAILED this way says which VMID to check in Proxmox before you run it again. For an interrupted import, the engine first stops the Proxmox import task it started for that VMID, and keeps the ESXi import permit until that task has ended, so the next job's import does not run beside it. Stopping a job during the import does the same. PENDING jobs that are missing from the Redis queue (for example after Redis lost its data) are queued again in both modes.

## Prerequisites

This automation assumes Windows guests are prepared before migration:

1. VirtIO/phantom device preparation is already done on the source VM so the guest can boot on Proxmox without the legacy SATA -> SCSI shuffle.
2. VMware Tools are removed before migration (or handled by your existing pre-cutover process).
3. Any VDI / agent lifecycle (uninstall/reinstall/configure) is handled outside this tool by your endpoint management workflow.
4. **VMware snapshots are consolidated/removed on the source VM before migration** so the import captures the current disk state (see note below).
5. **qemu-guest-agent is installed in the guest** (Windows: from the VirtIO ISO; Linux: the `qemu-guest-agent` package). DRIVER_CHECK passes once the agent answers after first boot; the job fails if it does not answer within `worker.guest_agent_ip_timeout_sec`.

### VM tags

Each VM the engine creates is tagged `migration-engine` in Proxmox. When the job ends, it gets one status tag: `migration-engine-completed`, `migration-engine-failed` or `migration-engine-cancelled` (a later run replaces it; other tags are kept). A failed or stopped import leaves a VM tagged `migration-engine-failed` or `migration-engine-cancelled`, which makes leftovers easy to find. A VMID the job did not create (for example one that already existed) is never tagged. Set `proxmox.status_tags: false` to turn tagging off, and `proxmox.post_migrate_tags` (for example `"wave-1"`) for extra tags on completed migrations.

### Guest IP after migration

The migrated VM gets a virtio NIC with a new MAC address, and Linux renames the interface (for example `ens192` becomes `enp6s18`). A guest whose network config names the old interface, or a DHCP reservation for the old MAC, comes up without an address. The job then waits `worker.guest_agent_ipv4_grace_sec` (default 120) for an IPv4, logs a warning naming the interfaces without one, and completes without a guest IP. A self-assigned `169.254.x.x` address (Windows gives one to a NIC with no DHCP lease or static setting) does not count as an IP; the warning names it. To prepare Linux guests, configure the network by match rather than by name (for example systemd-networkd `[Match] Name=en*`). Set `worker.require_guest_ipv4: true` to fail the job instead.

Reference guide used by the team for this prep workflow:

- [How to Migrate Windows VMs from VMware ESXi to Proxmox VE Without Boot Failures](https://www.croit.io/blog/migrate-windows-vms-to-proxmox-ve)

### Snapshots must be consolidated first

If a source VM still has a VMware snapshot, its base VMDK (`vmname.vmdk`) is frozen at the moment the snapshot was taken and the current data lives in a delta chain (`vmname-000001.vmdk`, …). To avoid silently importing stale, snapshot-time data, the tool **refuses** to import a guest whose datastore folder still contains snapshot delta files. Delete/consolidate all snapshots in vSphere, then retry.

### Disks and network cards

The engine copies **every disk** of the source VM that Proxmox reports (its `import-metadata` for the guest's `.vmx`): the boot disk to `scsi0`, the others to `scsi1`, `scsi2` and so on, one after the other under the same import permit. The job fails if one of them can't be copied. The Migrate dialog shows the number of disks per VM, and the job keeps the list.

Check these by hand:

- **Proxmox did not report the disks** (the `.vmx` is not on a linked ESXi storage, or reading it failed): only the boot disk is copied. The dialog and the job say so.
- **`import_mode: nfs` and file paths on the node**: only the VMDK at that path is copied. The job lists the disks that are not.
- **Disks Proxmox can't find** (for example on a datastore it can't see) are missing from its list, so the engine can't warn about them. Compare the number of disks in the dialog with vSphere.
- **A VM with a snapshot** is refused here too, when Proxmox reports a snapshot file as its disk.
- **Several network cards**: only `net0` is set up. The job warns; add the others in Proxmox on the right bridge and VLAN.
- **Windows Server may show the extra disks as offline** after the first boot (its default for disks it has not seen before on a shared bus). Bring them online in Disk Management.

A source VM that was still running when the job was created is not refused, but gets a warning: shut it down before its disks are copied.

## Scope notes

- Core migration path focuses on disk import and bootability on Proxmox with the prepared guest.
- Guest-side agent / VDI lifecycle work is expected to be done externally, not by this tool.

## CPU options (default vs advanced)

CPU behavior is intentionally split into two modes:

- **Default mode (recommended):** keep the imported/template CPU config as-is
  - No forced `cpu=` default is applied, so it does not require root-only `args=` updates.
  - Use this for most migrations unless you have a validated hardware-specific need.

- **Advanced mode (hardware-specific):** custom `args=` CPU flags
  - This path is primarily used to support **Windows VBS** scenarios.
  - The advanced flag list is tuned for specific host CPU/platform behavior and is **not universal**.
  - Before enabling advanced flags in production, the list should be reviewed and confirmed by a Proxmox/hypervisor admin for your exact hardware generation and cluster policy.

### Where an admin changes custom CPU settings

Use this quick map when you need to find CPU controls:

- **Operator UI path (per migration job):**
  - Guests -> Migrate selected -> enable custom CPU preset.
  - This sets `qemu_cpu_preset` on the job request.

- **API path (per migration job):**
  - `POST /jobs` -> set `qemu_cpu_preset`
  - `POST /jobs/migrate-selected` -> set `qemu_cpu_preset`

- **Config path (cluster/environment level):**
  - `config.yaml` -> `proxmox.args_helper_*` credentials for root-capable `args=` writes.
  - `config.yaml` -> optional `proxmox.cpu_presets` map to override advanced preset `-cpu ...` strings per environment/hardware.
  - `config.yaml` -> default Proxmox target settings (`proxmox.*`) used by jobs.

- **Code path (for administrators/developers changing preset definitions):**
  - `app/worker.py` -> `QEMU_CPU_PRESET_ARGS` (the actual advanced `-cpu ...` argument strings).
  - `static/index.html` -> migrate modal CPU preset options shown to operators.

Root-level requirement for advanced mode:

- Proxmox allows writing `args=` only for a root-capable account/token.
- Configure one of these in `config.yaml` under `proxmox`:
  - `args_helper_user` + `args_helper_password` (typically `root@pam`), or
  - `args_helper_token_id` + `args_helper_token_secret` (root-capable token).
- If not configured, advanced preset jobs fail with a permissions error when the worker tries to set `args=`.

In short: the default keeps the imported CPU config; `args=` is an expert path mainly for VBS compatibility/performance tuning and needs a root-capable Proxmox helper credential.

## Parallel imports (key capability)

One of the strongest features of this tool is controlled **parallel disk import**.

- The expensive step is Proxmox `import-from` (reading VMDK data from ESXi-linked storage).
- The worker can run multiple jobs in parallel, but import pressure is controlled **per source bucket** to avoid overloading one ESXi datastore/path.
- Jobs on different buckets can import at the same time; jobs on the same bucket are capped.

### How to enable and tune

1. Run multiple worker processes/containers (for dequeue and pipeline concurrency).
2. Set `worker.max_concurrent_imports_per_esxi_storage` in `config.yaml`.
3. Ensure import paths map cleanly to distinct buckets (for example separate PVE ESXi storage IDs).

Example:

```yaml
worker:
  max_concurrent_imports_per_esxi_storage: 2
  job_thread_pool_size: 24
```

With the example above:

- bucket `sh12` can run 2 concurrent imports,
- bucket `sh13` can run 2 concurrent imports,
- so total concurrent imports can be 4 if jobs are split across both buckets.

### Practical scaling guidance

- Start with `max_concurrent_imports_per_esxi_storage: 1` (safe baseline).
- Increase to `2` only after confirming ESXi datastore/network stability.
- Scale workers only when Redis, the job database, Proxmox API, and storage IO can sustain it.
- Keep VM name uniqueness and VMID safety checks enabled (already handled by the API).

For deeper details and bucket strategy, see [`docs/IMPORT_PARALLELISM.md`](docs/IMPORT_PARALLELISM.md).

## Configuration

- **Example / template:** [config.docker.example.yaml](config.docker.example.yaml)
- **Import parallelism:** [docs/IMPORT_PARALLELISM.md](docs/IMPORT_PARALLELISM.md)
- **Ideas backlog:** [PRODUCT.md](PRODUCT.md)

## Tests

```bash
export MIGRATION_ENGINE_CONFIG="$(pwd)/tests/fixtures/minimal_config.yaml"
pytest
```

Some tests use **fakeredis** (see `requirements-dev.txt`) for queue/job-hash behaviour without a real Redis server. API tests exercise authenticated `/jobs` and `/migration-defaults` with Proxmox calls mocked.

`scripts/ci-local.sh` runs the same checks as CI (pytest and pip-audit) in `.venv-ci` with Python 3.12; add `--image` to build the image too and check that it starts. `scripts/release-local.sh` prepares a release (dry run by default; `--publish` tags it and creates the GitHub release, which publishes the image to GHCR).

### Layout

- `app/`: the code. `app/main.py` is the API and UI, `app/worker.py` the worker; modules import each other as `from app import ui` or `from app.states import ...`.
- `main.py`, `worker.py` at the root: entrypoints only (`uvicorn main:app`, `python worker.py`), so the commands are the same for old and new images.
- `requirements.txt`, `requirements-dev.txt`: exact pins. To upgrade, change the pin, run `scripts/ci-local.sh --image`, and commit both.

### Self-hosted CI on Docker (e.g. Portainer)

Use **`Dockerfile.ci`** + **`docker-compose.ci.yml`**: the image installs dev dependencies and runs `pytest` with **`tests/fixtures/minimal_config.yaml` only** (no production secrets in the build context).

```bash
docker compose -f docker-compose.ci.yml run --rm ci
```

In **Portainer**: build the image with **Dockerfile.ci** (build context = repo root), then either run **`docker compose -f docker-compose.ci.yml run --rm ci`** from the VM shell on a **cron** timer, or add a stack from `docker-compose.ci.yml` and use **Duplicate/Edit** after each merge if you prefer a button-driven rebuild. Do not mount production `config.yaml`; the fixture baked into the image is enough for pytest.

#### Automating CI (no manual uploads)

You do not need to upload the project by hand if the Docker VM can **`git pull`** from **your** Git server (SSH deploy key, or HTTPS with a read-only token).

1. **One-time:** on the VM, `git clone <your-internal-repo-url>` to e.g. `/opt/migration-engine`.
2. **Schedule:** use **cron** or a **systemd timer** to run **`scripts/ci-pull-and-run.sh`** (sets `CI_REPO_DIR` if the clone is not next to `scripts/`). That script pulls latest `main`/`master` and runs `docker compose … run --rm ci`.

**Push-triggered (optional):** if you use **Forgejo / Gitea / GitLab** on the LAN, add a **webhook** on push that `curl`s an HTTPS or HTTP URL on the VM that runs the same script (protect it with a **shared secret** query param or basic auth, or bind to localhost and call it over SSH from the git server). That gives "CI on every push" without any public SaaS.

**Portainer "stack from Git":** if your Portainer version supports deploying a stack from a **private Git** URL with credentials, it can pull the compose file on each **redeploy**; you still need a step that runs **tests** (e.g. a second stack or the cron script above), because the main `docker-compose.yml` is for the app, not pytest.

## Build metadata (optional)

Set **`MIGRATION_ENGINE_GIT_REVISION`** in the environment (e.g. Docker `ARG` / `ENV` at build time) so `/version` and the UI footer show a short git SHA or pipeline id.

---

## The Proxmox Enterprise Lifecycle Suite

This repository is part of an open-source automation suite engineered to bring enterprise orchestration, zero-drama cutovers, and verifiable disaster recovery to **Proxmox VE** and **Proxmox Backup Server**:

| Lifecycle Phase | Project | Description |
| :--- | :--- | :--- |
| **1. Migrate (Day 0)** | [**migration-engine**](https://github.com/Stackvolve/migration-engine) *(this repo)* | VMware ESXi → Proxmox VE mass migration orchestrator (FastAPI + Redis worker queue, direct SCSI boot import, import-metadata firmware/resources, guest-agent checks). |
| **2. Provision (Day 1)** | [**proxmox-guestos-customization**](https://github.com/Stackvolve/proxmox-guestos-customization) | VMware-style Windows template cloning, QGA-driven Sysprep, static/DHCP networking, AD domain join, and bulk VDI rollout sidecar. |
| **3. Recover & Assure (Day 2)** | [**restore-engine**](https://github.com/Stackvolve/restore-engine) | Multi-cluster PBS → PVE disaster recovery orchestrator, automated isolated DR drills, QGA/HTTP assurance gates, and RTO compliance reporting. |
| **4. Foundation (IaC)** | *PVE Infrastructure-as-Code (WIP)* | Declarative cluster state, SDN, Ceph/storage, and zero-drift configuration management *(Public preview coming soon)*. |

### Enterprise Architecture & Commercial Support

Maintained by **Robert Lukan** — Founder & Principal Architect at **Stackvolve Systems Ltd**.  
Planning a large-scale transition off VMware or legacy HCI toward open-source European digital sovereignty? We help organizations design, automate, and execute production Proxmox VE & Ceph migrations and NIS2-compliant DR architectures.  
Connect via [**LinkedIn**](https://www.linkedin.com/in/robertlukan/) or reach out through [**Stackvolve Systems**](https://github.com/Stackvolve).

## License

[MIT](LICENSE), © 2026 Stackvolve Systems Ltd.
