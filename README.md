# pelago

[![Version](https://img.shields.io/badge/version-0.8.0-blue.svg)](debian/changelog)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-Debian%20%2F%20Ubuntu-red.svg)](debian/control)
[![Built With](https://img.shields.io/badge/stack-Python%203.11%2B%20%E2%80%A2%20ext4%20%E2%80%A2%20mergerfs%20%E2%80%A2%20systemd-informational.svg)](#architecture)

**Multi-vault JBOD union manager, per-vault replicator, and split-level free-space equalizer** written in 100% standard-library **Python 3.11+** and backed by independent `ext4` filesystems pooled under `mergerfs`.

Losing any single physical drive loses **only** the data stored on that drive while surviving drives remain mounted and accessible across reboots.

---

## Table of Contents

- [Why Pelago?](#why-pelago)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Core Concepts](#core-concepts)
  - [Shared Physical Drive Pools (`pool`)](#shared-physical-drive-pools-pool)
  - [Split-Level Co-Location (`[colocate]`)](#split-level-co-location-colocate)
  - [Balancing Strategies (`balance_strategy`)](#balancing-strategies-balance_strategy)
  - [Per-Vault Replication (`replication`)](#per-vault-replication-replication)
  - [1M+ File Scaling (`dir_cache`, Rolling Full-Walk & `--full-scan`)](#1m-file-scaling-dir_cache-rolling-full-walk----full-scan)
  - [3-Way Replica Consistency & Conflict Handling](#3-way-replica-consistency--conflict-handling)
  - [Bit-Rot Scrubbing (`scrub`)](#bit-rot-scrubbing-scrub)
  - [Autonomous Bit-Rot Verification (`[integrity]`)](#autonomous-bit-rot-verification-integrity)
  - [SQLite Durability & Recovery (`pelago db`)](#sqlite-durability--recovery-pelago-db)
  - [Safe Disk Lifecycle (`cordon`, `drain`, `remove-disk`)](#safe-disk-lifecycle-cordon-drain-remove-disk)
  - [Phased Migration with External `=RO` Branches](#phased-migration-with-external-ro-branches)
- [Preview Changes Safely with `--simulate` & `--json`](#preview-changes-safely-with---simulate----json)
- [Command Reference](#command-reference)
- [Workload Presets](#workload-presets)
- [Upgrading from `0.7.0`, `0.6.0` & `0.5.5`](#upgrading-from-110-100--055)
- [Packages & Building from Source](#packages--building-from-source)
- [Documentation & Project Links](#documentation--project-links)
- [Legacy `chia-plot-vault` Upgrade & Purge](#legacy-chia-plot-vault-upgrade--purge)
- [Contributing & License](#contributing--license)

---

## Why Pelago?

Home labs and bulk-storage servers often face an awkward trade-off:

- **Traditional RAID / ZFS** requires matching drive sizes, stripes data across disks (spinning up every drive for single-file reads), and turns multi-drive failures into total pool loss.
- **Raw `mergerfs`** solves mixed-size JBOD pooling, but leaves you writing fragile `fstab`/systemd units by hand, watching TV show episodes scatter across five drives, and manually `rsync`-ing files when adding or retiring a disk.

**Pelago** bridges that gap with a clean, declarative, systemd-native layer over `ext4` + `mergerfs`:

- **Mixed-size JBOD native**: Combine any drive capacities without parity tax or rebuild storms.
- **Workload isolation on shared disks**: Run a `replication = 2` photo vault, a `replication = 1` media vault, and a `replication = -1` ephemeral scratch/plot vault on the **same** physical drives.
- **Folder-aware placement & rebalancing**: Keep `series/` spanning all drives while guaranteeing each `series/<showname>/` stays intact on one drive.
- **Zero third-party Python or legacy CLI bloat**: Native Python 3.11+ syscalls (`os.getxattr`/`setxattr`, `renameat2(RENAME_NOREPLACE)`, `F_SETLEASE`, `POSIX_FADV_DONTNEED`, `ioprio_set(IDLE)`, inline BLAKE2b verification, SQLite state under `/var/lib/pelago/`, and `systemd-run` migration) eliminate `attr`, `rsync`, and `screen` runtime dependencies.
- **Predictable operations**: Preview any action—including exact unit moves, projected per-drive free space, and machine-readable `--json` plans—with `--simulate` (`--dry-run`) before changing anything.

---

## Key Features

- **Fault-Isolated Storage**: Independent `ext4` filesystems with `chattr +i` mountpoint guards prevent accidental writes to unmounted root directories.
- **Declarative TOML Configurations**: Inert `/etc/pelago/pools.d/*.toml` and `/etc/pelago/vaults.d/*.toml` configs parsed via stdlib `tomllib` (with automatic `pelago config migrate` conversion from 0.5.x `.conf` files).
- **Shared Backing-Drive Pools (`pool`)**: Mount physical drives once under `/mnt/<pool>-disks/diskXX` and bind multiple vaults via `branch_subdir`.
- **Priority-Ordered Pool Reconciliation (`pelago-pool-reconcile@<pool>.timer`)**: Runs one prioritized `pelago pool reconcile <pool>` pass across member vaults with a single shared `PoolSnapshot`, eliminating lock contention (`pelago-reconcile@<vault>.timer` remains available for standalone vaults).
- **1M+ File `dir_cache` & Rolling Full-Walk Scaling**: Per-directory `(mtime_ns, ctime_ns)` change-skip caching (`dir_cache`) avoids redundant `os.scandir()` calls across unchanged trees while a staggered rolling full-walk (`integrity.full_scan_interval`, or on-demand `--full-scan`) catches in-place edits without directory `mtime` changes—paired with per-unit streaming and chunked SQLite writes.
- **Unified Parallel Staging & `F_SETLEASE` Guard**: Parallel spindle-aware write-through staging with warm TTL retention, SQLite `staging_catalog`, hysteresis eviction, Stage 4 mtime backfill, and kernel `F_SETLEASE` open-writer protection.
- **Per-Vault 3-Way Replication (`replication = -1|0|1|2+`)**: Choose `-1` (ephemeral & autonomously reapable), `0` (ephemeral, skip drain), `1` (single copy), or `2+` (streaming file-level 3-way reconciliation via SQLite `replica_manifest`, union-merging split `mergerfs` directory writes, healing missing copies, preserving divergent edits/type collisions in replicated `.pelago-conflicts/` archives, and enforcing per-file `exclude_glob` + `F_SETLEASE` guards).
- **Autonomous Bit-Rot Baselining & Deadline Verification (`[integrity]`)**: Ceph-style deadline-paced BLAKE2b baselining and background verification decoupled after `pool_lock` release, capturing inline digests at zero extra read cost during copies/migrations, tracking single-copy (`replication = 1`) vaults, and auto-healing (`auto_repair`) corrupted `replication > 1` replicas from verified clean peers.
- **Low-Impact Background Verification (`IOWeight=10`, `ionice`, `/proc/diskstats` Yield)**: Reconciler units enforce `Nice=19`, `IOSchedulingClass=idle`, and `IOWeight=10`, while Python verification/scrubbing invokes `ioprio_set(IDLE)`, `POSIX_FADV_DONTNEED`, and cooperative `/proc/diskstats` in-flight I/O yielding (`integrity.io_yield_busy`).
- **Hardened SQLite Persistence & Corruption Isolation (`pelago db`)**: Schema v3 vault databases enforce `PRAGMA journal_mode = TRUNCATE` and `PRAGMA synchronous = FULL`, isolate corrupt DBs per vault (`[DB-ERROR]`) without halting sibling vaults in `pool reconcile`, `status`, or `pelago-top`, and expose `pelago db status|repair` for diagnostics and quarantine/rebuild.
- **Never-Clobber Destination Commits & Staged Small-File Acceleration**: Destination commits default to `renameat2(RENAME_NOREPLACE)` with conflict-preserving union-merge fallback across equalize, drain, consolidation, replication, and migration paths; staged tree copies batch small-file `fsync` barriers until bottom-up directory `fsync` before atomic commit.
- **Bit-Rot Scrubbing & Conflict Lifecycle (`scrub`, `conflicts`)**: Stream-verify on-disk files/replicas against `replica_manifest` BLAKE2b digests and peer replicas (`pelago scrub --repair` / `--seed-missing`), and inspect, restore, dismiss, or prune preserved conflicts via `pelago conflicts`.
- **Live Hotplug & Disk Lifecycle**: `hot-add`, `hot-remove`, `cordon` (`=NC`), `uncordon` (`=RW`), `drain` (`=RO`), and non-blocking `remove-disk` orchestrated safely with reversible `seteuid`/`setegid` privilege transitions.
- **Zero-Downtime Migration & Read-Only Seed Paths**: Drain legacy paths via `pelago migrate` (`systemd-run` transient units, live `pelago-top` progress/ETA, and `post-drain.d` hooks) or attach read-only directories via `pelago seed-add`.
- **Incremental Outbound Mirrors**: File-level incremental `mirror`, `additive`, and `archive` syncs outside pool mutation locks with `.pelago-mirror-id` sentinels, non-root mount verification, and `max_delete_pct` / offline-disk prune protection.
- **Live TUI & JSON Observability**: Direct-ANSI `pelago-top` (`<0.2%` CPU via `/proc/diskstats` and SQLite `active_transfers`) with `[DB-ERROR]`, `[INTEGRITY-OVERDUE]`, `[INTEGRITY-BUDGET]`, and `[CONFLICTS]` (`[N conflict(s)]` / `open_conflicts`) alerts surfaced in `pelago-top`, `pelago status`, `pelago pool status`, and `pelago rebalance --plan`, plus `--json` output across `status`, `pool status`, `pool reconcile`, `rebalance --plan`, `conflicts`, `scrub`, `db`, `config migrate`, and `top --once`.
- **Debian-Native & Upgrade-Safe**: Built as `Architecture: all`, `lintian`-clean `.deb` packages (`Rules-Requires-Root: no`) that preserve active mounts and running services across package upgrades.

---

## Architecture

```mermaid
flowchart TB
  subgraph Pool["Shared Physical Pool (/etc/pelago/pools.d/main.toml)"]
    D1["disk01 (ext4)<br/>/mnt/main-disks/disk01"]
    D2["disk02 (ext4)<br/>/mnt/main-disks/disk02"]
    D3["disk03 (ext4)<br/>/mnt/main-disks/disk03"]
  end

  subgraph Vaults["Logical MergerFS Vaults (/etc/pelago/vaults.d/*.toml)"]
    V1["images (/mnt/images)<br/>replication = 2 • equal-used-pct"]
    V2["media (/mnt/media)<br/>replication = 1 • colocate.depth = 2"]
    V3["plots (/mnt/plots)<br/>replication = -1 • cache_mode = off"]
  end

  D1 & D2 & D3 --> V1 & V2 & V3
  TP["pelago-pool-reconcile@main.timer<br/>(priority-ordered pass • IOWeight=10)"] --> V1 & V2 & V3
  DB["/var/lib/pelago/{vaults,pools}/*.db<br/>SQLite TRUNCATE/FULL v3 state + dir_cache"] -.-> V1 & V2 & V3
```

---

## Quick Start

### 1. Build & Install

```bash
git clone https://github.com/mattkenn4545/pelago.git
cd pelago
make                                        # runs unit, smoke, and packaging tests, builds .debs, runs lintian
sudo apt install ./dist/pelago_*_all.deb    # or add ./dist/pelago-chia_*_all.deb for Chia integration
```

### 2. Create a Shared Pool & Vaults

```bash
# 1. Initialize a shared physical drive pool
sudo pelago pool init main --disks-base /mnt/main-disks
# Edit /etc/pelago/pools.d/main.toml and populate [[disks]] entries:
#   [[disks]]
#   slot = "01"
#   device = "/dev/disk/by-id/ata-..."
#   state = "normal"

# Preview pool disk partitioning, formatting, and mount units first:
pelago pool setup main --simulate
sudo pelago pool setup main

# 2. Initialize workloads sharing that pool
sudo pelago init media --preset media --pool main
sudo pelago init images --preset general --pool main --replication 2

# Preview and apply vault setup:
pelago setup media --simulate
sudo pelago setup media
sudo pelago setup images

# 3. Inspect pool & vault health (human or --json)
pelago pool status main
pelago status --all --json
```

---

## Core Concepts

### Shared Physical Drive Pools (`pool`)

Physical drive definitions live in `/etc/pelago/pools.d/<pool>.toml` (`name`, `disk_mount_base`, `[[disks]]`, `[[staging]]`, `[[mirrors]]`). Multiple vaults in `/etc/pelago/vaults.d/<vault>.toml` reference `pool = "<pool>"` and store their data under `<disk_mount_base>/diskXX/<branch_subdir>`. A shared pool lock serializes cross-vault rebalancing on the same physical spindles, and `pelago-pool-reconcile@<pool>.timer` runs all member vaults in priority order against one shared `PoolSnapshot`.

### Split-Level Co-Location (`[colocate]`)

In `/etc/pelago/vaults.d/<vault>.toml`:

```toml
[colocate]
depth = 2
rules = { series = 2, movies = 2 }
# Optional rules: "music" = 3, "downloads" = 0
include_glob = ["*"]
exclude_glob = ["*.tmp"]
```

- **At write time**: `pelago` mirrors spanning directories (`depth < target_depth`, e.g., `series/`, `movies/`) across all active `RW` branches and translates `balance_strategy`, `cache_mode`, `drop_cache_on_close`, `min_free_gib`, and co-location depth into `mergerfs` mount options (`category.create=mspmfs` for `equal-free`, `msppfrd` for `equal-used-pct`, `ff` when staging is active, etc.).
- **At rebalance & migration time**: Directories shallower than the target depth are never moved as a block; directories at the target depth (`series/<showname>`) are transferred with native chunked Python I/O, inline BLAKE2b checksum verification (`verify_checksum = true`), `POSIX_FADV_DONTNEED`, staged tree small-file `fsync` batching, and never-clobber destination commits (`renameat2(RENAME_NOREPLACE)`, falling back to conflict-preserving union-merge with `.pelago-conflicts/` archival if a destination already exists). Any split unit is consolidated back onto a single drive.

### Balancing Strategies (`balance_strategy`)

| Strategy | Behavior | Best For |
| :--- | :--- | :--- |
| `equal-free` | Equalizes free GiB across drives | Equal-sized drives or equal write probability |
| `equal-used-pct` | Keeps used `%` proportional to drive capacity | Mixed-size JBOD pools (default for `media`) |
| `equal-used` | Equalizes used GiB across drives | Evenly spreading absolute used data |
| `pack` | Fills one drive before moving to the next | Power saving / idle drive spin-down |

### Per-Vault Replication (`replication`)

| Value | Meaning |
| :--- | :--- |
| `replication = -1` | Ephemeral & **autonomously reapable** (default for `chia-plots`); skipped on `drain`, and oldest units can be reaped when `replication >= 1` vaults fall below `min_free_gib` or lack replication/drain space |
| `replication = 0` | Ephemeral / expendable data; skipped during `pool drain` / `remove-disk` evacuation, never reaped for space |
| `replication = 1` | Default single-copy JBOD storage; moves units off draining drives to healthy `RW` drives |
| `replication = N` (`>= 2`) | Maintains `N` file-level replicas across distinct healthy drives via SQLite `replica_manifest`, union-merging split directory writes, healing missing copies, archiving divergent edits in `.pelago-conflicts/`, and pruning verified excess `RW` copies |

When vaults on the same `pool` use different `balance_strategy` values, **`rebalance.priority`** (default `50`; `20` for `chia-plots`) elects the pool's primary strategy owner, while **`rebalance.scope`** (`auto` \| `pool` \| `vault` \| `yield`) prevents tug-of-war: conflicting usage-based vaults (`equal-used`, `equal-used-pct`) automatically switch to `vault` scope (equalizing only their own bytes), and conflicting `equal-free` vaults `yield` background equalization while keeping their write-time `mergerfs` policy.

### 1M+ File Scaling (`dir_cache`, Rolling Full-Walk & `--full-scan`)

Large vaults (1M+ files) avoid paying a full directory-tree walk on every timer tick:

- **Per-Directory `dir_cache`**: For `replication >= 1` vaults, `scan_pool_snapshot()` caches `(branch_path, unit_rel, dir_rel)` `mtime_ns` and `ctime_ns` in SQLite `dir_cache`. When a directory's timestamps match the cache, `os.scandir()` is skipped cleanly (reducing idle scans to $O(D)$ `lstat`s).
- **Rolling Full-Walk**: To catch rare in-place file edits that update file contents without changing the parent directory's `mtime_ns`, Pelago re-walks a bounded oldest-first slice of directories each pass paced over `integrity.full_scan_interval` (default `"24h"`; `"0"` forces a full walk every pass).
- **Streaming & Chunked Reconciliation**: `_sync_replicas()` streams unit-by-unit, skips clean un-modified units covered by `dir_cache`, limits directory-mtime sync and unit recomputation strictly to modified units, and commits `replica_manifest` / `dir_cache` updates in bounded SQLite chunks.
- **Manual Full-Walk Override**: Pass `--full-scan` to force a complete directory walk for one pass:

```bash
sudo pelago reconcile media --full-scan
sudo pelago pool reconcile main --full-scan
```

### 3-Way Replica Consistency & Conflict Handling

For `replication > 1` vaults (and single-copy `replication == 1` vaults when `[integrity]` is active), Pelago tracks the last-synced and verified state of every file and symlink inside `/var/lib/pelago/vaults/<vault>.db` (`replica_manifest`, schema v3) so split writes under `mergerfs` (`category.create=mspmfs` / `mfs`, `category.action=epall`) never trigger blind whole-directory overwrites:

- **3-Way Reconciliation & Bootstrap**: Periodic passes compare `(size_bytes, mtime_ns)` cleanly without hashing unchanged files (and bootstrap existing `0.6.0` vaults seamlessly). When branches diverge, Pelago streams BLAKE2b digests only on divergent paths: identical digests converge `mtime_ns` with zero conflict, single-sided edits vs. `replica_manifest` fast-forward cleanly, and unique files in pre-existing directories union-merge across replicas.
- **Healing Over Auto-Delete**: Normal deletes through `/mnt/<vault>` (`category.action=epall`) remove files across all online branches atomically. If a file disappears from only a subset of online branches (drive replacement, interrupted write, or `fsck` loss), Pelago treats it as replica loss and heals from surviving healthy copies—pruning `replica_manifest` only when absent from all scanned online branches.
- **Per-File `exclude_glob` & `F_SETLEASE` Guards**: Under `replication > 1`, `exclude_glob` patterns (e.g., `*.tmp`) never hide parent directory units from scanning; matching files and active open writers (`F_SETLEASE` + `/proc`) are skipped individually per file instead of skipping or overwriting an entire directory. Single-copy (`replication == 1`) vaults retain global all-branch exclusion before moving or consolidating directory units.
- **Never-Clobber Destination Commits**: `_commit_staged_dir()` defaults to `renameat2(RENAME_NOREPLACE)`, and both planning and execution check on-disk existence before choosing destinations across `EQUALIZE`, `DRAIN`, `CONSOLIDATE`, `REPLICATE`, and `MIGRATE`—falling back to conflict-preserving union-merge whenever a destination already exists.
- **`.pelago-conflicts/` Preservation & `pelago conflicts`**: On true content divergence or file/dir/symlink type collisions, Pelago retains the newest version (`mtime_ns`, tie-broken by largest `size_bytes`, then lexicographical disk name) at the canonical path across target replicas and archives every losing copy atomically into vault-root `.pelago-conflicts/<YYYYMMDD-HHMMSS>-<tok>/<disk>/<rel_path>` (replicated across up to `target_replicas` healthy drives and recorded in `replica_conflicts`). Conflict archives have **no automatic expiration**, and unresolved counts appear as warning badges in `pelago status`, `pelago pool status`, `pelago rebalance --plan`, and `pelago-top` (`open_conflicts` in `--json`):

```bash
pelago conflicts list --all                         # list open conflicts across vaults
pelago conflicts show <conflict_id> -v images       # inspect winner/loser metadata & BLAKE2b hashes
pelago conflicts restore <conflict_id> -v images --to-canonical   # restore losing copy (archives winner first)
pelago conflicts restore <conflict_id> -v images --path /tmp/copy # restore to a separate path
pelago conflicts dismiss <conflict_id> -v images --delete-archive # dismiss & delete archive files
pelago conflicts prune -v images --older-than 30d --resolved-only # prune resolved/dismissed records
```

### Bit-Rot Scrubbing (`scrub`)

Run on-demand BLAKE2b bit-rot verification against `replica_manifest` and peer replicas under `ioprio_set(IDLE)` (`ionice` idle class) without polluting the page cache (`POSIX_FADV_DONTNEED`):

```bash
pelago scrub images                                 # verify all manifested files/replicas (exit 2 if issues remain)
pelago scrub --all --repair                         # heal corrupt copies on replication > 1 from verified peers (skips integrity=false vaults)
pelago scrub images --seed-missing                  # backfill missing baseline BLAKE2b digests for healthy matching replicas
```

Supports `replication == 1` vaults when `[integrity]` is active or explicitly targeted (`--all` skips vaults where `integrity.enabled = false`, such as `chia-plots`). With `--repair` on `replication > 1` vaults that have a verified clean peer, Pelago atomically overwrites the corrupted replica (discarding the corrupt bytes rather than writing bit-rotted payloads to `.pelago-conflicts/`, while recording a `scrub-corrupt` audit row in `replica_conflicts`); if no verified healthy copy exists, it records a conflict alert rather than guessing destructively.

### Autonomous Bit-Rot Verification (`[integrity]`)

Pelago `0.8.0` adds Ceph-style autonomous bit-rot baselining and deadline-paced verification configured per vault under `[integrity]` in `/etc/pelago/vaults.d/<vault>.toml`:

```toml
[integrity]
enabled = "auto"            # "auto" (active when replication >= 0), true, or false (false in chia-plots)
verify_deadline = "30d"     # rolling BLAKE2b verification horizon ("0" = baseline only)
full_scan_interval = "24h"  # rolling dir_cache full-walk cadence ("0" = full walk every pass)
budget_seconds = 30         # max wall-clock seconds per pass for baselining/verification
budget_bytes = "0"          # optional per-pass byte cap ("0" = time-bounded only)
auto_repair = true          # automatically heal replication > 1 corruptions from verified clean peers
io_yield_busy = true        # yield between 1 MiB hash chunks when /proc/diskstats shows active I/O
```

- **Zero-Extra-Read Inline Baselining**: Every file copy, staging flush, rebalance move, replica heal, and migration captures its BLAKE2b digest and `verified_at` timestamp inline during the transfer with zero extra disk reads.
- **Decoupled Post-Lock Execution**: Autonomous baselining and rolling verification run **after** releasing `pool_lock` (holding only the per-vault lock), so background hashing never blocks sibling vaults or staging flushes.
- **Deadline Pacing & Alerts**: Verification credit accumulates smoothly against `verify_deadline` (`db_meta` pacing state). Overdue files surface `[INTEGRITY-OVERDUE]`, sustained budget starvation (3+ consecutive passes) surfaces `[INTEGRITY-BUDGET]`, and open conflict/bit-rot records surface `[CONFLICTS]` across `pelago status`, `pelago pool status`, `pelago rebalance --plan`, `pelago db status`, and `pelago-top`.
- **`auto_repair` & Single-Copy Safety**: On `replication > 1` vaults with `auto_repair = true`, verified bit-rot with a clean peer heals automatically (discarding corrupt bytes and logging a `scrub-corrupt` audit row). On `replication == 1` vaults, normal user edits (changed `size_bytes` or `mtime_ns`) silently re-baseline while unchanged metadata with a BLAKE2b mismatch records an open `scrub-corrupt` alert without overwriting data.
- **Low-Impact `ionice` / `IOWeight=10` / `/proc/diskstats` Stack**: Systemd units (`pelago-reconcile@.service` and `pelago-pool-reconcile@.service`) enforce `Nice=19`, `IOSchedulingClass=idle`, and `IOWeight=10`; in-process hashing sets Linux `ioprio_set(IDLE)` (`ionice` idle class), streams with `POSIX_FADV_DONTNEED`, and checks kernel `/proc/diskstats` (`ios_in_progress`) between 1 MiB chunks (`io_yield_busy = true`) to yield immediately to competing media streams or workloads.

### SQLite Durability & Recovery (`pelago db`)

Vault databases under `/var/lib/pelago/vaults/*.db` (schema v3) use `PRAGMA journal_mode = TRUNCATE` and `PRAGMA synchronous = FULL` for power-loss durability. If an underlying disk error or external fault corrupts a vault database:

- **Per-Vault Corruption Isolation**: `PRAGMA quick_check(1)` and `sqlite3.DatabaseError` handling isolate failures to the affected vault (`[DB-ERROR]`), allowing healthy sibling vaults in `pelago pool reconcile`, `pelago status`, and `pelago-top` to keep running normally.
- **Inspection & Quarantine Recovery**:

```bash
pelago db status --all                   # inspect PRAGMA quick_check, schema v3, journal/sync mode & integrity metrics
pelago db status media --json            # machine-readable DB health and integrity pacing JSON
sudo pelago db repair media              # quarantine corrupt DB (.db.corrupt.<ts>) & rebuild clean schema v3 DB
sudo pelago db repair media --force      # force quarantine & rebuild even when healthy (supports --simulate)
```

After `pelago db repair <vault>`, existing files re-baseline automatically on subsequent reconciliation passes (or immediately via `pelago scrub <vault> --seed-missing`).

### Safe Disk Lifecycle (`cordon`, `drain`, `remove-disk`)

Prepare drives for maintenance or permanent retirement without taking the vault offline:

1. **`pelago pool cordon <pool> <diskXX>`**: Sets the disk's mergerfs branches to `=NC` (no new writes, reads still served; excluded from healthy replica counts).
2. **`pelago pool uncordon <pool> <diskXX>`**: Restores `=RW` and triggers reconciliation to prune excess replicas.
3. **`pelago pool drain <pool> <diskXX>`**: Sets branches to `=RO` and triggers reconciliation to evacuate `replication >= 1` vaults onto healthy `RW` drives.
4. **`pelago pool remove-disk <pool> <diskXX>`**: Non-blocking workflow—marks the disk `state = "removing"`, evacuates all `replication >= 1` vaults, and atomically detaches, unmounts, and removes the slot from `[[disks]]` once drained (pass `--skip-drain` to remove immediately).

### Phased Migration with External `=RO` Branches

Migrate existing data into a replicated vault without copying twice or risking the source:

```bash
# Attach an existing directory as a read-only (=RO) seed path
sudo pelago seed-add images /mnt/legacy-photos

# Pelago counts =RO seed copies toward replication = 2 and replicates them into the pool
# without ever writing to or deleting from /mnt/legacy-photos.
# Once satisfied, detach the seed path:
sudo pelago seed-remove images /mnt/legacy-photos
```

---

## Preview Changes Safely with `--simulate` & `--json`

Pass `--simulate` (or `--dry-run`) to any mutating command—even as an unprivileged user—to preview config, mount, and unit-level data-move impacts before making changes, or pass `--json` to read/plan commands for scripting:

```bash
$ pelago pool drain main disk01 --simulate
[SIMULATE] Would update /etc/pelago/pools.d/main.toml: disk01 -> drain (branch mode =RO)
[SIMULATE] Would update vault 'media' (/mnt/media): /mnt/main-disks/disk01/media=RO
[SIMULATE] [DRAIN] Moving dir disk01:movies/Example (14.20 GiB) -> disk02

$ pelago rebalance media --plan --json
```

---

## Command Reference

| Command | Description |
| :--- | :--- |
| `pelago status [<vault> \| --all] [--json]` | Show mount state, branches, free space, unit counts, staging queues, DB health (`[DB-ERROR]`), integrity summary (`[INTEGRITY-OVERDUE]`, `[INTEGRITY-BUDGET]`), open conflict alerts (`[CONFLICTS]` / `open_conflicts`), active transfers, and reconcile timer status |
| `pelago top [<vault>] [-p <pool>] [-i <sec>] [--once] [--json]` | Launch `pelago-top` live terminal dashboard with `[DB-ERROR]`, `[INTEGRITY-OVERDUE]`, `[INTEGRITY-BUDGET]`, and `[CONFLICTS]` alert badges (or single-shot text/JSON snapshot) |
| `pelago presets` | List available workload presets |
| `pelago init <vault> [options]` | Create vault `.toml` config (`--preset`, `--pool`, `--strategy`, `--colocate-depth`, `--replication`, `--mount`, `--user`) |
| `pelago setup [<vault>]` | Partition/format unlabeled disks, render systemd mounts, sync live xattrs, and enable `pelago-pool-reconcile@.timer` / `pelago-reconcile@.timer` |
| `pelago rebalance [<vault>] [--plan \| --status \| --once \| --sync-dirs \| --full-scan \| --mirrors-only [--force-prune]] [--json]` | Inspect imbalance, run streaming 3-way reconciliation/equalization + decoupled `[integrity]` verification (`--full-scan` bypasses `dir_cache`), or sync outbound mirrors incrementally without pool locks (alias: `reconcile`) |
| `pelago conflicts [list\|show\|restore\|dismiss\|prune] [options]` | Inspect, restore, dismiss, or prune preserved `.pelago-conflicts/` replica conflicts (`--json`, `--simulate`) |
| `pelago scrub [<vault> \| --all] [--repair] [--seed-missing] [--json]` | Stream-verify on-disk files/replicas with BLAKE2b (`ioprio_set(IDLE)`) against `replica_manifest`, heal bit-rot from verified peers (`--repair`), and backfill digests (`--seed-missing`) |
| `pelago db status [<vault> \| --all] [--json]` | Inspect vault SQLite DB health (`PRAGMA quick_check`), schema v3, journal/sync mode, row counts, and `[integrity]` pacing/alert metrics |
| `pelago db repair <vault> [--force] [--simulate] [--json]` | Quarantine a corrupt vault SQLite DB (`.db.corrupt.<ts>`) under vault lock and recreate a clean schema v3 database |
| `pelago migrate [<vault>] [--start-background \| --status \| --foreground]` | Drain `migration.sources` into the vault via `systemd-run` (`pelago-migrate-<vault>`) and run `post-drain.d` hooks |
| `pelago hot-add [<vault>] <diskXX>` | Mount and live-attach a drive branch to mergerfs |
| `pelago hot-remove [<vault>] <diskXX>` | Live-detach and unmount a drive (preserving shared pool mounts still used by sibling vaults) |
| `pelago seed-add [<vault>] <path> [--ro \| --mirror [options]]` | Attach a read-only (`=RO`) seed (`mirrors.seeds`) or outbound mirror (`mirrors.paths`) |
| `pelago seed-remove [<vault>] <path> [--mirror]` | Detach a read-only seed or outbound mirror path without touching its files |
| `pelago mirror-add [<vault>] <path> [--transient] [--mode mirror\|additive\|archive] [options]` | Attach a persistent or transient/removable outbound backup mirror (`mirrors.paths`, sentinel + mount/degraded guards, `--min-free`, `--max-delete-pct`, `--stale-after`, `--include`) |
| `pelago mirror-remove [<vault>] <path>` | Detach an outbound mirror path without touching its files (alias: `seed-remove --mirror`) |
| `pelago stage-add [<vault>] <path> [--ttl <dur>] [options]` | Attach or partially update a volatile write-through staging tier (`staging.paths`, default TTL `1h`; `--min-free`, `--high-water`, `--low-water`, `--backfill-age`, `--backfill-max-pct`) |
| `pelago stage-remove [<vault>] <path> [--skip-flush]` | Flush staged units into the vault pool and detach staging |
| `pelago stage-evict [<vault>] [--all \| --older-than <dur> \| --target-free <size>]` | Safely evict verified backed warm files from staging (`F_SETLEASE` open-writer + live HDD checks) |
| `pelago config migrate [--all \| <path>...] [--dry-run] [--quiet] [--overwrite] [--json]` | Inertly convert legacy 0.5.x Bash `.conf` files into `.toml` (`*.conf.bak` retained) |
| `pelago pool status [<pool> \| --all] [--json]` | Show pool disk health, slot states (`normal`, `cordoned`, `drained`, `removing`), member vaults, DB/integrity alerts (`[DB-ERROR]`, `[INTEGRITY-OVERDUE]`, `[INTEGRITY-BUDGET]`), and open conflict totals (`open_conflicts`) |
| `pelago pool init <pool>` | Create a shared pool configuration in `/etc/pelago/pools.d/<pool>.toml` |
| `pelago pool setup <pool>` | Partition, format, and mount all physical disks in a pool |
| `pelago pool reconcile [<pool>] [--plan] [--full-scan] [--force-prune] [--json]` | Run priority-ordered reconciliation across all member vaults using a single shared `PoolSnapshot` (`dir_cache`, `--full-scan` override, per-vault DB corruption isolation, and post-lock `[integrity]` passes) |
| `pelago pool hot-add / hot-remove <pool> <diskXX>` | Mount/unmount a physical disk across all vaults in the pool |
| `pelago pool cordon / uncordon / drain <pool> <diskXX>` | Transition a disk across `=NC` (cordoned), `=RW` (normal), and `=RO` (draining) |
| `pelago pool remove-disk <pool> <diskXX> [--skip-drain]` | Non-blocking drain + permanent removal from pool and vault mounts |
| `pelago pool stage-add / stage-remove <pool> <path> [options]` | Attach/update or flush-detach pool-wide fast staging (`[[staging]]`; default active for `replication <= 1`) |
| `pelago pool mirror-add / mirror-remove <pool> <path> [options]` | Attach/detach pool-wide outbound mirror (`[[mirrors]]`; default active for `replication >= 1`, opt in/out via `use_pool_mirror`) |
| `pelago pool import <vault> [<pool>]` | Migrate a standalone vault into a shared `pool` |

Add `--simulate` (`--dry-run`) to any mutating command above to preview without modifying the system.

### Configuration Persistence

- **Persisted atomically to `/etc/pelago/pools.d/<pool>.toml` & `/etc/pelago/vaults.d/<vault>.toml`** (and re-rendered into systemd `.mount` units):
  - `init` / `pool init` — creates pool and vault configuration files.
  - `pool import` — moves `[[disks]]` definitions into `pools.d/<pool>.toml` and sets `pool` in `vaults.d/<vault>.toml`.
  - `pool cordon` / `uncordon` / `drain` — updates `[[disks]]` `state` (`cordoned`, `normal`, `drained`).
  - `pool remove-disk` — marks disk `removing`, evacuates data, then removes the slot from `[[disks]]` in `pools.d/<pool>.toml` once finalized.
  - `seed-add` / `seed-remove` (aliases: `branch-add` / `branch-remove`) — updates `mirrors.seeds` in `vaults.d/<vault>.toml`.
  - `pool mirror-add` / `pool mirror-remove` & `mirror-add` / `mirror-remove` (or `seed-add --mirror`) — updates `[[mirrors]]` or `[[mirrors.paths]]` (with `.pelago-mirror-id` target sentinels).
  - `pool stage-add` / `pool stage-remove` & `stage-add` / `stage-remove` — updates `[[staging]]` or `[[staging.paths]]` and re-renders `.mount` units (`category.create=ff`).
- **Runtime-only (does not edit `[[disks]]` in config)**:
  - `hot-add` / `hot-remove` and `pool hot-add` / `pool hot-remove` — start/stop the existing disk `.mount` unit and attach/detach its branch live in `mergerfs`. Use `pool remove-disk` to permanently remove a disk from configuration.

### Warm Landing & Cache Options

Set per-vault under `[storage]` and `[staging]` in `/etc/pelago/vaults.d/<vault>.toml` (and via `stage-add` / `pool stage-add` flags):

- **`storage.drop_cache_on_close`** (`true` | `false`, default `true`): Controls `mergerfs` `dropcacheonclose`; `pelago setup` syncs both `cache.files` (`cache_mode`) and `dropcacheonclose` live via native `os.setxattr`.
- **`staging.warm_retention`** (`"auto"` | `true` | `false`, default `"auto"`): Enables volatile write-through warm retention on staging tiers for `replication >= 1` vaults (`ttl > 0`). New/modified files sync promptly to HDDs while remaining warm on staging under the SQLite `staging_catalog` (`/var/lib/pelago/vaults/<vault>.db`) until TTL expiry or space pressure triggers verified eviction (`stage-evict` or automatic reclamation).
- **`staging.high_water_pct`** (default `75`), **`staging.low_water_pct`** (default `65`), **`staging.min_free`** (default `min_free_bytes`/`min_free_gib`): Hysteresis space bounds and absolute free-space floor for staging eviction (also triggered across sibling vaults sharing pool `[[staging]]`).
- **`staging.sync_delay`** (default `"0"`): Minimum file idle duration before write-through HDD sync.
- **`staging.warm_max_age`** (default disabled), **`staging.backfill_max_pct`** (default `50`), **`staging.backfill_max_file_size`** (default `"25G"`), **`staging.backfill_per_pass`** (default `"50G"`): Opt-in `mtime` recency backfill (Stage 4, lowest priority) that promotes recently modified HDD files (`age < warm_max_age && age < ttl`) onto staging using `renameat2(RENAME_NOREPLACE)` without counting as a durable replica.

---

## Workload Presets

Installed under `/usr/share/pelago/presets/`:

| Preset | Source | Strategy | Cache | Co-location | Default Replication |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `media` | [media.toml](share/presets/media.toml) | `equal-used-pct` | `partial` | `depth = 2` (`series = 2`, `movies = 2`) | `1` |
| `largefile` | [largefile.toml](share/presets/largefile.toml) | `equal-free` | `off` | `depth = 0` | `1` |
| `general` | [general.toml](share/presets/general.toml) | `equal-free` | `partial` | `depth = 1` | `1` |
| `chia-plots` (`pelago-chia`) | [chia-plots.toml](share/presets/chia-plots.toml) | `equal-free` | `off` (+`parallel-direct-writes`) | `depth = 0`, `include_glob = ["*.plot"]`, `ttl = "0s"` | `-1` (reapable, prio `20`) |

---

## Upgrading from `0.7.0`, `0.6.0` & `0.5.5`

- **From `0.7.0` → `0.8.0`**: Existing vault SQLite databases under `/var/lib/pelago/vaults/*.db` (`schema_version = 2`) auto-migrate idempotently to `schema_version = 3` (`replica_manifest.verified_at`, `dir_cache`, `idx_dir_cache_full_scan`, and `PRAGMA synchronous = FULL`) on first run. Existing vaults inherit `[integrity]` defaults (`enabled = "auto"`, `verify_deadline = "30d"`, `full_scan_interval = "24h"`, `budget_seconds = 30`, `auto_repair = true`, `io_yield_busy = true`; disabled in `chia-plots`), `dir_cache` change-skipping (`replication >= 1`), and systemd `IOWeight=10` without stopping active mounts or running reconciler services.
- **From `0.6.0` → `0.7.0`**: Existing vault SQLite databases under `/var/lib/pelago/vaults/*.db` (`schema_version = 1`) auto-migrate idempotently to `schema_version = 2` (`replica_manifest` and `replica_conflicts`) on first run. On first `0.7.0` reconciliation, matching replicas populate `replica_manifest` without blind re-copying; run `pelago scrub <vault> --seed-missing` afterward if you want to backfill baseline BLAKE2b digests across all existing replicated files.
- **From `0.5.5` (`.conf` to `.toml`)**: Upgrading automatically converts `/etc/pelago/pools.d/*.conf` and `/etc/pelago/vaults.d/*.conf` to `*.toml` (preserving originals as `*.conf.bak`), migrates shared-pool `pelago-reconcile@<vault>.timer` units to `pelago-pool-reconcile@<pool>.timer` without stopping active mounts or running services, and auto-imports legacy state/logs into `/var/lib/pelago/` SQLite databases on first run. To preview conversion ahead of time:

```bash
pelago config migrate --all --dry-run
```

---

## Packages & Building from Source

Building via [Makefile](Makefile) requires **no root privileges** and produces three `Architecture: all`, `lintian`-clean Debian packages in `dist/`:

1. **`pelago`**: Core Python 3.11+ multi-vault manager (`/usr/bin/pelago`, `/usr/bin/pelago-top`, `/usr/share/pelago/pelago/*.py`), TOML presets, bash completion, man pages, and `pelago-pool-reconcile@.service`/`.timer` + `pelago-reconcile@.service`/`.timer`.
2. **`pelago-chia`**: Optional Chia farming integration (`chia-plots` preset, active BladeBit plotter guard, Chia harvester `post-drain.d` hook, and `pelago-chia-reclaim-zfs`).
3. **`chia-plot-vault`**: Transitional dummy package (`Section: oldlibs`) for clean migration from legacy `chia-plot-vault` installations.

```bash
make test    # run Python unit tests, smoke-test.sh, and packaging-test.sh unprivileged
make deb     # build all three .deb packages into dist/
make lint    # run lintian on all built .deb packages
make clean   # remove build artifacts and dist/
```

**Runtime Dependencies** ([`debian/control`](debian/control)): `python3 (>= 3.11)`, `e2fsprogs`, `mergerfs (>= 2.35)`, `parted`, `smartmontools`, `systemd` (plus `procps` for `pelago-chia`).

---

## Documentation & Project Links

- Manual pages: [`man/pelago.1`](man/pelago.1) (`man pelago`), [`man/pelago-top.1`](man/pelago-top.1) (`man pelago-top`), [`man/pelago-chia-reclaim-zfs.1`](man/pelago-chia-reclaim-zfs.1)
- Systemd units & templates: [`systemd/`](systemd/) (`pelago-pool-reconcile@.service`, `pelago-pool-reconcile@.timer`, `pelago-reconcile@.service`, `pelago-reconcile@.timer`) and [`share/systemd/`](share/systemd/) (`disk.mount.in`, `vault.mount.in`)
- Test suites: [`tests/unit/`](tests/unit/), [`tests/smoke-test.sh`](tests/smoke-test.sh), [`tests/packaging-test.sh`](tests/packaging-test.sh)
- Release history: [`debian/changelog`](debian/changelog)

---

## Legacy `chia-plot-vault` Upgrade & Purge

Installing `pelago`, `pelago-chia`, and the transitional `chia-plot-vault` package upgrades legacy `chia-plot-vault` installations in-place, migrates `/etc/chia-plot-vault/vault.conf` to `/etc/pelago/vaults.d/plots.toml`, and replaces the legacy `0.2.1` `postrm` script so `sudo apt purge chia-plot-vault` cleanly removes `/etc/chia-plot-vault` and legacy timer state with zero downtime.

---

## Contributing & License

Contributions, bug reports, and pull requests are welcome. Please run `make` (`make test`, `make deb`, `make lint`) unprivileged before submitting changes to ensure all unit, smoke, packaging, and `lintian` checks pass.

Licensed under the [MIT License](LICENSE) © 2026 Matthew Kennedy.
