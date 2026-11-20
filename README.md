# pelago

[![Version](https://img.shields.io/badge/version-0.5.4-blue.svg)](debian/changelog)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-Debian%20%2F%20Ubuntu-red.svg)](debian/control)
[![Built With](https://img.shields.io/badge/stack-Bash%20%E2%80%A2%20ext4%20%E2%80%A2%20mergerfs%20%E2%80%A2%20systemd-informational.svg)](#architecture)

**Multi-vault JBOD union manager, per-vault replicator, and split-level free-space equalizer** backed by independent `ext4` filesystems pooled under `mergerfs`.

Losing any single physical drive loses **only** the data stored on that drive while surviving drives remain mounted and accessible across reboots.

---

## Table of Contents

- [Why Pelago?](#why-pelago)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Core Concepts](#core-concepts)
  - [Shared Physical Drive Pools (`DISK_POOL`)](#shared-physical-drive-pools-disk_pool)
  - [Split-Level Co-Location (`COLOCATE_DEPTH` & `COLOCATE_RULES`)](#split-level-co-location-colocate_depth--colocate_rules)
  - [Balancing Strategies (`BALANCE_STRATEGY`)](#balancing-strategies-balance_strategy)
  - [Per-Vault Replication (`REPLICATION`)](#per-vault-replication-replication)
  - [Safe Disk Lifecycle (`cordon`, `drain`, `remove-disk`)](#safe-disk-lifecycle-cordon-drain-remove-disk)
  - [Phased Migration with External `=RO` Branches](#phased-migration-with-external-ro-branches)
- [Preview Changes Safely with `--simulate`](#preview-changes-safely-with---simulate)
- [Command Reference](#command-reference)
- [Workload Presets](#workload-presets)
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
- **Workload isolation on shared disks**: Run a `REPLICATION=2` photo vault, a `REPLICATION=1` media vault, and a `REPLICATION=0` ephemeral scratch/plot vault on the **same** physical drives.
- **Folder-aware placement & rebalancing**: Keep `series/` spanning all drives while guaranteeing each `series/<showname>/` stays intact on one drive.
- **Predictable operations**: Preview any action—including exact unit moves and projected per-drive free space—with `--simulate` (`--dry-run`) before changing anything.

---

## Key Features

- **Fault-Isolated Storage**: Independent `ext4` filesystems with `chattr +i` mountpoint guards prevent accidental writes to unmounted root directories.
- **Shared Backing-Drive Pools (`DISK_POOL`)**: Mount physical drives once under `/mnt/<pool>-disks/diskXX` and bind multiple vaults via `BRANCH_SUBDIR`.
- **Automatic Reconciliation (`pelago-reconcile@<vault>.timer`)**: Background systemd timer + service runs crash recovery, split-unit consolidation, replica sync/pruning, disk drain evacuation, and hysteresis-guarded free-space equalization.
- **Per-Vault Replication (`REPLICATION=0|1|2+`)**: Choose `0` (ephemeral, skip drain), `1` (single copy), or `2+` (unit-level mirroring across distinct physical drives).
- **Live Hotplug & Disk Lifecycle**: `hot-add`, `hot-remove`, `cordon` (`=NC`), `uncordon` (`=RW`), `drain` (`=RO`), and non-blocking `remove-disk` orchestrated safely in the background.
- **Zero-Downtime Migration & Read-Only Seed Paths**: Drain legacy paths via `pelago migrate` (with `post-drain.d` hooks) or attach existing directories read-only with `pelago seed-add <vault> <path>` to replicate data non-destructively into the pool.
- **Universal `--simulate` (`--dry-run`)**: Runs unprivileged across all commands without mutating configs, mounts, systemd units, or disk contents.
- **Debian-Native & Upgrade-Safe**: Built as `lintian`-clean `.deb` packages (`Rules-Requires-Root: no`) that preserve active mounts and running services across package upgrades.

---

## Architecture

```mermaid
flowchart TB
  subgraph Pool["Shared Physical Pool (/etc/pelago/pools.d/main.conf)"]
    D1["disk01 (ext4)<br/>/mnt/main-disks/disk01"]
    D2["disk02 (ext4)<br/>/mnt/main-disks/disk02"]
    D3["disk03 (ext4)<br/>/mnt/main-disks/disk03"]
  end

  subgraph Vaults["Logical MergerFS Vaults (/etc/pelago/vaults.d/*.conf)"]
    V1["images (/mnt/images)<br/>REPLICATION=2 • equal-used-pct"]
    V2["media (/mnt/media)<br/>REPLICATION=1 • COLOCATE_DEPTH=2"]
    V3["plots (/mnt/plots)<br/>REPLICATION=0 • cache.files=off"]
  end

  D1 & D2 & D3 --> V1 & V2 & V3
  T["pelago-reconcile@&lt;vault&gt;.timer<br/>(ionice idle / nice 15)"] --> V1 & V2 & V3
```

---

## Quick Start

### 1. Build & Install

```bash
git clone https://github.com/mattkenn4545/pelago.git
cd pelago
make                                        # runs unprivileged smoke + packaging tests, builds .debs, runs lintian
sudo apt install ./dist/pelago_*_all.deb    # or add ./dist/pelago-chia_*_all.deb for Chia integration
```

### 2. Create a Shared Pool & Vaults

```bash
# 1. Initialize a shared physical drive pool
sudo pelago pool init main --disks-base /mnt/main-disks
# Edit /etc/pelago/pools.d/main.conf and populate VAULT_DISKS=("01:/dev/disk/by-id/..." "02:/dev/disk/by-id/...")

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

# 3. Inspect pool & vault health
pelago pool status main
pelago status --all
```

---

## Core Concepts

### Shared Physical Drive Pools (`DISK_POOL`)

Physical drive definitions live in `/etc/pelago/pools.d/<pool>.conf` (`POOL_NAME`, `DISK_MOUNT_BASE`, `VAULT_DISKS`, `CORDONED_DISKS`, `DRAINED_DISKS`, `REMOVING_DISKS`). Multiple vaults in `/etc/pelago/vaults.d/<vault>.conf` reference `DISK_POOL="<pool>"` and store their data under `<DISK_MOUNT_BASE>/diskXX/<BRANCH_SUBDIR>`. A shared pool lock serializes cross-vault rebalancing on the same physical spindles.

### Split-Level Co-Location (`COLOCATE_DEPTH` & `COLOCATE_RULES`)

In `/etc/pelago/vaults.d/<vault>.conf`:

```bash
COLOCATE_DEPTH=2
COLOCATE_RULES=(
  "series:2"      # series/ spans drives; series/<showname> stays together on 1 drive
  "movies:2"      # movies/ spans drives; movies/<title> stays together on 1 drive
  # "music:3"     # music/ & music/<artist>/ span drives; music/<artist>/<album> stays on 1 drive
  # "downloads:0" # individual files land and rebalance independently
)
```

- **At write time**: `pelago` mirrors spanning directories (`depth < target_depth`, e.g., `series/`, `movies/`) across all active `RW` branches and automatically translates `BALANCE_STRATEGY`, `CACHE_MODE`, `MIN_FREE_GIB`, and co-location depth into `mergerfs` mount options (`category.create=mspmfs` for `equal-free`, `pfrd` for `equal-used-pct`, etc.).
- **At rebalance & migration time**: Directories shallower than the target depth are never moved as a block; directories at the target depth (`series/<showname>`) are transferred and verified with `rsync --fsync` + tree digests as indivisible atomic units. Any split unit is automatically consolidated back onto a single drive.

### Balancing Strategies (`BALANCE_STRATEGY`)

| Strategy | Behavior | Best For |
| :--- | :--- | :--- |
| `equal-free` | Equalizes free GiB across drives | Equal-sized drives or equal write probability |
| `equal-used-pct` | Keeps used `%` proportional to drive capacity | Mixed-size JBOD pools (default for `media`) |
| `equal-used` | Equalizes used GiB across drives | Evenly spreading absolute used data |
| `pack` | Fills one drive before moving to the next | Power saving / idle drive spin-down |

### Per-Vault Replication (`REPLICATION`)

| Value | Meaning |
| :--- | :--- |
| `REPLICATION=-1` | Ephemeral & **autonomously reapable** (default for `chia-plots`); skipped on `drain`, and oldest units can be reaped when `REPLICATION >= 1` vaults fall below `MIN_FREE_GIB` or lack replication/drain space |
| `REPLICATION=0` | Ephemeral / expendable data; skipped during `pool drain` / `remove-disk` evacuation, never reaped for space |
| `REPLICATION=1` | Default single-copy JBOD storage; moves units off draining drives to healthy `RW` drives |
| `REPLICATION=N` (`>= 2`) | Maintains `N` copies of each atomic unit on distinct drives, syncing stale replicas by mtime/digest and pruning excess `RW` copies |

When vaults on the same `DISK_POOL` use different `BALANCE_STRATEGY` values, **`REBALANCE_PRIORITY`** (default `50`; `20` for `chia-plots`) elects the pool's primary strategy owner, while **`REBALANCE_SCOPE`** (`auto` \| `pool` \| `vault` \| `yield`) prevents tug-of-war: conflicting usage-based vaults (`equal-used`, `equal-used-pct`) automatically switch to `vault` scope (equalizing only their own bytes), and conflicting `equal-free` vaults `yield` background equalization while keeping their write-time `mergerfs` policy.

### Safe Disk Lifecycle (`cordon`, `drain`, `remove-disk`)

Prepare drives for maintenance or permanent retirement without taking the vault offline:

1. **`pelago pool cordon <pool> <diskXX>`**: Sets the disk's mergerfs branches to `=NC` (no new writes, reads still served; excluded from healthy replica counts).
2. **`pelago pool uncordon <pool> <diskXX>`**: Restores `=RW` and triggers reconciliation to prune excess replicas.
3. **`pelago pool drain <pool> <diskXX>`**: Sets branches to `=RO` and triggers `pelago-reconcile@<vault>.service` to evacuate `REPLICATION >= 1` vaults onto healthy `RW` drives.
4. **`pelago pool remove-disk <pool> <diskXX>`**: Non-blocking workflow—queues drain across all `REPLICATION >= 1` vaults, chains them via `pelago-reconcile@`, and automatically detaches, unmounts, and removes the slot from `VAULT_DISKS` once drained (pass `--skip-drain` to remove immediately).

### Phased Migration with Read-Only Seed Paths

Migrate existing data into a replicated vault without copying twice or risking the source:

```bash
# Attach an existing directory as a read-only (=RO) seed path
sudo pelago seed-add images /mnt/legacy-photos

# Pelago counts =RO seed copies toward REPLICATION=2 and replicates them into the pool
# without ever writing to or deleting from /mnt/legacy-photos.
# Once satisfied, detach the seed path:
sudo pelago seed-remove images /mnt/legacy-photos
```

---

## Preview Changes Safely with `--simulate`

Pass `--simulate` (or `--dry-run`) to any command—even as an unprivileged user—to see exact config, mount, and unit-level data-move impacts before making changes:

```bash
$ pelago pool drain main disk01 --simulate
[SIMULATE] Would update /etc/pelago/pools.d/main.conf: disk01 -> drain (branch mode =RO)
[SIMULATE] Would update vault 'media' (/mnt/media): /mnt/main-disks/disk01/media=RO
[SIMULATE] [DRAIN] Moving dir disk01:movies/Example (14.20 GiB) -> disk02

=== Simulation Summary (media) ===
  Projected copies/moves : 1 unit(s) (14.20 GiB)
  Projected removals     : 1 unit(s) (14.20 GiB)
  Projected RW drive free space:
    disk02     4120.80 GiB free of 9311.68 GiB (55% used)
    disk03     5494.45 GiB free of 11173.45 GiB (50% used)
```

---

## Command Reference

| Command | Description |
| :--- | :--- |
| `pelago status [<vault> \| --all]` | Show mount state, branches, free space, unit counts, and reconcile timer status |
| `pelago presets` | List available workload presets |
| `pelago init <vault> [options]` | Create vault config (`--preset`, `--pool`, `--strategy`, `--colocate-depth`, `--replication`, `--mount`, `--user`) |
| `pelago setup [<vault>]` | Partition/format unlabeled disks, render systemd mounts, and enable `pelago-reconcile@<vault>.timer` |
| `pelago rebalance [<vault>] [--plan \| --status \| --once \| --sync-dirs \| --mirrors-only [--force-prune]]` | Inspect imbalance, run reconciliation, or sync outbound mirrors immediately without pool locks |
| `pelago migrate [<vault>] [--start-background \| --status]` | Drain `MIGRATION_SOURCES` into the vault and run `post-drain.d` hooks |
| `pelago hot-add [<vault>] <diskXX>` | Mount and live-attach a drive branch to mergerfs |
| `pelago hot-remove [<vault>] <diskXX>` | Live-detach and unmount a drive (preserving shared pool mounts still used by sibling vaults) |
| `pelago seed-add [<vault>] <path> [--ro \| --mirror [options]]` | Attach a read-only (`=RO`) seed (`SEED_PATHS`) or outbound mirror (`MIRROR_PATHS`) |
| `pelago seed-remove [<vault>] <path> [--mirror]` | Detach a read-only seed or outbound mirror path without touching its files |
| `pelago mirror-add [<vault>] <path> [--transient] [--mode mirror\|additive\|archive] [options]` | Attach a persistent or transient/removable outbound backup mirror (`MIRROR_PATHS`, sentinel + mount/degraded guards, `--min-free`, `--max-delete-pct`, `--stale-after`, `--include`) |
| `pelago mirror-remove [<vault>] <path>` | Detach an outbound mirror path without touching its files (alias: `seed-remove --mirror`) |
| `pelago stage-add [<vault>] <path> [--ttl <dur>] [options]` | Attach or update a volatile write-through staging tier (`STAGING_PATHS`, default TTL `1h`; `--min-free`, `--high-water`, `--low-water`, `--backfill-age`, `--backfill-max-pct`) |
| `pelago stage-remove [<vault>] <path> [--skip-flush]` | Flush staged units into the vault pool and detach staging |
| `pelago stage-evict [<vault>] [--all \| --older-than <dur> \| --target-free <size>]` | Safely evict verified backed warm files from staging (skips un-backed, dirty, or open files) |
| `pelago pool status [<pool> \| --all]` | Show pool disk health, slot states (`NORMAL`, `CORDONED`, `DRAINING`, `REMOVING`), and member vaults |
| `pelago pool init <pool>` | Create a shared pool configuration in `/etc/pelago/pools.d/<pool>.conf` |
| `pelago pool setup <pool>` | Partition, format, and mount all physical disks in a pool |
| `pelago pool hot-add / hot-remove <pool> <diskXX>` | Mount/unmount a physical disk across all vaults in the pool |
| `pelago pool cordon / uncordon / drain <pool> <diskXX>` | Transition a disk across `=NC` (cordoned), `=RW` (normal), and `=RO` (draining) |
| `pelago pool remove-disk <pool> <diskXX> [--skip-drain]` | Non-blocking drain + permanent removal from pool and vault mounts |
| `pelago pool stage-add / stage-remove <pool> <path> [options]` | Attach/update or flush-detach pool-wide fast staging (`POOL_STAGING_PATHS`; default active for `REPLICATION<=1`) |
| `pelago pool mirror-add / mirror-remove <pool> <path> [options]` | Attach/detach pool-wide outbound mirror (`POOL_MIRROR_PATHS`; default active for `REPLICATION>=1`, opt in/out via `USE_POOL_MIRROR`) |
| `pelago pool import <vault> [<pool>]` | Migrate a standalone vault into a shared `DISK_POOL` |

Add `--simulate` (`--dry-run`) to any mutating command above to preview without modifying the system.

### Configuration Persistence

- **Persisted to `/etc/pelago/pools.d/<pool>.conf` & `/etc/pelago/vaults.d/<vault>.conf`** (and re-rendered into systemd `.mount` units):
  - `init` / `pool init` — creates pool and vault configuration files.
  - `pool import` — moves disk definitions into `pools.d/<pool>.conf` and sets `DISK_POOL` in `vaults.d/<vault>.conf`.
  - `pool cordon` / `uncordon` / `drain` — updates `CORDONED_DISKS`, `DRAINED_DISKS`, and `REMOVING_DISKS` in `pools.d/<pool>.conf`.
  - `pool remove-disk` — queues `DRAINED_DISKS` / `REMOVING_DISKS`, then removes the slot from `VAULT_DISKS` (and state arrays) in `pools.d/<pool>.conf` once finalized.
  - `seed-add` / `seed-remove` (aliases: `branch-add` / `branch-remove`) — updates `SEED_PATHS` in `vaults.d/<vault>.conf`.
  - `pool mirror-add` / `pool mirror-remove` & `mirror-add` / `mirror-remove` (or `seed-add --mirror`) — updates `POOL_MIRROR_PATHS` or `MIRROR_PATHS` (outside `mergerfs`, with `.pelago-mirror-id` target sentinels).
  - `pool stage-add` / `pool stage-remove` & `stage-add` / `stage-remove` — updates `POOL_STAGING_PATHS` or `STAGING_PATHS` and re-renders `.mount` units (`category.create=ff`).
- **Runtime-only (does not edit `VAULT_DISKS` in config)**:
  - `hot-add` / `hot-remove` and `pool hot-add` / `pool hot-remove` — start/stop the existing disk `.mount` unit and attach/detach its branch live in `mergerfs`. Use `pool remove-disk` to permanently remove a disk from configuration.

### Warm Landing & Cache Options

Set per-vault in `/etc/pelago/vaults.d/<vault>.conf` (and via `stage-add` / `pool stage-add` flags):

- **`DROP_CACHE_ON_CLOSE`** (`1` | `0`, default `1`): Controls `mergerfs` `dropcacheonclose`; `pelago setup` syncs both `cache.files` (`CACHE_MODE`) and `dropcacheonclose` live via `setfattr`.
- **`STAGING_WARM_RETENTION`** (`auto` | `1` | `0`, default `auto`): Enables volatile write-through warm retention on `STAGING_DIRS` / `POOL_STAGING_PATHS` for `REPLICATION >= 1` vaults (`TTL > 0`). New/modified files replicate promptly to HDDs while remaining warm on staging under the reconciler's per-file catalog (`${STATE_DIR}/staging/<hash>.catalog`) until TTL expiry or space pressure triggers verified eviction (`stage-evict` or automatic Stage 2/3 reclamation).
- **`STAGING_HIGH_WATER_PCT`** (default `75`), **`STAGING_LOW_WATER_PCT`** (default `65`), **`STAGING_MIN_FREE`** (default `MIN_FREE_BYTES`/`MIN_FREE_GIB`): Hysteresis space bounds and absolute free-space floor for staging eviction (also triggered across sibling vaults sharing `POOL_STAGING_PATHS`).
- **`STAGING_SYNC_DELAY`** (default `0`): Minimum file idle duration before write-through HDD sync.
- **`STAGING_WARM_MAX_AGE`** (default disabled), **`STAGING_BACKFILL_MAX_PCT`** (default `50`), **`STAGING_BACKFILL_MAX_FILE_SIZE`** (default `25G`), **`STAGING_BACKFILL_PER_PASS`** (default `50G`): Opt-in `mtime` recency backfill (Stage 4, lowest priority) that copies recently modified HDD files (`age < STAGING_WARM_MAX_AGE && age < TTL`) onto staging without counting as a durable replica.

---

## Workload Presets

Installed under `/usr/share/pelago/presets/`:

| Preset | Source | Strategy | Cache | Co-location | Default Replication |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `media` | [media.conf](share/presets/media.conf) | `equal-used-pct` | `partial` | `COLOCATE_DEPTH=2` (`series:2`, `movies:2`) | `1` |
| `largefile` | [largefile.conf](share/presets/largefile.conf) | `equal-free` | `off` | `COLOCATE_DEPTH=0` | `1` |
| `general` | [general.conf](share/presets/general.conf) | `equal-used-pct` | `partial` | `COLOCATE_DEPTH=1` | `1` |
| `chia-plots` (`pelago-chia`) | [chia-plots.conf](share/presets/chia-plots.conf) | `equal-free` | `off` (+`parallel-direct-writes`) | `COLOCATE_DEPTH=0`, `EXCLUDE_GLOB="*.tmp"`, `STAGING_TTL=0s` | `-1` (reapable, prio `20`) |

---

## Packages & Building from Source

Building via [Makefile](Makefile) requires **no root privileges** and produces three `lintian`-clean Debian packages in `dist/`:

1. **`pelago`**: Core multi-vault manager (`/usr/bin/pelago`), presets, bash completion, man page, and `pelago-reconcile@.service`/`.timer`.
2. **`pelago-chia`**: Optional Chia farming integration (`chia-plots` preset, active BladeBit plotter guard, Chia harvester `post-drain.d` hook, and `pelago-chia-reclaim-zfs`).
3. **`chia-plot-vault`**: Transitional dummy package (`Section: oldlibs`) for clean migration from legacy `chia-plot-vault` installations.

```bash
make test    # run unprivileged smoke-test.sh and packaging-test.sh
make deb     # build all three .deb packages into dist/
make lint    # run lintian on all built .deb packages
make clean   # remove build artifacts and dist/
```

**Runtime Dependencies** ([`debian/control`](debian/control)): `mergerfs (>= 2.35)`, `attr`, `e2fsprogs`, `parted`, `rsync`, `screen`, `smartmontools`, `systemd` (plus `procps` for `pelago-chia`).

---

## Documentation & Project Links

- Manual pages: [`man/pelago.1`](man/pelago.1) (`man pelago`), [`man/pelago-chia-reclaim-zfs.1`](man/pelago-chia-reclaim-zfs.1)
- Systemd units & templates: [`systemd/`](systemd/) (`pelago-reconcile@.service`, `pelago-reconcile@.timer`, `disk.mount.in`, `vault.mount.in`)
- Test suites: [`tests/smoke-test.sh`](tests/smoke-test.sh), [`tests/packaging-test.sh`](tests/packaging-test.sh)
- Release history: [`debian/changelog`](debian/changelog)

---

## Legacy `chia-plot-vault` Upgrade & Purge

Installing `pelago`, `pelago-chia`, and the transitional `chia-plot-vault` package upgrades legacy `chia-plot-vault` installations in-place, migrates `/etc/chia-plot-vault/vault.conf` to `/etc/pelago/vaults.d/plots.conf`, and replaces the legacy `0.2.1` `postrm` script so `sudo apt purge chia-plot-vault` cleanly removes `/etc/chia-plot-vault` and legacy timer state with zero downtime.

---

## Contributing & License

Contributions, bug reports, and pull requests are welcome. Please run `make` (`make test`, `make deb`, `make lint`) unprivileged before submitting changes to ensure all smoke, packaging, and `lintian` checks pass.

Licensed under the [MIT License](LICENSE) © 2026 Matthew Kennedy.
