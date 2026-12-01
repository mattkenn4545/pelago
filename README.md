# pelago

[![Version](https://img.shields.io/badge/version-1.0.0-blue.svg)](debian/changelog)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-Debian%20%2F%20Ubuntu-red.svg)](debian/control)
[![Built With](https://img.shields.io/badge/stack-Python%203.11%2B%20%E2%80%A2%20ext4%20%2F%20XFS%20%E2%80%A2%20mergerfs%20%E2%80%A2%20systemd-informational.svg)](#architecture)

**Multi-vault JBOD union manager, per-vault replicator, and folder-aware space balancer** built in zero-dependency Python 3.11+ over independent POSIX drives (`ext4`, `xfs`, or pre-mounted drives) and `mergerfs`.

Combine drives of any size into shared pools where losing a physical drive loses **only** the data on that drive—and optionally replicate, stage, mirror, and verify critical data per workload.

---

## Table of Contents

- [Why Pelago?](#why-pelago)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Core Capabilities](#core-capabilities)
  - [Shared Pools & Balancing Strategies](#shared-pools--balancing-strategies)
  - [Folder Co-Location (`[colocate]`)](#folder-co-location-colocate)
  - [Per-Vault Replication & Conflicts (`replication`)](#per-vault-replication--conflicts-replication)
  - [Bit-Rot Protection (`[integrity]` & `scrub`)](#bit-rot-protection-integrity--scrub)
  - [Fast Staging, Read-Only Seeds & Outbound Mirrors](#fast-staging-read-only-seeds--outbound-mirrors)
  - [Safe Disk Lifecycle & Zero-Downtime Migration](#safe-disk-lifecycle--zero-downtime-migration)
  - [Live Monitoring (`pelago-top`), Alerts & DB Recovery](#live-monitoring-pelago-top-alerts--db-recovery)
- [Workload Presets](#workload-presets)
- [Command Reference](#command-reference)
- [Packages, Building & Upgrading](#packages-building--upgrading)
- [Documentation & Project Links](#documentation--project-links)
- [Contributing & License](#contributing--license)

---

## Why Pelago?

Home labs and bulk-storage servers often face an awkward trade-off:

- **Traditional RAID / ZFS** requires matching drive sizes, stripes data across disks (spinning up every drive for single-file reads), and turns multi-drive failures into total pool loss.
- **Raw `mergerfs`** solves mixed-size JBOD pooling, but leaves you writing `fstab`/systemd units by hand, watching TV show episodes scatter across five drives, and manually moving files when adding or retiring a disk.

**Pelago** bridges that gap with a declarative, systemd-native management layer over independent drives pooled by `mergerfs`:

- **Mixed-size JBOD native**: Combine any drive capacities with zero parity tax, no array rebuild storms, and simple single-disk recovery on any Linux host.
- **Workload isolation on shared disks**: Run a `replication = 2` photo vault, a `replication = 1` media vault, and an autonomously reapable `replication = -1` scratch/plot vault on the **same** physical drives.
- **Flexible backing filesystems**: Provision new drives as `ext4` (default) or `xfs`, attach pre-mounted POSIX drives (`managed = false`, e.g. existing `XFS`, `Btrfs`, `ZFS`, or `LUKS` mounts), and pair with any filesystem for staging (NVMe/ZFS), read-only seeds, or outbound mirrors (exFAT/NTFS/SMB/rclone).
- **Zero external tool bloat**: Pure Python 3.11+ standard library—no `attr`, `rsync`, or `screen` dependencies.

---

## Key Features

- **Fault-Isolated Storage**: Independent POSIX filesystems (`ext4` default, optional `xfs`, or pre-mounted unmanaged drives) pooled under `mergerfs`, with unmounted mountpoint guards that prevent accidental writes to the root disk ([architecture](docs/architecture.md#storage-stack--filesystem-design)).
- **Shared Drive Pools**: Share one set of physical disks across multiple vaults with priority-ordered reconciliation and mixed-strategy conflict resolution ([architecture](docs/architecture.md#pool-reconciliation-priority--scope)).
- **Folder-Aware Placement**: Keep categories like `series/` spanning all drives while keeping each `series/<showname>/` intact on one drive during both writes and rebalancing ([architecture](docs/architecture.md#storage-stack--filesystem-design)).
- **Per-Vault Replication & Conflict Safety**: Maintain 2+ file-level replicas across distinct drives with never-clobber commits, split-write union merging, and `.pelago-conflicts/` preservation ([architecture](docs/architecture.md#3-way-replication-never-clobber-commits--conflict-preservation)).
- **Autonomous Bit-Rot Verification**: Background BLAKE2b baselining, deadline-paced verification, automatic repair of redundant copies, and cooperative idle I/O yielding so media streams stay uninterrupted ([architecture](docs/architecture.md#autonomous-bit-rot-verification-integrity--background-io-throttling)).
- **1M+ File Scaling**: Directory timestamp caching and rolling full-walks keep idle timer passes fast even on million-file trees ([architecture](docs/architecture.md#1m-file-scaling-dir_cache--rolling-full-walk)).
- **Fast Write-Through Staging**: Land new writes on NVMe/SSD/ZFS staging with warm TTL retention, space-pressure eviction, and optional recency backfill ([architecture](docs/architecture.md#warm-staging-eviction--recency-backfill-staging)).
- **Seeds, Mirrors & Safe Disk Lifecycle**: Attach read-only migration seeds (`=RO`), sync outbound backup targets (`mirror`/`additive`/`archive`), and live-`cordon`, `drain`, or `remove-disk` without downtime ([architecture](docs/architecture.md#outbound-mirrors-mirrors--migration-hooks)).
- **Safe Previews & Live Monitoring**: Preview any mutating command with `--simulate`, script with `--json`, and watch live I/O, transfers, and health alerts in `pelago-top` ([architecture](docs/architecture.md#sqlite-persistence-schema-v1--corruption-isolation)).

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
  TP["pelago-pool-reconcile@main.timer<br/>(priority-ordered pass • idle I/O)"] --> V1 & V2 & V3
  DB["/var/lib/pelago/{vaults,pools}/*.db<br/>SQLite persistent state &amp; dir_cache"] -.-> V1 & V2 & V3
```

See the full technical deep-dive in [docs/architecture.md](docs/architecture.md).

---

## Quick Start

### Prerequisites

- **Target OS**: Debian / Ubuntu with `python3 (>= 3.11)`, `mergerfs (>= 2.35)`, `e2fsprogs`, `parted`, `smartmontools`, and `systemd` (plus optional `xfsprogs` when provisioning managed `xfs` drives).
- **Build tools** (to build `.deb` packages from source via `make`):

```bash
sudo apt install build-essential debhelper dpkg-dev lintian
```

### 1. Build & Install

```bash
git clone https://github.com/mattkenn4545/pelago.git
cd pelago
make                                        # runs unit, smoke, and packaging tests, builds .debs, runs lintian
sudo apt install ./dist/pelago_*_all.deb    # optionally add ./dist/pelago-chia_*_all.deb for Chia integration
```

### 2. Create a Shared Pool & Vaults

```bash
# 1. Initialize a shared physical drive pool (defaults to ext4; pass --filesystem xfs for XFS)
sudo pelago pool init main --disks-base /mnt/main-disks
# Edit /etc/pelago/pools.d/main.toml and populate [[disks]] entries:
#   [[disks]]
#   slot = "01"
#   device = "/dev/disk/by-id/ata-..."
#   state = "normal"
#
#   # Optional: attach an existing pre-mounted POSIX drive (XFS/Btrfs/ZFS/LUKS) without formatting:
#   # [[disks]]
#   # slot = "02"
#   # managed = false
#   # mount_path = "/mnt/existing-drive"
#   # state = "normal"

# Preview partitioning, formatting, and mount units first:
pelago pool setup main --simulate
sudo pelago pool setup main

# 2. Initialize workloads sharing that pool
sudo pelago init media --preset media --pool main
sudo pelago init images --preset general --pool main --replication 2

# Preview and apply vault setup:
pelago setup media --simulate
sudo pelago setup media
sudo pelago setup images

# 3. Inspect pool & vault health (live TUI, human-readable, or --json)
pelago-top                         # live terminal monitor (or `pelago top`)
pelago pool status main
pelago status --all --json
```

### 3. Preview Changes Safely with `--simulate` & `--json`

Pass `--simulate` (or `--dry-run`) to any mutating command—even unprivileged—to inspect config, mount, and unit-level move plans before applying anything:

```bash
$ pelago pool drain main disk01 --simulate
[SIMULATE] Would update /etc/pelago/pools.d/main.toml: disk01 -> drain (branch mode =RO)
[SIMULATE] Would update vault 'media' (/mnt/media): /mnt/main-disks/disk01/media=RO
[SIMULATE] [DRAIN] Moving dir disk01:movies/Example (14.20 GiB) -> disk02

$ pelago rebalance media --plan --json
```

---

## Core Capabilities

### Shared Pools & Balancing Strategies

Multiple vaults in `/etc/pelago/vaults.d/<vault>.toml` can reference `pool = "<pool>"` in `/etc/pelago/pools.d/<pool>.toml`. A single pool timer (`pelago-pool-reconcile@<pool>.timer`) reconciles all member vaults in `rebalance.priority` order without lock contention or duplicate disk scans.

| Strategy | Behavior | Best For |
| :--- | :--- | :--- |
| `equal-free` | Equalizes free GiB across drives | Equal-sized drives or equal write probability |
| `equal-used-pct` | Keeps used `%` proportional to drive capacity | Mixed-size JBOD pools (default for `media`) |
| `equal-used` | Equalizes used GiB across drives | Evenly spreading absolute used data |
| `pack` | Fills one drive before moving to the next | Power saving / idle drive spin-down |

When vaults sharing a pool configure different strategies, `rebalance.priority` and `rebalance.scope` (`auto` | `pool` | `vault` | `yield`) resolve conflicts cleanly ([details](docs/architecture.md#pool-reconciliation-priority--scope)).

### Folder Co-Location (`[colocate]`)

Keep high-level folders spanning all drives while keeping individual shows, albums, or project directories intact on one drive:

```toml
[colocate]
depth = 2
rules = { series = 2, movies = 2 }
# Optional overrides: "music" = 3, "downloads" = 0
include_glob = ["*"]
exclude_glob = ["*.tmp"]
```

- **At write time**: Spanning parent directories (`series/`, `movies/`) exist across active drives so new subtrees (`series/<showname>`) land cleanly on one drive.
- **At rebalance time**: Rebalancing moves atomic units (`series/<showname>`) with BLAKE2b verification, never-clobber commits, and automatic consolidation of any split units ([details](docs/architecture.md#storage-stack--filesystem-design)).

### Per-Vault Replication & Conflicts (`replication`)

| Value | Meaning |
| :--- | :--- |
| `replication = -1` | Ephemeral & **autonomously reapable** (default for `chia-plots`); skipped on `drain`, and oldest units are reclaimed when `replication >= 1` vaults need headroom |
| `replication = 0` | Ephemeral / expendable data; skipped during disk `drain` / `remove-disk` evacuation, never reaped automatically |
| `replication = 1` | Standard single-copy JBOD storage; evacuated off draining drives to healthy `RW` drives |
| `replication = N` (`>= 2`) | File-level 3-way replication across `N` distinct drives, union-merging split directory writes, healing missing copies, and pruning verified excess copies |

When two branches diverge with conflicting edits, Pelago keeps the newest copy at the canonical path and preserves every losing version safely under `.pelago-conflicts/` (never auto-expired):

```bash
pelago conflicts list --all                                      # list open conflicts across vaults
pelago conflicts show <conflict_id> -v images                    # inspect winner/loser metadata & BLAKE2b hashes
pelago conflicts restore <conflict_id> -v images --to-canonical  # restore losing copy (archives winner first)
pelago conflicts restore <conflict_id> -v images --path /tmp/out # restore to a separate path
pelago conflicts dismiss <conflict_id> -v images --delete-archive
pelago conflicts prune -v images --older-than 30d --resolved-only
```

See [3-Way Replication & Conflict Preservation](docs/architecture.md#3-way-replication-never-clobber-commits--conflict-preservation) and [1M+ File Scaling](docs/architecture.md#1m-file-scaling-dir_cache--rolling-full-walk) for internals.

### Bit-Rot Protection (`[integrity]` & `scrub`)

Pelago automatically records BLAKE2b file baselines during transfers and verifies data against a rolling deadline in the background at idle I/O priority—automatically healing corrupted replicas on `replication > 1` vaults (`auto_repair = true`) and raising alerts on single-copy vaults:

```toml
[integrity]
enabled = "auto"            # "auto" (active for replication >= 0), true, or false
verify_deadline = "30d"     # rolling verification horizon ("0" = baseline only)
full_scan_interval = "24h"  # rolling full-walk cadence ("0" = full walk every pass)
budget_seconds = 30         # max seconds per pass for background verification
budget_bytes = "0"          # optional byte cap per pass ("0" = time-bounded only)
auto_repair = true          # heal replication > 1 corruptions from verified clean peers
io_yield_busy = true        # yield when backing disks have active workload I/O
```

Run on-demand verification or digest backfilling anytime with `pelago scrub`:

```bash
pelago scrub images                        # verify files/replicas (exits 2 if issues remain)
pelago scrub --all --repair                # repair bit-rot on replication > 1 vaults from clean peers
pelago scrub images --seed-missing         # backfill missing baseline BLAKE2b digests
```

See [Autonomous Bit-Rot Verification & I/O Throttling](docs/architecture.md#autonomous-bit-rot-verification-integrity--background-io-throttling).

### Fast Staging, Read-Only Seeds & Outbound Mirrors

- **Fast Staging Tiers (`stage-add`, `stage-remove`, `stage-evict`)**: Land new writes on SSD/NVMe/ZFS first with warm TTL retention (`staging.warm_retention = "auto"`, `high_water_pct = 75`, `low_water_pct = 65`), optional recency backfill (`warm_max_age`), and automatic ZFS dataset tuning tips ([details](docs/architecture.md#warm-staging-eviction--recency-backfill-staging)).
- **Read-Only Seeds (`seed-add`, `seed-remove`)**: Attach existing directories as `=RO` branches to import or count them toward `replication >= 2` without ever modifying or deleting from the seed path:

```bash
sudo pelago seed-add images /mnt/archive-photos
sudo pelago seed-remove images /mnt/archive-photos
```

- **Outbound Mirrors (`mirror-add`, `mirror-remove`)**: Maintain incremental `mirror`, `additive`, or `archive` copies on external/removable drives (with target identity verification, non-POSIX FS support, and offline-disk prune protection) without holding pool locks ([details](docs/architecture.md#outbound-mirrors-mirrors--migration-hooks)):

```bash
sudo pelago mirror-add images /mnt/usb-backup --transient --mode archive --require-mount
sudo pelago rebalance images --mirrors-only
```

### Safe Disk Lifecycle & Zero-Downtime Migration

- **Disk Lifecycle**: Transition pool disks cleanly without taking vaults offline:
  1. `pelago pool cordon <pool> <diskXX>` — stop new writes (`=NC`) and exclude from healthy replica counts.
  2. `pelago pool uncordon <pool> <diskXX>` — restore `=RW` and prune excess replicas.
  3. `pelago pool drain <pool> <diskXX>` — mark `=RO` and evacuate `replication >= 1` vaults onto healthy drives.
  4. `pelago pool remove-disk <pool> <diskXX> [--skip-drain]` — drain, unmount, and remove the slot from configuration.
  5. `pelago pool hot-add` / `hot-remove <pool> <diskXX>` — attach or detach configured drives live.
- **Background Migration (`migrate`)**: Drain `migration.sources` into a vault in the background (`--start-background`), watch live progress in `pelago-top`, and trigger optional `post-drain.d` cleanup hooks ([details](docs/architecture.md#outbound-mirrors-mirrors--migration-hooks)).

### Live Monitoring (`pelago-top`), Alerts & DB Recovery

`pelago-top` (also runnable as `pelago top`) provides a single-screen, direct-ANSI live terminal dashboard for shared pools, backing disk utilization and live `/proc/diskstats` I/O bars, raw vs. effective free space (including reclaimable `replication = -1` headroom), fast staging queues, per-vault integrity and timer status, active reconciler transfers, and recent reconciler logs. Press `h` (or `?`) for the help/color legend, `r` to refresh immediately, or `q` to quit.

![pelago-top live terminal monitor](docs/images/pelago-top.png)

```bash
pelago-top                         # live 2s dashboard across all pools & vaults
pelago-top -p main -i 1            # filter to one pool with 1s refresh
pelago-top --once --json           # single-shot structured JSON snapshot for scripting
```

`pelago status`, `pelago pool status`, `pelago rebalance --plan`, and `pelago-top` surface actionable health badges and support `--json` scripting:

- `[CONFLICTS]` — unresolved entries in `.pelago-conflicts/` (`pelago conflicts list`).
- `[INTEGRITY-OVERDUE]` / `[INTEGRITY-BUDGET]` — files past `verify_deadline` or 3+ passes constrained by verification budget.
- `[DB-ERROR]` — isolated per-vault SQLite database error (healthy sibling vaults continue uninterrupted).

Inspect or recover vault state databases anytime ([details](docs/architecture.md#sqlite-persistence-schema-v1--corruption-isolation)):

```bash
pelago db status --all             # check DB health, schema v1, row counts & integrity metrics
sudo pelago db repair media        # quarantine corrupt DB and rebuild clean state (supports --force, --simulate)
```

---

## Workload Presets

Installed under `/usr/share/pelago/presets/` (use `pelago presets [--json]` to list):

| Preset | Source | Strategy | Cache | Co-location | Default Replication |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `media` | [media.toml](share/presets/media.toml) | `equal-used-pct` | `partial` | `depth = 2` (`series = 2`, `movies = 2`) | `1` |
| `largefile` | [largefile.toml](share/presets/largefile.toml) | `equal-free` | `off` | `depth = 0` | `1` |
| `general` | [general.toml](share/presets/general.toml) | `equal-free` | `partial` | `depth = 1` | `1` |
| `chia-plots` (`pelago-chia`) | [chia-plots.toml](share/presets/chia-plots.toml) | `equal-free` | `off` | `depth = 0`, `*.plot`, `ttl = "0s"` | `-1` (reapable, prio `20`) |

All managed vault mounts enable `parallel-direct-writes=true` by default for direct-I/O concurrency.

---

## Command Reference

| Command | Description |
| :--- | :--- |
| `pelago status [<vault> \| --all] [--json]` | Show mount state, branches, effective free space, staging queues, DB/integrity health, conflict alerts, and timers |
| `pelago-top` / `pelago top [<vault>] [-p <pool>] [-i <sec>] [--once] [--json]` | Launch `pelago-top` live terminal dashboard (`--json` implies single-shot output and exits) |
| `pelago presets [--json]` | List available workload presets |
| `pelago init <vault> [options]` | Create vault `.toml` config (`--preset`, `--pool`, `--mount`, `--branch-subdir`, `--strategy`, `--colocate-depth`, `--replication`, `--priority`, `--rebalance-scope`, `--user`) |
| `pelago setup [<vault>] [--skip-fail-test]` | Partition/format uninitialized disks, render systemd mounts, sync live xattrs, and enable reconcile timers |
| `pelago rebalance [<vault> \| --pool <pool>] [--plan \| --status \| --once \| --sync-dirs \| --full-scan \| --mirrors-only [--force-prune] \| --incoming-size <size>] [--json]` | Plan or run streaming 3-way reconciliation, space equalization, staging flush/eviction, background `[integrity]` verification, or lock-free mirror sync (alias: `reconcile`) |
| `pelago conflicts [list\|show\|restore\|dismiss\|prune] [options]` | Inspect, restore, dismiss, or prune preserved `.pelago-conflicts/` conflicts (`--json`, `--simulate`) |
| `pelago scrub [<vault> \| --all] [--repair] [--seed-missing] [--json]` | Stream-verify files/replicas with BLAKE2b (`--repair` heals from clean peers; `--seed-missing` backfills baselines) |
| `pelago db status [<vault> \| --all] [--json]` | Inspect vault SQLite DB health, schema v1, row counts, and `[integrity]` pacing/alert metrics |
| `pelago db repair <vault> [--force] [--simulate] [--json]` | Quarantine a corrupt vault DB and recreate a clean schema v1 database |
| `pelago migrate [<vault>] [--start-background \| --status \| --foreground] [--streams <N>] [--skip-hooks] [--json]` | Drain `migration.sources` into the vault via `systemd-run` and run `post-drain.d` hooks |
| `pelago hot-add / hot-remove [<vault>] <diskXX>` | Live-attach or detach a configured drive branch without editing config |
| `pelago seed-add / seed-remove [<vault>] <path> [--ro \| --mirror \| --stage]` | Attach or detach a read-only (`=RO`) seed path (or delegate to `--mirror` / `--stage`) |
| `pelago mirror-add / mirror-remove [<vault>] <path> [options]` | Attach or detach an outbound mirror (`--transient`, `--mode mirror\|additive\|archive`, `--min-free`, `--max-delete-pct`, `--stale-after`, `--include`, `--require-mount`) |
| `pelago stage-add / stage-remove [<vault>] <path> [options]` | Attach/update (`--ttl`, `--min-free`, `--high-water`, `--low-water`, `--backfill-age`, `--backfill-max-pct`) or flush-detach (`--skip-flush`) a staging tier |
| `pelago stage-evict [<vault>] [--all \| --older-than <dur> \| --target-free <size>] [--force]` | Safely evict verified warm files from staging |
| `pelago config` | Configuration utilities (reserved) |
| `pelago pool status [<pool> \| --all] [--json]` | Show pool disk states (`normal`, `cordoned`, `drained`, `removing`), member vaults, and aggregate alerts |
| `pelago pool init / setup <pool>` | Create `/etc/pelago/pools.d/<pool>.toml` (`--filesystem ext4\|xfs`, `--mkfs-args`) and partition/format/mount managed pool disks (or verify unmanaged mounts) |
| `pelago pool reconcile [<pool>] [--plan] [--full-scan] [--force-prune] [--json]` | Run priority-ordered reconciliation across all member vaults using a single shared snapshot |
| `pelago pool hot-add / hot-remove <pool> <diskXX>` | Mount/unmount a configured disk across all vaults in the pool |
| `pelago pool cordon / uncordon / drain <pool> <diskXX>` | Transition a disk across `=NC` (cordoned), `=RW` (normal), and `=RO` (draining) |
| `pelago pool remove-disk <pool> <diskXX> [--skip-drain]` | Non-blocking drain, unmount, and permanent removal from pool config |
| `pelago pool stage-add / stage-remove <pool> <path> [options]` | Attach/update or flush-detach pool-wide fast staging (`[[staging]]`) |
| `pelago pool mirror-add / mirror-remove <pool> <path> [options]` | Attach or detach a pool-wide outbound mirror (`[[mirrors]]`) |
| `pelago pool import <vault> [<pool>]` | Migrate a standalone vault into a shared `pool` |

Add `--simulate` (`--dry-run`) to any mutating command to preview changes without modifying the system.

> **Config Persistence vs. Runtime**: Commands like `init`, `pool import`, `cordon`/`uncordon`/`drain`, `remove-disk`, `seed-add`/`remove`, `mirror-add`/`remove`, and `stage-add`/`remove` atomically persist to `/etc/pelago/{pools,vaults}.d/*.toml` and re-render `.mount` units. `hot-add` and `hot-remove` are runtime-only mount/branch operations for disks already defined in `[[disks]]`.

---

## Packages, Building & Upgrading

Building via [Makefile](Makefile) requires **no root privileges** and produces two `Architecture: all`, `lintian`-clean Debian packages in `dist/`:

- **`pelago`**: Core runtime (`/usr/bin/pelago`, `/usr/bin/pelago-top`), TOML presets, bash completion, man pages, and systemd timer/service templates.
- **`pelago-chia`**: Optional Chia farming integration (`chia-plots` preset, active BladeBit plotter guard, Chia harvester `post-drain.d` hook, and `pelago-chia-reclaim-zfs`).

```bash
make test    # run unit tests, smoke-test.sh, and packaging-test.sh unprivileged
make deb     # build both .deb packages into dist/
make lint    # run lintian on all built .deb packages
make clean   # remove build artifacts and dist/
```

**Upgrading**: Package upgrades preserve active mounts and running reconciler services (`--no-stop-on-upgrade`).

---

## Documentation & Project Links

- Technical architecture & internals: [`docs/architecture.md`](docs/architecture.md)
- Manual pages: [`man/pelago.1`](man/pelago.1) (`man pelago`), [`man/pelago-top.1`](man/pelago-top.1) (`man pelago-top`), [`man/pelago-chia-reclaim-zfs.1`](man/pelago-chia-reclaim-zfs.1)
- Systemd units & templates: [`systemd/`](systemd/) and [`share/systemd/`](share/systemd/)
- Test suites: [`tests/unit/`](tests/unit/), [`tests/smoke-test.sh`](tests/smoke-test.sh), [`tests/packaging-test.sh`](tests/packaging-test.sh)
- Runtime dependencies: [`debian/control`](debian/control)
- Release history: [`debian/changelog`](debian/changelog)

---

## Contributing & License

Contributions, bug reports, and pull requests are welcome. Please run `make` (`make test`, `make deb`, `make lint`) unprivileged before submitting changes to ensure all unit, smoke, packaging, and `lintian` checks pass.

Licensed under the [MIT License](LICENSE) © 2026 Matthew Kennedy.
