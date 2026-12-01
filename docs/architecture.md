# Pelago Technical Architecture & Internals

> [← Back to README](../README.md)

This document covers Pelago's internal storage stack, reconciliation pipeline, SQLite persistence model, scaling mechanisms, bit-rot verification math, and upgrade paths. For quick-start setup and day-to-day commands, see [README.md](../README.md).

---

## Table of Contents

- [Storage Stack & Filesystem Design](#storage-stack--filesystem-design)
- [Pool Reconciliation, Priority & Scope](#pool-reconciliation-priority--scope)
- [1M+ File Scaling (`dir_cache` & Rolling Full-Walk)](#1m-file-scaling-dir_cache--rolling-full-walk)
- [3-Way Replication, Never-Clobber Commits & Conflict Preservation](#3-way-replication-never-clobber-commits--conflict-preservation)
- [Autonomous Bit-Rot Verification (`[integrity]`) & Background I/O Throttling](#autonomous-bit-rot-verification-integrity--background-io-throttling)
- [Warm Staging, Eviction & Recency Backfill (`[staging]`)](#warm-staging-eviction--recency-backfill-staging)
- [Outbound Mirrors (`[mirrors]`) & Migration Hooks](#outbound-mirrors-mirrors--migration-hooks)
- [SQLite Persistence (Schema v3) & Corruption Isolation](#sqlite-persistence-schema-v3--corruption-isolation)
- [Upgrading & Legacy Migrations](#upgrading--legacy-migrations)

---

## Storage Stack & Filesystem Design

### Managed Pool Drives (`ext4` & `xfs`) vs. Pre-Mounted Drives

Pelago supports both Pelago-managed backing drives (`ext4` default, or `xfs`) and pre-mounted unmanaged POSIX drives under `mergerfs`:

- **Managed `ext4` (default)**: Systemd disk mount units ([`share/systemd/disk.mount.in`](../share/systemd/disk.mount.in)) mount by filesystem label (`What=/dev/disk/by-label/@LABEL@`, `Type=ext4`, `noatime,nodiratime,nofail,x-systemd.device-timeout=12s`). Provisioning (`pelago setup` / `pelago pool setup`) validates hardware IDs, SMART health, and absence of foreign/ZFS signatures (`zfs_member`), creates a GPT partition (`parted`), formats with `mkfs.ext4 -F <ext4_mkfs_args> -L <label>`, and protects unmounted mountpoints (`chattr +i` with `chmod 0555` fallback if the parent filesystem does not support immutable flags).
- **Managed `xfs` (`filesystem = "xfs"`)**: Configured per pool/vault via `filesystem = "xfs"` and `mkfs_args` (or `pelago pool init --filesystem xfs --mkfs-args ...`) or per-disk `filesystem = "xfs"`. Because XFS filesystem labels are limited to 12 bytes, Pelago names the GPT partition (`parted ... name 1 <label>`), formats with `mkfs.xfs -f <mkfs_args> -L <label[:12]>`, and mounts via `/dev/disk/by-partlabel/@LABEL@` (`Type=xfs`, `noatime,nofail,x-systemd.device-timeout=12s`). Requires `xfsprogs` (`mkfs.xfs`) on the host.
- **Unmanaged / Pre-Mounted POSIX Drives (`managed = false`)**: Any `[[disks]]` entry with `managed = false` (and optional `mount_path = "/path/to/mount"`) skips partitioning, `mkfs`, disk `.mount` unit generation, and unmount/lock lifecycle steps. During `setup`, Pelago verifies the path is already mounted and POSIX-capable (rejecting non-POSIX filesystems); rendered `mergerfs` vault units order `After=local-fs.target` without `RequiresMountsFor=` so an offline external drive never blocks boot.
- **Fault isolation & zero-tool recovery**: Every drive remains an independent volume—pulling a single drive to inspect or recover data on any Linux host requires no array assembly or Pelago runtime.

### Auxiliary Storage Tiers

- **Fast Staging (`[[staging]]` / `[[staging.paths]]`)**: Works on NVMe `ext4`, `xfs`, `tmpfs`, or ZFS datasets. When staging resides on ZFS, `pelago status`, `pelago pool status`, and `stage-add` automatically inspect ZFS properties and recommend tuning (`recordsize=1M`, `compression=off`, `primarycache=metadata`, `direct=disabled`, `sync=disabled`) when suboptimal.
- **Read-Only Seeds (`mirrors.seeds`)**: Attaches any existing mounted POSIX directory as an immutable `=RO` branch.
- **Outbound Mirrors (`[[mirrors]]` / `[[mirrors.paths]]`)**: Automatically detects non-POSIX targets (`exFAT`, `vfat`, `NTFS`, `SMB`, `rclone`, etc.) and adapts symlink/permission/timestamp handling cleanly.

### `mergerfs` Policy Translation

Pelago translates declarative vault settings in `/etc/pelago/vaults.d/<vault>.toml` into `mergerfs` mount options ([`share/systemd/vault.mount.in`](../share/systemd/vault.mount.in)) and syncs live attributes via native `os.setxattr` during `pelago setup`:

| Vault Setting | `mergerfs` Translation |
| :--- | :--- |
| `balance_strategy = "equal-free"` | `category.create=mspmfs` (`mfs` when `colocate.depth == 0` and `rules` empty) |
| `balance_strategy = "equal-used-pct"` | `category.create=msppfrd` (`pfrd` when `depth == 0`) |
| `balance_strategy = "equal-used"` | `category.create=msplus` (`lus` when `depth == 0`) |
| `balance_strategy = "pack"` | `category.create=msplfs` (`lfs` when `depth == 0`) |
| Active non-cordoned staging | `category.create=ff` (routes new writes to staging first) |
| `cache_mode` | `cache.files=<partial\|off\|full\|auto-full\|per-process>` |
| `drop_cache_on_close` (`true`\|`false`) | `dropcacheonclose=<true\|false>` |
| `min_free_gib` | `minfreespace=<N>G` |
| All managed mounts | `ignorepponrename=true`, `moveonenospc=true`, `parallel-direct-writes=true`, `fsname=pelago-<vault>` |

Because Pelago leaves `mergerfs`'s default action policy (`category.action=epall`), file deletes and renames through the mount point apply across all online branches atomically. Spanning directories (`depth < target_depth`, such as `series/` or `movies/` under `colocate.depth = 2`) are mirrored across all active `RW` branches so `category.create=mspmfs`/`msppfrd` can distribute atomic subtrees (`series/<showname>`) across drives.

---

## Pool Reconciliation, Priority & Scope

Multiple vaults in `/etc/pelago/vaults.d/*.toml` can share the same physical drives via `pool = "<pool>"` and distinct `branch_subdir` values under `<disk_mount_base>/diskXX/<branch_subdir>`:

- **Single Shared Snapshot & Lock**: `pelago-pool-reconcile@<pool>.timer` triggers `pelago pool reconcile <pool>`, acquiring the shared `pool_lock` and scanning all physical branches once into a single `PoolSnapshot`. This eliminates cross-vault lock contention and duplicate directory traversals (`pelago-reconcile@<vault>.timer` remains available for standalone vaults).
- **Priority Ordering & Mixed-Strategy Resolution**: Member vaults execute in descending `rebalance.priority` order (default `50`; `20` for `chia-plots`). When member vaults specify different `balance_strategy` values, `rebalance.scope` (`auto` | `pool` | `vault` | `yield`) prevents tug-of-war:
  - The highest-priority strategy owner keeps `pool` scope.
  - Conflicting usage-based vaults (`equal-used`, `equal-used-pct`) automatically switch to `vault` scope (equalizing only their own byte footprint).
  - Conflicting `equal-free` vaults `yield` background equalization while preserving their write-time `mergerfs` creation policy.
- **Autonomous Reaping (`replication = -1`)**: Reapable vaults are skipped during disk drain and their oldest units are reaped automatically when `replication >= 1` vaults on the shared pool fall below `min_free_gib` or lack space for replication/drain operations; reap events are recorded in `/var/lib/pelago/pools/<pool>.db` (`reap_events`).
- **Privilege Handling**: Root-owned disk mounts and system operations transition cleanly to `vault.user`/`vault.group` via reversible `seteuid`/`setegid` calls (`PrivilegeManager`).

---

## 1M+ File Scaling (`dir_cache` & Rolling Full-Walk)

To scale cleanly to vaults with 1,000,000+ files without paying a full directory-tree walk on every timer tick:

- **Per-Directory `dir_cache`**: For `replication >= 1` vaults, branch scanning caches `(branch_path, unit_rel, dir_rel)` `mtime_ns` and `ctime_ns` timestamps alongside cached file counts and byte totals in the SQLite `dir_cache` table. When a directory's `(mtime_ns, ctime_ns)` matches the cached entry, `os.scandir()` is skipped cleanly, reducing idle scans to `O(D)` `lstat` calls across directories.
- **Rolling Full-Walk**: In-place file modifications (such as rewriting bytes inside an existing file without adding/removing directory entries) may update file `mtime_ns` without changing the parent directory's `mtime_ns`. Pelago mitigates this by re-walking a bounded oldest-first slice of directories each pass, paced smoothly across `integrity.full_scan_interval` (default `"24h"`; `"0"` forces a complete tree walk on every pass) using the `idx_dir_cache_full_scan` index.
- **Streaming Reconciliation**: `_sync_replicas()` iterates unit-by-unit over pre-grouped unit plans, skips clean unmodified units covered by `dir_cache`, restricts directory-mtime synchronization and unit recomputation strictly to modified units, and commits `replica_manifest` and `dir_cache` updates in bounded SQLite chunks.
- **On-Demand Full Walk**: Passing `--full-scan` to `pelago reconcile`, `pelago rebalance`, or `pelago pool reconcile` bypasses `dir_cache` change-skipping for that pass.

---

## 3-Way Replication, Never-Clobber Commits & Conflict Preservation

### 3-Way Reconciliation & `replica_manifest`

For `replication > 1` vaults (and single-copy `replication == 1` vaults when `[integrity]` is active), `/var/lib/pelago/vaults/<vault>.db` maintains a file- and symlink-level `replica_manifest` table (schema v3):

1. **Fast Metadata Path & Bootstrap**: Periodic passes compare `(size_bytes, mtime_ns)` without hashing unchanged files, bootstrapping existing vaults cleanly on upgrade.
2. **Selective BLAKE2b Divergence Resolution**: When metadata differs across branches, Pelago streams BLAKE2b digests only on the divergent paths:
   - Identical digests converge `mtime_ns` with zero conflict.
   - Single-sided edits relative to `replica_manifest` fast-forward across target replicas cleanly.
   - Unique files discovered in pre-existing directories union-merge instead of triggering whole-directory overwrites.
3. **Healing Over Auto-Delete**: Normal deletes through `/mnt/<vault>` (`category.action=epall`) remove entries across all online branches atomically. If a file disappears from only a subset of online branches (for example, drive replacement, interrupted write, or `fsck` loss), Pelago treats it as replica loss and heals from surviving healthy copies—pruning `replica_manifest` only when the path is absent from all scanned online branches.
4. **Per-File Exclusions & Open-Writer Safety**: Under `replication > 1`, `colocate.exclude_glob` (e.g. `*.tmp`) never hides parent directory units from scanning; matching files and active open writers (detected via Linux `F_SETLEASE` + `/proc` fallback) are skipped individually per file. Single-copy (`replication == 1`) vaults retain global all-branch exclusion checks before relocating or consolidating directory units.

### Never-Clobber Commits & Small-File Staging Acceleration

- `_commit_staged_dir()` defaults to Linux `renameat2(RENAME_NOREPLACE)` and both planning and execution check on-disk destination existence across `EQUALIZE`, `DRAIN`, `CONSOLIDATE`, `REPLICATE`, and `MIGRATE` transfers—falling back to conflict-preserving union-merge whenever a target already exists.
- Staged directory tree copies batch per-file `fdatasync`/parent `fsync` barriers until a single bottom-up directory `fsync` pass before atomic commit, while retaining 64 MiB `POSIX_FADV_DONTNEED` + `fdatasync` flushing windows for large files.

### Conflict Preservation (`.pelago-conflicts/`)

On true content divergence or file/directory/symlink type collisions:

- **Winner Selection**: Pelago retains the newest version (`mtime_ns`, tie-broken by largest `size_bytes`, then lexicographical disk name) at the canonical path across target replicas.
- **Atomic Archival**: Every losing copy is archived atomically into vault-root `.pelago-conflicts/<YYYYMMDD-HHMMSS>-<tok>/<disk>/<rel_path>`, replicated across up to `target_replicas` healthy drives, and recorded in `replica_conflicts`.
- **No Auto-Expiration**: Conflict archives never expire automatically. Unresolved records surface `[CONFLICTS]` badges (`open_conflicts` in `--json`) across `pelago status`, `pelago pool status`, `pelago rebalance --plan`, and `pelago-top`, and are managed via `pelago conflicts [list|show|restore|dismiss|prune]`.

---

## Autonomous Bit-Rot Verification (`[integrity]`) & Background I/O Throttling

### Configuration Schema (`[integrity]`)

Configured per vault in `/etc/pelago/vaults.d/<vault>.toml`:

```toml
[integrity]
enabled = "auto"            # "auto" (active when replication >= 0), true, or false (false in chia-plots)
verify_deadline = "30d"     # rolling BLAKE2b verification horizon ("0" = baseline only)
full_scan_interval = "24h"  # rolling dir_cache full-walk cadence ("0" = full walk every pass)
budget_seconds = 30         # max wall-clock seconds per pass (>= 1) for baselining/verification
budget_bytes = "0"          # optional per-pass byte limit ("0" = time-bounded only)
auto_repair = true          # auto-heal replication > 1 corruptions from verified clean peers
io_yield_busy = true        # yield between 1 MiB hash chunks when /proc/diskstats shows active I/O
```

### Baselining, Pacing & Self-Healing

- **Zero-Extra-Read Inline Baselining**: Every file copy, staging flush, rebalance move, replica heal, and migration captures its BLAKE2b digest and `verified_at` timestamp inline during the transfer without extra disk reads.
- **Decoupled Post-Lock Execution**: Autonomous Phase 1 baselining and Phase 2 deadline-paced verification execute **after** releasing `pool_lock` (holding only the per-vault lock), so background hashing never blocks sibling vaults or staging flushes.
- **Deadline Credit Pacing**: Smooth credit accumulation against `verify_deadline` is persisted in `db_meta` (`integrity_pacing:*`). Files exceeding `verify_deadline` trigger `[INTEGRITY-OVERDUE]`, and sustained budget starvation for 3+ consecutive passes triggers `[INTEGRITY-BUDGET]`.
- **Repair vs. Single-Copy Safety**:
  - On `replication > 1` vaults with `auto_repair = true` (or `pelago scrub --repair`), a verified corrupted replica with an agreeing clean peer is overwritten atomically from the clean peer (discarding corrupt bytes rather than archiving bit-rot to `.pelago-conflicts/`, while logging a `scrub-corrupt` audit row in `replica_conflicts`). If no verified clean peer exists, Pelago records an open alert rather than guessing.
  - On `replication == 1` vaults, normal user edits (changed `size_bytes` or `mtime_ns`) silently re-baseline, while unchanged metadata with a BLAKE2b mismatch records an open `scrub-corrupt` alert without overwriting user data.

### Low-Impact Background I/O Stack

1. Systemd reconciler units (`pelago-reconcile@.service`, `pelago-pool-reconcile@.service`) run with `Nice=19`, `IOSchedulingClass=idle`, and `IOWeight=10`.
2. In-process scrubbing and autonomous verification invoke Linux `ioprio_set(IDLE)` (`ionice` idle class) and advise the kernel page cache with `POSIX_FADV_DONTNEED`.
3. When `integrity.io_yield_busy = true`, hashing checks `/proc/diskstats` (`ios_in_progress`) for the backing block device between 1 MiB chunks and yields briefly when competing workload I/O is active.

---

## Warm Staging, Eviction & Recency Backfill (`[staging]`)

Vaults with fast staging tiers (`[[staging]]` on pools, `[[staging.paths]]` on vaults) route new writes to staging first (`category.create=ff`):

- **Write-Through Warm Retention (`staging.warm_retention`)**: Default `"auto"` activates warm retention for `replication >= 1` vaults when `ttl > 0`. New and modified files are synced promptly to HDD pool drives after `staging.sync_delay` (default `"0"`) while remaining warm on staging and tracked in SQLite `staging_catalog` (with inline BLAKE2b signature, `size_bytes`, `mtime_ns`, `ctime_ns`, `ino`, and `disks_csv`).
- **Hysteresis & Pre-Unlink Verification**: Files remain warm on staging until `ttl` expires or staging usage crosses `staging.high_water_pct` (default `75`) / falls below `staging.min_free`, evicting oldest-first down to `staging.low_water_pct` (default `65`). Pool-wide `[[staging]]` tiers reclaim warm files across sibling vaults when shared space is needed. Before unlinking any file (`stage-evict` or automatic eviction), Pelago re-verifies catalog signatures, `F_SETLEASE` / `/proc` open-writer checks, and live HDD replica presence.
- **Stage 4 Recency Backfill**: Opt-in via `staging.warm_max_age` (default disabled) promotes recently modified HDD files (`age < warm_max_age && age < ttl`) onto staging at lowest reconciler priority using `renameat2(RENAME_NOREPLACE)` within `backfill_max_pct` (default `50`), `backfill_max_file_size` (default `"25G"`), and `backfill_per_pass` (default `"50G"`). Backfilled copies never count as durable replicas.
- **Scratch Exclusion**: `.scratch/` and `.temp/` subdirectories under staging tiers are excluded from HDD sync/replication and automatically pruned after `staging.scratch_ttl` (default `"24h"`).
- **Page-Cache Control**: `storage.drop_cache_on_close` (default `true`) maps directly to `mergerfs` `dropcacheonclose`.

---

## Outbound Mirrors (`[mirrors]`) & Migration Hooks

### Outbound Mirrors

Configured per vault (`[[mirrors.paths]]`) or pool-wide (`[[mirrors]]`, defaulting to `use_pool_mirror = "auto"` for `replication >= 1` vaults, syncing into `<path>/<branch_subdir>`):

- **Lock-Free Execution**: Outbound mirror sync runs outside `pool_lock` and isolates target disconnect errors so offline removable drives never block pool operations.
- **Identity & Mount Safety**: Every target stores a `.pelago-mirror-id` sentinel verified before syncing, supports `--require-mount` non-root mountpoint verification, tolerates non-POSIX filesystems (`exFAT`/`vfat`/`NTFS`/`SMB`/`rclone`), and hard-refuses pruning whenever any pool disk or seed is offline.
- **Modes & Limits**: Supports `mirror` (strict 1:1), `additive` (never prune), and `archive` (moves deletions to `.pelago-archive/`), plus `--include` prefix scoping, `--min-free` target floors, `--stale-after` alerts, and `--max-delete-pct` deletion fuses (overridable for one pass via `--force-prune`).

### Background Migration & Hooks

- `pelago migrate --start-background` launches a transient `systemd-run` unit (`pelago-migrate-<vault>`, falling back to a detached subprocess when systemd is unavailable), draining `migration.sources` with verified transfers and live `active_transfers` progress in `pelago-top`.
- After a migration source drains, Pelago runs executable hooks in `/usr/share/pelago/hooks/post-drain.d/` with structured `PELAGO_*` environment variables (used by `pelago-chia`'s `10-chia-harvester.sh` hook to guard active BladeBit plotters and prune empty plot directories from Chia `config.yaml`).

---

## SQLite Persistence (Schema v3) & Corruption Isolation

Persistent state is stored per vault in `/var/lib/pelago/vaults/<vault>.db` (schema v3) and per pool in `/var/lib/pelago/pools/<pool>.db`:

- **Durability Pragmas**: Every connection enforces `PRAGMA journal_mode = TRUNCATE;` and `PRAGMA synchronous = FULL;` for power-loss safety without WAL sidecar permission drift across `seteuid` transitions.
- **Vault Schema v3 Tables**:
  - `replica_manifest` (includes `verified_at` and `blake2b`)
  - `replica_conflicts`
  - `dir_cache` (with `idx_dir_cache_full_scan`)
  - `staging_catalog`
  - `mirror_state`
  - `log_silence` (suppresses repetitive unchanged log events after `rebalance.log_quiet_after`, default `"15m"`)
  - `active_transfers` (read-only `?mode=ro` snapshots consumed by `pelago status` and `pelago-top`)
  - `db_meta` (schema version and `integrity_pacing:*` state)
- **Per-Vault Corruption Isolation**: `PRAGMA quick_check(1)` and `sqlite3.DatabaseError` guards isolate corrupt databases to the affected vault (`[DB-ERROR]`), allowing healthy sibling vaults in `pelago pool reconcile`, `pelago status`, `pelago pool status`, and `pelago-top` to keep operating normally.
- **Recovery (`pelago db`)**: `pelago db status [<vault> | --all] [--json]` inspects `PRAGMA quick_check(1)`, schema version, journal/sync mode, row counts, and `[integrity]` pacing health; `pelago db repair <vault> [--force]` acquires the vault lock, atomically quarantines corrupt `<vault>.db*` files to `<vault>.db.corrupt.<timestamp>`, and recreates a clean schema v3 database (re-baselined automatically on the next reconcile pass or immediately via `pelago scrub <vault> --seed-missing`).

---

## Upgrading & Legacy Migrations

- **From `0.7.0` → `0.8.0`**: Vault SQLite databases (`schema_version = 2`) auto-migrate idempotently to `schema_version = 3` (`replica_manifest.verified_at`, `dir_cache`, `idx_dir_cache_full_scan`, and `PRAGMA synchronous = FULL`) on first run. Existing vaults inherit `[integrity]` defaults (`enabled = "auto"`, `verify_deadline = "30d"`, `full_scan_interval = "24h"`, `budget_seconds = 30`, `auto_repair = true`, `io_yield_busy = true`; disabled in `chia-plots`), `dir_cache` change-skipping (`replication >= 1`), and systemd `IOWeight=10` without stopping active mounts or running reconciler services.
- **From `0.6.0` → `0.7.0`**: Vault SQLite databases (`schema_version = 1`) auto-migrate idempotently to `schema_version = 2` (`replica_manifest` and `replica_conflicts`). Matching replicas populate `replica_manifest` automatically on first pass; run `pelago scrub <vault> --seed-missing` if you want to backfill baseline BLAKE2b digests across all existing replicated files immediately.
- **From `0.5.5` (`.conf` → `.toml`)**: Package upgrade inertly converts `/etc/pelago/pools.d/*.conf` and `/etc/pelago/vaults.d/*.conf` to `*.toml` (retaining `*.conf.bak`), migrates shared-pool `pelago-reconcile@<vault>.timer` units to `pelago-pool-reconcile@<pool>.timer` without stopping active mounts or running services, and auto-imports legacy flat state/logs into `/var/lib/pelago/` SQLite databases on first run. Preview conversion ahead of time with `pelago config migrate --all --dry-run`.
- **Legacy `chia-plot-vault` Upgrade & Purge**: Installing `pelago`, `pelago-chia`, and the transitional `chia-plot-vault` package upgrades legacy `chia-plot-vault` installations in-place, migrates `/etc/chia-plot-vault/vault.conf` to `/etc/pelago/vaults.d/plots.toml`, and replaces the legacy `0.2.1` `postrm` script so `sudo apt purge chia-plot-vault` cleanly removes `/etc/chia-plot-vault` and legacy timer state with zero downtime.
