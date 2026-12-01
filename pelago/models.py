"""Core domain models, enums, parsers, formatters, and validators for Pelago."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Literal

KIB = 1024
MIB = 1024**2
GIB = 1024**3
TIB = 1024**4
PIB = 1024**5

NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SIZE_BYTES_RE = re.compile(r"^([0-9]+)([bB]?)$")
_SIZE_UNIT_RE = re.compile(r"^([0-9]+)([kKmMgGtTpP])([iI]?[bB]?)$")
_DURATION_PLAIN_RE = re.compile(r"^([0-9]+)$")
_DURATION_UNIT_RE = re.compile(r"^([0-9]+)([sSmMhHdD])$")

_SIZE_MULTIPLIERS: dict[str, int] = {
    "k": KIB,
    "m": MIB,
    "g": GIB,
    "t": TIB,
    "p": PIB,
}

_DURATION_MULTIPLIERS: dict[str, int] = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
}


class DiskState(StrEnum):
    """Lifecycle state of a physical disk slot in a pool or standalone vault."""

    NORMAL = "normal"
    CORDONED = "cordoned"
    DRAINED = "drained"
    REMOVING = "removing"


class DiskFilesystem(StrEnum):
    """Supported managed filesystems for Pelago backing disks."""

    EXT4 = "ext4"
    XFS = "xfs"


class BalanceStrategy(StrEnum):
    """Supported mergerfs creation and rebalance equalization strategies."""

    EQUAL_FREE = "equal-free"
    EQUAL_USED_PCT = "equal-used-pct"
    EQUAL_USED = "equal-used"
    PACK = "pack"


class CacheMode(StrEnum):
    """mergerfs page-cache operating modes."""

    OFF = "off"
    PARTIAL = "partial"
    FULL = "full"
    AUTO_FULL = "auto-full"
    PER_PROCESS = "per-process"


class RebalanceScope(StrEnum):
    """Vault participation policy within shared-pool equalization."""

    AUTO = "auto"
    POOL = "pool"
    VAULT = "vault"
    YIELD = "yield"


class MirrorMode(StrEnum):
    """Outbound mirror synchronization retention policy."""

    MIRROR = "mirror"
    ADDITIVE = "additive"
    ARCHIVE = "archive"


class TriState(StrEnum):
    """Three-state configuration switch supporting automatic policy selection."""

    AUTO = "auto"
    TRUE = "true"
    FALSE = "false"

    @classmethod
    def parse(cls, value: str | bool | int) -> TriState:
        """Normalize bool, 0/1, or string representations into a TriState."""
        if isinstance(value, bool):
            return cls.TRUE if value else cls.FALSE
        if isinstance(value, int):
            if value == 1:
                return cls.TRUE
            if value == 0:
                return cls.FALSE
            raise ValueError(f"Invalid tristate integer {value!r}: expected 0 or 1")
        normalized = value.strip().lower()
        if normalized == "auto":
            return cls.AUTO
        if normalized in ("1", "true", "yes"):
            return cls.TRUE
        if normalized in ("0", "false", "no"):
            return cls.FALSE
        raise ValueError(f"Invalid tristate value {value!r}: expected auto, true, or false")


class SplitClass(StrEnum):
    """Directory co-location classification for a relative vault path."""

    SPAN = "span"
    UNIT = "unit"
    FILE_LEVEL = "file"


class TransferKind(StrEnum):
    """Operation kind executed by the data-plane copier and scheduler."""

    EQUALIZE = "equalize"
    CONSOLIDATE = "consolidate"
    REPLICATE = "replicate"
    EVACUATE = "evacuate"
    STAGE_SYNC = "stage-sync"
    STAGE_BACKFILL = "stage-backfill"
    MIRROR = "mirror"
    MIGRATE = "migrate"
    SCRUB_HEAL = "scrub-heal"
    CONFLICT_ARCHIVE = "conflict-archive"


def validate_name(name: str) -> None:
    """Validate a Pelago vault or pool name against [A-Za-z0-9_-]+."""
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        raise ValueError(f"Invalid name {name!r}: expected non-empty [A-Za-z0-9_-]+")


def parse_size(raw: str | int) -> int:
    """Parse a 0.5.5-compatible binary byte size string or non-negative integer."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise TypeError(f"Invalid size {raw!r}: expected str or int")
    if isinstance(raw, int):
        if raw < 0:
            raise ValueError(f"Invalid negative size: {raw}")
        return raw
    compact = "".join(raw.split())
    if m := _SIZE_BYTES_RE.fullmatch(compact):
        return int(m.group(1))
    if m := _SIZE_UNIT_RE.fullmatch(compact):
        num = int(m.group(1))
        unit = m.group(2).lower()
        return num * _SIZE_MULTIPLIERS[unit]
    raise ValueError(f"Invalid size specification: {raw!r}")


def format_bytes(n: int) -> str:
    """Format byte count using 0.5.5 pelago_format_bytes rules (GiB or MiB)."""
    abs_n = abs(n)
    if abs_n >= GIB:
        return f"{n / GIB:.2f} GiB"
    return f"{n / MIB:.2f} MiB"


def format_human_bytes(n: int) -> str:
    """Format byte count using 0.5.5 pelago_format_human_bytes rules (TiB..B)."""
    abs_n = abs(n)
    if abs_n >= TIB:
        return f"{n / TIB:.2f} TiB"
    if abs_n >= GIB:
        return f"{n / GIB:.2f} GiB"
    if abs_n >= MIB:
        return f"{n / MIB:.2f} MiB"
    if abs_n >= KIB:
        return f"{n / KIB:.2f} KiB"
    return f"{n} B"


def parse_duration(raw: str | int) -> int:
    """Parse a 0.5.5-compatible duration string (s/m/h/d) or integer into seconds."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise TypeError(f"Invalid duration {raw!r}: expected str or int")
    if isinstance(raw, int):
        if raw < 0:
            raise ValueError(f"Invalid negative duration: {raw}")
        return raw
    compact = "".join(raw.split())
    if m := _DURATION_PLAIN_RE.fullmatch(compact):
        return int(m.group(1))
    if m := _DURATION_UNIT_RE.fullmatch(compact):
        num = int(m.group(1))
        unit = m.group(2).lower()
        return num * _DURATION_MULTIPLIERS[unit]
    raise ValueError(f"Invalid duration specification: {raw!r}")


def format_duration(seconds: int) -> str:
    """Format a duration in seconds using 0.5.5 pelago_format_duration rules."""
    sec = max(0, int(seconds))
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        minutes, rem = divmod(sec, 60)
        return f"{minutes}m{rem:02d}s" if rem > 0 else f"{minutes}m"
    if sec < 86400:
        hours, rem = divmod(sec, 3600)
        minutes = rem // 60
        return f"{hours}h{minutes:02d}m" if minutes > 0 else f"{hours}h"
    days, rem = divmod(sec, 86400)
    hours = rem // 3600
    return f"{days}d{hours:02d}h" if hours > 0 else f"{days}d"


@dataclass(frozen=True, slots=True)
class FsStats:
    """Filesystem capacity and availability metrics in bytes."""

    total_bytes: int
    free_bytes: int
    avail_bytes: int
    fstype: str = ""

    @property
    def used_bytes(self) -> int:
        """Return total minus free bytes, clamped at zero."""
        return max(0, self.total_bytes - self.free_bytes)

    @property
    def used_pct(self) -> float:
        """Return percentage of total capacity used based on avail_bytes."""
        if self.total_bytes <= 0:
            return 0.0
        used = max(0, self.total_bytes - self.avail_bytes)
        return (used * 100.0) / self.total_bytes


@dataclass(frozen=True, slots=True)
class MountEntry:
    """Parsed entry from Linux /proc/self/mountinfo."""

    mount_id: int
    parent_id: int
    dev_major_minor: str
    root: str
    mount_point: str
    mount_options: tuple[str, ...]
    fstype: str
    source: str
    super_options: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class DiskSpec:
    """Configured physical or unmanaged disk slot binding."""

    slot: str
    device: str = ""
    state: DiskState = DiskState.NORMAL
    managed: bool = True
    mount_path: str = ""
    filesystem: str = ""


def resolve_disk_mount_path(disk: DiskSpec, disk_mount_base: str) -> str:
    """Resolve the backing disk mountpoint directory for a DiskSpec."""
    if disk.mount_path:
        return disk.mount_path.rstrip("/") or "/"
    base = disk_mount_base.rstrip("/")
    return f"{base}/disk{disk.slot}" if base else f"/disk{disk.slot}"


def resolve_disk_filesystem(
    disk: DiskSpec,
    default_fs: DiskFilesystem = DiskFilesystem.EXT4,
) -> DiskFilesystem:
    """Resolve the managed filesystem type for a DiskSpec."""
    if disk.filesystem:
        return DiskFilesystem(disk.filesystem)
    return default_fs


def resolve_disk_mkfs_args(
    fs: DiskFilesystem,
    *,
    mkfs_args: Sequence[str] = (),
    ext4_mkfs_args: Sequence[str] = ("-m", "0"),
) -> tuple[str, ...]:
    """Resolve mkfs flags for fs without leaking ext4-specific flags into mkfs.xfs."""
    if fs == DiskFilesystem.EXT4:
        return tuple(mkfs_args) if mkfs_args else tuple(ext4_mkfs_args)
    return tuple(mkfs_args)


@dataclass(frozen=True, slots=True)
class StageSpec:
    """Configured or resolved staging tier specification."""

    path: str
    ttl_seconds: int = 3600
    min_free_bytes: int | None = None
    high_water_pct: int | None = None
    low_water_pct: int | None = None
    backfill_age_seconds: int | None = None
    backfill_max_pct: int | None = None
    root_path: str = ""
    scope: str = "vault"
    ttl_raw: str = "1h"
    min_free_raw: str = ""
    backfill_age_raw: str = ""


@dataclass(frozen=True, slots=True)
class MirrorSpec:
    """Configured or resolved outbound mirror target specification."""

    path: str
    mode: MirrorMode = MirrorMode.MIRROR
    transient: bool = False
    mirror_id: str = ""
    min_free_bytes: int = 0
    max_delete_pct: int = 0
    stale_after_seconds: int = 0
    require_mount: bool = False
    include: tuple[str, ...] = ()
    root_path: str = ""
    scope: str = "vault"
    min_free_raw: str = ""
    stale_after_raw: str = ""


@dataclass(frozen=True, slots=True)
class SeedSpec:
    """Configured read-only seed branch specification."""

    path: str
    label: str = ""


@dataclass(frozen=True, slots=True)
class MigrationSource:
    """Configured source directory for zero-downtime data migration."""

    path: str
    streams: int = 1


@dataclass(frozen=True, slots=True)
class StorageConfig:
    """Vault storage, placement, and replication settings."""

    balance_strategy: BalanceStrategy = BalanceStrategy.EQUAL_FREE
    cache_mode: CacheMode = CacheMode.PARTIAL
    drop_cache_on_close: bool = True
    min_free_gib: int = 50
    min_free_bytes: int | None = None
    replication: int = 1
    extra_mount_options: str = ""
    legacy_mergerfs_options: str = ""


@dataclass(frozen=True, slots=True)
class ColocateConfig:
    """Vault directory co-location depth and file filter settings."""

    depth: int = 1
    rules: tuple[tuple[str, int], ...] = ()
    include_glob: tuple[str, ...] = ("*",)
    exclude_glob: tuple[str, ...] = ("*.tmp",)

    @property
    def rules_dict(self) -> dict[str, int]:
        """Return co-location rules as an ordered dictionary."""
        return dict(self.rules)


@dataclass(frozen=True, slots=True)
class RebalanceConfig:
    """Vault reconciler scheduling, threshold, and verification settings."""

    enabled: bool = True
    threshold_gib: int = 100
    threshold_bytes: int | None = None
    hysteresis_bytes: int | None = None
    priority: int = 50
    scope: RebalanceScope = RebalanceScope.AUTO
    allow_mixed_strategies: bool = False
    parallel: int | None = None
    log_quiet_after_seconds: int = 900
    log_quiet_after_raw: str = "15m"
    verify_checksum: bool = True


@dataclass(frozen=True, slots=True)
class StagingConfig:
    """Vault staging, hysteresis eviction, and warm backfill configuration."""

    use_pool_staging: TriState = TriState.AUTO
    warm_retention: TriState = TriState.AUTO
    ttl_seconds: int | None = None
    ttl_raw: str = ""
    scratch_ttl_seconds: int = 86400
    scratch_ttl_raw: str = "24h"
    sync_delay_seconds: int = 0
    sync_delay_raw: str = "0"
    min_free_bytes: int | None = None
    min_free_raw: str = ""
    high_water_pct: int = 75
    low_water_pct: int = 65
    high_water_explicit: bool = False
    low_water_explicit: bool = False
    warm_max_age_seconds: int = 0
    warm_max_age_raw: str = ""
    warm_max_age_explicit: bool = False
    backfill_max_pct: int = 50
    backfill_max_pct_explicit: bool = False
    backfill_max_file_size_bytes: int = 25 * GIB
    backfill_max_file_size_raw: str = "25G"
    backfill_per_pass_bytes: int = 50 * GIB
    backfill_per_pass_raw: str = "50G"
    paths: tuple[StageSpec, ...] = ()


@dataclass(frozen=True, slots=True)
class MirrorsConfig:
    """Vault outbound mirror and read-only seed branch configuration."""

    use_pool_mirror: TriState = TriState.AUTO
    seeds: tuple[SeedSpec, ...] = ()
    paths: tuple[MirrorSpec, ...] = ()


@dataclass(frozen=True, slots=True)
class IntegrityConfig:
    """Vault autonomous bit-rot baselining and deadline-paced verification settings."""

    enabled: TriState = TriState.AUTO
    verify_deadline_seconds: int = 30 * 86400
    verify_deadline_raw: str = "30d"
    full_scan_interval_seconds: int = 86400
    full_scan_interval_raw: str = "24h"
    budget_seconds: int = 30
    budget_bytes: int = 0
    budget_bytes_raw: str = "0"
    auto_repair: bool = True
    io_yield_busy: bool = True


@dataclass(frozen=True, slots=True)
class PoolConfig:
    """Shared disk pool configuration loaded from /etc/pelago/pools.d/<pool>.toml."""

    name: str
    disk_mount_base: str
    disk_label_prefix: str
    ext4_mkfs_args: tuple[str, ...] = ("-m", "0")
    filesystem: DiskFilesystem = DiskFilesystem.EXT4
    mkfs_args: tuple[str, ...] = ()
    disks: tuple[DiskSpec, ...] = ()
    staging: tuple[StageSpec, ...] = ()
    mirrors: tuple[MirrorSpec, ...] = ()
    conf_path: str = ""


@dataclass(frozen=True, slots=True)
class VaultConfig:
    """Complete resolved Pelago vault configuration."""

    name: str
    pool: str = ""
    mount: str = ""
    branch_subdir: str = "data"
    user: str = "root"
    group: str = "root"
    disk_mount_base: str = ""
    disk_label_prefix: str = ""
    ext4_mkfs_args: tuple[str, ...] = ("-m", "0")
    filesystem: DiskFilesystem = DiskFilesystem.EXT4
    mkfs_args: tuple[str, ...] = ()
    disks: tuple[DiskSpec, ...] = ()
    storage: StorageConfig = field(default_factory=StorageConfig)
    colocate: ColocateConfig = field(default_factory=ColocateConfig)
    rebalance: RebalanceConfig = field(default_factory=RebalanceConfig)
    staging: StagingConfig = field(default_factory=StagingConfig)
    mirrors: MirrorsConfig = field(default_factory=MirrorsConfig)
    integrity: IntegrityConfig = field(default_factory=IntegrityConfig)
    migration_sources: tuple[MigrationSource, ...] = ()
    chia_bin: str = ""
    resolved_staging: tuple[StageSpec, ...] = ()
    resolved_mirrors: tuple[MirrorSpec, ...] = ()
    conf_path: str = ""
    pool_config: PoolConfig | None = None

    @property
    def effective_min_free_bytes(self) -> int:
        """Return effective minimum free bytes threshold per branch."""
        if self.storage.min_free_bytes is not None:
            return self.storage.min_free_bytes
        return self.storage.min_free_gib * GIB

    @property
    def effective_threshold_bytes(self) -> int:
        """Return effective spread rebalance threshold in bytes."""
        if self.rebalance.threshold_bytes is not None:
            return self.rebalance.threshold_bytes
        return self.rebalance.threshold_gib * GIB

    @property
    def effective_hysteresis_bytes(self) -> int:
        """Return effective rebalance stop hysteresis in bytes."""
        if self.rebalance.hysteresis_bytes is not None:
            return self.rebalance.hysteresis_bytes
        ten_gib = 10 * GIB
        tenth = self.effective_threshold_bytes // 10
        return min(ten_gib, tenth)

    @property
    def warm_retention_active(self) -> bool:
        """Return True if warm staging retention is enabled for this vault."""
        return (
            self.storage.replication >= 1
            and self.staging.warm_retention != TriState.FALSE
        )

    @property
    def integrity_active(self) -> bool:
        """Return True if autonomous bit-rot baselining and integrity tracking is active."""
        return self.integrity.enabled == TriState.TRUE or (
            self.integrity.enabled == TriState.AUTO and self.storage.replication >= 0
        )

    @property
    def dir_cache_active(self) -> bool:
        """Return True if per-directory change-skip caching is active for this vault."""
        return self.storage.replication >= 1


@dataclass(frozen=True, slots=True)
class FileInfo:
    """Metadata for a single file discovered during branch or staging scanning."""

    rel_path: str
    size_bytes: int
    mtime_ns: int
    ctime_ns: int = 0
    ino: int = 0
    dev: int = 0
    is_symlink: bool = False
    symlink_target: str = ""


@dataclass(frozen=True, slots=True)
class UnitInfo:
    """Metadata for a movable co-located unit (single file or directory subtree)."""

    unit_type: Literal["file", "dir"]
    rel_path: str
    size_bytes: int
    file_count: int = 1
    max_mtime_ns: int = 0
    has_excluded: bool = False
    branch_path: str = ""
    disk_name: str = ""


@dataclass(frozen=True, slots=True)
class UnitEntryInfo:
    """Metadata for a single filesystem entry inside a co-located unit."""

    rel_path: str
    entry_type: Literal["file", "dir", "symlink"]
    size_bytes: int = 0
    mtime_ns: int = 0
    ctime_ns: int = 0
    ino: int = 0
    dev: int = 0
    symlink_target: str = ""
    is_excluded: bool = False


@dataclass(frozen=True, slots=True)
class BranchInfo:
    """Runtime status and capacity snapshot for a vault branch."""

    path: str
    disk_root: str
    disk_name: str
    mode: str = "RW"
    slot: str = ""
    total_bytes: int = 0
    avail_bytes: int = 0
    free_bytes: int = 0
    vault_file_bytes: int = 0
    vault_file_count: int = 0
    is_staging: bool = False
    is_drained: bool = False
    is_cordoned: bool = False
    is_removing: bool = False
    is_seed: bool = False


@dataclass(frozen=True, slots=True)
class PoolSnapshot:
    """Shared in-memory pool/vault capacity and unit inventory snapshot."""

    pool_name: str
    captured_at: float = 0.0
    disk_stats: dict[str, FsStats] = field(default_factory=dict)
    vault_branches: dict[str, list[BranchInfo]] = field(default_factory=dict)
    branch_units: dict[tuple[str, str], dict[str, UnitInfo]] = field(default_factory=dict)
    reapable_by_disk: dict[str, int] = field(default_factory=dict)
    reapable_units_by_disk: dict[str, list[UnitInfo]] = field(default_factory=dict)
    dirty_unit_rels: dict[str, set[str]] = field(default_factory=dict)
    dir_cache_used: set[str] = field(default_factory=set)

    def clone(self) -> PoolSnapshot:
        """Return an independent shallow-copied PoolSnapshot for planning simulations."""
        return PoolSnapshot(
            pool_name=self.pool_name,
            captured_at=self.captured_at,
            disk_stats=dict(self.disk_stats),
            vault_branches={v: list(bs) for v, bs in self.vault_branches.items()},
            branch_units={k: dict(u) for k, u in self.branch_units.items()},
            reapable_by_disk=dict(self.reapable_by_disk),
            reapable_units_by_disk={k: list(v) for k, v in self.reapable_units_by_disk.items()},
            dirty_unit_rels={v: set(u) for v, u in self.dirty_unit_rels.items()},
            dir_cache_used=set(self.dir_cache_used),
        )

    def _adjust_disk_avail(self, disk_root: str, delta_avail: int) -> None:
        if delta_avail == 0 or not disk_root:
            return
        if disk_root in self.disk_stats:
            old = self.disk_stats[disk_root]
            new_avail = max(0, min(old.total_bytes, old.avail_bytes + delta_avail))
            new_free = max(0, min(old.total_bytes, old.free_bytes + delta_avail))
            self.disk_stats[disk_root] = replace(old, free_bytes=new_free, avail_bytes=new_avail)
        for v_name, branches in self.vault_branches.items():
            updated = False
            new_list: list[BranchInfo] = []
            for br in branches:
                if br.disk_root == disk_root:
                    new_avail = max(0, min(br.total_bytes, br.avail_bytes + delta_avail))
                    new_free = max(0, min(br.total_bytes, br.free_bytes + delta_avail))
                    new_list.append(replace(br, avail_bytes=new_avail, free_bytes=new_free))
                    updated = True
                else:
                    new_list.append(br)
            if updated:
                self.vault_branches[v_name] = new_list

    def _adjust_branch_usage(
        self, vault: str, branch: str, delta_bytes: int, delta_files: int
    ) -> None:
        branches = self.vault_branches.get(vault)
        if not branches:
            return
        for idx, br in enumerate(branches):
            if br.path == branch:
                branches[idx] = replace(
                    br,
                    vault_file_bytes=max(0, br.vault_file_bytes + delta_bytes),
                    vault_file_count=max(0, br.vault_file_count + delta_files),
                )
                break

    def apply_move(
        self,
        vault: str,
        src_branch: str,
        dst_branch: str,
        unit: UnitInfo,
        src_disk_root: str,
        dst_disk_root: str,
    ) -> None:
        """Update snapshot O(1) after moving a unit from src_branch to dst_branch."""
        src_map = self.branch_units.get((vault, src_branch))
        removed = src_map.pop(unit.rel_path, None) if src_map is not None else None
        sz = removed.size_bytes if removed is not None else unit.size_bytes
        fc = removed.file_count if removed is not None else unit.file_count

        dst_disk_name = ""
        for br in self.vault_branches.get(vault, ()):
            if br.path == dst_branch:
                dst_disk_name = br.disk_name
                break
        dst_map = self.branch_units.setdefault((vault, dst_branch), {})
        dst_map[unit.rel_path] = replace(
            unit, branch_path=dst_branch, disk_name=dst_disk_name or unit.disk_name
        )

        self._adjust_branch_usage(vault, src_branch, -sz, -fc)
        self._adjust_branch_usage(vault, dst_branch, sz, fc)
        self._adjust_disk_avail(src_disk_root, sz)
        self._adjust_disk_avail(dst_disk_root, -sz)

    def apply_copy(
        self,
        vault: str,
        dst_branch: str,
        unit: UnitInfo,
        dst_disk_root: str,
    ) -> None:
        """Update snapshot O(1) after copying or updating a unit on dst_branch."""
        dst_map = self.branch_units.setdefault((vault, dst_branch), {})
        prev = dst_map.get(unit.rel_path)
        prev_sz = prev.size_bytes if prev is not None else 0
        prev_fc = prev.file_count if prev is not None else 0
        dst_disk_name = ""
        for br in self.vault_branches.get(vault, ()):
            if br.path == dst_branch:
                dst_disk_name = br.disk_name
                break
        dst_map[unit.rel_path] = replace(
            unit, branch_path=dst_branch, disk_name=dst_disk_name or unit.disk_name
        )
        delta_sz = unit.size_bytes - prev_sz
        delta_fc = unit.file_count - prev_fc
        self._adjust_branch_usage(vault, dst_branch, delta_sz, delta_fc)
        self._adjust_disk_avail(dst_disk_root, -delta_sz)

    def apply_delete(
        self,
        vault: str,
        branch: str,
        unit_rel: str,
        size_bytes: int,
        disk_root: str,
    ) -> None:
        """Update snapshot O(1) after deleting a unit from branch."""
        src_map = self.branch_units.get((vault, branch))
        removed = src_map.pop(unit_rel, None) if src_map is not None else None
        sz = removed.size_bytes if removed is not None else size_bytes
        fc = removed.file_count if removed is not None else 1
        self._adjust_branch_usage(vault, branch, -sz, -fc)
        self._adjust_disk_avail(disk_root, sz)

    def apply_reap(
        self,
        vault: str,
        branch: str,
        unit_rel: str,
        size_bytes: int,
        disk_root: str,
    ) -> None:
        """Update snapshot O(1) after reaping a REPLICATION=-1 unit from disk_root."""
        self.apply_delete(vault, branch, unit_rel, size_bytes, disk_root)
        if disk_root in self.reapable_by_disk:
            self.reapable_by_disk[disk_root] = max(0, self.reapable_by_disk[disk_root] - size_bytes)
        if disk_root in self.reapable_units_by_disk:
            self.reapable_units_by_disk[disk_root] = [
                u
                for u in self.reapable_units_by_disk[disk_root]
                if not (u.rel_path == unit_rel and u.branch_path == branch)
            ]


@dataclass(frozen=True, slots=True)
class TransferJob:
    """Single unit or file transfer request scheduled onto the spindle pool."""

    job_id: str
    kind: TransferKind
    vault: str
    src_path: str
    dst_path: str
    rel_path: str
    unit_type: Literal["file", "dir"]
    size_bytes: int
    src_disk: str = ""
    dst_disk: str = ""
    src_branch: str = ""
    dst_branch: str = ""
    verify_checksum: bool = True
    non_posix: bool = False
    atomic_swap: bool = False
    noreplace: bool = False
    update_only: bool = False
    remove_source: bool = False
    archive_deleted: bool = False
    prune_deleted: bool = False


@dataclass(frozen=True, slots=True)
class TransferResult:
    """Outcome summary returned after executing a TransferJob."""

    job: TransferJob
    success: bool
    bytes_copied: int = 0
    files_copied: int = 0
    elapsed_seconds: float = 0.0
    cancelled: bool = False
    error: str = ""
    archived_bytes: int = 0
    deleted_bytes: int = 0


@dataclass(frozen=True, slots=True)
class ActiveTransfer:
    """Live transfer state persisted in state_db for status and pelago-top."""

    transfer_id: str
    kind: TransferKind
    vault: str
    src_label: str
    dst_label: str
    unit_type: str
    rel_path: str
    total_bytes: int
    bytes_done: int = 0
    started_at: float = 0.0
    updated_at: float = 0.0
    pid: int = 0


@dataclass(frozen=True, slots=True)
class ReapEvent:
    """Recorded autonomous reap event persisted in pool state_db."""

    timestamp: float
    pool_name: str
    src_vault: str
    target_vault: str
    disk: str
    unit_type: str
    rel_path: str
    size_bytes: int


@dataclass(frozen=True, slots=True)
class ReplicaManifestEntry:
    """Persisted 3-way reconciliation baseline for a replicated file or symlink."""

    unit_rel: str
    file_rel: str
    entry_type: Literal["file", "symlink"] = "file"
    size_bytes: int = 0
    mtime_ns: int = 0
    blake2b: str = ""
    symlink_target: str = ""
    disks_csv: str = ""
    synced_at: float = 0.0
    verified_at: float = 0.0

    @property
    def disks(self) -> tuple[str, ...]:
        """Return backing disk labels as a tuple."""
        return tuple(d for d in self.disks_csv.split(",") if d)


@dataclass(frozen=True, slots=True)
class ReplicaConflict:
    """Persisted conflict record when divergent branch versions are archived."""

    conflict_id: str
    unit_rel: str
    file_rel: str
    reason: str
    winner_disk: str
    winner_size: int = 0
    winner_mtime_ns: int = 0
    winner_blake2b: str = ""
    loser_disk: str = ""
    loser_size: int = 0
    loser_mtime_ns: int = 0
    loser_blake2b: str = ""
    archive_rel: str = ""
    archive_disks_csv: str = ""
    detected_at: float = 0.0
    status: Literal["open", "resolved", "dismissed"] = "open"
    resolved_at: float = 0.0
    note: str = ""

    @property
    def archive_disks(self) -> tuple[str, ...]:
        """Return disk labels holding the archived conflict payload as a tuple."""
        return tuple(d for d in self.archive_disks_csv.split(",") if d)


@dataclass(frozen=True, slots=True)
class ScrubIssue:
    """Single integrity discrepancy detected during a vault BLAKE2b scrub."""

    unit_rel: str
    file_rel: str
    disk_name: str
    branch_path: str
    issue_type: Literal["corrupt", "missing", "mismatch", "unseeded"]
    expected_blake2b: str = ""
    actual_blake2b: str = ""
    repaired: bool = False
    detail: str = ""


@dataclass(frozen=True, slots=True)
class ScrubReport:
    """Summary report returned by a vault BLAKE2b bit-rot scrub pass."""

    vault: str
    files_checked: int = 0
    bytes_hashed: int = 0
    seeded_count: int = 0
    corrupt_count: int = 0
    repaired_count: int = 0
    mismatch_count: int = 0
    skipped_count: int = 0
    elapsed_seconds: float = 0.0
    issues: tuple[ScrubIssue, ...] = ()


@dataclass(frozen=True, slots=True)
class DirCacheEntry:
    """Persisted per-directory mtime/ctime change-skip cache entry."""

    branch_path: str
    unit_rel: str
    dir_rel: str
    mtime_ns: int = 0
    ctime_ns: int = 0
    file_count: int = 0
    total_bytes: int = 0
    max_mtime_ns: int = 0
    has_excluded: bool = False
    last_full_scan_at: float = 0.0


@dataclass(frozen=True, slots=True)
class IntegrityHealthSummary:
    """Summary of vault bit-rot baselining, deadline verification, and pacing health."""

    tracked_files: int = 0
    baselined_files: int = 0
    unbaselined_files: int = 0
    total_bytes: int = 0
    baselined_bytes: int = 0
    verified_within_deadline: int = 0
    overdue_files: int = 0
    oldest_verified_at: float = 0.0
    oldest_unverified_age_seconds: float = 0.0
    budget_deficit: bool = False
    budget_deficit_streak: int = 0
    required_bytes_per_pass: int = 0
    achieved_bytes_per_pass: int = 0
    last_pass_at: float = 0.0


@dataclass(frozen=True, slots=True)
class DbHealthStatus:
    """Health, schema, and row-count diagnostics for a vault SQLite state database."""

    vault: str
    db_path: str
    status: Literal["ok", "corrupt", "missing"]
    size_bytes: int = 0
    schema_version: str = ""
    journal_mode: str = ""
    sync_mode: str = ""
    manifest_rows: int = 0
    dir_cache_rows: int = 0
    conflict_rows: int = 0
    detail: str = ""
