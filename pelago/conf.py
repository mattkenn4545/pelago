"""TOML configuration loader, validator, mergerfs options builder, and atomic writer."""

from __future__ import annotations

import errno
import grp
import os
import posixpath
import pwd
import re
import shlex
import tempfile
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import Any

from pelago import get_conf_dir, get_pool_dir, get_share_dir
from pelago.models import (
    GIB,
    KIB,
    MIB,
    PIB,
    TIB,
    BalanceStrategy,
    CacheMode,
    ColocateConfig,
    DiskFilesystem,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    MigrationSource,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    PoolConfig,
    RebalanceConfig,
    RebalanceScope,
    SeedSpec,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TriState,
    VaultConfig,
    format_duration,
    parse_duration,
    parse_size,
    resolve_disk_filesystem,
    resolve_disk_mkfs_args,
    resolve_disk_mount_path,
    validate_name,
)

__all__ = [
    "ConfigError",
    "DiskFilesystem",
    "atomic_write_text",
    "build_mergerfs_options",
    "derive_create_policy",
    "format_size_compact",
    "infer_strategy_from_mergerfs_options",
    "list_pools",
    "list_presets",
    "list_vaults",
    "load_pool_config",
    "load_vault_config",
    "merge_stage_spec",
    "normalize_abs_path",
    "normalize_relpath",
    "path_depth",
    "render_pool_toml",
    "render_vault_toml",
    "resolve_disk_filesystem",
    "resolve_disk_mkfs_args",
    "resolve_disk_mount_path",
    "resolve_vault_config",
    "save_pool_config",
    "save_vault_config",
    "update_pool_config",
    "update_vault_config",
    "validate_pool_config",
    "validate_vault_config",
    "vaults_in_pool",
]

_BARE_TOML_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_CREATE_OPT_RE = re.compile(r"(?:^|,)category\.create=([^,]+)")
_CACHE_OPT_RE = re.compile(r"(?:^|,)cache\.files=([^,]+)")
_DROP_CACHE_OPT_RE = re.compile(r"(?:^|,)dropcacheonclose=([^,]+)")
_MINFREE_OPT_RE = re.compile(r"(?:^|,)minfreespace=([0-9]+)[gG](?:,|$)")


class ConfigError(ValueError):
    """Raised when a Pelago configuration file fails parsing or validation."""


def normalize_relpath(raw: str) -> str:
    """Normalize a relative path by stripping leading './' or '/', trailing '/', and '//'."""
    p = raw.strip()
    while p.startswith("./"):
        p = p[2:]
    p = p.lstrip("/")
    p = p.rstrip("/")
    while "//" in p:
        p = p.replace("//", "/")
    if p == ".":
        return ""
    return p


def path_depth(raw: str) -> int:
    """Return component depth of a normalized relative path (0 when empty)."""
    norm = normalize_relpath(raw)
    if not norm:
        return 0
    return norm.count("/") + 1


def normalize_abs_path(raw: str, *, label: str = "path") -> str:
    """Validate and normalize a POSIX absolute path without ':', '=', or '..'."""
    if not isinstance(raw, str):
        raise ConfigError(f"Invalid {label}: expected string, got {type(raw).__name__}")
    stripped = raw.strip()
    if not stripped.startswith("/") or ":" in stripped or "=" in stripped:
        raise ConfigError(
            f"Invalid {label} {raw!r}: must be an absolute path without ':' or '='."
        )
    parts = PurePosixPath(stripped).parts
    if ".." in parts:
        raise ConfigError(f"Invalid {label} {raw!r}: '..' segments are not allowed.")
    norm = posixpath.normpath(stripped)
    if norm.startswith("//"):
        norm = "/" + norm.lstrip("/")
    return norm


def _is_under_or_equal(path: str, base: str) -> bool:
    """Return True if path equals base or lies inside base/."""
    if not base:
        return False
    base_clean = base.rstrip("/") or "/"
    if base_clean == "/":
        return path.startswith("/")
    return path == base_clean or path.startswith(base_clean + "/")


def _require_int(value: Any, *, label: str, minimum: int = 0, maximum: int | None = None) -> int:
    """Validate a strict integer (rejecting booleans) within optional inclusive bounds."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"Invalid {label} {value!r}: expected integer.")
    if value < minimum:
        raise ConfigError(f"Invalid {label}={value}: must be >= {minimum}.")
    if maximum is not None and value > maximum:
        raise ConfigError(f"Invalid {label}={value}: must be <= {maximum}.")
    return value


def _require_bool(value: Any, *, label: str) -> bool:
    """Validate a boolean configuration value (or 0/1 integer)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    raise ConfigError(f"Invalid {label} {value!r}: expected boolean.")


def _require_str(value: Any, *, label: str) -> str:
    """Validate a string configuration value."""
    if not isinstance(value, str):
        raise ConfigError(f"Invalid {label} {value!r}: expected string.")
    return value


def _parse_str_list(value: Any, *, label: str, pipe_split: bool = False) -> tuple[str, ...]:
    """Parse a list/tuple of strings (or optional pipe-delimited string)."""
    if isinstance(value, str):
        if not pipe_split:
            raise ConfigError(f"Invalid {label} {value!r}: expected list of strings.")
        if not value.strip():
            return ()
        return tuple(part for part in value.split("|") if part)
    if not isinstance(value, (list, tuple)):
        raise ConfigError(f"Invalid {label} {value!r}: expected list of strings.")
    out: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ConfigError(f"Invalid {label} element {item!r}: expected string.")
        out.append(item)
    return tuple(out)


def _parse_duration_opt(value: Any, *, label: str) -> tuple[int, str]:
    """Parse a duration string or integer into (seconds, raw_str)."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ConfigError(f"Invalid {label} {value!r}: expected duration string or integer.")
    raw = format_duration(value) if isinstance(value, int) else value.strip()
    try:
        sec = parse_duration(value)
    except (ValueError, TypeError) as exc:
        raise ConfigError(f"Invalid {label} {value!r}: {exc}") from exc
    return sec, raw


def _parse_size_opt(value: Any, *, label: str) -> tuple[int, str]:
    """Parse a size string or integer into (bytes, raw_str)."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ConfigError(f"Invalid {label} {value!r}: expected size string or integer.")
    raw = format_size_compact(value) if isinstance(value, int) else value.strip()
    try:
        size_b = parse_size(value)
    except (ValueError, TypeError) as exc:
        raise ConfigError(f"Invalid {label} {value!r}: {exc}") from exc
    return size_b, raw


def format_size_compact(num_bytes: int) -> str:
    """Format an exact byte count as a compact TOML size string (e.g. 20G, 512M, 0)."""
    if num_bytes <= 0:
        return "0"
    for suffix, mult in (("P", PIB), ("T", TIB), ("G", GIB), ("M", MIB), ("K", KIB)):
        if num_bytes % mult == 0:
            return f"{num_bytes // mult}{suffix}"
    return str(num_bytes)


def _validate_colocate_relpath(raw_prefix: str, *, label: str) -> str:
    """Normalize and validate a relative prefix used in colocate rules or mirror include."""
    norm = normalize_relpath(raw_prefix)
    wrapped = f"/{norm}/"
    if not norm or "/../" in wrapped or "/./" in wrapped:
        raise ConfigError(f"Invalid {label} prefix {raw_prefix!r}.")
    return norm


def _validate_branch_subdir(raw: str, *, label: str = "vault.branch_subdir") -> str:
    """Normalize and validate vault branch_subdir as a safe multi-segment relative path."""
    if not isinstance(raw, str):
        raise ConfigError(f"Invalid {label}: expected string.")
    norm = normalize_relpath(raw)
    if not norm:
        raise ConfigError(f"Invalid {label} {raw!r}: must be a non-empty relative path.")
    wrapped = f"/{norm}/"
    if "/../" in wrapped or "/./" in wrapped or ":" in norm or "=" in norm:
        raise ConfigError(f"Invalid {label} {raw!r}.")
    return norm


def _validate_name_cfg(name: str, *, label: str) -> str:
    """Validate a Pelago identifier name and raise ConfigError on failure."""
    try:
        validate_name(name)
    except ValueError as exc:
        raise ConfigError(f"Invalid {label} {name!r}: expected [A-Za-z0-9_-]+.") from exc
    return name


def _default_user_group(raw_user: str | None, raw_group: str | None) -> tuple[str, str]:
    """Resolve default user and primary group matching 0.5.5 SUDO_USER/USER fallback."""
    user = raw_user if raw_user else (os.environ.get("SUDO_USER") or os.environ.get("USER") or "root")
    if raw_group:
        return user, raw_group
    try:
        pw = pwd.getpwnam(user)
        return user, grp.getgrgid(pw.pw_gid).gr_name
    except KeyError:
        return user, user


def infer_strategy_from_mergerfs_options(options: str) -> BalanceStrategy:
    """Infer BalanceStrategy from legacy MERGERFS_OPTIONS category.create=... setting."""
    m = _CREATE_OPT_RE.search(options)
    if not m:
        return BalanceStrategy.EQUAL_FREE
    pol = m.group(1).strip()
    if pol in ("pfrd", "msppfrd", "eppfrd"):
        return BalanceStrategy.EQUAL_USED_PCT
    if pol in ("lus", "msplus", "eplus"):
        return BalanceStrategy.EQUAL_USED
    if pol in ("lfs", "msplfs", "eplfs"):
        return BalanceStrategy.PACK
    return BalanceStrategy.EQUAL_FREE


def _infer_mergerfs_hints(options: str) -> dict[str, Any]:
    """Extract optional storage hints (strategy, cache_mode, drop_cache_on_close, min_free_gib)."""
    hints: dict[str, Any] = {"balance_strategy": infer_strategy_from_mergerfs_options(options)}
    if cm := _CACHE_OPT_RE.search(options):
        val = cm.group(1).strip()
        try:
            hints["cache_mode"] = CacheMode(val)
        except ValueError:
            pass
    if dc := _DROP_CACHE_OPT_RE.search(options):
        val = dc.group(1).strip().lower()
        if val in ("true", "1"):
            hints["drop_cache_on_close"] = True
        elif val in ("false", "0"):
            hints["drop_cache_on_close"] = False
    if mf := _MINFREE_OPT_RE.search(options):
        hints["min_free_gib"] = int(mf.group(1))
    return hints


def _read_toml_file(path: Path) -> dict[str, Any]:
    """Read and decode a TOML file, raising FileNotFoundError or ConfigError."""
    if not path.is_file():
        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), str(path))
    try:
        with path.open("rb") as fh:
            data = tomllib.load(fh)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"Failed to parse TOML config {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Invalid TOML root in {path}: expected table.")
    return data


def _parse_disks_table(raw_disks: Any, *, label: str) -> tuple[DiskSpec, ...]:
    """Parse [[disks]] array of tables into validated DiskSpec tuples."""
    if raw_disks is None:
        return ()
    if not isinstance(raw_disks, list):
        raise ConfigError(f"Invalid {label}: expected array of disk tables.")
    specs: list[DiskSpec] = []
    seen_slots: set[str] = set()
    for idx, entry in enumerate(raw_disks):
        if not isinstance(entry, dict):
            raise ConfigError(f"Invalid {label}[{idx}]: expected table.")
        slot = _validate_name_cfg(
            _require_str(entry.get("slot", ""), label=f"{label}[{idx}].slot"),
            label=f"{label}[{idx}].slot",
        )
        if slot in seen_slots:
            raise ConfigError(f"Duplicate disk slot {slot!r} in {label}.")
        seen_slots.add(slot)
        managed = _require_bool(entry.get("managed", True), label=f"{label}[{idx}].managed")
        device = _require_str(entry.get("device", ""), label=f"{label}[{idx}].device").strip()
        if managed and not device:
            raise ConfigError(f"Empty device path for disk slot {slot!r} in {label}.")
        raw_mount = _require_str(
            entry.get("mount_path", ""), label=f"{label}[{idx}].mount_path"
        ).strip()
        mount_path = ""
        if raw_mount:
            if managed:
                raise ConfigError(
                    f"Invalid {label}[{idx}].mount_path: mount_path is only supported when managed = false."
                )
            mount_path = normalize_abs_path(raw_mount, label=f"{label}[{idx}].mount_path")
            if mount_path == "/":
                raise ConfigError(f"Invalid {label}[{idx}].mount_path: '/' is not allowed.")
        raw_fs = _require_str(
            entry.get("filesystem", ""), label=f"{label}[{idx}].filesystem"
        ).strip().lower()
        fs_val = ""
        if raw_fs:
            if not managed:
                raise ConfigError(
                    f"Invalid {label}[{idx}].filesystem: filesystem is only supported when managed = true."
                )
            try:
                fs_val = DiskFilesystem(raw_fs).value
            except ValueError as exc:
                raise ConfigError(
                    f"Invalid {label}[{idx}].filesystem {raw_fs!r}: expected ext4 or xfs."
                ) from exc
        raw_state = entry.get("state", DiskState.NORMAL.value)
        if not isinstance(raw_state, str):
            raise ConfigError(f"Invalid state {raw_state!r} for disk slot {slot!r}.")
        try:
            state = DiskState(raw_state)
        except ValueError as exc:
            raise ConfigError(f"Invalid disk state {raw_state!r} for slot {slot!r}.") from exc
        specs.append(
            DiskSpec(
                slot=slot,
                device=device,
                state=state,
                managed=managed,
                mount_path=mount_path,
                filesystem=fs_val,
            )
        )
    return tuple(specs)


def _parse_stage_table(
    raw_staging: Any, *, label: str, default_scope: str
) -> tuple[StageSpec, ...]:
    """Parse [[staging]] or [[staging.paths]] array of tables into validated StageSpec tuples."""
    if raw_staging is None:
        return ()
    if not isinstance(raw_staging, list):
        raise ConfigError(f"Invalid {label}: expected array of staging tables.")
    out: list[StageSpec] = []
    for idx, entry in enumerate(raw_staging):
        if not isinstance(entry, dict):
            raise ConfigError(f"Invalid {label}[{idx}]: expected table.")
        path = normalize_abs_path(entry.get("path", ""), label=f"{label}[{idx}].path")

        raw_ttl = entry.get("ttl", "1h")
        if raw_ttl == "":
            ttl_sec, ttl_raw = 3600, "1h"
        else:
            ttl_sec, ttl_raw = _parse_duration_opt(raw_ttl, label=f"{label}[{idx}].ttl")

        raw_mf = entry.get("min_free", "")
        if raw_mf is None or raw_mf == "":
            mf_bytes: int | None = None
            mf_raw = ""
        else:
            mf_bytes, mf_raw = _parse_size_opt(raw_mf, label=f"{label}[{idx}].min_free")

        raw_hw = entry.get("high_water_pct")
        hw_pct = (
            _require_int(raw_hw, label=f"{label}[{idx}].high_water_pct", minimum=1, maximum=100)
            if raw_hw is not None and raw_hw != ""
            else None
        )

        raw_lw = entry.get("low_water_pct")
        lw_pct = (
            _require_int(raw_lw, label=f"{label}[{idx}].low_water_pct", minimum=0, maximum=100)
            if raw_lw is not None and raw_lw != ""
            else None
        )

        if hw_pct is not None and lw_pct is not None and lw_pct > hw_pct:
            raise ConfigError(
                f"Invalid {label}[{idx}]: low_water_pct ({lw_pct}) cannot exceed "
                f"high_water_pct ({hw_pct})."
            )

        raw_bf = entry.get("backfill_age", "")
        if raw_bf is None or raw_bf == "":
            bf_sec: int | None = None
            bf_raw = ""
        else:
            bf_sec, bf_raw = _parse_duration_opt(raw_bf, label=f"{label}[{idx}].backfill_age")

        raw_bfp = entry.get("backfill_max_pct")
        bf_pct = (
            _require_int(raw_bfp, label=f"{label}[{idx}].backfill_max_pct", minimum=0, maximum=100)
            if raw_bfp is not None and raw_bfp != ""
            else None
        )

        out.append(
            StageSpec(
                path=path,
                ttl_seconds=ttl_sec,
                min_free_bytes=mf_bytes,
                high_water_pct=hw_pct,
                low_water_pct=lw_pct,
                backfill_age_seconds=bf_sec,
                backfill_max_pct=bf_pct,
                root_path=path,
                scope=default_scope,
                ttl_raw=ttl_raw,
                min_free_raw=mf_raw,
                backfill_age_raw=bf_raw,
            )
        )
    return tuple(out)


def _parse_mirror_table(
    raw_mirrors: Any, *, label: str, default_scope: str
) -> tuple[MirrorSpec, ...]:
    """Parse [[mirrors]] or [[mirrors.paths]] array of tables into validated MirrorSpec tuples."""
    if raw_mirrors is None:
        return ()
    if not isinstance(raw_mirrors, list):
        raise ConfigError(f"Invalid {label}: expected array of mirror tables.")
    out: list[MirrorSpec] = []
    for idx, entry in enumerate(raw_mirrors):
        if not isinstance(entry, dict):
            raise ConfigError(f"Invalid {label}[{idx}]: expected table.")
        path = normalize_abs_path(entry.get("path", ""), label=f"{label}[{idx}].path")

        raw_mode = entry.get("mode", MirrorMode.MIRROR.value)
        if not isinstance(raw_mode, str):
            raise ConfigError(f"Invalid {label}[{idx}].mode: expected string.")
        try:
            mode = MirrorMode(raw_mode)
        except ValueError as exc:
            raise ConfigError(
                f"Invalid {label}[{idx}].mode {raw_mode!r}: expected mirror, additive, or archive."
            ) from exc

        transient = _require_bool(entry.get("transient", False), label=f"{label}[{idx}].transient")

        raw_id = _require_str(entry.get("id", ""), label=f"{label}[{idx}].id").strip()
        if raw_id:
            _validate_name_cfg(raw_id, label=f"{label}[{idx}].id")

        raw_mf = entry.get("min_free", "")
        if raw_mf is None or raw_mf == "":
            mf_bytes, mf_raw = 0, ""
        else:
            mf_bytes, mf_raw = _parse_size_opt(raw_mf, label=f"{label}[{idx}].min_free")

        max_del = _require_int(
            entry.get("max_delete_pct", 0),
            label=f"{label}[{idx}].max_delete_pct",
            minimum=0,
            maximum=100,
        )

        raw_stale = entry.get("stale_after", "")
        if raw_stale is None or raw_stale == "":
            stale_sec, stale_raw = 0, ""
        else:
            stale_sec, stale_raw = _parse_duration_opt(raw_stale, label=f"{label}[{idx}].stale_after")

        req_mount = _require_bool(
            entry.get("require_mount", False), label=f"{label}[{idx}].require_mount"
        )

        raw_inc = entry.get("include", [])
        raw_inc_items = _parse_str_list(raw_inc, label=f"{label}[{idx}].include", pipe_split=True)
        norm_inc = tuple(
            _validate_colocate_relpath(item, label=f"{label}[{idx}].include")
            for item in raw_inc_items
        )

        out.append(
            MirrorSpec(
                path=path,
                mode=mode,
                transient=transient,
                mirror_id=raw_id,
                min_free_bytes=mf_bytes,
                max_delete_pct=max_del,
                stale_after_seconds=stale_sec,
                require_mount=req_mount,
                include=norm_inc,
                root_path=path,
                scope=default_scope,
                min_free_raw=mf_raw,
                stale_after_raw=stale_raw,
            )
        )
    return tuple(out)


def _parse_seeds_list(raw_seeds: Any, *, label: str) -> tuple[SeedSpec, ...]:
    """Parse mirrors.seeds as strings or {path, label} tables."""
    if raw_seeds is None:
        return ()
    if not isinstance(raw_seeds, list):
        raise ConfigError(f"Invalid {label}: expected list.")
    seeds: list[SeedSpec] = []
    for idx, entry in enumerate(raw_seeds):
        if isinstance(entry, str):
            p = normalize_abs_path(entry, label=f"{label}[{idx}]")
            seeds.append(SeedSpec(path=p))
        elif isinstance(entry, dict):
            p = normalize_abs_path(entry.get("path", ""), label=f"{label}[{idx}].path")
            lbl = _require_str(entry.get("label", ""), label=f"{label}[{idx}].label")
            seeds.append(SeedSpec(path=p, label=lbl))
        else:
            raise ConfigError(f"Invalid {label}[{idx}]: expected path string or table.")
    return tuple(seeds)


def _parse_migration_sources(raw_sources: Any, *, label: str) -> tuple[MigrationSource, ...]:
    """Parse migration.sources as strings or {path, streams} tables."""
    if raw_sources is None:
        return ()
    if not isinstance(raw_sources, list):
        raise ConfigError(f"Invalid {label}: expected list.")
    sources: list[MigrationSource] = []
    for idx, entry in enumerate(raw_sources):
        if isinstance(entry, str):
            p = normalize_abs_path(entry, label=f"{label}[{idx}]")
            sources.append(MigrationSource(path=p, streams=1))
        elif isinstance(entry, dict):
            p = normalize_abs_path(entry.get("path", ""), label=f"{label}[{idx}].path")
            streams = _require_int(
                entry.get("streams", 1), label=f"{label}[{idx}].streams", minimum=1
            )
            sources.append(MigrationSource(path=p, streams=streams))
        else:
            raise ConfigError(f"Invalid {label}[{idx}]: expected path string or table.")
    return tuple(sources)


def _validate_colocate_pairs(
    pairs: Sequence[tuple[str, int]], *, label: str
) -> tuple[tuple[str, int], ...]:
    """Normalize, deduplicate, and check prefix-depth bounds for colocate rules."""
    seen: set[str] = set()
    validated: list[tuple[str, int]] = []
    for raw_prefix, raw_depth in pairs:
        depth = _require_int(raw_depth, label=f"{label}[{raw_prefix!r}]", minimum=0)
        norm = _validate_colocate_relpath(raw_prefix, label=label)
        if norm in seen:
            raise ConfigError(f"Duplicate colocate.rules prefix {norm!r}.")
        seen.add(norm)
        pdepth = path_depth(norm)
        if depth > 0 and depth < pdepth:
            raise ConfigError(
                f"colocate.rules '{norm}:{depth}' has depth {depth} shallower than "
                f"prefix depth {pdepth}."
            )
        validated.append((norm, depth))
    return tuple(validated)


def _parse_colocate_rules(raw_rules: Any, *, label: str) -> tuple[tuple[str, int], ...]:
    """Parse and validate colocate.rules (table or 'prefix:depth' list)."""
    if raw_rules is None:
        return ()
    pairs: list[tuple[str, int]] = []
    if isinstance(raw_rules, dict):
        for raw_k, raw_v in raw_rules.items():
            if not isinstance(raw_k, str):
                raise ConfigError(f"Invalid {label} key {raw_k!r}: expected string.")
            depth = _require_int(raw_v, label=f"{label}[{raw_k!r}]", minimum=0)
            pairs.append((raw_k, depth))
    elif isinstance(raw_rules, list):
        for idx, item in enumerate(raw_rules):
            if not isinstance(item, str) or ":" not in item:
                raise ConfigError(
                    f"Invalid {label}[{idx}] {item!r}: expected '<prefix>:<depth>'."
                )
            raw_k, raw_d = item.rsplit(":", 1)
            try:
                depth = int(raw_d)
            except ValueError as exc:
                raise ConfigError(
                    f"Invalid {label}[{idx}] depth {raw_d!r}: expected integer."
                ) from exc
            if depth < 0:
                raise ConfigError(f"Invalid {label}[{idx}] depth {depth}: must be >= 0.")
            pairs.append((raw_k, depth))
    else:
        raise ConfigError(f"Invalid {label}: expected table.")

    return _validate_colocate_pairs(pairs, label=label)


def _parse_ext4_args(raw: Any, *, label: str) -> tuple[str, ...]:
    """Parse ext4_mkfs_args from TOML list of strings or shell-quoted string."""
    if raw is None:
        return ("-m", "0")
    if isinstance(raw, str):
        parts = shlex.split(raw)
        return tuple(parts) if parts else ("-m", "0")
    return _parse_str_list(raw, label=label)


def _parse_filesystem(raw: Any, *, label: str) -> DiskFilesystem:
    """Parse filesystem ('ext4' | 'xfs', default 'ext4') into DiskFilesystem."""
    if raw is None or raw == "":
        return DiskFilesystem.EXT4
    raw_str = _require_str(raw, label=label).strip().lower()
    if not raw_str:
        return DiskFilesystem.EXT4
    try:
        return DiskFilesystem(raw_str)
    except ValueError as exc:
        raise ConfigError(f"Invalid {label} {raw!r}: expected ext4 or xfs.") from exc


def _parse_mkfs_args(raw: Any, *, label: str) -> tuple[str, ...]:
    """Parse generic mkfs_args from TOML list of strings or shell-quoted string."""
    if raw is None:
        return ()
    if isinstance(raw, str):
        return tuple(shlex.split(raw))
    return _parse_str_list(raw, label=label)


def _parse_tristate_cfg(value: Any, *, label: str) -> TriState:
    """Parse a TriState setting and wrap errors into ConfigError."""
    if isinstance(value, (str, bool, int)):
        try:
            return TriState.parse(value)
        except ValueError as exc:
            raise ConfigError(f"Invalid {label} {value!r}: {exc}") from exc
    raise ConfigError(f"Invalid {label} {value!r}: expected 'auto', true, or false.")


def _validate_stage_spec_bounds(spec: StageSpec, *, label: str) -> None:
    """Verify StageSpec invariants."""
    normalize_abs_path(spec.path, label=label)
    if spec.ttl_seconds < 0:
        raise ConfigError(f"Invalid {label}.ttl_seconds={spec.ttl_seconds}: must be >= 0.")
    if spec.min_free_bytes is not None and spec.min_free_bytes < 0:
        raise ConfigError(f"Invalid {label}.min_free_bytes={spec.min_free_bytes}: must be >= 0.")
    if spec.high_water_pct is not None and not (1 <= spec.high_water_pct <= 100):
        raise ConfigError(
            f"Invalid {label}.high_water_pct={spec.high_water_pct}: expected 1..100."
        )
    if spec.low_water_pct is not None and not (0 <= spec.low_water_pct <= 100):
        raise ConfigError(
            f"Invalid {label}.low_water_pct={spec.low_water_pct}: expected 0..100."
        )
    if (
        spec.high_water_pct is not None
        and spec.low_water_pct is not None
        and spec.low_water_pct > spec.high_water_pct
    ):
        raise ConfigError(
            f"Invalid {label}: low_water_pct ({spec.low_water_pct}) cannot exceed "
            f"high_water_pct ({spec.high_water_pct})."
        )
    if spec.backfill_age_seconds is not None and spec.backfill_age_seconds < 0:
        raise ConfigError(
            f"Invalid {label}.backfill_age_seconds={spec.backfill_age_seconds}: must be >= 0."
        )
    if spec.backfill_max_pct is not None and not (0 <= spec.backfill_max_pct <= 100):
        raise ConfigError(
            f"Invalid {label}.backfill_max_pct={spec.backfill_max_pct}: expected 0..100."
        )


def _validate_mirror_spec_bounds(spec: MirrorSpec, *, label: str) -> None:
    """Verify MirrorSpec invariants."""
    normalize_abs_path(spec.path, label=label)
    if spec.mirror_id:
        _validate_name_cfg(spec.mirror_id, label=f"{label}.id")
    if spec.min_free_bytes < 0:
        raise ConfigError(f"Invalid {label}.min_free_bytes={spec.min_free_bytes}: must be >= 0.")
    if not (0 <= spec.max_delete_pct <= 100):
        raise ConfigError(
            f"Invalid {label}.max_delete_pct={spec.max_delete_pct}: expected 0..100."
        )
    if spec.stale_after_seconds < 0:
        raise ConfigError(
            f"Invalid {label}.stale_after_seconds={spec.stale_after_seconds}: must be >= 0."
        )
    for inc in spec.include:
        _validate_colocate_relpath(inc, label=f"{label}.include")


def _validate_disk_entries(
    disks: Sequence[DiskSpec],
    *,
    disk_mount_base: str,
    label: str,
) -> list[str]:
    """Validate [[disks]] slots, managed/unmanaged constraints, and return resolved mount paths."""
    seen_slots: set[str] = set()
    seen_mounts: set[str] = set()
    resolved_mounts: list[str] = []
    for d in disks:
        _validate_name_cfg(d.slot, label=f"{label}.slot")
        if d.slot in seen_slots:
            raise ConfigError(f"Duplicate disk slot {d.slot!r} in {label}.")
        seen_slots.add(d.slot)
        if d.managed:
            if not d.device.strip():
                raise ConfigError(f"Empty device for slot {d.slot!r} in {label}.")
            if d.mount_path:
                raise ConfigError(
                    f"Disk slot {d.slot!r} in {label}: mount_path is only supported when managed = false."
                )
            if d.filesystem:
                try:
                    DiskFilesystem(d.filesystem)
                except ValueError as exc:
                    raise ConfigError(
                        f"Invalid filesystem {d.filesystem!r} for slot {d.slot!r} in {label}."
                    ) from exc
        else:
            if d.filesystem:
                raise ConfigError(
                    f"Disk slot {d.slot!r} in {label}: filesystem is only supported when managed = true."
                )
            if d.mount_path:
                norm_mp = normalize_abs_path(d.mount_path, label=f"{label}.mount_path")
                if norm_mp == "/":
                    raise ConfigError(f"Disk slot {d.slot!r} in {label}: mount_path cannot be '/'.")

        resolved = resolve_disk_mount_path(d, disk_mount_base)
        if resolved in seen_mounts:
            raise ConfigError(
                f"Duplicate disk mount path {resolved!r} in {label} (slot {d.slot!r})."
            )
        seen_mounts.add(resolved)
        resolved_mounts.append(resolved)
    return resolved_mounts


def validate_pool_config(pool_cfg: PoolConfig) -> None:
    """Validate all constraints on a PoolConfig, raising ConfigError on violation."""
    _validate_name_cfg(pool_cfg.name, label="pool.name")
    disk_base = normalize_abs_path(pool_cfg.disk_mount_base, label="pool.disk_mount_base")
    if not pool_cfg.disk_label_prefix:
        raise ConfigError("pool.disk_label_prefix must not be empty.")
    try:
        DiskFilesystem(pool_cfg.filesystem)
    except ValueError as exc:
        raise ConfigError(f"Invalid pool.filesystem {pool_cfg.filesystem!r}: expected ext4 or xfs.") from exc

    disk_mounts = _validate_disk_entries(
        pool_cfg.disks, disk_mount_base=disk_base, label=f"pool {pool_cfg.name!r} disks"
    )

    mirror_paths: set[str] = set()
    for m in pool_cfg.mirrors:
        _validate_mirror_spec_bounds(m, label="pool.mirrors")
        m_path = normalize_abs_path(m.path, label="pool.mirrors.path")
        if _is_under_or_equal(m_path, disk_base) or any(
            _is_under_or_equal(m_path, dm) or _is_under_or_equal(dm, m_path) for dm in disk_mounts
        ):
            raise ConfigError(
                f"Pool mirror {m_path!r} cannot overlap pool disk mount paths ({disk_base!r})."
            )
        mirror_paths.add(m_path)

    for s in pool_cfg.staging:
        _validate_stage_spec_bounds(s, label="pool.staging")
        s_path = normalize_abs_path(s.path, label="pool.staging.path")
        if _is_under_or_equal(s_path, disk_base) or any(
            _is_under_or_equal(s_path, dm) or _is_under_or_equal(dm, s_path) for dm in disk_mounts
        ):
            raise ConfigError(
                f"Pool staging path {s_path!r} cannot overlap pool disk mount paths ({disk_base!r})."
            )
        if any(
            _is_under_or_equal(s_path, mp) or _is_under_or_equal(mp, s_path)
            for mp in mirror_paths
        ):
            raise ConfigError(
                f"Pool staging path {s_path!r} collides with pool mirror path."
            )


def _check_unique_branch_subdir(
    vault_name: str,
    pool_name: str,
    branch_subdir: str,
    *,
    conf_dir: Path,
    self_conf_path: Path | None = None,
) -> None:
    """Ensure no sibling vault in the same pool reuses branch_subdir."""
    if not conf_dir.is_dir():
        return
    self_resolved = self_conf_path.resolve() if self_conf_path is not None else None
    for candidate in sorted(conf_dir.glob("*.toml")):
        if not candidate.is_file():
            continue
        if self_resolved is not None and candidate.resolve() == self_resolved:
            continue
        if candidate.stem == vault_name:
            continue
        try:
            sib_data = _read_toml_file(candidate)
        except ConfigError:
            continue
        if sib_data.get("pool") != pool_name:
            continue
        sib_sub = normalize_relpath(str(sib_data.get("branch_subdir") or "data"))
        if sib_sub == branch_subdir:
            raise ConfigError(
                f"Vault {vault_name!r} and vault {candidate.stem!r} both use "
                f"branch_subdir={branch_subdir!r} on pool {pool_name!r}."
            )


def resolve_vault_config(
    vault_cfg: VaultConfig,
    pool_cfg: PoolConfig | None = None,
    *,
    conf_dir: Path | None = None,
    check_siblings: bool = True,
    require_pool_config: bool = True,
) -> VaultConfig:
    """Validate and resolve inheritance, 3-tier staging, mirrors, and defaults on VaultConfig."""
    _validate_name_cfg(vault_cfg.name, label="vault.name")
    if vault_cfg.pool:
        _validate_name_cfg(vault_cfg.pool, label="vault.pool")

    mount = (
        normalize_abs_path(vault_cfg.mount, label="vault.mount")
        if vault_cfg.mount
        else f"/mnt/{vault_cfg.name}"
    )
    branch_subdir = _validate_branch_subdir(
        vault_cfg.branch_subdir or "data", label="vault.branch_subdir"
    )

    if vault_cfg.pool:
        if vault_cfg.pool_config is None:
            if vault_cfg.disks:
                raise ConfigError(
                    f"Vault {vault_cfg.name!r} references pool {vault_cfg.pool!r} "
                    "and must not also define [[disks]]."
                )
            if vault_cfg.disk_mount_base:
                raise ConfigError(
                    f"Vault {vault_cfg.name!r} references pool {vault_cfg.pool!r} "
                    "and must not also set disk_mount_base."
                )
        pool_cfg = pool_cfg if pool_cfg is not None else vault_cfg.pool_config
        if pool_cfg is None:
            if require_pool_config:
                raise ConfigError(
                    f"Vault {vault_cfg.name!r} references pool {vault_cfg.pool!r} "
                    "but no PoolConfig was provided."
                )
            disk_mount_base = ""
            disk_label_prefix = ""
            ext4_mkfs_args: tuple[str, ...] = ("-m", "0")
            filesystem = DiskFilesystem.EXT4
            mkfs_args: tuple[str, ...] = ()
            disks: tuple[DiskSpec, ...] = ()
        else:
            if pool_cfg.name != vault_cfg.pool:
                raise ConfigError(
                    f"Vault {vault_cfg.name!r} references pool {vault_cfg.pool!r}, "
                    f"got PoolConfig {pool_cfg.name!r}."
                )
            validate_pool_config(pool_cfg)
            disk_mount_base = normalize_abs_path(
                pool_cfg.disk_mount_base, label="pool.disk_mount_base"
            )
            disk_label_prefix = pool_cfg.disk_label_prefix
            ext4_mkfs_args = pool_cfg.ext4_mkfs_args
            filesystem = pool_cfg.filesystem
            mkfs_args = pool_cfg.mkfs_args
            disks = pool_cfg.disks
        if check_siblings and conf_dir is not None:
            self_p = Path(vault_cfg.conf_path) if vault_cfg.conf_path else None
            _check_unique_branch_subdir(
                vault_cfg.name,
                vault_cfg.pool,
                branch_subdir,
                conf_dir=conf_dir,
                self_conf_path=self_p,
            )
    else:
        disk_mount_base = (
            normalize_abs_path(vault_cfg.disk_mount_base, label="vault.disk_mount_base")
            if vault_cfg.disk_mount_base
            else f"/mnt/{vault_cfg.name}-disks"
        )
        disk_label_prefix = vault_cfg.disk_label_prefix or f"pelago-{vault_cfg.name}-"
        try:
            filesystem = DiskFilesystem(vault_cfg.filesystem)
        except ValueError as exc:
            raise ConfigError(
                f"Invalid vault.filesystem {vault_cfg.filesystem!r}: expected ext4 or xfs."
            ) from exc
        mkfs_args = tuple(vault_cfg.mkfs_args)
        ext4_mkfs_args = vault_cfg.ext4_mkfs_args or ("-m", "0")
        disks = vault_cfg.disks
        _validate_disk_entries(
            disks, disk_mount_base=disk_mount_base, label=f"vault {vault_cfg.name!r} disks"
        )

    disk_mount_paths = [resolve_disk_mount_path(d, disk_mount_base) for d in disks] if disk_mount_base or disks else []

    if _is_under_or_equal(mount, disk_mount_base) or any(
        _is_under_or_equal(mount, dm) or _is_under_or_equal(dm, mount) for dm in disk_mount_paths
    ):
        raise ConfigError(
            f"Vault mount {mount!r} cannot overlap disk mount paths ({disk_mount_base!r})."
        )

    storage = vault_cfg.storage
    if storage.replication < -1:
        raise ConfigError(
            f"Invalid storage.replication={storage.replication}: must be -1, 0, or >= 1."
        )
    if storage.min_free_gib < 0:
        raise ConfigError(f"Invalid storage.min_free_gib={storage.min_free_gib}: must be >= 0.")
    if storage.min_free_bytes is not None and storage.min_free_bytes < 0:
        raise ConfigError(
            f"Invalid storage.min_free_bytes={storage.min_free_bytes}: must be >= 0."
        )

    colocate = vault_cfg.colocate
    if colocate.depth < 0:
        raise ConfigError(f"Invalid colocate.depth={colocate.depth}: must be >= 0.")
    validated_rules = _validate_colocate_pairs(colocate.rules, label="colocate.rules")
    colocate = replace(colocate, rules=validated_rules)

    rebalance = vault_cfg.rebalance
    if rebalance.threshold_gib < 0:
        raise ConfigError(f"Invalid rebalance.threshold_gib={rebalance.threshold_gib}: must be >= 0.")
    if rebalance.threshold_bytes is not None and rebalance.threshold_bytes < 0:
        raise ConfigError(
            f"Invalid rebalance.threshold_bytes={rebalance.threshold_bytes}: must be >= 0."
        )
    if rebalance.hysteresis_bytes is not None and rebalance.hysteresis_bytes < 0:
        raise ConfigError(
            f"Invalid rebalance.hysteresis_bytes={rebalance.hysteresis_bytes}: must be >= 0."
        )
    if rebalance.priority < 0:
        raise ConfigError(f"Invalid rebalance.priority={rebalance.priority}: must be >= 0.")
    if rebalance.parallel is not None and not (1 <= rebalance.parallel <= 32):
        raise ConfigError(
            f"Invalid rebalance.parallel={rebalance.parallel}: expected None ('auto') or 1..32."
        )

    staging = vault_cfg.staging
    if not (1 <= staging.high_water_pct <= 100):
        raise ConfigError(
            f"Invalid staging.high_water_pct={staging.high_water_pct}: expected 1..100."
        )
    if not (0 <= staging.low_water_pct <= 100):
        raise ConfigError(
            f"Invalid staging.low_water_pct={staging.low_water_pct}: expected 0..100."
        )
    if staging.low_water_pct > staging.high_water_pct:
        if not staging.low_water_explicit:
            staging = replace(staging, low_water_pct=staging.high_water_pct)
        else:
            raise ConfigError(
                f"staging.low_water_pct ({staging.low_water_pct}) cannot exceed "
                f"staging.high_water_pct ({staging.high_water_pct})."
            )
    if not (0 <= staging.backfill_max_pct <= 100):
        raise ConfigError(
            f"Invalid staging.backfill_max_pct={staging.backfill_max_pct}: expected 0..100."
        )
    if staging.scratch_ttl_seconds < 0:
        raise ConfigError(
            f"Invalid staging.scratch_ttl_seconds={staging.scratch_ttl_seconds}: must be >= 0."
        )
    if staging.sync_delay_seconds < 0:
        raise ConfigError(
            f"Invalid staging.sync_delay_seconds={staging.sync_delay_seconds}: must be >= 0."
        )
    if staging.warm_max_age_seconds < 0:
        raise ConfigError(
            f"Invalid staging.warm_max_age_seconds={staging.warm_max_age_seconds}: must be >= 0."
        )
    if staging.backfill_max_file_size_bytes < 0:
        raise ConfigError("Invalid staging.backfill_max_file_size_bytes: must be >= 0.")
    if staging.backfill_per_pass_bytes < 0:
        raise ConfigError("Invalid staging.backfill_per_pass_bytes: must be >= 0.")

    mirrors = vault_cfg.mirrors
    seed_paths: list[str] = []
    norm_seeds: list[SeedSpec] = []
    for sd in mirrors.seeds:
        sp = normalize_abs_path(sd.path, label="mirrors.seeds")
        if sp == mount:
            raise ConfigError(f"Seed path {sp!r} cannot equal vault mount {mount!r}.")
        if _is_under_or_equal(sp, disk_mount_base) or any(
            _is_under_or_equal(sp, dm) or _is_under_or_equal(dm, sp) for dm in disk_mount_paths
        ):
            raise ConfigError(
                f"Seed path {sp!r} cannot overlap disk mount paths ({disk_mount_base!r})."
            )
        seed_paths.append(sp)
        norm_seeds.append(replace(sd, path=sp))
    seed_set = set(seed_paths)

    pool_mirror_active = bool(
        pool_cfg is not None
        and (
            mirrors.use_pool_mirror == TriState.TRUE
            or (mirrors.use_pool_mirror == TriState.AUTO and storage.replication >= 1)
        )
    )

    all_mirror_paths: set[str] = set()
    resolved_mirrors: list[MirrorSpec] = []

    def _append_resolved_mirror(spec: MirrorSpec, scope: str, label: str) -> None:
        _validate_mirror_spec_bounds(spec, label=label)
        m_root = normalize_abs_path(spec.path, label=label)
        m_dest = f"{m_root.rstrip('/')}/{branch_subdir}" if scope == "pool" else m_root
        if m_root == mount or m_dest == mount:
            raise ConfigError(f"{label} entry {m_root!r} cannot equal vault mount {mount!r}.")
        if _is_under_or_equal(m_root, disk_mount_base) or any(
            _is_under_or_equal(m_root, dm) or _is_under_or_equal(dm, m_root)
            for dm in disk_mount_paths
        ):
            raise ConfigError(
                f"{label} entry {m_root!r} cannot overlap disk mount paths ({disk_mount_base!r})."
            )
        if m_root in seed_set or m_dest in seed_set:
            raise ConfigError(f"{label} entry {m_root!r} cannot collide with mirrors.seeds.")
        resolved_spec = replace(spec, path=m_dest, root_path=m_root, scope=scope)
        for idx, existing in enumerate(resolved_mirrors):
            if existing.path == m_dest:
                resolved_mirrors[idx] = resolved_spec
                return
        resolved_mirrors.append(resolved_spec)

    if pool_cfg is not None:
        for pm in pool_cfg.mirrors:
            _validate_mirror_spec_bounds(pm, label="pool.mirrors")
            pm_root = normalize_abs_path(pm.path, label="pool.mirrors")
            pm_dest = f"{pm_root.rstrip('/')}/{branch_subdir}"
            all_mirror_paths.add(pm_root)
            all_mirror_paths.add(pm_dest)
            if pool_mirror_active:
                _append_resolved_mirror(pm, "pool", "pool.mirrors")

    norm_vault_mirrors: list[MirrorSpec] = []
    for vm in mirrors.paths:
        vm_norm = replace(vm, path=normalize_abs_path(vm.path, label="mirrors.paths"))
        _append_resolved_mirror(vm_norm, "vault", "mirrors.paths")
        all_mirror_paths.add(vm_norm.path)
        norm_vault_mirrors.append(replace(vm_norm, root_path=vm_norm.path, scope="vault"))

    mirrors = replace(mirrors, seeds=tuple(norm_seeds), paths=tuple(norm_vault_mirrors))

    # Resolve 3-tier staging precedence:
    #   pool staging: vault explicit > pool-entry > vault default
    #   vault staging: entry > vault default
    vault_default_minfree = (
        staging.min_free_bytes
        if staging.min_free_bytes is not None
        else (storage.min_free_bytes if storage.min_free_bytes is not None else storage.min_free_gib * GIB)
    )
    vault_default_minfree_raw = (
        staging.min_free_raw
        if staging.min_free_bytes is not None
        else format_size_compact(vault_default_minfree)
    )

    pool_staging_active = bool(
        pool_cfg is not None
        and (
            staging.use_pool_staging == TriState.TRUE
            or (staging.use_pool_staging == TriState.AUTO and storage.replication <= 1)
        )
    )

    seen_stage_dirs: set[str] = set()
    resolved_staging: list[StageSpec] = []

    def _append_resolved_stage(spec: StageSpec, scope: str, s_root: str, s_dir: str) -> None:
        if s_dir in seen_stage_dirs:
            return
        seen_stage_dirs.add(s_dir)

        eff_ttl_sec = spec.ttl_seconds
        eff_ttl_raw = spec.ttl_raw or format_duration(spec.ttl_seconds)
        eff_mf_b = vault_default_minfree
        eff_mf_raw = vault_default_minfree_raw
        eff_hw = staging.high_water_pct
        eff_lw = staging.low_water_pct
        eff_bf_sec = staging.warm_max_age_seconds
        eff_bf_raw = staging.warm_max_age_raw
        eff_bf_pct = staging.backfill_max_pct

        if scope == "pool":
            if staging.ttl_seconds is not None:
                eff_ttl_sec = staging.ttl_seconds
                eff_ttl_raw = staging.ttl_raw or format_duration(staging.ttl_seconds)
            if staging.min_free_bytes is None and spec.min_free_bytes is not None:
                eff_mf_b = spec.min_free_bytes
                eff_mf_raw = spec.min_free_raw or format_size_compact(spec.min_free_bytes)
            if not staging.high_water_explicit and spec.high_water_pct is not None:
                eff_hw = spec.high_water_pct
            if not staging.low_water_explicit and spec.low_water_pct is not None:
                eff_lw = spec.low_water_pct
            if not staging.warm_max_age_explicit and spec.backfill_age_seconds is not None:
                eff_bf_sec = spec.backfill_age_seconds
                eff_bf_raw = spec.backfill_age_raw or format_duration(spec.backfill_age_seconds)
            if not staging.backfill_max_pct_explicit and spec.backfill_max_pct is not None:
                eff_bf_pct = spec.backfill_max_pct
        else:
            if spec.min_free_bytes is not None:
                eff_mf_b = spec.min_free_bytes
                eff_mf_raw = spec.min_free_raw or format_size_compact(spec.min_free_bytes)
            if spec.high_water_pct is not None:
                eff_hw = spec.high_water_pct
            if spec.low_water_pct is not None:
                eff_lw = spec.low_water_pct
            if spec.backfill_age_seconds is not None:
                eff_bf_sec = spec.backfill_age_seconds
                eff_bf_raw = spec.backfill_age_raw or format_duration(spec.backfill_age_seconds)
            if spec.backfill_max_pct is not None:
                eff_bf_pct = spec.backfill_max_pct

        eff_lw = min(eff_lw, eff_hw)

        resolved_staging.append(
            StageSpec(
                path=s_dir,
                ttl_seconds=eff_ttl_sec,
                min_free_bytes=eff_mf_b,
                high_water_pct=eff_hw,
                low_water_pct=eff_lw,
                backfill_age_seconds=eff_bf_sec,
                backfill_max_pct=eff_bf_pct,
                root_path=s_root,
                scope=scope,
                ttl_raw=eff_ttl_raw,
                min_free_raw=eff_mf_raw,
                backfill_age_raw=eff_bf_raw,
            )
        )

    if pool_staging_active and pool_cfg is not None:
        for ps in pool_cfg.staging:
            _validate_stage_spec_bounds(ps, label="pool.staging")
            ps_root = normalize_abs_path(ps.path, label="pool.staging")
            ps_dir = f"{ps_root.rstrip('/')}/{branch_subdir}"
            if ps_root == mount or ps_dir == mount:
                raise ConfigError(
                    f"Pool staging path {ps_root!r} cannot equal vault mount {mount!r}."
                )
            if ps_root in seed_set or ps_dir in seed_set:
                raise ConfigError(
                    f"Pool staging path {ps_root!r} cannot collide with mirrors.seeds."
                )
            if ps_root in all_mirror_paths or ps_dir in all_mirror_paths:
                raise ConfigError(
                    f"Pool staging path {ps_root!r} cannot collide with mirror path."
                )
            if any(
                _is_under_or_equal(ps_root, dm) or _is_under_or_equal(dm, ps_root)
                for dm in disk_mount_paths
            ):
                raise ConfigError(
                    f"Pool staging path {ps_root!r} cannot overlap disk mount paths ({disk_mount_base!r})."
                )
            _append_resolved_stage(ps, "pool", ps_root, ps_dir)

    norm_vault_staging: list[StageSpec] = []
    for vs in staging.paths:
        _validate_stage_spec_bounds(vs, label="staging.paths")
        vs_dir = normalize_abs_path(vs.path, label="staging.paths")
        if vs_dir == mount:
            raise ConfigError(f"Staging path {vs_dir!r} cannot equal vault mount {mount!r}.")
        if _is_under_or_equal(vs_dir, disk_mount_base) or any(
            _is_under_or_equal(vs_dir, dm) or _is_under_or_equal(dm, vs_dir)
            for dm in disk_mount_paths
        ):
            raise ConfigError(
                f"Staging path {vs_dir!r} cannot overlap disk mount paths ({disk_mount_base!r})."
            )
        if vs_dir in seed_set or vs_dir in all_mirror_paths:
            raise ConfigError(
                f"Staging path {vs_dir!r} cannot collide with mirrors.seeds or mirrors.paths."
            )
        vs_norm = replace(vs, path=vs_dir, root_path=vs_dir, scope="vault")
        norm_vault_staging.append(vs_norm)
        _append_resolved_stage(vs_norm, "vault", vs_dir, vs_dir)

    staging = replace(staging, paths=tuple(norm_vault_staging))

    norm_mig: list[MigrationSource] = []
    for ms in vault_cfg.migration_sources:
        mp = normalize_abs_path(ms.path, label="migration.sources")
        if ms.streams < 1:
            raise ConfigError(f"Invalid migration source streams={ms.streams}: must be >= 1.")
        norm_mig.append(replace(ms, path=mp))

    integrity = vault_cfg.integrity
    if integrity.verify_deadline_seconds < 0:
        raise ConfigError(
            f"Invalid integrity.verify_deadline_seconds={integrity.verify_deadline_seconds}: "
            "must be >= 0."
        )
    if integrity.full_scan_interval_seconds < 0:
        raise ConfigError(
            f"Invalid integrity.full_scan_interval_seconds="
            f"{integrity.full_scan_interval_seconds}: must be >= 0."
        )
    if integrity.budget_seconds < 1:
        raise ConfigError(
            f"Invalid integrity.budget_seconds={integrity.budget_seconds}: must be >= 1."
        )
    if integrity.budget_bytes < 0:
        raise ConfigError(
            f"Invalid integrity.budget_bytes={integrity.budget_bytes}: must be >= 0."
        )

    return replace(
        vault_cfg,
        mount=mount,
        branch_subdir=branch_subdir,
        disk_mount_base=disk_mount_base,
        disk_label_prefix=disk_label_prefix,
        ext4_mkfs_args=ext4_mkfs_args,
        filesystem=filesystem,
        mkfs_args=mkfs_args,
        disks=disks,
        storage=storage,
        colocate=colocate,
        rebalance=rebalance,
        staging=staging,
        mirrors=mirrors,
        integrity=integrity,
        migration_sources=tuple(norm_mig),
        resolved_staging=tuple(resolved_staging),
        resolved_mirrors=tuple(resolved_mirrors),
        pool_config=pool_cfg,
    )


def validate_vault_config(
    vault_cfg: VaultConfig,
    pool_cfg: PoolConfig | None = None,
    *,
    conf_dir: Path | None = None,
    check_siblings: bool = True,
    require_pool_config: bool = True,
) -> None:
    """Validate all constraints on a VaultConfig, raising ConfigError on violation."""
    resolve_vault_config(
        vault_cfg,
        pool_cfg if pool_cfg is not None else vault_cfg.pool_config,
        conf_dir=conf_dir,
        check_siblings=check_siblings,
        require_pool_config=require_pool_config,
    )


def list_pools(pool_dir: Path | None = None) -> list[str]:
    """Return sorted pool names configured under get_pool_dir() (or pool_dir)."""
    target = pool_dir if pool_dir is not None else get_pool_dir()
    if not target.is_dir():
        return []
    return sorted(p.stem for p in target.glob("*.toml") if p.is_file())


def list_vaults(conf_dir: Path | None = None) -> list[str]:
    """Return sorted vault names configured under get_conf_dir() (or conf_dir)."""
    target = conf_dir if conf_dir is not None else get_conf_dir()
    if not target.is_dir():
        return []
    return sorted(p.stem for p in target.glob("*.toml") if p.is_file())


def list_presets(share_dir: Path | None = None) -> list[str]:
    """Return sorted preset names under get_share_dir()/presets."""
    preset_dir = (share_dir if share_dir is not None else get_share_dir()) / "presets"
    if not preset_dir.is_dir():
        return []
    stems = {
        p.stem for p in preset_dir.iterdir() if p.is_file() and p.suffix in (".toml", ".conf")
    }
    return sorted(stems)


def vaults_in_pool(pool_name: str, conf_dir: Path | None = None) -> list[str]:
    """Return sorted vault names belonging to pool_name."""
    target = conf_dir if conf_dir is not None else get_conf_dir()
    if not target.is_dir():
        return []
    found: list[str] = []
    for candidate in sorted(target.glob("*.toml")):
        if not candidate.is_file():
            continue
        try:
            data = _read_toml_file(candidate)
        except ConfigError:
            continue
        if data.get("pool") == pool_name:
            found.append(candidate.stem)
    return found


def _resolve_pool_path(
    pool_name_or_path: str | Path | None, *, pool_dir: Path | None = None
) -> tuple[Path, str]:
    """Resolve pool name, path, or auto-single selection to (toml_path, fallback_name)."""
    base_dir = pool_dir if pool_dir is not None else get_pool_dir()
    if pool_name_or_path is not None and (
        isinstance(pool_name_or_path, Path)
        or "/" in pool_name_or_path
        or pool_name_or_path.endswith(".toml")
    ):
        p = Path(pool_name_or_path)
        if not p.is_file():
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), str(p))
        return p.resolve(), p.stem

    req = (pool_name_or_path or "").strip()
    if req:
        _validate_name_cfg(req, label="pool.name")
        candidate = base_dir / f"{req}.toml"
        if not candidate.is_file():
            raise FileNotFoundError(
                errno.ENOENT,
                f"Pool {req!r} not found (expected {candidate})",
                str(candidate),
            )
        return candidate, req

    pools = list_pools(base_dir)
    if not pools:
        raise ConfigError(f"No pools configured in {base_dir}.")
    if len(pools) > 1:
        raise ConfigError(f"Multiple pools configured ({' '.join(pools)}); please specify <pool>.")
    return base_dir / f"{pools[0]}.toml", pools[0]


def _resolve_vault_path(
    vault_name_or_path: str | Path | None, *, conf_dir: Path | None = None
) -> tuple[Path, str, Path]:
    """Resolve vault name, path, PELAGO_CONF, or auto-single selection."""
    base_dir = conf_dir if conf_dir is not None else get_conf_dir()

    env_conf = os.environ.get("PELAGO_CONF", "").strip()
    if env_conf and conf_dir is None:
        pc = Path(env_conf)
        pc_base = pc.stem
        req_str = os.fspath(vault_name_or_path) if vault_name_or_path else ""
        if not req_str or req_str == env_conf or req_str == pc_base:
            if not pc.is_file():
                raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), str(pc))
            resolved_pc = pc.resolve()
            return resolved_pc, (req_str or pc_base), resolved_pc.parent

    if vault_name_or_path is not None and (
        isinstance(vault_name_or_path, Path)
        or "/" in vault_name_or_path
        or vault_name_or_path.endswith(".toml")
    ):
        p = Path(vault_name_or_path)
        if not p.is_file():
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), str(p))
        resolved_p = p.resolve()
        return resolved_p, resolved_p.stem, resolved_p.parent

    req = (vault_name_or_path or "").strip()
    if req:
        _validate_name_cfg(req, label="vault.name")
        candidate = base_dir / f"{req}.toml"
        if not candidate.is_file():
            raise FileNotFoundError(
                errno.ENOENT,
                f"Vault {req!r} not found (expected {candidate})",
                str(candidate),
            )
        return candidate, req, base_dir

    vaults = list_vaults(base_dir)
    if not vaults:
        raise ConfigError(f"No vaults configured in {base_dir}.")
    if len(vaults) > 1:
        raise ConfigError(f"Multiple vaults configured ({' '.join(vaults)}); please specify <vault>.")
    return base_dir / f"{vaults[0]}.toml", vaults[0], base_dir


def _pool_from_dict(data: Mapping[str, Any], *, default_name: str, conf_path: str) -> PoolConfig:
    """Build and validate a PoolConfig from parsed TOML mapping."""
    raw_name = data.get("name", default_name)
    name = _validate_name_cfg(
        _require_str(raw_name, label="pool.name") or default_name, label="pool.name"
    )
    raw_base = data.get("disk_mount_base", f"/mnt/{name}-disks")
    disk_mount_base = normalize_abs_path(raw_base, label="pool.disk_mount_base")

    raw_prefix = data.get("disk_label_prefix", f"pelago-{name}-")
    disk_label_prefix = _require_str(raw_prefix, label="pool.disk_label_prefix")
    if not disk_label_prefix:
        disk_label_prefix = f"pelago-{name}-"

    filesystem = _parse_filesystem(data.get("filesystem"), label="pool.filesystem")
    mkfs_args = _parse_mkfs_args(data.get("mkfs_args"), label="pool.mkfs_args")
    has_ext4_args = "ext4_mkfs_args" in data and data.get("ext4_mkfs_args") is not None
    ext4_mkfs_args = _parse_ext4_args(data.get("ext4_mkfs_args"), label="pool.ext4_mkfs_args")
    if filesystem == DiskFilesystem.EXT4 and mkfs_args and not has_ext4_args:
        ext4_mkfs_args = mkfs_args
    disks = _parse_disks_table(data.get("disks"), label="pool.disks")
    staging = _parse_stage_table(data.get("staging"), label="pool.staging", default_scope="pool")
    mirrors = _parse_mirror_table(data.get("mirrors"), label="pool.mirrors", default_scope="pool")

    pool_cfg = PoolConfig(
        name=name,
        disk_mount_base=disk_mount_base,
        disk_label_prefix=disk_label_prefix,
        ext4_mkfs_args=ext4_mkfs_args,
        filesystem=filesystem,
        mkfs_args=mkfs_args,
        disks=disks,
        staging=staging,
        mirrors=mirrors,
        conf_path=conf_path,
    )
    validate_pool_config(pool_cfg)
    return pool_cfg


def load_pool_config(
    pool_name_or_path: str | Path | None = None,
    *,
    pool_dir: Path | None = None,
) -> PoolConfig:
    """Load and validate a PoolConfig from <pool_dir>/<pool>.toml or explicit path."""
    path, fallback_name = _resolve_pool_path(pool_name_or_path, pool_dir=pool_dir)
    data = _read_toml_file(path)
    return _pool_from_dict(data, default_name=fallback_name, conf_path=str(path))


def _vault_from_dict(
    data: Mapping[str, Any],
    *,
    default_name: str,
    conf_path: str,
    pools: Mapping[str, PoolConfig] | None,
    pool_dir: Path | None,
    conf_dir: Path | None,
    check_siblings: bool,
) -> VaultConfig:
    """Build and resolve a VaultConfig from parsed TOML mapping."""
    raw_name = data.get("name", default_name)
    name = _validate_name_cfg(
        _require_str(raw_name, label="vault.name") or default_name, label="vault.name"
    )
    pool_name = _require_str(data.get("pool", ""), label="vault.pool").strip()
    if pool_name:
        _validate_name_cfg(pool_name, label="vault.pool")
        if data.get("disks"):
            raise ConfigError(
                f"Vault {name!r} references pool {pool_name!r} and must not also define [[disks]]."
            )
        if data.get("disk_mount_base"):
            raise ConfigError(
                f"Vault {name!r} references pool {pool_name!r} and must not also set disk_mount_base."
            )
        for forbidden_key in ("filesystem", "mkfs_args", "ext4_mkfs_args"):
            if forbidden_key in data and data.get(forbidden_key) not in (None, "", []):
                raise ConfigError(
                    f"Vault {name!r} references pool {pool_name!r} and must not also set {forbidden_key}."
                )
        if pools is not None and pool_name in pools:
            pool_cfg = pools[pool_name]
        else:
            pool_cfg = load_pool_config(pool_name, pool_dir=pool_dir)
    else:
        pool_cfg = None

    raw_user = data.get("user")
    raw_group = data.get("group")
    if raw_user is not None:
        raw_user = _require_str(raw_user, label="vault.user").strip()
    if raw_group is not None:
        raw_group = _require_str(raw_group, label="vault.group").strip()
    user, group = _default_user_group(raw_user, raw_group)

    raw_mount = _require_str(data.get("mount", ""), label="vault.mount").strip()
    mount = normalize_abs_path(raw_mount, label="vault.mount") if raw_mount else f"/mnt/{name}"

    raw_subdir = _require_str(data.get("branch_subdir", "data"), label="vault.branch_subdir")
    branch_subdir = _validate_branch_subdir(raw_subdir or "data", label="vault.branch_subdir")

    if pool_cfg is None:
        raw_dbase = _require_str(data.get("disk_mount_base", ""), label="vault.disk_mount_base").strip()
        disk_mount_base = (
            normalize_abs_path(raw_dbase, label="vault.disk_mount_base")
            if raw_dbase
            else f"/mnt/{name}-disks"
        )
        raw_lpref = _require_str(
            data.get("disk_label_prefix", f"pelago-{name}-"),
            label="vault.disk_label_prefix",
        )
        disk_label_prefix = raw_lpref or f"pelago-{name}-"
        filesystem = _parse_filesystem(data.get("filesystem"), label="vault.filesystem")
        mkfs_args = _parse_mkfs_args(data.get("mkfs_args"), label="vault.mkfs_args")
        has_ext4_args = "ext4_mkfs_args" in data and data.get("ext4_mkfs_args") is not None
        ext4_mkfs_args = _parse_ext4_args(data.get("ext4_mkfs_args"), label="vault.ext4_mkfs_args")
        if filesystem == DiskFilesystem.EXT4 and mkfs_args and not has_ext4_args:
            ext4_mkfs_args = mkfs_args
        disks = _parse_disks_table(data.get("disks"), label="vault.disks")
    else:
        disk_mount_base = ""
        disk_label_prefix = ""
        filesystem = DiskFilesystem.EXT4
        mkfs_args = ()
        ext4_mkfs_args = ("-m", "0")
        disks = ()

    # [storage]
    st_tbl = data.get("storage", {})
    if not isinstance(st_tbl, dict):
        raise ConfigError("Invalid [storage] section: expected table.")
    legacy_mfs_opts = _require_str(
        st_tbl.get("legacy_mergerfs_options", st_tbl.get("mergerfs_options", "")),
        label="storage.legacy_mergerfs_options",
    )
    hints = _infer_mergerfs_hints(legacy_mfs_opts) if legacy_mfs_opts else {}

    raw_strat = st_tbl.get("balance_strategy")
    if raw_strat is None or raw_strat == "":
        strategy = hints.get("balance_strategy", BalanceStrategy.EQUAL_FREE)
    else:
        if not isinstance(raw_strat, str):
            raise ConfigError("Invalid storage.balance_strategy: expected string.")
        try:
            strategy = BalanceStrategy(raw_strat)
        except ValueError as exc:
            raise ConfigError(
                f"Invalid storage.balance_strategy {raw_strat!r}: "
                "expected equal-free, equal-used-pct, equal-used, or pack."
            ) from exc

    raw_cache = st_tbl.get("cache_mode")
    if raw_cache is None or raw_cache == "":
        cache_mode = hints.get("cache_mode", CacheMode.PARTIAL)
    else:
        if not isinstance(raw_cache, str):
            raise ConfigError("Invalid storage.cache_mode: expected string.")
        try:
            cache_mode = CacheMode(raw_cache)
        except ValueError as exc:
            raise ConfigError(
                f"Invalid storage.cache_mode {raw_cache!r}: "
                "expected off, partial, full, auto-full, or per-process."
            ) from exc

    if "drop_cache_on_close" in st_tbl:
        drop_cache = _require_bool(
            st_tbl["drop_cache_on_close"], label="storage.drop_cache_on_close"
        )
    else:
        drop_cache = hints.get("drop_cache_on_close", True)

    min_free_gib = _require_int(
        st_tbl.get("min_free_gib", hints.get("min_free_gib", 50)),
        label="storage.min_free_gib",
        minimum=0,
    )
    raw_mf_b = st_tbl.get("min_free_bytes")
    min_free_bytes = (
        _require_int(raw_mf_b, label="storage.min_free_bytes", minimum=0)
        if raw_mf_b is not None
        else None
    )
    replication = _require_int(
        st_tbl.get("replication", 1), label="storage.replication", minimum=-1
    )
    extra_mount_options = _require_str(
        st_tbl.get("extra_mount_options", ""), label="storage.extra_mount_options"
    )
    storage_cfg = StorageConfig(
        balance_strategy=strategy,
        cache_mode=cache_mode,
        drop_cache_on_close=drop_cache,
        min_free_gib=min_free_gib,
        min_free_bytes=min_free_bytes,
        replication=replication,
        extra_mount_options=extra_mount_options,
        legacy_mergerfs_options=legacy_mfs_opts,
    )

    # [colocate]
    co_tbl = data.get("colocate", {})
    if not isinstance(co_tbl, dict):
        raise ConfigError("Invalid [colocate] section: expected table.")
    co_depth = _require_int(co_tbl.get("depth", 1), label="colocate.depth", minimum=0)
    co_rules = _parse_colocate_rules(co_tbl.get("rules"), label="colocate.rules")
    inc_glob = (
        _parse_str_list(co_tbl["include_glob"], label="colocate.include_glob", pipe_split=True)
        if "include_glob" in co_tbl
        else ("*",)
    )
    exc_glob = (
        _parse_str_list(co_tbl["exclude_glob"], label="colocate.exclude_glob", pipe_split=True)
        if "exclude_glob" in co_tbl
        else ("*.tmp",)
    )
    colocate_cfg = ColocateConfig(
        depth=co_depth,
        rules=co_rules,
        include_glob=inc_glob,
        exclude_glob=exc_glob,
    )

    # [rebalance]
    rb_tbl = data.get("rebalance", {})
    if not isinstance(rb_tbl, dict):
        raise ConfigError("Invalid [rebalance] section: expected table.")
    rb_enabled = _require_bool(rb_tbl.get("enabled", True), label="rebalance.enabled")
    rb_thresh_gib = _require_int(
        rb_tbl.get("threshold_gib", 100), label="rebalance.threshold_gib", minimum=0
    )
    rb_thresh_b = (
        _require_int(rb_tbl["threshold_bytes"], label="rebalance.threshold_bytes", minimum=0)
        if rb_tbl.get("threshold_bytes") is not None
        else None
    )
    rb_hyst_b = (
        _require_int(rb_tbl["hysteresis_bytes"], label="rebalance.hysteresis_bytes", minimum=0)
        if rb_tbl.get("hysteresis_bytes") is not None
        else None
    )
    rb_prio = _require_int(rb_tbl.get("priority", 50), label="rebalance.priority", minimum=0)
    raw_scope = rb_tbl.get("scope", RebalanceScope.AUTO.value)
    if not isinstance(raw_scope, str):
        raise ConfigError("Invalid rebalance.scope: expected string.")
    try:
        rb_scope = RebalanceScope(raw_scope)
    except ValueError as exc:
        raise ConfigError(
            f"Invalid rebalance.scope {raw_scope!r}: expected auto, pool, vault, or yield."
        ) from exc
    allow_mixed = _require_bool(
        rb_tbl.get("allow_mixed_strategies", False),
        label="rebalance.allow_mixed_strategies",
    )
    raw_par = rb_tbl.get("parallel", "auto")
    if raw_par == "auto" or raw_par is None:
        rb_par: int | None = None
    elif isinstance(raw_par, str) and raw_par.isdigit():
        rb_par = _require_int(int(raw_par), label="rebalance.parallel", minimum=1, maximum=32)
    else:
        rb_par = _require_int(raw_par, label="rebalance.parallel", minimum=1, maximum=32)

    raw_quiet = rb_tbl.get("log_quiet_after", "15m")
    if isinstance(raw_quiet, str) and raw_quiet.strip().lower() in ("off", "never"):
        quiet_sec = -1
        quiet_raw = raw_quiet.strip().lower()
    else:
        quiet_sec, quiet_raw = _parse_duration_opt(raw_quiet, label="rebalance.log_quiet_after")
    verify_checksum = _require_bool(
        rb_tbl.get("verify_checksum", True), label="rebalance.verify_checksum"
    )
    rebalance_cfg = RebalanceConfig(
        enabled=rb_enabled,
        threshold_gib=rb_thresh_gib,
        threshold_bytes=rb_thresh_b,
        hysteresis_bytes=rb_hyst_b,
        priority=rb_prio,
        scope=rb_scope,
        allow_mixed_strategies=allow_mixed,
        parallel=rb_par,
        log_quiet_after_seconds=quiet_sec,
        log_quiet_after_raw=quiet_raw,
        verify_checksum=verify_checksum,
    )

    # [staging]
    sg_tbl = data.get("staging", {})
    if not isinstance(sg_tbl, dict):
        raise ConfigError("Invalid [staging] section: expected table.")
    use_pool_staging = _parse_tristate_cfg(
        sg_tbl.get("use_pool_staging", TriState.AUTO.value),
        label="staging.use_pool_staging",
    )
    warm_retention = _parse_tristate_cfg(
        sg_tbl.get("warm_retention", TriState.AUTO.value),
        label="staging.warm_retention",
    )
    raw_sttl = sg_tbl.get("ttl", "")
    if raw_sttl is None or raw_sttl == "":
        sttl_sec: int | None = None
        sttl_raw = ""
    else:
        sttl_sec, sttl_raw = _parse_duration_opt(raw_sttl, label="staging.ttl")

    scratch_ttl_sec, scratch_ttl_raw = _parse_duration_opt(
        sg_tbl.get("scratch_ttl", "24h"), label="staging.scratch_ttl"
    )
    sync_delay_sec, sync_delay_raw = _parse_duration_opt(
        sg_tbl.get("sync_delay", "0"), label="staging.sync_delay"
    )

    raw_smf = sg_tbl.get("min_free", "")
    if raw_smf is None or raw_smf == "":
        smf_bytes: int | None = None
        smf_raw = ""
    else:
        smf_bytes, smf_raw = _parse_size_opt(raw_smf, label="staging.min_free")

    hw_explicit = "high_water_pct" in sg_tbl and sg_tbl["high_water_pct"] not in (None, "")
    lw_explicit = "low_water_pct" in sg_tbl and sg_tbl["low_water_pct"] not in (None, "")
    hw_pct = _require_int(
        sg_tbl["high_water_pct"] if hw_explicit else 75,
        label="staging.high_water_pct",
        minimum=1,
        maximum=100,
    )
    lw_pct = _require_int(
        sg_tbl["low_water_pct"] if lw_explicit else 65,
        label="staging.low_water_pct",
        minimum=0,
        maximum=100,
    )
    if lw_pct > hw_pct:
        if not lw_explicit:
            lw_pct = hw_pct
        else:
            raise ConfigError(
                f"staging.low_water_pct ({lw_pct}) cannot exceed staging.high_water_pct ({hw_pct})."
            )

    raw_wma = sg_tbl.get("warm_max_age", "")
    wma_explicit = raw_wma is not None and raw_wma != ""
    if wma_explicit:
        wma_sec, wma_raw = _parse_duration_opt(raw_wma, label="staging.warm_max_age")
    else:
        wma_sec, wma_raw = 0, ""

    bf_pct_explicit = "backfill_max_pct" in sg_tbl and sg_tbl["backfill_max_pct"] not in (None, "")
    bf_pct = _require_int(
        sg_tbl["backfill_max_pct"] if bf_pct_explicit else 50,
        label="staging.backfill_max_pct",
        minimum=0,
        maximum=100,
    )

    bf_max_file_sec, bf_max_file_raw = _parse_size_opt(
        sg_tbl.get("backfill_max_file_size", "25G"),
        label="staging.backfill_max_file_size",
    )
    bf_per_pass_b, bf_per_pass_raw = _parse_size_opt(
        sg_tbl.get("backfill_per_pass", "50G"),
        label="staging.backfill_per_pass",
    )
    vault_stage_paths = _parse_stage_table(
        sg_tbl.get("paths"), label="staging.paths", default_scope="vault"
    )
    staging_cfg = StagingConfig(
        use_pool_staging=use_pool_staging,
        warm_retention=warm_retention,
        ttl_seconds=sttl_sec,
        ttl_raw=sttl_raw,
        scratch_ttl_seconds=scratch_ttl_sec,
        scratch_ttl_raw=scratch_ttl_raw,
        sync_delay_seconds=sync_delay_sec,
        sync_delay_raw=sync_delay_raw,
        min_free_bytes=smf_bytes,
        min_free_raw=smf_raw,
        high_water_pct=hw_pct,
        low_water_pct=lw_pct,
        high_water_explicit=hw_explicit,
        low_water_explicit=lw_explicit,
        warm_max_age_seconds=wma_sec,
        warm_max_age_raw=wma_raw,
        warm_max_age_explicit=wma_explicit,
        backfill_max_pct=bf_pct,
        backfill_max_pct_explicit=bf_pct_explicit,
        backfill_max_file_size_bytes=bf_max_file_sec,
        backfill_max_file_size_raw=bf_max_file_raw,
        backfill_per_pass_bytes=bf_per_pass_b,
        backfill_per_pass_raw=bf_per_pass_raw,
        paths=vault_stage_paths,
    )

    # [mirrors]
    mr_tbl = data.get("mirrors", {})
    if not isinstance(mr_tbl, dict):
        raise ConfigError("Invalid [mirrors] section: expected table.")
    use_pool_mirror = _parse_tristate_cfg(
        mr_tbl.get("use_pool_mirror", TriState.AUTO.value),
        label="mirrors.use_pool_mirror",
    )
    seeds = _parse_seeds_list(mr_tbl.get("seeds"), label="mirrors.seeds")
    mirror_paths = _parse_mirror_table(
        mr_tbl.get("paths"), label="mirrors.paths", default_scope="vault"
    )
    mirrors_cfg = MirrorsConfig(
        use_pool_mirror=use_pool_mirror,
        seeds=seeds,
        paths=mirror_paths,
    )

    # [integrity]
    ig_tbl = data.get("integrity", {})
    if not isinstance(ig_tbl, dict):
        raise ConfigError("Invalid [integrity] section: expected table.")
    ig_enabled = _parse_tristate_cfg(
        ig_tbl.get("enabled", TriState.AUTO.value),
        label="integrity.enabled",
    )
    vd_sec, vd_raw = _parse_duration_opt(
        ig_tbl.get("verify_deadline", "30d"),
        label="integrity.verify_deadline",
    )
    fs_sec, fs_raw = _parse_duration_opt(
        ig_tbl.get("full_scan_interval", "24h"),
        label="integrity.full_scan_interval",
    )
    budget_sec = _require_int(
        ig_tbl.get("budget_seconds", 30),
        label="integrity.budget_seconds",
        minimum=1,
    )
    budget_b, budget_b_raw = _parse_size_opt(
        ig_tbl.get("budget_bytes", "0"),
        label="integrity.budget_bytes",
    )
    auto_repair = _require_bool(
        ig_tbl.get("auto_repair", True),
        label="integrity.auto_repair",
    )
    io_yield_busy = _require_bool(
        ig_tbl.get("io_yield_busy", True),
        label="integrity.io_yield_busy",
    )
    integrity_cfg = IntegrityConfig(
        enabled=ig_enabled,
        verify_deadline_seconds=vd_sec,
        verify_deadline_raw=vd_raw,
        full_scan_interval_seconds=fs_sec,
        full_scan_interval_raw=fs_raw,
        budget_seconds=budget_sec,
        budget_bytes=budget_b,
        budget_bytes_raw=budget_b_raw,
        auto_repair=auto_repair,
        io_yield_busy=io_yield_busy,
    )

    # [migration]
    mg_tbl = data.get("migration", {})
    if not isinstance(mg_tbl, dict):
        raise ConfigError("Invalid [migration] section: expected table.")
    mig_sources = _parse_migration_sources(mg_tbl.get("sources"), label="migration.sources")

    # [extensions.chia]
    ext_tbl = data.get("extensions", {})
    if not isinstance(ext_tbl, dict):
        raise ConfigError("Invalid [extensions] section: expected table.")
    chia_tbl = ext_tbl.get("chia", {})
    if not isinstance(chia_tbl, dict):
        raise ConfigError("Invalid [extensions.chia] section: expected table.")
    chia_bin = _require_str(chia_tbl.get("bin", ""), label="extensions.chia.bin")

    raw_cfg = VaultConfig(
        name=name,
        pool=pool_name,
        mount=mount,
        branch_subdir=branch_subdir,
        user=user,
        group=group,
        disk_mount_base=disk_mount_base,
        disk_label_prefix=disk_label_prefix,
        ext4_mkfs_args=ext4_mkfs_args,
        filesystem=filesystem,
        mkfs_args=mkfs_args,
        disks=disks,
        storage=storage_cfg,
        colocate=colocate_cfg,
        rebalance=rebalance_cfg,
        staging=staging_cfg,
        mirrors=mirrors_cfg,
        integrity=integrity_cfg,
        migration_sources=mig_sources,
        chia_bin=chia_bin,
        conf_path=conf_path,
        pool_config=pool_cfg,
    )
    return resolve_vault_config(
        raw_cfg,
        pool_cfg,
        conf_dir=conf_dir,
        check_siblings=check_siblings,
    )


def load_vault_config(
    vault_name_or_path: str | Path | None = None,
    *,
    pools: Mapping[str, PoolConfig] | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    check_siblings: bool = True,
) -> VaultConfig:
    """Load, validate, and resolve a VaultConfig from <conf_dir>/<vault>.toml or path."""
    path, fallback_name, sibling_dir = _resolve_vault_path(vault_name_or_path, conf_dir=conf_dir)
    data = _read_toml_file(path)
    return _vault_from_dict(
        data,
        default_name=fallback_name,
        conf_path=str(path),
        pools=pools,
        pool_dir=pool_dir,
        conf_dir=sibling_dir,
        check_siblings=check_siblings,
    )


def derive_create_policy(
    vault_cfg: VaultConfig,
    *,
    staging_active: bool | None = None,
    staging_write_gate_mode: str = "RW",
) -> str:
    """Derive mergerfs category.create policy matching 0.5.5 defaults."""
    is_staging = bool(vault_cfg.resolved_staging) if staging_active is None else staging_active
    gate_mode = staging_write_gate_mode.strip().upper() if staging_write_gate_mode else "RW"
    if is_staging and gate_mode != "NC":
        return "ff"

    has_colocate = vault_cfg.colocate.depth > 0 or len(vault_cfg.colocate.rules) > 0
    strat = vault_cfg.storage.balance_strategy
    if strat == BalanceStrategy.EQUAL_FREE:
        return "mspmfs" if has_colocate else "mfs"
    if strat == BalanceStrategy.EQUAL_USED_PCT:
        return "msppfrd" if has_colocate else "pfrd"
    if strat == BalanceStrategy.EQUAL_USED:
        return "msplus" if has_colocate else "lus"
    if strat == BalanceStrategy.PACK:
        return "msplfs" if has_colocate else "lfs"
    raise ConfigError(f"Unsupported balance_strategy: {strat!r}")


def build_mergerfs_options(
    vault_cfg: VaultConfig,
    *,
    staging_active: bool | None = None,
    staging_write_gate_mode: str = "RW",
) -> str:
    """Build the mergerfs mount options string matching 0.5.5 defaults."""
    if vault_cfg.storage.legacy_mergerfs_options:
        return vault_cfg.storage.legacy_mergerfs_options.replace("@VAULT_NAME@", vault_cfg.name)

    create_policy = derive_create_policy(
        vault_cfg,
        staging_active=staging_active,
        staging_write_gate_mode=staging_write_gate_mode,
    )
    drop_cache = "true" if vault_cfg.storage.drop_cache_on_close else "false"
    opts = (
        f"cache.files={vault_cfg.storage.cache_mode.value},"
        f"dropcacheonclose={drop_cache},"
        f"category.create={create_policy},"
        f"ignorepponrename=true,"
        f"minfreespace={vault_cfg.storage.min_free_gib}G,"
        f"moveonenospc=true,"
        f"parallel-direct-writes=true,"
        f"fsname=pelago-{vault_cfg.name}"
    )
    if vault_cfg.storage.extra_mount_options:
        extra = vault_cfg.storage.extra_mount_options.replace("@VAULT_NAME@", vault_cfg.name)
        opts = f"{opts},{extra.lstrip(',')}"
    return opts


def merge_stage_spec(
    path: str,
    *,
    existing: StageSpec | None = None,
    ttl: str | int | None = None,
    min_free: str | int | None = None,
    high_water_pct: int | None = None,
    low_water_pct: int | None = None,
    backfill_age: str | int | None = None,
    backfill_max_pct: int | None = None,
    scope: str | None = None,
) -> StageSpec:
    """Create or partially update a StageSpec, preserving existing omitted options."""
    norm_path = normalize_abs_path(path, label="stage.path")
    if ttl is not None:
        ttl_sec, ttl_raw = _parse_duration_opt(ttl, label="stage.ttl")
    elif existing is not None:
        ttl_sec = existing.ttl_seconds
        ttl_raw = existing.ttl_raw or format_duration(existing.ttl_seconds)
    else:
        ttl_sec, ttl_raw = 3600, "1h"

    if min_free is not None:
        if min_free == "":
            mf_bytes: int | None = None
            mf_raw = ""
        else:
            mf_bytes, mf_raw = _parse_size_opt(min_free, label="stage.min_free")
    elif existing is not None:
        mf_bytes = existing.min_free_bytes
        mf_raw = existing.min_free_raw or (
            format_size_compact(mf_bytes) if mf_bytes is not None else ""
        )
    else:
        mf_bytes, mf_raw = None, ""

    if high_water_pct is not None:
        eff_hw: int | None = _require_int(
            high_water_pct, label="stage.high_water_pct", minimum=1, maximum=100
        )
    elif existing is not None:
        eff_hw = existing.high_water_pct
    else:
        eff_hw = None

    if low_water_pct is not None:
        eff_lw: int | None = _require_int(
            low_water_pct, label="stage.low_water_pct", minimum=0, maximum=100
        )
    elif existing is not None:
        eff_lw = existing.low_water_pct
    else:
        eff_lw = None

    if eff_hw is not None and eff_lw is not None and eff_lw > eff_hw:
        raise ConfigError(
            f"low_water_pct ({eff_lw}) cannot exceed high_water_pct ({eff_hw})."
        )

    if backfill_age is not None:
        if backfill_age == "":
            bf_sec: int | None = None
            bf_raw = ""
        else:
            bf_sec, bf_raw = _parse_duration_opt(backfill_age, label="stage.backfill_age")
    elif existing is not None:
        bf_sec = existing.backfill_age_seconds
        bf_raw = existing.backfill_age_raw or (
            format_duration(bf_sec) if bf_sec is not None else ""
        )
    else:
        bf_sec, bf_raw = None, ""

    if backfill_max_pct is not None:
        eff_bfp: int | None = _require_int(
            backfill_max_pct, label="stage.backfill_max_pct", minimum=0, maximum=100
        )
    elif existing is not None:
        eff_bfp = existing.backfill_max_pct
    else:
        eff_bfp = None

    eff_scope = scope or (existing.scope if existing is not None else "vault")
    return StageSpec(
        path=norm_path,
        ttl_seconds=ttl_sec,
        min_free_bytes=mf_bytes,
        high_water_pct=eff_hw,
        low_water_pct=eff_lw,
        backfill_age_seconds=bf_sec,
        backfill_max_pct=eff_bfp,
        root_path=norm_path,
        scope=eff_scope,
        ttl_raw=ttl_raw,
        min_free_raw=mf_raw,
        backfill_age_raw=bf_raw,
    )


def _toml_str(value: str) -> str:
    """Format a Python string as a valid TOML basic string."""
    escaped: list[str] = ['"']
    for ch in value:
        code = ord(ch)
        if ch == "\\":
            escaped.append("\\\\")
        elif ch == '"':
            escaped.append('\\"')
        elif ch == "\b":
            escaped.append("\\b")
        elif ch == "\t":
            escaped.append("\\t")
        elif ch == "\n":
            escaped.append("\\n")
        elif ch == "\f":
            escaped.append("\\f")
        elif ch == "\r":
            escaped.append("\\r")
        elif code < 0x20 or code == 0x7F:
            escaped.append(f"\\u{code:04x}")
        else:
            escaped.append(ch)
    escaped.append('"')
    return "".join(escaped)


def _toml_key(key: str) -> str:
    """Format a TOML key (bare if [A-Za-z0-9_-]+, else quoted)."""
    if _BARE_TOML_KEY_RE.fullmatch(key):
        return key
    return _toml_str(key)


def _toml_val(value: Any) -> str:
    """Format a scalar, list, or flat dict value into deterministic TOML syntax."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return _toml_str(value)
    if isinstance(value, (list, tuple)):
        if not value:
            return "[]"
        return "[" + ", ".join(_toml_val(v) for v in value) + "]"
    if isinstance(value, dict):
        if not value:
            return "{}"
        items = ", ".join(f"{_toml_key(str(k))} = {_toml_val(v)}" for k, v in value.items())
        return f"{{ {items} }}"
    raise TypeError(f"Unsupported TOML value type: {type(value).__name__}")


def _append_stage_toml_block(lines: list[str], header: str, spec: StageSpec) -> None:
    """Render a [[staging]] or [[staging.paths]] TOML table."""
    ttl_str = spec.ttl_raw or format_duration(spec.ttl_seconds)
    lines.append(f"[[{header}]]")
    lines.append(f"path = {_toml_str(spec.path)}")
    lines.append(f"ttl = {_toml_str(ttl_str)}")
    if spec.min_free_bytes is not None:
        mf_str = spec.min_free_raw or format_size_compact(spec.min_free_bytes)
        lines.append(f"min_free = {_toml_str(mf_str)}")
    if spec.high_water_pct is not None:
        lines.append(f"high_water_pct = {spec.high_water_pct}")
    if spec.low_water_pct is not None:
        lines.append(f"low_water_pct = {spec.low_water_pct}")
    if spec.backfill_age_seconds is not None:
        bf_str = spec.backfill_age_raw or format_duration(spec.backfill_age_seconds)
        lines.append(f"backfill_age = {_toml_str(bf_str)}")
    if spec.backfill_max_pct is not None:
        lines.append(f"backfill_max_pct = {spec.backfill_max_pct}")
    lines.append("")


def _append_mirror_toml_block(lines: list[str], header: str, spec: MirrorSpec) -> None:
    """Render a [[mirrors]] or [[mirrors.paths]] TOML table."""
    lines.append(f"[[{header}]]")
    lines.append(f"path = {_toml_str(spec.root_path or spec.path)}")
    lines.append(f"mode = {_toml_str(spec.mode.value)}")
    lines.append(f"transient = {_toml_val(spec.transient)}")
    if spec.mirror_id:
        lines.append(f"id = {_toml_str(spec.mirror_id)}")
    if spec.min_free_bytes > 0 or spec.min_free_raw:
        mf_str = spec.min_free_raw or format_size_compact(spec.min_free_bytes)
        lines.append(f"min_free = {_toml_str(mf_str)}")
    if spec.max_delete_pct > 0:
        lines.append(f"max_delete_pct = {spec.max_delete_pct}")
    if spec.stale_after_seconds > 0 or spec.stale_after_raw:
        stale_str = spec.stale_after_raw or format_duration(spec.stale_after_seconds)
        lines.append(f"stale_after = {_toml_str(stale_str)}")
    if spec.require_mount:
        lines.append(f"require_mount = {_toml_val(spec.require_mount)}")
    if spec.include:
        lines.append(f"include = {_toml_val(list(spec.include))}")
    lines.append("")


def _append_disks_toml_blocks(lines: list[str], disks: Sequence[DiskSpec]) -> None:
    """Render [[disks]] TOML tables."""
    for d in disks:
        lines.append("[[disks]]")
        lines.append(f"slot = {_toml_str(d.slot)}")
        if d.device:
            lines.append(f"device = {_toml_str(d.device)}")
        if not d.managed:
            lines.append("managed = false")
        if d.mount_path:
            lines.append(f"mount_path = {_toml_str(d.mount_path)}")
        if d.filesystem:
            lines.append(f"filesystem = {_toml_str(d.filesystem)}")
        lines.append(f"state = {_toml_str(d.state.value)}")
        lines.append("")


def _render_fs_mkfs_lines(
    filesystem: DiskFilesystem,
    mkfs_args: Sequence[str],
    ext4_mkfs_args: Sequence[str],
) -> list[str]:
    """Render filesystem and mkfs_args/ext4_mkfs_args TOML keys cleanly."""
    if filesystem == DiskFilesystem.XFS:
        return [
            f"filesystem = {_toml_str(filesystem.value)}",
            f"mkfs_args = {_toml_val(list(mkfs_args))}",
        ]
    eff_ext4 = list(mkfs_args) if mkfs_args else list(ext4_mkfs_args)
    return [f"ext4_mkfs_args = {_toml_val(eff_ext4)}"]


def _render_extra_extensions(
    lines: list[str], extra_extensions: Mapping[str, Any] | None
) -> None:
    """Preserve non-chia extension tables when rewriting an existing vault TOML."""
    if not extra_extensions:
        return
    for ext_name in sorted(extra_extensions):
        if ext_name == "chia":
            continue
        ext_val = extra_extensions[ext_name]
        if isinstance(ext_val, dict):
            lines.append(f"[extensions.{_toml_key(ext_name)}]")
            for k in sorted(ext_val):
                lines.append(f"{_toml_key(str(k))} = {_toml_val(ext_val[k])}")
            lines.append("")


def _resolve_duration_raw(raw: str, seconds: int) -> str:
    """Return raw duration string if valid and consistent with seconds, else format seconds."""
    if raw:
        try:
            if parse_duration(raw) == seconds:
                return raw
        except (ValueError, TypeError):
            pass
    return format_duration(seconds)


def _resolve_size_raw(raw: str, num_bytes: int) -> str:
    """Return raw size string if valid and consistent with num_bytes, else compact format."""
    if raw:
        try:
            if parse_size(raw) == num_bytes:
                return raw
        except (ValueError, TypeError):
            pass
    return format_size_compact(num_bytes)


def render_pool_toml(pool_cfg: PoolConfig) -> str:
    """Serialize a PoolConfig into deterministic TOML text."""
    validate_pool_config(pool_cfg)
    lines: list[str] = [
        f"name = {_toml_str(pool_cfg.name)}",
        f"disk_mount_base = {_toml_str(pool_cfg.disk_mount_base)}",
        f"disk_label_prefix = {_toml_str(pool_cfg.disk_label_prefix)}",
        *_render_fs_mkfs_lines(
            DiskFilesystem(pool_cfg.filesystem), pool_cfg.mkfs_args, pool_cfg.ext4_mkfs_args
        ),
        "",
    ]
    _append_disks_toml_blocks(lines, pool_cfg.disks)
    for st in pool_cfg.staging:
        _append_stage_toml_block(lines, "staging", st)
    for mr in pool_cfg.mirrors:
        _append_mirror_toml_block(lines, "mirrors", mr)
    while lines and lines[-1] == "":
        lines.pop()
    return "\n".join(lines) + "\n"


def render_vault_toml(
    vault_cfg: VaultConfig,
    *,
    extra_extensions: Mapping[str, Any] | None = None,
) -> str:
    """Serialize a VaultConfig into deterministic TOML text."""
    validate_vault_config(vault_cfg, check_siblings=False, require_pool_config=False)
    lines: list[str] = [f"name = {_toml_str(vault_cfg.name)}"]
    if vault_cfg.pool:
        lines.append(f"pool = {_toml_str(vault_cfg.pool)}")
    lines.extend(
        [
            f"mount = {_toml_str(vault_cfg.mount or f'/mnt/{vault_cfg.name}')}",
            f"branch_subdir = {_toml_str(vault_cfg.branch_subdir)}",
            f"user = {_toml_str(vault_cfg.user)}",
            f"group = {_toml_str(vault_cfg.group)}",
        ]
    )
    if not vault_cfg.pool:
        base = vault_cfg.disk_mount_base or f"/mnt/{vault_cfg.name}-disks"
        pref = vault_cfg.disk_label_prefix or f"pelago-{vault_cfg.name}-"
        lines.extend(
            [
                f"disk_mount_base = {_toml_str(base)}",
                f"disk_label_prefix = {_toml_str(pref)}",
                *_render_fs_mkfs_lines(
                    DiskFilesystem(vault_cfg.filesystem),
                    vault_cfg.mkfs_args,
                    vault_cfg.ext4_mkfs_args,
                ),
            ]
        )
    lines.append("")

    if not vault_cfg.pool and vault_cfg.disks:
        _append_disks_toml_blocks(lines, vault_cfg.disks)

    st = vault_cfg.storage
    lines.extend(
        [
            "[storage]",
            f"balance_strategy = {_toml_str(st.balance_strategy.value)}",
            f"cache_mode = {_toml_str(st.cache_mode.value)}",
            f"drop_cache_on_close = {_toml_val(st.drop_cache_on_close)}",
            f"min_free_gib = {st.min_free_gib}",
        ]
    )
    if st.min_free_bytes is not None:
        lines.append(f"min_free_bytes = {st.min_free_bytes}")
    lines.extend(
        [
            f"replication = {st.replication}",
            f"extra_mount_options = {_toml_str(st.extra_mount_options)}",
        ]
    )
    if st.legacy_mergerfs_options:
        lines.append(f"legacy_mergerfs_options = {_toml_str(st.legacy_mergerfs_options)}")
    lines.append("")

    co = vault_cfg.colocate
    lines.extend(
        [
            "[colocate]",
            f"depth = {co.depth}",
            f"rules = {_toml_val(dict(co.rules))}",
            f"include_glob = {_toml_val(list(co.include_glob))}",
            f"exclude_glob = {_toml_val(list(co.exclude_glob))}",
            "",
        ]
    )

    rb = vault_cfg.rebalance
    par_val: str | int = "auto" if rb.parallel is None else rb.parallel
    quiet_str = (
        rb.log_quiet_after_raw
        or ("off" if rb.log_quiet_after_seconds < 0 else format_duration(rb.log_quiet_after_seconds))
    )
    lines.extend(
        [
            "[rebalance]",
            f"enabled = {_toml_val(rb.enabled)}",
            f"threshold_gib = {rb.threshold_gib}",
        ]
    )
    if rb.threshold_bytes is not None:
        lines.append(f"threshold_bytes = {rb.threshold_bytes}")
    if rb.hysteresis_bytes is not None:
        lines.append(f"hysteresis_bytes = {rb.hysteresis_bytes}")
    lines.extend(
        [
            f"priority = {rb.priority}",
            f"scope = {_toml_str(rb.scope.value)}",
            f"allow_mixed_strategies = {_toml_val(rb.allow_mixed_strategies)}",
            f"parallel = {_toml_val(par_val)}",
            f"log_quiet_after = {_toml_str(quiet_str)}",
            f"verify_checksum = {_toml_val(rb.verify_checksum)}",
            "",
        ]
    )

    sg = vault_cfg.staging
    sttl_str = (
        sg.ttl_raw or format_duration(sg.ttl_seconds) if sg.ttl_seconds is not None else ""
    )
    scratch_str = sg.scratch_ttl_raw or format_duration(sg.scratch_ttl_seconds)
    delay_str = sg.sync_delay_raw or format_duration(sg.sync_delay_seconds)
    smf_str = (
        sg.min_free_raw or format_size_compact(sg.min_free_bytes)
        if sg.min_free_bytes is not None
        else ""
    )
    wma_str = (
        sg.warm_max_age_raw or format_duration(sg.warm_max_age_seconds)
        if (sg.warm_max_age_explicit or sg.warm_max_age_seconds > 0)
        else ""
    )
    bf_file_str = sg.backfill_max_file_size_raw or format_size_compact(
        sg.backfill_max_file_size_bytes
    )
    bf_pass_str = sg.backfill_per_pass_raw or format_size_compact(sg.backfill_per_pass_bytes)

    lines.extend(
        [
            "[staging]",
            f"use_pool_staging = {_toml_str(sg.use_pool_staging.value)}",
            f"warm_retention = {_toml_str(sg.warm_retention.value)}",
            f"ttl = {_toml_str(sttl_str)}",
            f"scratch_ttl = {_toml_str(scratch_str)}",
            f"sync_delay = {_toml_str(delay_str)}",
            f"min_free = {_toml_str(smf_str)}",
        ]
    )
    if sg.high_water_explicit or sg.high_water_pct != 75:
        lines.append(f"high_water_pct = {sg.high_water_pct}")
    if sg.low_water_explicit or (
        sg.low_water_pct != 65 and sg.low_water_pct != min(65, sg.high_water_pct)
    ):
        lines.append(f"low_water_pct = {sg.low_water_pct}")
    lines.append(f"warm_max_age = {_toml_str(wma_str)}")
    if sg.backfill_max_pct_explicit or sg.backfill_max_pct != 50:
        lines.append(f"backfill_max_pct = {sg.backfill_max_pct}")
    lines.extend(
        [
            f"backfill_max_file_size = {_toml_str(bf_file_str)}",
            f"backfill_per_pass = {_toml_str(bf_pass_str)}",
        ]
    )
    if not sg.paths:
        lines.append("paths = []")
    lines.append("")
    for sp in sg.paths:
        _append_stage_toml_block(lines, "staging.paths", sp)

    mr = vault_cfg.mirrors
    seed_vals: list[Any] = [
        {"path": sd.path, "label": sd.label} if sd.label else sd.path for sd in mr.seeds
    ]
    lines.extend(
        [
            "[mirrors]",
            f"use_pool_mirror = {_toml_str(mr.use_pool_mirror.value)}",
            f"seeds = {_toml_val(seed_vals)}",
        ]
    )
    if not mr.paths:
        lines.append("paths = []")
    lines.append("")
    for mp in mr.paths:
        _append_mirror_toml_block(lines, "mirrors.paths", mp)

    ig = vault_cfg.integrity
    ig_enabled_val: bool | str = (
        True
        if ig.enabled == TriState.TRUE
        else (False if ig.enabled == TriState.FALSE else ig.enabled.value)
    )
    vd_str = _resolve_duration_raw(ig.verify_deadline_raw, ig.verify_deadline_seconds)
    fs_str = _resolve_duration_raw(ig.full_scan_interval_raw, ig.full_scan_interval_seconds)
    bb_str = _resolve_size_raw(ig.budget_bytes_raw, ig.budget_bytes)
    lines.extend(
        [
            "[integrity]",
            f"enabled = {_toml_val(ig_enabled_val)}",
            f"verify_deadline = {_toml_str(vd_str)}",
            f"full_scan_interval = {_toml_str(fs_str)}",
            f"budget_seconds = {ig.budget_seconds}",
            f"budget_bytes = {_toml_str(bb_str)}",
            f"auto_repair = {_toml_val(ig.auto_repair)}",
            f"io_yield_busy = {_toml_val(ig.io_yield_busy)}",
            "",
        ]
    )

    lines.append("[migration]")
    if not vault_cfg.migration_sources:
        lines.append("sources = []")
        lines.append("")
    else:
        lines.append("")
        for ms in vault_cfg.migration_sources:
            lines.extend(
                [
                    "[[migration.sources]]",
                    f"path = {_toml_str(ms.path)}",
                    f"streams = {ms.streams}",
                    "",
                ]
            )

    if vault_cfg.chia_bin:
        lines.extend(
            [
                "[extensions.chia]",
                f"bin = {_toml_str(vault_cfg.chia_bin)}",
                "",
            ]
        )
    _render_extra_extensions(lines, extra_extensions)

    while lines and lines[-1] == "":
        lines.pop()
    return "\n".join(lines) + "\n"


def atomic_write_text(path: Path | str, content: str, *, mode: int = 0o644) -> Path:
    """Atomically write UTF-8 text via same-dir tempfile, chmod, fsync, os.replace, and dir fsync."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = ""
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as tf:
            tmp_name = tf.name
            tf.write(content)
            tf.flush()
            os.fsync(tf.fileno())
        os.chmod(tmp_name, mode)
        os.replace(tmp_name, target)
        tmp_name = ""
    finally:
        if tmp_name:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass

    dir_fd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.EBADF):
            raise
    finally:
        os.close(dir_fd)
    return target


def save_pool_config(
    pool_cfg: PoolConfig,
    *,
    path: Path | str | None = None,
    pool_dir: Path | None = None,
) -> Path:
    """Validate and atomically write PoolConfig to TOML (mode 0644)."""
    if path is not None:
        target = Path(path)
    elif pool_cfg.conf_path:
        target = Path(pool_cfg.conf_path)
    else:
        target = (pool_dir if pool_dir is not None else get_pool_dir()) / f"{pool_cfg.name}.toml"
    text = render_pool_toml(pool_cfg)
    return atomic_write_text(target, text, mode=0o644)


def save_vault_config(
    vault_cfg: VaultConfig,
    *,
    path: Path | str | None = None,
    conf_dir: Path | None = None,
) -> Path:
    """Validate and atomically write VaultConfig to TOML (mode 0644)."""
    if path is not None:
        target = Path(path)
    elif vault_cfg.conf_path:
        target = Path(vault_cfg.conf_path)
    else:
        target = (conf_dir if conf_dir is not None else get_conf_dir()) / f"{vault_cfg.name}.toml"

    extra_extensions: Mapping[str, Any] | None = None
    if target.is_file():
        try:
            existing_raw = _read_toml_file(target)
            ext = existing_raw.get("extensions")
            if isinstance(ext, dict):
                extra_extensions = ext
        except ConfigError:
            extra_extensions = None

    if vault_cfg.pool:
        branch_sub = _validate_branch_subdir(
            vault_cfg.branch_subdir or "data", label="vault.branch_subdir"
        )
        _check_unique_branch_subdir(
            vault_cfg.name,
            vault_cfg.pool,
            branch_sub,
            conf_dir=target.parent,
            self_conf_path=target,
        )

    text = render_vault_toml(vault_cfg, extra_extensions=extra_extensions)
    return atomic_write_text(target, text, mode=0o644)


def _deep_merge_dicts(base: dict[str, Any], patch: Mapping[str, Any]) -> dict[str, Any]:
    """Deep-merge TOML table patches into a copy of base (None unsets a key)."""
    merged = dict(base)
    for k, v in patch.items():
        if v is None:
            merged.pop(k, None)
        elif isinstance(v, Mapping) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge_dicts(merged[k], v)
        else:
            merged[k] = v
    return merged


def update_pool_config(
    pool_name_or_path: str | Path,
    updates: Mapping[str, Any],
    *,
    pool_dir: Path | None = None,
) -> PoolConfig:
    """Apply partial TOML updates to a pool config, validate, and save atomically."""
    path, fallback_name = _resolve_pool_path(pool_name_or_path, pool_dir=pool_dir)
    raw = _read_toml_file(path)
    merged = _deep_merge_dicts(raw, updates)
    pool_cfg = _pool_from_dict(merged, default_name=fallback_name, conf_path=str(path))
    save_pool_config(pool_cfg, path=path)
    return pool_cfg


def update_vault_config(
    vault_name_or_path: str | Path,
    updates: Mapping[str, Any],
    *,
    pools: Mapping[str, PoolConfig] | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    check_siblings: bool = True,
) -> VaultConfig:
    """Apply partial TOML updates to a vault config, validate, and save atomically."""
    path, fallback_name, sibling_dir = _resolve_vault_path(vault_name_or_path, conf_dir=conf_dir)
    raw = _read_toml_file(path)
    merged = _deep_merge_dicts(raw, updates)
    vault_cfg = _vault_from_dict(
        merged,
        default_name=fallback_name,
        conf_path=str(path),
        pools=pools,
        pool_dir=pool_dir,
        conf_dir=sibling_dir,
        check_siblings=check_siblings,
    )
    save_vault_config(vault_cfg, path=path)
    return vault_cfg
