"""Control plane commands: status, init, pool management, staging/mirror/seed, and config migrate."""

from __future__ import annotations

import errno
import grp
import json
import os
import pwd
import secrets
import shlex
import shutil
import sqlite3
import stat
import sys
import time
import tomllib
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pelago import get_conf_dir, get_log_dir, get_pool_dir, get_share_dir, get_state_dir
from pelago.conf import (
    ConfigError,
    _default_user_group,
    _vault_from_dict,
    atomic_write_text,
    derive_create_policy,
    list_pools,
    list_presets,
    list_vaults,
    load_pool_config,
    load_vault_config,
    merge_stage_spec,
    normalize_abs_path,
    save_pool_config,
    save_vault_config,
    vaults_in_pool,
)
from pelago.copier import (
    CONFLICT_DIR_NAME,
    CopyError,
    archive_to_conflicts,
    compute_file_blake2b,
    copy_file_verified,
    copy_tree_verified,
    replicate_conflict_archive,
    safe_remove_copied_file,
    safe_remove_copied_tree,
)
from pelago.models import (
    ActiveTransfer,
    BalanceStrategy,
    DbHealthStatus,
    DiskFilesystem,
    DiskSpec,
    DiskState,
    IntegrityHealthSummary,
    MirrorMode,
    MirrorSpec,
    PoolConfig,
    PoolSnapshot,
    RebalanceScope,
    ReplicaConflict,
    ReplicaManifestEntry,
    SeedSpec,
    StageSpec,
    VaultConfig,
    format_bytes,
    format_duration,
    format_human_bytes,
    parse_duration,
    parse_size,
    resolve_disk_filesystem,
    resolve_disk_mount_path,
    validate_name,
)
from pelago.planner import compute_reapable_headroom, resolve_vault_role
from pelago.scanner import (
    branch_disk_name,
    branch_disk_root,
    branch_file_stats,
    has_open_writer,
    normalize_relpath,
    resolve_vault_branch_specs,
    scan_branch_units,
    scan_files_in_root,
    scan_pool_snapshot,
    scan_unit_entries,
)
from pelago.setup import (
    render_vault_mount_unit,
    run_pool_setup_cli,
    sync_spanning_dirs,
    systemd_unit_dir,
)
from pelago.state_db import (
    CatalogEntry,
    LogSilenceState,
    MirrorStateRecord,
    PoolStateDB,
    VaultStateDB,
)
from pelago.sys_ops import (
    RENAME_NOREPLACE,
    FileLock,
    PrivilegeManager,
    SimulateOverlayBackend,
    SystemBackend,
    fs_key,
    get_backend,
    mirror_lock_path,
    pool_lock_path,
    safe_display,
    systemd_escape_mount,
    vault_lock_path,
)

__all__ = [
    "check_staging_zfs_tuning",
    "collect_pool_status",
    "collect_vault_status",
    "read_mirror_sentinel",
    "run_branch_add_cli",
    "run_branch_remove_cli",
    "run_config_cli",
    "run_conflicts_cli",
    "run_db_cli",
    "run_hot_add_cli",
    "run_hot_remove_cli",
    "run_init_cli",
    "run_mirror_add_cli",
    "run_mirror_remove_cli",
    "run_pool_cli",
    "run_seed_add_cli",
    "run_seed_remove_cli",
    "run_stage_add_cli",
    "run_stage_evict_cli",
    "run_stage_remove_cli",
    "run_status_cli",
    "verify_mirror_target",
    "write_mirror_sentinel",
]


def _is_under_or_equal(path: str, base: str) -> bool:
    if not base:
        return False
    base_clean = base.rstrip("/") or "/"
    if base_clean == "/":
        return path.startswith("/")
    return path == base_clean or path.startswith(base_clean + "/")


def _require_write_access(
    target_path: Path,
    *,
    simulate: bool,
    backend: SystemBackend,
) -> bool:
    if simulate or os.geteuid() == 0 or backend.is_test_mode:
        return True
    parent = target_path.parent
    if target_path.exists():
        if os.access(target_path, os.W_OK):
            return True
    elif parent.exists() and os.access(parent, os.W_OK):
        return True
    print(f"ERROR: Run with sudo to modify {target_path}.", file=sys.stderr)
    return False


def _acquire_lock_with_timeout(
    lock_path: Path, *, timeout_seconds: float = 10.0
) -> FileLock | None:
    deadline = time.monotonic() + timeout_seconds
    lock = FileLock(lock_path, exclusive=True, blocking=False)
    while True:
        try:
            lock.acquire()
            return lock
        except BlockingIOError:
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.05)
        except OSError:
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.05)


def _normalize_disk_arg(raw_disk: str) -> str:
    disk = raw_disk.strip()
    if disk.isdigit():
        return f"disk{disk}"
    return disk


def _validate_disk_arg(raw_disk: str) -> str | None:
    disk = _normalize_disk_arg(raw_disk)
    if not disk.startswith("disk") or len(disk) <= 4:
        print(
            f"ERROR: Invalid disk identifier {raw_disk!r} (expected e.g. disk01 or 01).",
            file=sys.stderr,
        )
        return None
    slot = disk[4:]
    try:
        validate_name(slot)
    except ValueError:
        print(
            f"ERROR: Invalid disk identifier {raw_disk!r} (expected e.g. disk01 or 01).",
            file=sys.stderr,
        )
        return None
    return disk


def _get_live_mergerfs_branches(mount_path: str, backend: SystemBackend) -> str:
    ctrl = os.path.join(mount_path, ".mergerfs")
    for attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
        try:
            raw = os.fsdecode(backend.getxattr(ctrl, attr))
            if raw:
                return raw
        except OSError:
            continue
    return ""


def _is_vault_mounted(mount_path: str, backend: SystemBackend) -> bool:
    if not mount_path:
        return False
    if backend.is_test_mode:
        return backend.is_mounted(mount_path)
    entry = backend.find_mount_for_path(mount_path)
    return (
        entry is not None
        and entry.mount_point.rstrip("/") == mount_path.rstrip("/")
        and entry.fstype == "fuse.mergerfs"
    )


def _reconcile_unit_names(vault_cfg: VaultConfig) -> tuple[str, str]:
    if vault_cfg.pool:
        return (
            f"pelago-pool-reconcile@{vault_cfg.pool}.timer",
            f"pelago-pool-reconcile@{vault_cfg.pool}.service",
        )
    return (
        f"pelago-reconcile@{vault_cfg.name}.timer",
        f"pelago-reconcile@{vault_cfg.name}.service",
    )


def _systemctl_is_active(unit_name: str, backend: SystemBackend) -> str:
    if backend.is_test_mode:
        return "inactive"
    try:
        res = backend.run_command(["systemctl", "is-active", unit_name], timeout=5.0)
    except OSError:
        return "inactive"
    out = res.stdout.strip()
    return out if out else "inactive"


# --- Mirror sentinel & ZFS tuning helpers ---


def read_mirror_sentinel(root_dir: str | Path) -> dict[str, str]:
    """Read key=value metadata from <root_dir>/.pelago-mirror-id."""
    sf = Path(root_dir) / ".pelago-mirror-id"
    if not sf.is_file():
        return {}
    try:
        text = sf.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}
    out: dict[str, str] = {}
    for line in text.splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def write_mirror_sentinel(
    root_dir: str | Path,
    mirror_id: str,
    scope: str,
    owner: str,
) -> Path:
    """Atomically write <root_dir>/.pelago-mirror-id sentinel metadata."""
    sf = Path(root_dir) / ".pelago-mirror-id"
    created = datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    content = (
        f"id={mirror_id}\n"
        f"scope={scope}\n"
        f"owner={owner}\n"
        f"created={created}\n"
    )
    return atomic_write_text(sf, content, mode=0o644)


def verify_mirror_target(
    root_dir: str,
    dest_dir: str,
    expected_id: str = "",
    require_mount: bool = False,
    *,
    backend: SystemBackend | None = None,
) -> str:
    """Verify outbound mirror root/sentinel/mount health (ONLINE, OFFLINE, or WRONG-TARGET)."""
    active_backend = backend if backend is not None else get_backend()
    if not os.path.isdir(root_dir):
        return "OFFLINE"

    if require_mount:
        if active_backend.is_test_mode:
            if "PELAGO_TEST_MIRROR_MOUNT" in os.environ:
                mnt = os.environ["PELAGO_TEST_MIRROR_MOUNT"]
                if not mnt or mnt == "/":
                    return "OFFLINE"
        else:
            mnt = active_backend.mirror_mount_target(root_dir) or ""
            if not mnt or mnt == "/":
                return "OFFLINE"

    if expected_id:
        sentinel = read_mirror_sentinel(root_dir)
        if not sentinel:
            return "OFFLINE"
        if sentinel.get("id", "") != expected_id:
            return "WRONG-TARGET"

    if root_dir == dest_dir and not os.path.isdir(dest_dir):
        return "OFFLINE"
    return "ONLINE"


def check_staging_zfs_tuning(
    target_dir: str,
    *,
    backend: SystemBackend | None = None,
) -> list[str]:
    """Return ZFS dataset tuning tips if target_dir resides on a suboptimal ZFS dataset."""
    if not target_dir:
        return []
    active_backend = backend if backend is not None else get_backend()
    if active_backend.is_test_mode and os.environ.get("PELAGO_TEST_ZFS") != "1":
        return []

    zfs_bin = (
        os.environ.get("PELAGO_ZFS_BIN", "zfs") if active_backend.is_test_mode else "zfs"
    )
    if shutil.which(zfs_bin) is None and not os.path.isfile(zfs_bin):
        return []

    check_dir = target_dir if os.path.isdir(target_dir) else os.path.dirname(target_dir)
    if not check_dir or not os.path.isdir(check_dir):
        return []

    if not active_backend.is_test_mode:
        fstype = active_backend.get_fstype(check_dir).lower()
        if fstype != "zfs":
            return []

    z_line = ""
    for cols in (
        "name,recordsize,compression,primarycache,direct,sync",
        "name,recordsize,compression,primarycache,direct",
        "name,recordsize,compression,primarycache",
    ):
        try:
            res = active_backend.run_command([zfs_bin, "list", "-H", "-o", cols, check_dir])
        except OSError:
            return []
        if res.returncode == 0 and res.stdout.strip():
            z_line = res.stdout.strip().splitlines()[0]
            break
    if not z_line:
        return []

    parts = z_line.split("\t")
    z_ds = parts[0] if len(parts) > 0 else ""
    z_rec = parts[1] if len(parts) > 1 else ""
    z_comp = parts[2] if len(parts) > 2 else ""
    z_pcache = parts[3] if len(parts) > 3 else ""
    z_direct = parts[4] if len(parts) > 4 else ""
    z_sync = parts[5] if len(parts) > 5 else ""
    if not z_ds:
        return []

    issues: list[str] = []
    recs: list[str] = []
    if z_rec and not (z_rec.endswith("M") and z_rec[:-1].isdigit()):
        issues.append(f"recordsize={z_rec}")
        recs.append("recordsize=1M")
    if z_comp and z_comp not in ("off", "-"):
        issues.append(f"compression={z_comp}")
        recs.append("compression=off")
    if z_pcache == "all":
        issues.append(f"primarycache={z_pcache}")
        recs.append("primarycache=metadata")
    if z_direct and z_direct not in ("disabled", "-"):
        issues.append(f"direct={z_direct}")
        recs.append("direct=disabled")
    if z_sync and z_sync not in ("disabled", "-"):
        issues.append(f"sync={z_sync}")
        recs.append("sync=disabled")

    if not recs:
        return []
    return [
        f"TIP (ZFS)  : Staging dataset '{z_ds}' has suboptimal properties ({', '.join(issues)})",
        f"             Recommend: sudo zfs set {' '.join(recs)} {z_ds}",
    ]


def _test_branches_apply_to_vault(vault: VaultConfig, raw_branches: str) -> bool:
    if not raw_branches or not vault.pool:
        return True
    sub_suffix = f"/{vault.branch_subdir.strip('/')}"
    stage_roots = {s.path.rstrip("/") for s in vault.resolved_staging}
    for item in raw_branches.split(":"):
        if not item:
            continue
        bp = item.rsplit("=", 1)[0] if "=" in item else item
        clean = bp.rstrip("/")
        if clean.endswith(sub_suffix) or clean in stage_roots:
            return True
    return False


def _scan_pool_snapshot_isolated(
    target_cfg: PoolConfig | Sequence[VaultConfig],
    pool_vaults: Sequence[VaultConfig],
    backend: SystemBackend,
    *,
    pool_name: str,
    primary_vault: VaultConfig | None = None,
    dir_cache_dbs: Mapping[str, VaultStateDB] | None = None,
) -> PoolSnapshot:
    """Scan pool snapshot while isolating PELAGO_TEST_BRANCHES per matching vault."""
    raw_tb = os.environ.get("PELAGO_TEST_BRANCHES", "")
    if not backend.is_test_mode or not raw_tb:
        return scan_pool_snapshot(
            target_cfg,
            backend,
            vaults=pool_vaults,
            pool_name=pool_name,
            scan_units=True,
            dir_cache_dbs=dir_cache_dbs,
        )

    matched_vault = (
        primary_vault
        if primary_vault is not None and _test_branches_apply_to_vault(primary_vault, raw_tb)
        else None
    )
    saved = os.environ.pop("PELAGO_TEST_BRANCHES", None)
    try:
        other_vaults = [v for v in pool_vaults if matched_vault is None or v.name != matched_vault.name]
        other_snap = scan_pool_snapshot(
            target_cfg if isinstance(target_cfg, PoolConfig) else other_vaults,
            backend,
            vaults=other_vaults,
            pool_name=pool_name,
            scan_units=True,
            dir_cache_dbs=dir_cache_dbs,
        )
    finally:
        if saved is not None:
            os.environ["PELAGO_TEST_BRANCHES"] = saved

    if matched_vault is None:
        return other_snap

    prim_snap = scan_pool_snapshot(
        [matched_vault],
        backend,
        pool_name=pool_name,
        scan_units=True,
        dir_cache_dbs=dir_cache_dbs,
    )
    disk_stats = dict(other_snap.disk_stats)
    disk_stats.update(prim_snap.disk_stats)
    vault_branches = dict(other_snap.vault_branches)
    vault_branches.update(prim_snap.vault_branches)
    branch_units = dict(other_snap.branch_units)
    branch_units.update(prim_snap.branch_units)
    reapable_by_disk = dict(other_snap.reapable_by_disk)
    for k, v in prim_snap.reapable_by_disk.items():
        reapable_by_disk[k] = reapable_by_disk.get(k, 0) + v
    reapable_units = {k: list(v) for k, v in other_snap.reapable_units_by_disk.items()}
    for k, units in prim_snap.reapable_units_by_disk.items():
        reapable_units.setdefault(k, []).extend(units)
    dirty_unit_rels = {k: set(v) for k, v in other_snap.dirty_unit_rels.items()}
    for k, u_set in prim_snap.dirty_unit_rels.items():
        dirty_unit_rels.setdefault(k, set()).update(u_set)
    return PoolSnapshot(
        pool_name=other_snap.pool_name,
        captured_at=other_snap.captured_at,
        disk_stats=disk_stats,
        vault_branches=vault_branches,
        branch_units=branch_units,
        reapable_by_disk=reapable_by_disk,
        reapable_units_by_disk=reapable_units,
        dirty_unit_rels=dirty_unit_rels,
        dir_cache_used=other_snap.dir_cache_used | prim_snap.dir_cache_used,
    )


def _scan_vault_snapshot_with_dir_cache(
    vcfg: VaultConfig,
    backend: SystemBackend,
    *,
    dir_cache_dbs: Mapping[str, VaultStateDB] | None = None,
) -> PoolSnapshot:
    """Scan a single vault snapshot with optional read-only dir_cache DBs."""
    raw_tb = os.environ.get("PELAGO_TEST_BRANCHES", "")
    if backend.is_test_mode and raw_tb and not _test_branches_apply_to_vault(vcfg, raw_tb):
        saved = os.environ.pop("PELAGO_TEST_BRANCHES", None)
        try:
            return scan_pool_snapshot(
                [vcfg],
                backend,
                pool_name=vcfg.pool or vcfg.name,
                scan_units=True,
                dir_cache_dbs=dir_cache_dbs,
            )
        finally:
            if saved is not None:
                os.environ["PELAGO_TEST_BRANCHES"] = saved
    return scan_pool_snapshot(
        [vcfg],
        backend,
        pool_name=vcfg.pool or vcfg.name,
        scan_units=True,
        dir_cache_dbs=dir_cache_dbs,
    )


def _db_health_to_dict(health: DbHealthStatus) -> dict[str, Any]:
    return {
        "vault": health.vault,
        "db_path": safe_display(health.db_path),
        "status": health.status,
        "size_bytes": health.size_bytes,
        "schema_version": health.schema_version,
        "journal_mode": health.journal_mode,
        "sync_mode": health.sync_mode,
        "manifest_rows": health.manifest_rows,
        "dir_cache_rows": health.dir_cache_rows,
        "conflict_rows": health.conflict_rows,
        "detail": health.detail,
    }


def _integrity_summary_to_dict(summary: IntegrityHealthSummary) -> dict[str, Any]:
    return {
        "tracked_files": summary.tracked_files,
        "baselined_files": summary.baselined_files,
        "unbaselined_files": summary.unbaselined_files,
        "total_bytes": summary.total_bytes,
        "baselined_bytes": summary.baselined_bytes,
        "verified_within_deadline": summary.verified_within_deadline,
        "overdue_files": summary.overdue_files,
        "oldest_verified_at": summary.oldest_verified_at,
        "oldest_unverified_age_seconds": summary.oldest_unverified_age_seconds,
        "budget_deficit": summary.budget_deficit,
        "budget_deficit_streak": summary.budget_deficit_streak,
        "required_bytes_per_pass": summary.required_bytes_per_pass,
        "achieved_bytes_per_pass": summary.achieved_bytes_per_pass,
        "last_pass_at": summary.last_pass_at,
    }


def _collect_vault_db_and_integrity(
    vcfg: VaultConfig,
    *,
    backend: SystemBackend,
    state_dir: Path | None = None,
    log_dir: Path | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Inspect vault DB health and integrity metrics read-only, isolating SQLite errors."""
    health = (
        VaultStateDB.inspect_db_health(vcfg.name, state_dir=state_dir)
        if state_dir is not None
        else VaultStateDB.inspect_db_health(vcfg.name)
    )
    db_health = _db_health_to_dict(health)
    integrity_summary: dict[str, Any] | None = None
    if health.status == "ok" and vcfg.integrity_active:
        try:
            with VaultStateDB(
                vcfg.name,
                state_dir=state_dir,
                readonly=True,
                log_dir=log_dir,
            ) as vdb:
                summary = vdb.get_integrity_metrics(
                    now_ts=backend.now(),
                    verify_deadline_seconds=vcfg.integrity.verify_deadline_seconds,
                )
            integrity_summary = _integrity_summary_to_dict(summary)
        except (sqlite3.DatabaseError, OSError) as exc:
            db_health["status"] = "corrupt"
            db_health["detail"] = str(exc)
            integrity_summary = None
    return db_health, integrity_summary


def _pool_reap_stats_summary(
    pool_name: str,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
) -> tuple[dict[str, Any], int]:
    """Compute reapable summary dict and total reapable file count for a pool."""
    summary = compute_reapable_headroom(pool_vaults, snapshot)
    total_files = 0
    for v in pool_vaults:
        if v.storage.replication >= 0:
            continue
        for br in snapshot.vault_branches.get(v.name, ()):
            if br.mode == "RW" and not br.is_staging and not br.is_seed:
                total_files += br.vault_file_count
    return {
        "total_bytes": summary.total_bytes,
        "by_disk": dict(summary.by_disk),
        "reapable_vaults": list(summary.reapable_vaults),
        "total_files": total_files,
    }, total_files


def _load_pool_vault_configs(
    pool_name: str,
    *,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
) -> list[VaultConfig]:
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    loaded: list[VaultConfig] = []
    for vname in vaults_in_pool(pool_name, conf_dir=cdir):
        try:
            loaded.append(
                load_vault_config(vname, conf_dir=cdir, pool_dir=pdir, check_siblings=False)
            )
        except (ConfigError, FileNotFoundError):
            continue
    return loaded


def _disk_dirs_for_config(disk_mount_base: str, disks: Sequence[DiskSpec]) -> list[tuple[str, DiskSpec | None]]:
    """Return ordered (disk_dir_path, DiskSpec | None) pairs covering config and disk* dirs."""
    by_key: dict[str, tuple[str, DiskSpec | None]] = {}
    configured_paths: set[str] = set()
    base = Path(disk_mount_base)
    for d in disks:
        dname = f"disk{d.slot}"
        dpath = resolve_disk_mount_path(d, disk_mount_base)
        by_key[dname] = (dpath, d)
        configured_paths.add(dpath.rstrip("/") or "/")
    if base.is_dir():
        try:
            for child in sorted(base.iterdir(), key=lambda p: p.name):
                if child.is_dir() and child.name.startswith("disk") and child.name not in by_key:
                    cpath = str(child).rstrip("/") or "/"
                    if cpath not in configured_paths:
                        by_key[child.name] = (str(child), None)
        except OSError:
            pass
    return [by_key[dname] for dname in sorted(by_key)]


def _find_disk_spec_for_slot(disks: Sequence[DiskSpec], slot: str) -> DiskSpec | None:
    """Find matching DiskSpec for slot, or None."""
    return next((d for d in disks if d.slot == slot), None)


def _format_df_like(stats: Any) -> str:
    total = int(stats.total_bytes)
    avail = int(stats.avail_bytes)
    used = max(0, total - avail)
    used_pct = (used * 100 // total) if total > 0 else 0
    return f"{format_human_bytes(avail)} free / {format_human_bytes(total)} total ({used_pct}% used)"


# --- Status Collection & Formatting ---


def collect_vault_status(
    vault_name_or_path: str | Path | None = None,
    *,
    backend: SystemBackend | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    state_dir: Path | None = None,
    log_dir: Path | None = None,
) -> dict[str, Any]:
    """Collect structured status metadata for a single Pelago vault."""
    active_backend = backend if backend is not None else get_backend()
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    sdir = state_dir if state_dir is not None else get_state_dir()
    ldir = log_dir if log_dir is not None else get_log_dir()

    vcfg = load_vault_config(vault_name_or_path, conf_dir=cdir, pool_dir=pdir)
    create_policy = derive_create_policy(vcfg)
    now_ep = active_backend.now_epoch()

    pool_vaults: list[VaultConfig] = [vcfg]
    role_info: dict[str, Any] | None = None
    reap_info: dict[str, Any] = {
        "total_bytes": 0,
        "by_disk": {},
        "reapable_vaults": [],
        "total_files": 0,
    }
    reap_warning = ""

    if vcfg.pool:
        pool_vaults = _load_pool_vault_configs(vcfg.pool, conf_dir=cdir, pool_dir=pdir)
        if not any(v.name == vcfg.name for v in pool_vaults):
            pool_vaults.append(vcfg)
        role = resolve_vault_role(vcfg, pool_vaults)
        role_info = {
            "configured_scope": vcfg.rebalance.scope.value,
            "effective_scope": role.effective_scope,
            "primary_vault": role.primary_vault,
            "primary_strategy": role.primary_strategy.value,
            "conflict_reason": role.conflict_reason,
        }
        reap_vaults = [v for v in pool_vaults if v.storage.replication < 0]
        if reap_vaults:
            reap_snap = _scan_pool_snapshot_isolated(
                vcfg.pool_config if vcfg.pool_config is not None else reap_vaults,
                reap_vaults,
                active_backend,
                pool_name=vcfg.pool,
                primary_vault=vcfg if vcfg.storage.replication < 0 else None,
            )
            reap_info, _ = _pool_reap_stats_summary(vcfg.pool, reap_vaults, reap_snap)
        try:
            with PoolStateDB(vcfg.pool, state_dir=sdir, readonly=True) as pdb:
                cnt = pdb.count_reap_events()
                if cnt > 0:
                    tot_b = pdb.total_reaped_bytes()
                    last_ev = pdb.last_reap_event()
                    last_ts = (
                        datetime.fromtimestamp(last_ev.timestamp).strftime("%Y-%m-%d %H:%M:%S")
                        if last_ev is not None
                        else ""
                    )
                    reap_warning = (
                        f"Autonomous reap has reclaimed {cnt} unit(s) ({format_bytes(tot_b)}) "
                        f"in pool '{vcfg.pool}' (last: {last_ts}; db: {pdb.db_path})"
                    )
        except sqlite3.DatabaseError as exc:
            reap_warning = f"[DB-ERROR] Pool state DB '{vcfg.pool}' error: {exc}"

    raw_vault_free_bytes = 0
    vault_mounted = _is_vault_mounted(vcfg.mount, active_backend)
    mount_stats: dict[str, Any] | None = None
    active_branches = ""
    if vault_mounted:
        try:
            st = active_backend.statvfs_info(vcfg.mount)
            raw_vault_free_bytes = st.avail_bytes
            mount_stats = {
                "total_bytes": st.total_bytes,
                "free_bytes": st.free_bytes,
                "avail_bytes": st.avail_bytes,
                "used_pct": round(st.used_pct, 2),
            }
        except OSError:
            pass
        active_branches = _get_live_mergerfs_branches(vcfg.mount, active_backend)
    else:
        for dpath, _ in _disk_dirs_for_config(
            vcfg.disk_mount_base,
            vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks,
        ):
            if active_backend.is_mounted(dpath):
                try:
                    st = active_backend.statvfs_info(
                        dpath, fallback_root=os.path.join(dpath, vcfg.branch_subdir)
                    )
                    raw_vault_free_bytes += st.avail_bytes
                except OSError:
                    pass

    reap_total_b = int(reap_info["total_bytes"])
    eff_free_bytes = (
        raw_vault_free_bytes + reap_total_b
        if vcfg.storage.replication >= 1 and reap_total_b > 0
        else raw_vault_free_bytes
    )

    db_health, integrity_summary = _collect_vault_db_and_integrity(
        vcfg,
        backend=active_backend,
        state_dir=state_dir,
        log_dir=log_dir,
    )
    mir_states: dict[str, MirrorStateRecord] = {}
    cat_entries: list[CatalogEntry] = []
    log_sil: LogSilenceState | None = None
    xfers: list[ActiveTransfer] = []
    open_conflicts = 0
    dir_cache_snap: PoolSnapshot | None = None

    if db_health["status"] != "corrupt":
        try:
            with VaultStateDB(vcfg.name, state_dir=sdir, readonly=True, log_dir=ldir) as vdb:
                mir_states = {m.dest_path: m for m in vdb.get_mirror_states()}
                cat_entries = vdb.list_catalog_entries()
                log_sil = vdb.get_log_silence("reconcile")
                xfers = vdb.get_active_transfers(include_stale=False)
                open_conflicts = vdb.count_open_conflicts()
                if vcfg.dir_cache_active:
                    dir_cache_snap = _scan_vault_snapshot_with_dir_cache(
                        vcfg,
                        active_backend,
                        dir_cache_dbs={vcfg.name: vdb},
                    )
        except sqlite3.DatabaseError as exc:
            db_health["status"] = "corrupt"
            db_health["detail"] = str(exc)
            integrity_summary = None
            mir_states = {}
            cat_entries = []
            log_sil = None
            xfers = []
            open_conflicts = 0
            dir_cache_snap = None

    mirrors_out: list[dict[str, Any]] = []
    for ms in vcfg.resolved_mirrors:
        mroot = ms.root_path or ms.path
        if FileLock.is_path_locked(mirror_lock_path(ms.path)):
            m_state = "SYNCING"
        else:
            m_state = verify_mirror_target(
                mroot, ms.path, ms.mirror_id, ms.require_mount, backend=active_backend
            )
        rec = mir_states.get(ms.path)
        sync_age: int | None = None
        stale_warn = False
        if rec is not None and rec.last_ok > 0:
            sync_age = max(0, int(now_ep - rec.last_ok))
            if (
                m_state == "OFFLINE"
                and ms.transient
                and ms.stale_after_seconds > 0
                and sync_age >= ms.stale_after_seconds
            ):
                stale_warn = True
        mirrors_out.append(
            {
                "path": safe_display(ms.path),
                "root_path": safe_display(mroot),
                "scope": ms.scope,
                "mode": ms.mode.value,
                "transient": ms.transient,
                "state": m_state,
                "sync_status": rec.status if rec is not None else "",
                "last_ok": rec.last_ok if rec is not None else 0.0,
                "sync_age_seconds": sync_age,
                "stale": stale_warn,
                "pending_units": rec.pending_units if rec is not None else 0,
                "pending_bytes": rec.pending_bytes if rec is not None else 0,
                "last_err": rec.last_err if rec is not None else "",
            }
        )

    pool_mirrors_skipped = bool(
        vcfg.pool_config is not None
        and vcfg.pool_config.mirrors
        and not vcfg.resolved_mirrors
    )

    raw_tb = os.environ.get("PELAGO_TEST_BRANCHES", "")
    if (
        active_backend.is_test_mode
        and raw_tb
        and not _test_branches_apply_to_vault(vcfg, raw_tb)
    ):
        saved_tb = os.environ.pop("PELAGO_TEST_BRANCHES", None)
        try:
            specs = resolve_vault_branch_specs(vcfg, active_backend)
        finally:
            if saved_tb is not None:
                os.environ["PELAGO_TEST_BRANCHES"] = saved_tb
    else:
        specs = resolve_vault_branch_specs(vcfg, active_backend)
    stage_set = {s.path.rstrip("/") for s in vcfg.resolved_staging}
    rw_cnt = sum(1 for bp, md in specs if md == "RW" and bp.rstrip("/") not in stage_set)
    ro_cnt = sum(1 for bp, md in specs if md == "RO" and bp.rstrip("/") not in stage_set)
    eff_r = min(max(1, vcfg.storage.replication), max(1, rw_cnt + ro_cnt))

    cat_by_root: dict[str, dict[str, Any]] = {}
    for ce in cat_entries:
        cat_by_root.setdefault(ce.stage_root.rstrip("/"), {})[ce.rel_path] = ce

    staging_out: list[dict[str, Any]] = []
    zfs_tips: list[str] = []
    for st_spec in vcfg.resolved_staging:
        sd = st_spec.path
        warm_on = bool(vcfg.warm_retention_active and st_spec.ttl_seconds > 0)
        warm_cnt = 0
        warm_bytes = 0
        pend_cnt = 0
        pend_bytes = 0
        if warm_on and os.path.isdir(sd):
            root_cat = cat_by_root.get(sd.rstrip("/"), {})
            for fi in scan_files_in_root(sd, colocate=vcfg.colocate):
                cat_entry = root_cat.get(fi.rel_path)
                if (
                    cat_entry is not None
                    and cat_entry.matches_file(fi.size_bytes, fi.mtime_ns)
                    and len(cat_entry.disks) >= eff_r
                ):
                    warm_cnt += 1
                    warm_bytes += fi.size_bytes
                else:
                    pend_cnt += 1
                    pend_bytes += fi.size_bytes
        staging_out.append(
            {
                "path": safe_display(sd),
                "scope": st_spec.scope,
                "ttl_seconds": st_spec.ttl_seconds,
                "warm": warm_on,
                "high_water_pct": (
                    st_spec.high_water_pct
                    if st_spec.high_water_pct is not None
                    else vcfg.staging.high_water_pct
                ),
                "low_water_pct": (
                    st_spec.low_water_pct
                    if st_spec.low_water_pct is not None
                    else vcfg.staging.low_water_pct
                ),
                "min_free_bytes": (
                    st_spec.min_free_bytes
                    if st_spec.min_free_bytes is not None
                    else vcfg.effective_min_free_bytes
                ),
                "backfill_age_seconds": st_spec.backfill_age_seconds or 0,
                "backfill_max_pct": (
                    st_spec.backfill_max_pct
                    if st_spec.backfill_max_pct is not None
                    else vcfg.staging.backfill_max_pct
                ),
                "warm_files": warm_cnt,
                "warm_bytes": warm_bytes,
                "pending_files": pend_cnt,
                "pending_bytes": pend_bytes,
            }
        )
        zfs_tips.extend(check_staging_zfs_tuning(sd, backend=active_backend))

    pool_staging_skipped = bool(
        vcfg.pool_config is not None
        and vcfg.pool_config.staging
        and not vcfg.resolved_staging
    )

    snap_branch_stats: dict[str, tuple[int, int]] = {}
    if dir_cache_snap is not None:
        for br in dir_cache_snap.vault_branches.get(vcfg.name, ()):
            if not br.is_staging and not br.is_seed:
                stats_pair = (br.vault_file_count, br.vault_file_bytes)
                snap_branch_stats[br.path.rstrip("/") or "/"] = stats_pair
                snap_branch_stats[br.disk_root.rstrip("/") or "/"] = stats_pair

    disks_cfg = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    reap_by_disk: dict[str, int] = reap_info["by_disk"]
    drives_out: list[dict[str, Any]] = []
    orphan_transfers: list[dict[str, Any]] = []
    for dpath, dspec in _disk_dirs_for_config(vcfg.disk_mount_base, disks_cfg):
        dname = f"disk{dspec.slot}" if dspec is not None else os.path.basename(dpath)
        online = active_backend.is_mounted(dpath)
        br_path = os.path.join(dpath, vcfg.branch_subdir)
        if online:
            norm_br = br_path.rstrip("/") or "/"
            norm_dp = dpath.rstrip("/") or "/"
            if norm_br in snap_branch_stats:
                fcnt, fbytes = snap_branch_stats[norm_br]
            elif norm_dp in snap_branch_stats:
                fcnt, fbytes = snap_branch_stats[norm_dp]
            else:
                fcnt, fbytes = branch_file_stats(br_path) if os.path.isdir(br_path) else (0, 0)
            try:
                dfs = active_backend.statvfs_info(dpath, fallback_root=br_path)
                tot_b, av_b = dfs.total_bytes, dfs.avail_bytes
            except OSError:
                tot_b, av_b = 0, 0
            d_reap = reap_by_disk.get(dpath, 0)
            d_fs = (
                resolve_disk_filesystem(dspec, vcfg.filesystem).value
                if dspec is not None and dspec.managed
                else (active_backend.get_fstype(dpath) or "unmanaged")
            )
            drives_out.append(
                {
                    "name": dname,
                    "path": safe_display(dpath),
                    "state": dspec.state.value if dspec is not None else "normal",
                    "managed": dspec.managed if dspec is not None else True,
                    "filesystem": d_fs,
                    "online": True,
                    "file_count": fcnt,
                    "file_bytes": fbytes,
                    "total_bytes": tot_b,
                    "avail_bytes": av_b,
                    "reapable_bytes": d_reap,
                }
            )
            if os.path.isdir(br_path):
                try:
                    with os.scandir(br_path) as it:
                        for ent in it:
                            if ent.name.startswith(".rebalance."):
                                orphan_transfers.append(
                                    {"path": safe_display(ent.path), "kind": "dir"}
                                )
                except OSError:
                    pass
        else:
            d_fs = (
                resolve_disk_filesystem(dspec, vcfg.filesystem).value
                if dspec is not None and dspec.managed
                else "unmanaged"
            )
            drives_out.append(
                {
                    "name": dname,
                    "path": safe_display(dpath),
                    "state": dspec.state.value if dspec is not None else "normal",
                    "managed": dspec.managed if dspec is not None else True,
                    "filesystem": d_fs,
                    "online": False,
                }
            )

    mig_out: list[dict[str, Any]] = []
    for ms_src in vcfg.migration_sources:
        present = os.path.isdir(ms_src.path)
        ucnt = len(scan_branch_units(ms_src.path, vcfg.colocate)) if present else 0
        mig_out.append(
            {
                "path": safe_display(ms_src.path),
                "streams": ms_src.streams,
                "present": present,
                "eligible_units": ucnt,
            }
        )

    tmr_unit, svc_unit = _reconcile_unit_names(vcfg)
    tmr_active = _systemctl_is_active(tmr_unit, active_backend)
    svc_active = _systemctl_is_active(svc_unit, active_backend)

    log_path = ldir / f"{vcfg.name}.log"
    if not log_path.is_file():
        legacy_log = sdir / vcfg.name / "rebalance.log"
        if legacy_log.is_file():
            log_path = legacy_log
    recent_log_tail: list[str] = []
    if svc_active in ("active", "activating") and log_path.is_file():
        try:
            recent_log_tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-4:]
        except OSError:
            pass

    mig_svc = f"pelago-migrate-{vcfg.name}.service"
    mig_svc_active = _systemctl_is_active(mig_svc, active_backend)
    active_mig_xfers = [x for x in xfers if x.kind.value == "migrate"]

    return {
        "vault": vcfg.name,
        "mount": safe_display(vcfg.mount),
        "conf_path": safe_display(vcfg.conf_path),
        "pool": vcfg.pool,
        "pool_conf_path": safe_display(vcfg.pool_config.conf_path) if vcfg.pool_config else "",
        "priority": vcfg.rebalance.priority,
        "role": role_info,
        "strategy": vcfg.storage.balance_strategy.value,
        "cache_mode": vcfg.storage.cache_mode.value,
        "drop_cache_on_close": vcfg.storage.drop_cache_on_close,
        "create_policy": create_policy,
        "colocate": {
            "depth": vcfg.colocate.depth,
            "rules": [{"prefix": p, "depth": d} for p, d in vcfg.colocate.rules],
        },
        "replication": vcfg.storage.replication,
        "raw_free_bytes": raw_vault_free_bytes,
        "effective_free_bytes": eff_free_bytes,
        "reapable": reap_info,
        "reap_warning": reap_warning,
        "open_conflicts": open_conflicts,
        "db_health": db_health,
        "integrity_active": vcfg.integrity_active,
        "integrity_summary": integrity_summary,
        "seeds": [safe_display(s.path) for s in vcfg.mirrors.seeds],
        "mirrors": mirrors_out,
        "pool_mirrors_skipped": pool_mirrors_skipped,
        "staging": staging_out,
        "pool_staging_skipped": pool_staging_skipped,
        "zfs_tips": zfs_tips,
        "mounted": vault_mounted,
        "mount_stats": mount_stats,
        "active_branches": safe_display(active_branches),
        "disk_mount_base": safe_display(vcfg.disk_mount_base),
        "drives": drives_out,
        "migration_sources": mig_out,
        "reconciler": {
            "timer_unit": tmr_unit,
            "timer_state": tmr_active,
            "service_unit": svc_unit,
            "service_state": svc_active,
            "threshold_gib": vcfg.rebalance.threshold_gib,
            "log_silence": (
                {
                    "silenced": log_sil.silenced,
                    "tag": log_sil.tag,
                    "suppressed_count": log_sil.suppressed_count,
                }
                if log_sil is not None
                else None
            ),
            "active_transfers": [
                {
                    "transfer_id": x.transfer_id,
                    "kind": x.kind.value,
                    "src_label": x.src_label,
                    "dst_label": x.dst_label,
                    "rel_path": safe_display(x.rel_path),
                    "total_bytes": x.total_bytes,
                    "bytes_done": x.bytes_done,
                    "pid": x.pid,
                }
                for x in xfers
            ],
            "orphan_transfers": orphan_transfers,
            "recent_log_tail": recent_log_tail,
        },
        "active_migration": {
            "running": mig_svc_active in ("active", "activating") or bool(active_mig_xfers),
            "service_unit": mig_svc,
            "service_state": mig_svc_active,
            "transfers": len(active_mig_xfers),
        },
    }


def _format_integrity_summary_str(ig: Mapping[str, Any]) -> str:
    tracked = int(ig.get("tracked_files", 0))
    baselined = int(ig.get("baselined_files", 0))
    unbaselined = int(ig.get("unbaselined_files", 0))
    total_b = int(ig.get("total_bytes", 0))
    baselined_b = int(ig.get("baselined_bytes", 0))
    verified = int(ig.get("verified_within_deadline", 0))
    ig_parts = [
        (
            f"baselined {baselined}/{tracked} "
            f"({format_human_bytes(baselined_b)}/{format_human_bytes(total_b)})"
        ),
        f"verified {verified}/{baselined}",
    ]
    if unbaselined > 0:
        ig_parts.append(f"unbaselined {unbaselined}")
    return ", ".join(ig_parts)


def _format_vault_status_text(st: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append(f"=== Pelago Vault: {st['vault']} ({st['mount']}) ===")
    lines.append(f"Config     : {st['conf_path']}")
    if st["pool"]:
        lines.append(f"Disk Pool  : {st['pool']} ({st['pool_conf_path']})")
        role = st["role"]
        if role is not None:
            lines.append(
                f"Priority   : {st['priority']} (scope: {role['configured_scope']} -> "
                f"{role['effective_scope']}; pool primary: {role['primary_vault']})"
            )
    lines.append(
        f"Strategy   : {st['strategy']} (cache: {st['cache_mode']}, create: {st['create_policy']})"
    )
    drop_num = 1 if st["drop_cache_on_close"] else 0
    lines.append(f"Cache      : {st['cache_mode']} (drop-on-close={drop_num})")
    rules = st["colocate"]["rules"]
    rules_desc = " ".join(f"{r['prefix']}:{r['depth']}" for r in rules) if rules else "none"
    lines.append(f"Split-level: depth={st['colocate']['depth']} (rules: {rules_desc})")
    lines.append(f"Replication: {st['replication']}")

    reap = st["reapable"]
    reap_b = int(reap["total_bytes"])
    reap_files = int(reap["total_files"])
    reap_vaults = " ".join(reap["reapable_vaults"])
    if st["replication"] >= 1 and reap_b > 0:
        lines.append(
            f"Eff. Free  : {format_human_bytes(st['effective_free_bytes'])} "
            f"({format_human_bytes(st['raw_free_bytes'])} raw free + "
            f"{format_human_bytes(reap_b)} reapable across {reap_files} files in {reap_vaults})"
        )
    elif st["replication"] < 0 and reap_b > 0:
        lines.append(
            f"Reapable   : {format_human_bytes(reap_b)} across {reap_files} files "
            "(reclaimable by REPLICATION>=1 vaults)"
        )
    if st["reap_warning"]:
        lines.append(f"WARNING    : {st['reap_warning']}")
    open_conflicts = int(st.get("open_conflicts", 0))
    if open_conflicts > 0:
        lines.append(
            f"Conflicts  : [CONFLICTS] {open_conflicts} open conflict(s) in {CONFLICT_DIR_NAME}/ "
            f"(run 'pelago conflicts list {st['vault']}')"
        )
    db_health = st.get("db_health")
    if isinstance(db_health, dict) and db_health.get("status") == "corrupt":
        detail = db_health.get("detail") or "state database corruption detected"
        lines.append(
            f"DB Health  : [DB-ERROR] corrupt ({detail}) — run 'pelago db repair {st['vault']}'"
        )
    ig = st.get("integrity_summary")
    if isinstance(ig, dict):
        tracked = int(ig.get("tracked_files", 0))
        overdue = int(ig.get("overdue_files", 0))
        if tracked == 0:
            lines.append("Integrity  : enabled (0 tracked files)")
        else:
            lines.append(f"Integrity  : {_format_integrity_summary_str(ig)}")
        if overdue > 0:
            age_s = format_duration(int(ig.get("oldest_unverified_age_seconds", 0)))
            lines.append(
                f"             [INTEGRITY-OVERDUE] {overdue} file(s) overdue "
                f"(oldest: {age_s})"
            )
        if ig.get("budget_deficit"):
            streak = int(ig.get("budget_deficit_streak", 0))
            req_b = format_human_bytes(int(ig.get("required_bytes_per_pass", 0)))
            got_b = format_human_bytes(int(ig.get("achieved_bytes_per_pass", 0)))
            lines.append(
                f"             [INTEGRITY-BUDGET] verification budget deficit "
                f"(streak={streak}, req={req_b}/pass, got={got_b}/pass)"
            )
    elif st.get("integrity_active") and isinstance(db_health, dict) and db_health.get("status") == "missing":
        lines.append("Integrity  : enabled (state db not yet initialized)")

    if st["seeds"]:
        lines.append(f"Seed Paths : {' '.join(st['seeds'])}")

    if st["mirrors"]:
        for idx, m in enumerate(st["mirrors"]):
            parts: list[str] = [str(m["state"]), str(m["scope"]), f"mode={m['mode']}"]
            if m["transient"]:
                parts.append("transient")
            if m["state"] == "ONLINE" and m["sync_status"] in (
                "DEGRADED-HOLD",
                "PARTIAL",
                "ERROR",
                "SYNCED",
            ):
                parts.append(str(m["sync_status"]))
            if m["sync_age_seconds"] is not None:
                parts.append(f"last: {format_duration(int(m['sync_age_seconds']))} ago")
                if m["stale"]:
                    parts.append("STALE")
            else:
                parts.append("never synced")
            if m["pending_units"] > 0:
                parts.append(
                    f"pending: {m['pending_units']} ({format_human_bytes(int(m['pending_bytes']))})"
                )
            if m["last_err"] and m["state"] != "OFFLINE":
                parts.append(str(m["last_err"]))
            if m["state"] == "SYNCING":
                parts.append("DO NOT DISCONNECT")
            elif (
                m["state"] == "ONLINE"
                and m["sync_status"] == "SYNCED"
                and m["pending_units"] == 0
            ):
                parts.append("safe to disconnect")
            badge = ", ".join(parts)
            prefix = "Mirrors    : " if idx == 0 else "             "
            lines.append(f"{prefix}{m['path']} [{badge}]")
    elif st["pool_mirrors_skipped"]:
        lines.append(
            "Mirrors    : skipped (pool mirrors default to REPLICATION>=1; set use_pool_mirror = \"true\" to opt in)"
        )

    if st["staging"]:
        for idx, s in enumerate(st["staging"]):
            warm_str = "on" if s["warm"] else "off"
            desc = (
                f"ttl={s['ttl_seconds']}s, warm={warm_str}, "
                f"hw={s['high_water_pct']}%/lw={s['low_water_pct']}%, "
                f"minfree={format_human_bytes(int(s['min_free_bytes']))}"
            )
            if s["warm"] and s["backfill_age_seconds"] > 0:
                desc += f", backfill={s['backfill_age_seconds']}s @ <={s['backfill_max_pct']}%"
            if s["warm"]:
                desc += (
                    f" | warm={s['warm_files']} ({format_human_bytes(int(s['warm_bytes']))}), "
                    f"pending={s['pending_files']} ({format_human_bytes(int(s['pending_bytes']))})"
                )
            prefix = "Staging    : " if idx == 0 else "             "
            lines.append(f"{prefix}{s['path']} ({desc})")
        lines.extend(st["zfs_tips"])
    elif st["pool_staging_skipped"]:
        lines.append(
            "Staging    : skipped (pool staging defaults to REPLICATION<=1; set use_pool_staging = \"true\" to opt in)"
        )

    if st["mounted"]:
        if st["mount_stats"] is not None:
            ms = st["mount_stats"]
            lines.append(
                f"Mount      : {st['mount']} ({format_human_bytes(ms['avail_bytes'])} free / "
                f"{format_human_bytes(ms['total_bytes'])} total, {ms['used_pct']:.1f}% used)"
            )
        lines.append(f"Active mergerfs branches: {st['active_branches']}")
    else:
        lines.append(f"{st['mount']} is NOT currently mounted.")

    lines.append("")
    lines.append(f"=== Per-Drive Breakdown ({st['disk_mount_base']}) ===")
    if not st["drives"]:
        lines.append(
            f"  (no disk mountpoints initialized yet — run 'sudo pelago setup {st['vault']}')"
        )
    else:
        for drv in st["drives"]:
            if drv["online"]:
                tot_b = int(drv["total_bytes"])
                av_b = int(drv["avail_bytes"])
                used_pct = ((tot_b - av_b) * 100 // tot_b) if tot_b > 0 else 0
                avail_str = (
                    f"{format_human_bytes(av_b)} free / "
                    f"{format_human_bytes(tot_b)} total ({used_pct}% used)"
                )
                d_reap = int(drv["reapable_bytes"])
                if st["replication"] >= 1 and d_reap > 0:
                    avail_str += (
                        f" | eff: {format_human_bytes(av_b + d_reap)} free "
                        f"(+{format_human_bytes(d_reap)} reapable)"
                    )
                lines.append(
                    f"  {drv['name']:<8}: ONLINE  | {format_human_bytes(int(drv['file_bytes'])):>10} "
                    f"({int(drv['file_count']):5d} files) | {avail_str}"
                )
            else:
                lines.append(f"  {drv['name']:<8}: OFFLINE (unmounted)")

    if st["migration_sources"]:
        lines.append("")
        lines.append("=== Migration Sources ===")
        for src in st["migration_sources"]:
            if src["present"]:
                lines.append(f"  {src['path']}: {src['eligible_units']} eligible unit(s)")
            else:
                lines.append(f"  {src['path']}: (not present)")

    rec = st["reconciler"]
    lines.append("")
    lines.append("=== Automatic Rebalancer ===")
    lines.append(
        f"  Timer ({rec['timer_unit']}): {rec['timer_state']} | "
        f"Service: {rec['service_state']} (threshold: {rec['threshold_gib']} GiB)"
    )
    lsil = rec["log_silence"]
    if lsil is not None and lsil["silenced"]:
        tag = lsil["tag"] or "UNCHANGED"
        lines.append(
            f"  Log status : silenced (unchanged in {tag}; "
            f"{lsil['suppressed_count']} suppressed pass(es))"
        )
    for x in rec["active_transfers"]:
        pct = (x["bytes_done"] * 100 // x["total_bytes"]) if x["total_bytes"] > 0 else 0
        lines.append(
            f"  Active transfer: [{x['kind']}] {x['src_label']} -> {x['dst_label']} "
            f"{x['rel_path']} ({pct}%, {format_human_bytes(x['bytes_done'])} / "
            f"{format_human_bytes(x['total_bytes'])})"
        )
    for orph in rec["orphan_transfers"]:
        lines.append(f"  Active transfer: {orph['path']}")
    for tl in rec["recent_log_tail"]:
        lines.append(f"  {tl}")

    if st["active_migration"]["running"]:
        lines.append("")
        lines.append("=== Active Migration ===")
        lines.append(
            f"Unit '{st['active_migration']['service_unit']}' is "
            f"{st['active_migration']['service_state']}."
        )

    return "\n".join(lines)


def run_status_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago status`."""
    vault_arg = vault_name or ""
    show_all = False
    use_json = json_output
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: pelago status [<vault> | --all] [--json]")
            return 0
        if arg in ("--all", "-a"):
            show_all = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("-"):
            print(f"Unknown option for status: {arg}", file=sys.stderr)
            return 1
        else:
            vault_arg = arg
        idx += 1

    active_backend = backend if backend is not None else get_backend()
    has_env_conf = bool(os.environ.get("PELAGO_CONF", "").strip())

    if (vault_arg or has_env_conf) and not show_all:
        try:
            st = collect_vault_status(vault_arg or None, backend=active_backend)
        except FileNotFoundError as exc:
            print(f"ERROR: Configuration file not found: {exc.filename or vault_arg}", file=sys.stderr)
            return 1
        except ConfigError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        if use_json:
            print(json.dumps(st, indent=2))
        else:
            print(_format_vault_status_text(st))
        return 0

    cdir = get_conf_dir()
    vaults = list_vaults(cdir)
    if not vaults:
        if use_json:
            print(json.dumps({"vaults": []}, indent=2))
        else:
            print(f"No Pelago vaults configured in {cdir}.")
            print(f"Available presets: {' '.join(list_presets())}")
            print("Initialize a vault with: sudo pelago init <vault> --preset <preset>")
        return 0

    statuses: list[dict[str, Any]] = []
    for idx_v, vname in enumerate(vaults):
        try:
            st = collect_vault_status(vname, backend=active_backend)
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        statuses.append(st)
        if not use_json:
            if idx_v > 0:
                print("\n" + "-" * 66)
            print(_format_vault_status_text(st))

    if use_json:
        print(json.dumps({"vaults": statuses}, indent=2))
    return 0


# --- Init ---


def _subst_placeholders(obj: Any, mapping: dict[str, str]) -> Any:
    if isinstance(obj, str):
        out = obj
        for k, v in mapping.items():
            out = out.replace(k, v)
        return out
    if isinstance(obj, list):
        return [_subst_placeholders(item, mapping) for item in obj]
    if isinstance(obj, dict):
        return {k: _subst_placeholders(v, mapping) for k, v in obj.items()}
    return obj


def _print_init_usage() -> None:
    print(
        """Usage: sudo pelago init <vault> [options]

Creates a multi-vault configuration file at /etc/pelago/vaults.d/<vault>.toml
from a workload preset.

Options:
  --preset <name>          Workload preset (default: general; see --list-presets)
  --pool <name>            Share backing drives from /etc/pelago/pools.d/<pool>.toml
  --mount <path>           Unified mergerfs mountpoint (default: /mnt/<vault>)
  --disks-base <path>      Per-disk mount base directory for auto-created pool
  --branch-subdir <path>   Subdirectory on each pool disk for this vault
  --user <username>        Vault owner user (default: invoking user)
  --strategy <name>        Balancing strategy (equal-free, equal-used-pct, equal-used, pack)
  --colocate-depth <N>     Override default colocate.depth (0, 1, 2, 3, ...)
  --replication <N>        Per-vault unit replication count (default: 1, >= -1; -1 = reapable)
  --priority <N>           Pool rebalance priority (default: 50; higher wins pool conflicts)
  --rebalance-scope <mode> Strategy conflict scope (auto, pool, vault, yield; default: auto)
  --force                  Overwrite existing <vault>.toml if present
  --list-presets           List installed presets and exit
  --help, -h               Show this help text"""
    )


def run_init_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
) -> int:
    """CLI entrypoint for `pelago init`."""
    vname = vault_name or ""
    preset = "general"
    custom_pool = ""
    custom_mount = ""
    custom_disks_base = ""
    custom_branch_subdir = ""
    custom_user = ""
    custom_strategy = ""
    custom_depth: int | None = None
    custom_replication: int | None = None
    custom_priority: int | None = None
    custom_scope = ""
    force = False

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            _print_init_usage()
            return 0
        if arg == "--list-presets":
            for p in list_presets():
                print(p)
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vname = argv[idx]
        elif arg in ("--preset", "-p"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a preset name.", file=sys.stderr)
                return 1
            idx += 1
            preset = argv[idx]
        elif arg == "--pool":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--pool' requires a pool name.", file=sys.stderr)
                return 1
            idx += 1
            custom_pool = argv[idx]
        elif arg in ("--mount", "-m"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a mount path.", file=sys.stderr)
                return 1
            idx += 1
            custom_mount = argv[idx]
        elif arg == "--disks-base":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--disks-base' requires a directory path.", file=sys.stderr)
                return 1
            idx += 1
            custom_disks_base = argv[idx]
        elif arg == "--branch-subdir":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--branch-subdir' requires a relative path.", file=sys.stderr)
                return 1
            idx += 1
            custom_branch_subdir = argv[idx]
        elif arg in ("--user", "-u"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a username.", file=sys.stderr)
                return 1
            idx += 1
            custom_user = argv[idx]
        elif arg in ("--strategy", "-s"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a strategy name.", file=sys.stderr)
                return 1
            idx += 1
            custom_strategy = argv[idx]
        elif arg == "--colocate-depth":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--colocate-depth' requires a depth integer.", file=sys.stderr)
                return 1
            idx += 1
            try:
                custom_depth = int(argv[idx])
                if custom_depth < 0:
                    raise ValueError
            except ValueError:
                print(
                    f"ERROR: --colocate-depth must be a non-negative integer (got '{argv[idx]}').",
                    file=sys.stderr,
                )
                return 1
        elif arg == "--replication":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--replication' requires an integer >= -1.", file=sys.stderr)
                return 1
            idx += 1
            try:
                custom_replication = int(argv[idx])
                if custom_replication < -1:
                    raise ValueError
            except ValueError:
                print(
                    f"ERROR: --replication must be an integer >= -1 (got '{argv[idx]}').",
                    file=sys.stderr,
                )
                return 1
        elif arg == "--priority":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--priority' requires a non-negative integer.", file=sys.stderr)
                return 1
            idx += 1
            try:
                custom_priority = int(argv[idx])
                if custom_priority < 0:
                    raise ValueError
            except ValueError:
                print(
                    f"ERROR: --priority must be a non-negative integer (got '{argv[idx]}').",
                    file=sys.stderr,
                )
                return 1
        elif arg == "--rebalance-scope":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(
                    "ERROR: Option '--rebalance-scope' requires a scope (auto, pool, vault, yield).",
                    file=sys.stderr,
                )
                return 1
            idx += 1
            custom_scope = argv[idx]
        elif arg in ("--force", "-f"):
            force = True
        elif arg.startswith("-"):
            print(f"Unknown option for init: {arg}", file=sys.stderr)
            _print_init_usage()
            return 1
        elif not vname:
            vname = arg
        else:
            print(f"Unexpected argument: {arg}", file=sys.stderr)
            _print_init_usage()
            return 1
        idx += 1

    if not vname:
        _print_init_usage()
        return 1

    try:
        validate_name(vname)
    except ValueError:
        print(
            f"ERROR: Invalid vault name '{vname}' (use letters, digits, '_' or '-').",
            file=sys.stderr,
        )
        return 1

    if custom_strategy:
        try:
            BalanceStrategy(custom_strategy)
        except ValueError:
            print(
                "ERROR: --strategy must be one of: equal-free, equal-used-pct, equal-used, pack "
                f"(got '{custom_strategy}').",
                file=sys.stderr,
            )
            return 1

    if custom_scope:
        try:
            RebalanceScope(custom_scope)
        except ValueError:
            print(
                "ERROR: --rebalance-scope must be one of: auto, pool, vault, yield "
                f"(got '{custom_scope}').",
                file=sys.stderr,
            )
            return 1

    preset_dir = get_share_dir() / "presets"
    preset_toml = preset_dir / f"{preset}.toml"
    preset_conf = preset_dir / f"{preset}.conf"
    if not preset_toml.is_file() and not preset_conf.is_file():
        print(
            f"ERROR: Unknown preset '{preset}' (not found at {preset_toml}).",
            file=sys.stderr,
        )
        print(f"Installed presets: {' '.join(list_presets())}", file=sys.stderr)
        return 1

    target_pool = custom_pool or vname
    try:
        validate_name(target_pool)
    except ValueError:
        print(
            f"ERROR: Invalid pool name '{target_pool}' (use letters, digits, '_' or '-').",
            file=sys.stderr,
        )
        return 1

    cdir = get_conf_dir()
    pdir = get_pool_dir()
    pool_toml_path = pdir / f"{target_pool}.toml"
    if custom_pool and not pool_toml_path.is_file():
        print(
            f"ERROR: Shared pool '{custom_pool}' not found at {pool_toml_path}.",
            file=sys.stderr,
        )
        print(f"Guidance: Create it first with 'sudo pelago pool init {custom_pool}'.", file=sys.stderr)
        return 1

    target_conf = cdir / f"{vname}.toml"
    if target_conf.exists() and not force:
        print(
            f"ERROR: {target_conf} already exists (pass --force to overwrite).",
            file=sys.stderr,
        )
        return 1

    if not simulate:
        try:
            cdir.mkdir(parents=True, exist_ok=True)
            pdir.mkdir(parents=True, exist_ok=True)
        except OSError:
            print(f"ERROR: Cannot write to {cdir}. Run with sudo:", file=sys.stderr)
            print(f"  sudo pelago init {vname} --preset {preset}", file=sys.stderr)
            return 1
        if not os.access(cdir, os.W_OK):
            print(f"ERROR: Cannot write to {cdir}. Run with sudo:", file=sys.stderr)
            print(f"  sudo pelago init {vname} --preset {preset}", file=sys.stderr)
            return 1

    v_user, v_group = _default_user_group(custom_user or None, None)
    v_mount = custom_mount or f"/mnt/{vname}"
    v_disks_base = custom_disks_base or f"/mnt/{target_pool}-disks"
    placeholders = {
        "@VAULT_NAME@": vname,
        "@VAULT_USER@": v_user,
        "@VAULT_GROUP@": v_group,
        "@VAULT_MOUNT@": v_mount,
        "@DISK_MOUNT_BASE@": v_disks_base,
    }

    try:
        raw_text = preset_toml.read_text(encoding="utf-8")
        raw_data = tomllib.loads(raw_text)
        data = _subst_placeholders(raw_data, placeholders)
        lbl_pref = str(data.get("disk_label_prefix") or f"pelago-{target_pool}-")
        raw_fs = str(data.get("filesystem") or "ext4").strip().lower()
        pool_fs = DiskFilesystem(raw_fs)
        raw_generic_mkfs = data.get("mkfs_args")
        if isinstance(raw_generic_mkfs, str):
            generic_mkfs_tuple = tuple(shlex.split(raw_generic_mkfs))
        elif isinstance(raw_generic_mkfs, list):
            generic_mkfs_tuple = tuple(str(x) for x in raw_generic_mkfs)
        else:
            generic_mkfs_tuple = ()
        raw_mkfs = data.get("ext4_mkfs_args", ["-m", "0"])
        if isinstance(raw_mkfs, str):
            mkfs_tuple = tuple(raw_mkfs.split()) or ("-m", "0")
        elif isinstance(raw_mkfs, list):
            mkfs_tuple = tuple(str(x) for x in raw_mkfs) or ("-m", "0")
        else:
            mkfs_tuple = ("-m", "0")

        for phys_key in (
            "disk_mount_base",
            "disk_label_prefix",
            "filesystem",
            "mkfs_args",
            "ext4_mkfs_args",
            "disks",
        ):
            data.pop(phys_key, None)

        data["name"] = vname
        data["pool"] = target_pool
        data["user"] = v_user
        data["group"] = v_group
        data["mount"] = v_mount
        if custom_branch_subdir:
            data["branch_subdir"] = custom_branch_subdir
        elif custom_pool:
            data["branch_subdir"] = vname

        if custom_strategy:
            data.setdefault("storage", {})["balance_strategy"] = custom_strategy
        if custom_replication is not None:
            data.setdefault("storage", {})["replication"] = custom_replication
        if custom_depth is not None:
            data.setdefault("colocate", {})["depth"] = custom_depth
        if custom_priority is not None:
            data.setdefault("rebalance", {})["priority"] = custom_priority
        if custom_scope:
            data.setdefault("rebalance", {})["scope"] = custom_scope

        if custom_pool:
            pool_cfg = load_pool_config(custom_pool, pool_dir=pdir)
        elif pool_toml_path.is_file() and not force:
            pool_cfg = load_pool_config(target_pool, pool_dir=pdir)
        else:
            pool_cfg = PoolConfig(
                name=target_pool,
                disk_mount_base=normalize_abs_path(v_disks_base, label="disks-base"),
                disk_label_prefix=lbl_pref,
                ext4_mkfs_args=mkfs_tuple,
                filesystem=pool_fs,
                mkfs_args=generic_mkfs_tuple,
                conf_path=str(pool_toml_path),
            )

        vault_cfg = _vault_from_dict(
            data,
            default_name=vname,
            conf_path=str(target_conf),
            pools={pool_cfg.name: pool_cfg},
            pool_dir=pdir,
            conf_dir=cdir,
            check_siblings=True,
        )
    except (ConfigError, FileNotFoundError, tomllib.TOMLDecodeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if simulate:
        if not custom_pool and (not pool_toml_path.is_file() or force):
            print(
                f"[SIMULATE] Would create pool configuration: {pool_toml_path} "
                f"(disk_mount_base={v_disks_base})"
            )
        print(
            f"[SIMULATE] Would create vault configuration: {target_conf} "
            f"(preset={preset}, pool={target_pool}, mount={v_mount}, user={v_user}:{v_group})"
        )
        return 0

    if not custom_pool and (not pool_toml_path.is_file() or force):
        save_pool_config(pool_cfg, path=pool_toml_path)
    save_vault_config(vault_cfg, path=target_conf)

    print(f"Created vault configuration: {target_conf} (preset: {preset}, pool: {target_pool})")
    print("Next steps:")
    if not custom_pool:
        print(f"  1. Edit {pool_toml_path} and populate [[disks]] entries")
        print(f"  2. Run: sudo pelago setup {vname}")
    else:
        print(f"  1. Ensure pool '{custom_pool}' drives are mounted (sudo pelago pool setup {custom_pool})")
        print(f"  2. Run: sudo pelago setup {vname}")
    return 0


# --- Hot-add / Hot-remove ---


def _parse_hotplug_args(action: str, argv: Sequence[str], *, vault_name: str | None) -> tuple[int, str, str]:
    hot_vault = vault_name or ""
    pos: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(f"Usage: sudo pelago {action} [<vault>] <disk01|disk02|...>")
            return 2, "", ""
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1, "", ""
            idx += 1
            hot_vault = argv[idx]
        elif arg.startswith("-"):
            print(f"Unknown option: {arg}", file=sys.stderr)
            return 1, "", ""
        else:
            pos.append(arg)
        idx += 1

    if len(pos) == 2:
        if hot_vault:
            print(f"Usage: sudo pelago {action} [<vault>] <disk01|disk02|...>", file=sys.stderr)
            return 1, "", ""
        hot_vault, raw_disk = pos
    elif len(pos) == 1:
        raw_disk = pos[0]
    else:
        print(f"Usage: sudo pelago {action} [<vault>] <disk01|disk02|...>", file=sys.stderr)
        return 1, "", ""

    disk = _validate_disk_arg(raw_disk)
    if disk is None:
        return 1, "", ""
    return 0, hot_vault, disk


def _lock_if_empty_unmounted(mount_dir: str, backend: SystemBackend) -> None:
    """Restore immutable bit (+i) on an empty, unmounted disk mountpoint (fallback 0555)."""
    if not backend.is_mounted(mount_dir) and os.path.isdir(mount_dir) and not any(os.scandir(mount_dir)):
        res = backend.run_command(["chattr", "+i", mount_dir])
        if res.returncode != 0:
            with suppress(OSError):
                os.chmod(mount_dir, 0o555)


def _hot_remove_vault_disk(
    vcfg: VaultConfig,
    disk: str,
    *,
    simulate: bool,
    backend: SystemBackend,
) -> int:
    disks = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    d_spec = _find_disk_spec_for_slot(disks, disk[4:])
    mount_dir = (
        resolve_disk_mount_path(d_spec, vcfg.disk_mount_base)
        if d_spec is not None
        else os.path.join(vcfg.disk_mount_base, disk)
    )
    branch = os.path.join(mount_dir, vcfg.branch_subdir)
    if _is_vault_mounted(vcfg.mount, backend):
        cur = _get_live_mergerfs_branches(vcfg.mount, backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if branch.rstrip("/") in cur_paths:
            if simulate:
                print(f"[SIMULATE] Would remove branch {branch} live from {vcfg.mount}")
            else:
                print(f"Removing branch {branch} live from {vcfg.mount}...")
                backend.setxattr(
                    os.path.join(vcfg.mount, ".mergerfs"),
                    "user.mergerfs.branches",
                    f"-{branch}",
                )

    if d_spec is not None and not d_spec.managed:
        if simulate:
            print(
                f"[SIMULATE] Unmanaged disk {disk} ({mount_dir}): would leave external mount mounted."
            )
        else:
            print(f"Unmanaged disk {disk} detached from '{vcfg.name}' (external mount left intact).")
        return 0

    still_in_use_by: list[str] = []
    if vcfg.pool:
        for sib in _load_pool_vault_configs(vcfg.pool):
            if sib.name == vcfg.name:
                continue
            if _is_vault_mounted(sib.mount, backend):
                sib_branches = _get_live_mergerfs_branches(sib.mount, backend)
                sib_paths = [item.split("=", 1)[0].rstrip("/") for item in sib_branches.split(":") if item]
                if any(p.startswith(mount_dir.rstrip("/") + "/") for p in sib_paths):
                    still_in_use_by.append(sib.name)

    if still_in_use_by:
        print(f"Detached vault '{vcfg.name}' from {disk}.")
        print(
            f"Note: {mount_dir} remains mounted because sibling vault(s) "
            f"[{' '.join(still_in_use_by)}] still use it."
        )
        print("To unmount and physically remove this disk across all vaults, run:")
        print(f"  sudo pelago pool hot-remove {vcfg.pool} {disk}")
        return 0

    unit = systemd_escape_mount(mount_dir)
    if simulate:
        print(f"[SIMULATE] Would stop {unit} / unmount {mount_dir} and mark immutable if empty.")
        return 0

    res = backend.systemctl(["stop", unit])
    if res.returncode != 0:
        backend.run_command(["umount", "-l", mount_dir])
    _lock_if_empty_unmounted(mount_dir, backend)
    print(f"Disk {disk} safely detached from '{vcfg.name}' and unmounted.")
    return 0


def _hot_add_vault_disk(
    vcfg: VaultConfig,
    disk: str,
    *,
    simulate: bool,
    backend: SystemBackend,
) -> int:
    disks = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    d_spec = _find_disk_spec_for_slot(disks, disk[4:])
    mount_dir = (
        resolve_disk_mount_path(d_spec, vcfg.disk_mount_base)
        if d_spec is not None
        else os.path.join(vcfg.disk_mount_base, disk)
    )
    is_managed = True if d_spec is None else d_spec.managed
    branch = os.path.join(mount_dir, vcfg.branch_subdir)
    unit = systemd_escape_mount(mount_dir)
    if simulate:
        if is_managed:
            print(
                f"[SIMULATE] Would start {unit} (mount {mount_dir}), ensure {branch} "
                f"({vcfg.user}:{vcfg.group}), attach +>{branch} to {vcfg.mount}, and sync spanning dirs."
            )
        else:
            print(
                f"[SIMULATE] Would verify unmanaged mount {mount_dir}, ensure {branch} "
                f"({vcfg.user}:{vcfg.group}), attach +>{branch} to {vcfg.mount}, and sync spanning dirs."
            )
        return 0

    if is_managed:
        backend.systemctl(["start", unit], check=True)
    if not backend.is_test_mode and not backend.is_mounted(mount_dir):
        print(
            f"ERROR: {mount_dir} is not mounted; refusing to attach unmounted directory to {vcfg.mount}.",
            file=sys.stderr,
        )
        return 1

    backend.mkdir(branch, mode=0o775, parents=True, exist_ok=True)
    if os.geteuid() == 0:
        try:
            uid = pwd.getpwnam(vcfg.user).pw_uid
            gid = grp.getgrnam(vcfg.group).gr_gid
            if is_managed and not vcfg.pool:
                os.chown(mount_dir, uid, gid)
            os.chown(branch, uid, gid)
        except KeyError:
            pass
    os.chmod(branch, 0o775)

    if _is_vault_mounted(vcfg.mount, backend):
        cur = _get_live_mergerfs_branches(vcfg.mount, backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if branch.rstrip("/") not in cur_paths:
            print(f"Adding branch {branch} live to {vcfg.mount}...")
            backend.setxattr(
                os.path.join(vcfg.mount, ".mergerfs"),
                "user.mergerfs.branches",
                f"+>{branch}",
            )
        else:
            print(f"Branch {branch} is already attached to {vcfg.mount}.")

    sync_spanning_dirs(vcfg, backend=backend)
    print(f"Disk {disk} online in '{vcfg.name}'!")
    return 0


def run_hot_remove_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago hot-remove`."""
    rc, hot_vault, disk = _parse_hotplug_args("hot-remove", argv, vault_name=vault_name)
    if rc == 2:
        return 0
    if rc != 0:
        return rc

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate
    if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
        print("ERROR: Please run hot-remove with sudo.", file=sys.stderr)
        return 1

    try:
        vcfg = load_vault_config(hot_vault or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return _hot_remove_vault_disk(vcfg, disk, simulate=is_sim, backend=active_backend)


def run_hot_add_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago hot-add`."""
    rc, hot_vault, disk = _parse_hotplug_args("hot-add", argv, vault_name=vault_name)
    if rc == 2:
        return 0
    if rc != 0:
        return rc

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate
    if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
        print("ERROR: Please run hot-add with sudo.", file=sys.stderr)
        return 1

    try:
        vcfg = load_vault_config(hot_vault or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return _hot_add_vault_disk(vcfg, disk, simulate=is_sim, backend=active_backend)


# --- Pool Commands ---


def _print_pool_usage() -> None:
    print(
        """Usage: pelago pool <subcommand> [args]

Manage shared physical backing-drive pools (/etc/pelago/pools.d/<pool>.toml):
  status [<pool> | --all] [--json] Show physical drives, mounts, and attached vaults
  init <pool> [options]             Create /etc/pelago/pools.d/<pool>.toml
  setup [<pool>]                    Format & mount pool drives (root:root 0755)
  reconcile [<pool>] [options]      Run priority-ordered pool reconciliation pass
  hot-add <pool> <diskXX>           Mount diskXX and attach branches to all vaults in <pool>
  hot-remove <pool> <diskXX>        Detach diskXX from all vaults in <pool> and unmount
  cordon <pool> <diskXX>            Mark diskXX =NC (no new writes; excluded from replicas)
  uncordon <pool> <diskXX>          Restore diskXX to =RW (prunes excess replicas)
  drain <pool> <diskXX>             Mark diskXX =RO and evacuate REPLICATION>=1 vaults
  remove-disk <pool> <diskXX> [--skip-drain]
                                    Non-blocking drain, unmount, and permanent pool removal
  stage-add <pool> <path> [--ttl <dur>] [--min-free <size>] [--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]
                                    Attach or update a fast pool-wide staging path
  stage-remove <pool> <path> [--skip-flush]
                                    Flush and detach a pool-wide staging path
  mirror-add <pool> <path> [options]
                                    Attach a pool-wide outbound mirror
  mirror-remove <pool> <path>       Detach a pool-wide outbound mirror without modifying files
  import <vault> [<pool>]           Migrate standalone vault config to use pool"""
    )


def collect_pool_status(
    pool_name_or_path: str | Path | None = None,
    *,
    backend: SystemBackend | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    state_dir: Path | None = None,
) -> dict[str, Any]:
    """Collect structured status metadata for a Pelago shared disk pool."""
    active_backend = backend if backend is not None else get_backend()
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    sdir = state_dir if state_dir is not None else get_state_dir()

    pcfg = load_pool_config(pool_name_or_path, pool_dir=pdir)
    pool_vaults = _load_pool_vault_configs(pcfg.name, conf_dir=cdir, pool_dir=pdir)
    reap_info: dict[str, Any] = {
        "total_bytes": 0,
        "by_disk": {},
        "reapable_vaults": [],
        "total_files": 0,
    }
    reap_vaults = [v for v in pool_vaults if v.storage.replication < 0]
    if reap_vaults:
        snap = _scan_pool_snapshot_isolated(
            pcfg, reap_vaults, active_backend, pool_name=pcfg.name, primary_vault=None
        )
        reap_info, _ = _pool_reap_stats_summary(pcfg.name, reap_vaults, snap)

    reap_warning = ""
    try:
        with PoolStateDB(pcfg.name, state_dir=sdir, readonly=True) as pdb:
            cnt = pdb.count_reap_events()
            if cnt > 0:
                tot_b = pdb.total_reaped_bytes()
                last_ev = pdb.last_reap_event()
                last_ts = (
                    datetime.fromtimestamp(last_ev.timestamp).strftime("%Y-%m-%d %H:%M:%S")
                    if last_ev is not None
                    else ""
                )
                reap_warning = (
                    f"Autonomous reap has reclaimed {cnt} unit(s) ({format_bytes(tot_b)}) "
                    f"in pool '{pcfg.name}' (last: {last_ts}; db: {pdb.db_path})"
                )
    except sqlite3.DatabaseError as exc:
        reap_warning = f"[DB-ERROR] Pool state DB '{pcfg.name}' error: {exc}"

    raw_free_total = 0
    disks_out: list[dict[str, Any]] = []
    reap_by_disk: dict[str, int] = reap_info["by_disk"]
    for d in pcfg.disks:
        mdir = resolve_disk_mount_path(d, pcfg.disk_mount_base)
        online = active_backend.is_mounted(mdir)
        dev_disp = os.path.basename(d.device) if d.device else f"unmanaged: {safe_display(mdir)}"
        if online:
            try:
                dfs = active_backend.statvfs_info(mdir)
                tot_b, av_b = dfs.total_bytes, dfs.avail_bytes
            except OSError:
                tot_b, av_b = 0, 0
            raw_free_total += av_b
            d_reap = reap_by_disk.get(mdir, 0)
            d_fs = (
                resolve_disk_filesystem(d, pcfg.filesystem).value
                if d.managed
                else (active_backend.get_fstype(mdir) or "unmanaged")
            )
            disks_out.append(
                {
                    "slot": d.slot,
                    "name": f"disk{d.slot}",
                    "device": d.device,
                    "device_name": dev_disp,
                    "state": d.state.value,
                    "managed": d.managed,
                    "filesystem": d_fs,
                    "mount_path": safe_display(mdir),
                    "online": True,
                    "total_bytes": tot_b,
                    "avail_bytes": av_b,
                    "reapable_bytes": d_reap,
                }
            )
        else:
            d_fs = (
                resolve_disk_filesystem(d, pcfg.filesystem).value
                if d.managed
                else "unmanaged"
            )
            disks_out.append(
                {
                    "slot": d.slot,
                    "name": f"disk{d.slot}",
                    "device": d.device,
                    "device_name": dev_disp,
                    "state": d.state.value,
                    "managed": d.managed,
                    "filesystem": d_fs,
                    "mount_path": safe_display(mdir),
                    "online": False,
                }
            )

    staging_out: list[dict[str, Any]] = []
    zfs_tips: list[str] = []
    for st in pcfg.staging:
        entry: dict[str, Any] = {
            "path": safe_display(st.path),
            "ttl": st.ttl_raw or format_duration(st.ttl_seconds),
            "min_free": st.min_free_raw,
            "high_water_pct": st.high_water_pct,
            "low_water_pct": st.low_water_pct,
            "backfill_age": st.backfill_age_raw,
            "backfill_max_pct": st.backfill_max_pct,
            "total_bytes": 0,
            "avail_bytes": 0,
        }
        if os.path.isdir(st.path):
            try:
                dfs = active_backend.statvfs_info(st.path, fallback_root=st.path)
                entry["total_bytes"] = dfs.total_bytes
                entry["avail_bytes"] = dfs.avail_bytes
            except OSError:
                pass
            zfs_tips.extend(check_staging_zfs_tuning(st.path, backend=active_backend))
        staging_out.append(entry)

    mirrors_out: list[dict[str, Any]] = []
    for mr in pcfg.mirrors:
        m_st = verify_mirror_target(
            mr.path, mr.path, mr.mirror_id, mr.require_mount, backend=active_backend
        )
        m_entry: dict[str, Any] = {
            "path": safe_display(mr.path),
            "mode": mr.mode.value,
            "transient": mr.transient,
            "state": m_st,
            "total_bytes": 0,
            "avail_bytes": 0,
        }
        if m_st == "ONLINE":
            try:
                dfs = active_backend.statvfs_info(mr.path)
                m_entry["total_bytes"] = dfs.total_bytes
                m_entry["avail_bytes"] = dfs.avail_bytes
            except OSError:
                pass
        mirrors_out.append(m_entry)

    open_conflicts_total = 0
    open_conflicts_by_vault: dict[str, int] = {}
    db_health_by_vault: dict[str, dict[str, Any]] = {}
    db_errors: list[str] = []
    integrity_by_vault: dict[str, dict[str, Any]] = {}
    integrity_active_vaults: list[str] = []
    for pv in pool_vaults:
        if pv.integrity_active:
            integrity_active_vaults.append(pv.name)
        pv_health, pv_integrity = _collect_vault_db_and_integrity(
            pv,
            backend=active_backend,
            state_dir=state_dir,
        )
        vcnt = 0
        if pv_health["status"] == "ok":
            try:
                with VaultStateDB(pv.name, state_dir=sdir, readonly=True) as vdb:
                    vcnt = vdb.count_open_conflicts()
            except sqlite3.DatabaseError as exc:
                pv_health["status"] = "corrupt"
                pv_health["detail"] = str(exc)
                pv_integrity = None
                vcnt = 0
        db_health_by_vault[pv.name] = pv_health
        if pv_health["status"] == "corrupt":
            db_errors.append(pv.name)
        if pv_integrity is not None:
            integrity_by_vault[pv.name] = pv_integrity
        if vcnt > 0:
            open_conflicts_by_vault[pv.name] = vcnt
            open_conflicts_total += vcnt

    pool_integrity_summary = _aggregate_pool_integrity(integrity_by_vault, integrity_active_vaults)

    return {
        "pool": pcfg.name,
        "disk_mount_base": safe_display(pcfg.disk_mount_base),
        "conf_path": safe_display(pcfg.conf_path),
        "disk_label_prefix": pcfg.disk_label_prefix,
        "vaults": [v.name for v in pool_vaults],
        "raw_free_bytes": raw_free_total,
        "effective_free_bytes": raw_free_total + int(reap_info["total_bytes"]),
        "reapable": reap_info,
        "reap_warning": reap_warning,
        "open_conflicts": open_conflicts_total,
        "open_conflicts_by_vault": open_conflicts_by_vault,
        "db_health": db_health_by_vault,
        "db_errors": db_errors,
        "integrity_by_vault": integrity_by_vault,
        "integrity_summary": pool_integrity_summary,
        "staging": staging_out,
        "zfs_tips": zfs_tips,
        "mirrors": mirrors_out,
        "disks": disks_out,
    }


def _aggregate_pool_integrity(
    integrity_by_vault: Mapping[str, Mapping[str, Any]],
    active_vaults: Sequence[str],
) -> dict[str, Any] | None:
    if not active_vaults and not integrity_by_vault:
        return None
    tracked = 0
    baselined = 0
    unbaselined = 0
    total_b = 0
    baselined_b = 0
    verified = 0
    overdue = 0
    overdue_vaults: list[str] = []
    deficit_vaults: list[str] = []
    for vn in sorted(integrity_by_vault):
        ig = integrity_by_vault[vn]
        tracked += int(ig.get("tracked_files", 0))
        baselined += int(ig.get("baselined_files", 0))
        unbaselined += int(ig.get("unbaselined_files", 0))
        total_b += int(ig.get("total_bytes", 0))
        baselined_b += int(ig.get("baselined_bytes", 0))
        verified += int(ig.get("verified_within_deadline", 0))
        ov = int(ig.get("overdue_files", 0))
        overdue += ov
        if ov > 0:
            overdue_vaults.append(vn)
        if ig.get("budget_deficit"):
            deficit_vaults.append(vn)
    return {
        "active_vaults": list(active_vaults),
        "tracked_files": tracked,
        "baselined_files": baselined,
        "unbaselined_files": unbaselined,
        "total_bytes": total_b,
        "baselined_bytes": baselined_b,
        "verified_within_deadline": verified,
        "overdue_files": overdue,
        "overdue_vaults": overdue_vaults,
        "budget_deficit": bool(deficit_vaults),
        "budget_deficit_vaults": deficit_vaults,
    }


def _format_pool_status_text(st: dict[str, Any]) -> str:
    lines: list[str] = [
        f"=== Pelago Pool: {st['pool']} ({st['disk_mount_base']}) ===",
        f"Config     : {st['conf_path']}",
        f"Label Pref : {st['disk_label_prefix']}",
        f"Vaults     : {' '.join(st['vaults']) if st['vaults'] else '(none)'}",
    ]
    reap = st["reapable"]
    if reap["total_bytes"] > 0 and st["disks"]:
        lines.append(
            f"Eff. Free  : {format_human_bytes(st['effective_free_bytes'])} "
            f"({format_human_bytes(st['raw_free_bytes'])} raw free + "
            f"{format_human_bytes(reap['total_bytes'])} reapable across {reap['total_files']} "
            f"files in {' '.join(reap['reapable_vaults'])})"
        )
    for idx, s in enumerate(st["staging"]):
        tags = [f"ttl={s['ttl']}"]
        if s["min_free"]:
            tags.append(f"minfree={s['min_free']}")
        if s["high_water_pct"] is not None:
            tags.append(f"hw={s['high_water_pct']}%")
        if s["low_water_pct"] is not None:
            tags.append(f"lw={s['low_water_pct']}%")
        if s["backfill_age"]:
            tags.append(f"backfill={s['backfill_age']}")
        if s["backfill_max_pct"] is not None:
            tags.append(f"backfillpct={s['backfill_max_pct']}%")
        if s["total_bytes"] > 0:
            tags.append(
                f"{format_human_bytes(s['avail_bytes'])} free / {format_human_bytes(s['total_bytes'])} total"
            )
        prefix = "Staging    : " if idx == 0 else "             "
        lines.append(f"{prefix}{s['path']} [{', '.join(tags)}]")
    lines.extend(st["zfs_tips"])

    for idx, m in enumerate(st["mirrors"]):
        tags = [str(m["state"]), f"mode={m['mode']}"]
        if m["transient"]:
            tags.append("transient")
        if m["state"] == "ONLINE" and m["total_bytes"] > 0:
            tags.append(
                f"{format_human_bytes(m['avail_bytes'])} free / {format_human_bytes(m['total_bytes'])} total"
            )
        prefix = "Mirrors    : " if idx == 0 else "             "
        lines.append(f"{prefix}{m['path']} [{', '.join(tags)}]")

    if st["reap_warning"]:
        lines.append(f"WARNING    : {st['reap_warning']}")
    open_conflicts = int(st.get("open_conflicts", 0))
    if open_conflicts > 0:
        by_v: dict[str, int] = st.get("open_conflicts_by_vault", {})
        if len(by_v) == 1:
            v_only = next(iter(by_v))
            hint = f"pelago conflicts list {v_only}"
        else:
            hint = "pelago conflicts list --all"
        detail = ", ".join(f"{vn}:{cnt}" for vn, cnt in sorted(by_v.items()))
        detail_str = f"{detail}; " if detail else ""
        lines.append(
            f"Conflicts  : [CONFLICTS] {open_conflicts} open conflict(s) "
            f"({detail_str}run '{hint}')"
        )
    db_errors = st.get("db_errors")
    if isinstance(db_errors, list):
        db_health_map = st.get("db_health") or {}
        for vn in db_errors:
            dh = db_health_map.get(vn, {})
            detail = dh.get("detail") or "state database corruption detected"
            lines.append(
                f"DB Health  : [DB-ERROR] {vn}: {detail} (run 'pelago db repair {vn}')"
            )
    ig = st.get("integrity_summary")
    if isinstance(ig, dict):
        tracked = int(ig.get("tracked_files", 0))
        overdue = int(ig.get("overdue_files", 0))
        ig_by_v = st.get("integrity_by_vault") or {}
        if tracked > 0:
            lines.append(f"Integrity  : {_format_integrity_summary_str(ig)}")
        elif ig.get("active_vaults") and ig_by_v:
            lines.append(
                f"Integrity  : enabled across {len(ig_by_v)} vault(s) (0 tracked files)"
            )
        if overdue > 0:
            ov_vaults = ig.get("overdue_vaults") or []
            ov_detail = ", ".join(
                f"{vn}:{int(ig_by_v[vn]['overdue_files'])}"
                for vn in ov_vaults
                if vn in ig_by_v
            )
            ov_suffix = f" ({ov_detail})" if ov_detail else ""
            lines.append(
                f"             [INTEGRITY-OVERDUE] {overdue} file(s) overdue{ov_suffix}"
            )
        if ig.get("budget_deficit"):
            def_vaults = ig.get("budget_deficit_vaults") or []
            def_suffix = f" ({', '.join(def_vaults)})" if def_vaults else ""
            lines.append(
                f"             [INTEGRITY-BUDGET] verification behind deadline budget{def_suffix}"
            )

    if not st["disks"]:
        lines.append("Disks      : (none configured)")
    else:
        for d in st["disks"]:
            if d["online"]:
                state_tag = {
                    "cordoned": "CORDONED (=NC)",
                    "drained": "DRAINING (=RO)",
                    "removing": "REMOVING (=RO)",
                }.get(d["state"], "ONLINE  ")
                tot_b = int(d["total_bytes"])
                av_b = int(d["avail_bytes"])
                pct = ((tot_b - av_b) * 100 // tot_b) if tot_b > 0 else 0
                avail_s = (
                    f"{format_human_bytes(av_b)} free / "
                    f"{format_human_bytes(tot_b)} total ({pct}% used)"
                )
                d_reap = int(d["reapable_bytes"])
                if d_reap > 0:
                    avail_s += (
                        f" | eff: {format_human_bytes(av_b + d_reap)} free "
                        f"(+{format_human_bytes(d_reap)} reapable)"
                    )
                line_s = f"{state_tag} | {avail_s}"
            else:
                line_s = "OFFLINE (unmounted)"
            lines.append(f"  disk{d['slot']:<4} : {line_s} ({d['device_name']})")
    return "\n".join(lines)


def _pool_status_cmd(
    argv: Sequence[str], *, json_output: bool, backend: SystemBackend
) -> int:
    pool_arg = ""
    show_all = False
    use_json = json_output
    for arg in argv:
        if arg in ("-h", "--help"):
            print("Usage: pelago pool status [<pool> | --all] [--json]")
            return 0
        if arg in ("--all", "-a"):
            show_all = True
        elif arg == "--json":
            use_json = True
        elif arg.startswith("-"):
            print(f"Unknown option for pool status: {arg}", file=sys.stderr)
            return 1
        else:
            pool_arg = arg

    if pool_arg and not show_all:
        try:
            st = collect_pool_status(pool_arg, backend=backend)
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        if use_json:
            print(json.dumps(st, indent=2))
        else:
            print(_format_pool_status_text(st))
        return 0

    pdir = get_pool_dir()
    pools = list_pools(pdir)
    if not pools:
        if use_json:
            print(json.dumps({"pools": []}, indent=2))
        else:
            print(f"No Pelago pools configured in {pdir}.")
        return 0

    statuses: list[dict[str, Any]] = []
    for idx, pname in enumerate(pools):
        try:
            st = collect_pool_status(pname, backend=backend)
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        statuses.append(st)
        if not use_json:
            if idx > 0:
                print()
            print(_format_pool_status_text(st))
    if use_json:
        print(json.dumps({"pools": statuses}, indent=2))
    return 0


def _pool_init_cmd(argv: Sequence[str], *, simulate: bool) -> int:
    pname = ""
    dbase = ""
    lpref = ""
    eargs = ""
    margs = ""
    fs_raw = "ext4"
    force = False
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(
                "Usage: sudo pelago pool init <pool> [--disks-base <path>] "
                "[--label-prefix <pref>] [--filesystem ext4|xfs] [--mkfs-args <args>] "
                "[--ext4-args <args>] [--force]"
            )
            return 0
        if arg == "--disks-base":
            if idx + 1 >= len(argv):
                print("ERROR: --disks-base requires a path.", file=sys.stderr)
                return 1
            idx += 1
            dbase = argv[idx]
        elif arg == "--label-prefix":
            if idx + 1 >= len(argv):
                print("ERROR: --label-prefix requires a prefix.", file=sys.stderr)
                return 1
            idx += 1
            lpref = argv[idx]
        elif arg in ("--filesystem", "--fs"):
            if idx + 1 >= len(argv):
                print(f"ERROR: {arg} requires a filesystem (ext4 or xfs).", file=sys.stderr)
                return 1
            idx += 1
            fs_raw = argv[idx].strip().lower()
        elif arg.startswith("--filesystem="):
            fs_raw = arg.split("=", 1)[1].strip().lower()
        elif arg == "--mkfs-args":
            if idx + 1 >= len(argv):
                print("ERROR: --mkfs-args requires args.", file=sys.stderr)
                return 1
            idx += 1
            margs = argv[idx]
        elif arg == "--ext4-args":
            if idx + 1 >= len(argv):
                print("ERROR: --ext4-args requires args.", file=sys.stderr)
                return 1
            idx += 1
            eargs = argv[idx]
        elif arg in ("--force", "-f"):
            force = True
        elif arg.startswith("-"):
            print(f"Unknown option: {arg}", file=sys.stderr)
            return 1
        else:
            pname = arg
        idx += 1

    if not pname:
        _print_pool_usage()
        return 1
    try:
        validate_name(pname)
    except ValueError:
        print(f"ERROR: Invalid pool name '{pname}'.", file=sys.stderr)
        return 1
    try:
        eff_fs = DiskFilesystem(fs_raw)
    except ValueError:
        print(f"ERROR: Invalid filesystem '{fs_raw}' (expected ext4 or xfs).", file=sys.stderr)
        return 1
    if eff_fs == DiskFilesystem.XFS and eargs:
        print("ERROR: --ext4-args cannot be combined with --filesystem xfs (use --mkfs-args).", file=sys.stderr)
        return 1

    pdir = get_pool_dir()
    pconf = pdir / f"{pname}.toml"
    if pconf.exists() and not force:
        print(f"ERROR: {pconf} already exists (pass --force to overwrite).", file=sys.stderr)
        return 1

    eff_base = dbase or f"/mnt/{pname}-disks"
    eff_pref = lpref or f"pelago-{pname}-"
    eff_generic_mkfs = tuple(shlex.split(margs)) if margs else ()
    if eff_fs == DiskFilesystem.XFS:
        eff_ext4 = ("-m", "0")
    else:
        if eargs:
            eff_ext4 = tuple(shlex.split(eargs)) or ("-m", "0")
        elif eff_generic_mkfs:
            eff_ext4 = eff_generic_mkfs
        else:
            eff_ext4 = ("-m", "0")

    if simulate:
        print(
            f"[SIMULATE] Would create pool configuration: {pconf} "
            f"(disk_mount_base={eff_base}, disk_label_prefix={eff_pref}, "
            f"filesystem={eff_fs.value}, mkfs_args={eff_generic_mkfs or eff_ext4!r})"
        )
        return 0

    try:
        pcfg = PoolConfig(
            name=pname,
            disk_mount_base=normalize_abs_path(eff_base, label="disks-base"),
            disk_label_prefix=eff_pref,
            ext4_mkfs_args=eff_ext4,
            filesystem=eff_fs,
            mkfs_args=eff_generic_mkfs,
            conf_path=str(pconf),
        )
        save_pool_config(pcfg, path=pconf)
    except (ConfigError, OSError) as exc:
        print(f"ERROR: Cannot create {pconf}: {exc}", file=sys.stderr)
        return 1

    print(f"Created pool configuration: {pconf}")
    print(
        f"Next: add [[disks]] to {pconf}, run 'sudo pelago pool setup {pname}', "
        f"then 'sudo pelago init <vault> --pool {pname}'."
    )
    return 0


def _pool_import_cmd(argv: Sequence[str], *, simulate: bool) -> int:
    quiet = False
    vname = ""
    pname = ""
    for arg in argv:
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago pool import <vault> [<pool>] [--quiet]")
            return 0
        if arg in ("--quiet", "-q"):
            quiet = True
        elif arg.startswith("-"):
            print(f"Unknown option: {arg}", file=sys.stderr)
            return 1
        elif not vname:
            vname = arg
        else:
            pname = arg

    if not vname:
        print("Usage: sudo pelago pool import <vault> [<pool>]", file=sys.stderr)
        return 1

    cdir = get_conf_dir()
    pdir = get_pool_dir()
    v_toml = cdir / f"{vname}.toml"
    v_conf = cdir / f"{vname}.conf"

    if not v_toml.is_file() and v_conf.is_file():
        res = migrate_conf_file(v_conf, dry_run=simulate, quiet=True, conf_dir=cdir, pool_dir=pdir)
        if simulate:
            target_pool = pname or vname
            print(
                f"[SIMULATE] Would migrate '{vname}' -> {pdir / (target_pool + '.toml')} + "
                f"{res.target_path} (pool={target_pool!r})."
            )
            return 0
        v_toml = res.target_path

    if not v_toml.is_file():
        print(f"ERROR: Vault config not found: {v_toml}", file=sys.stderr)
        return 1

    try:
        vcfg = load_vault_config(v_toml, conf_dir=cdir, pool_dir=pdir, check_siblings=False)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if vcfg.pool:
        if not quiet:
            print(f"Vault '{vname}' already uses pool '{vcfg.pool}'.")
        return 0

    target_pool = pname or vname
    p_toml = pdir / f"{target_pool}.toml"
    if simulate:
        print(f"[SIMULATE] Would migrate '{vname}' -> {p_toml} + {v_toml} (pool={target_pool!r}).")
        return 0

    pdir.mkdir(parents=True, exist_ok=True)
    if p_toml.is_file():
        pcfg = load_pool_config(p_toml, pool_dir=pdir)
    else:
        pcfg = PoolConfig(
            name=target_pool,
            disk_mount_base=vcfg.disk_mount_base or f"/mnt/{target_pool}-disks",
            disk_label_prefix=vcfg.disk_label_prefix or f"pelago-{target_pool}-",
            ext4_mkfs_args=vcfg.ext4_mkfs_args,
            filesystem=vcfg.filesystem,
            mkfs_args=vcfg.mkfs_args,
            disks=vcfg.disks,
            conf_path=str(p_toml),
        )
        save_pool_config(pcfg, path=p_toml)

    new_vcfg = replace(
        vcfg,
        pool=target_pool,
        disk_mount_base="",
        disk_label_prefix="",
        ext4_mkfs_args=("-m", "0"),
        filesystem=DiskFilesystem.EXT4,
        mkfs_args=(),
        disks=(),
        pool_config=pcfg,
    )
    save_vault_config(new_vcfg, path=v_toml)
    if not quiet:
        print(f"Migrated '{vname}' -> {p_toml} + {v_toml} (pool={target_pool!r}).")
    return 0


def _update_vault_branches_for_disk_state(
    vcfg: VaultConfig,
    slot: str,
    target_mode: str,
    *,
    backend: SystemBackend,
) -> None:
    disks = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    d_spec = _find_disk_spec_for_slot(disks, slot)
    mdir = (
        resolve_disk_mount_path(d_spec, vcfg.disk_mount_base)
        if d_spec is not None
        else os.path.join(vcfg.disk_mount_base, f"disk{slot}")
    )
    branch = os.path.join(mdir, vcfg.branch_subdir)
    u_dir = systemd_unit_dir()
    unit_path = u_dir / systemd_escape_mount(vcfg.mount)
    if unit_path.is_file() and (get_share_dir() / "systemd" / "vault.mount.in").is_file():
        render_vault_mount_unit(vcfg, unit_dir=u_dir)
    if _is_vault_mounted(vcfg.mount, backend):
        ctrl = os.path.join(vcfg.mount, ".mergerfs")
        cur = _get_live_mergerfs_branches(vcfg.mount, backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if branch.rstrip("/") in cur_paths:
            try:
                backend.setxattr(ctrl, "user.mergerfs.branches", f"-{branch}")
            except OSError:
                pass
        backend.setxattr(ctrl, "user.mergerfs.branches", f"+>{branch}={target_mode}")


def _finalize_pool_disk_remove(
    pcfg: PoolConfig,
    slot: str,
    *,
    simulate: bool,
    backend: SystemBackend,
) -> int:
    disk = f"disk{slot}"
    d_spec = _find_disk_spec_for_slot(pcfg.disks, slot)
    mount_dir = (
        resolve_disk_mount_path(d_spec, pcfg.disk_mount_base)
        if d_spec is not None
        else os.path.join(pcfg.disk_mount_base, disk)
    )
    is_managed = True if d_spec is None else d_spec.managed
    if simulate:
        if is_managed:
            print(
                f"[SIMULATE] Would detach {mount_dir}/* from all vaults in pool '{pcfg.name}', "
                f"disable/remove mount unit for {mount_dir}, and remove slot '{slot}' from {pcfg.conf_path}."
            )
        else:
            print(
                f"[SIMULATE] Would detach {mount_dir}/* from all vaults in pool '{pcfg.name}' "
                f"(leaving unmanaged mount intact) and remove slot '{slot}' from {pcfg.conf_path}."
            )
        return 0

    for vcfg in _load_pool_vault_configs(pcfg.name):
        branch = os.path.join(mount_dir, vcfg.branch_subdir)
        if _is_vault_mounted(vcfg.mount, backend):
            cur = _get_live_mergerfs_branches(vcfg.mount, backend)
            cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
            if branch.rstrip("/") in cur_paths:
                try:
                    backend.setxattr(
                        os.path.join(vcfg.mount, ".mergerfs"),
                        "user.mergerfs.branches",
                        f"-{branch}",
                    )
                except OSError:
                    pass

    if is_managed and not backend.is_test_mode:
        d_unit = systemd_escape_mount(mount_dir)
        res = backend.systemctl(["disable", "--now", d_unit])
        if res.returncode != 0:
            backend.run_command(["umount", "-l", mount_dir])
        u_file = systemd_unit_dir() / d_unit
        if u_file.is_file():
            u_file.unlink()
        _lock_if_empty_unmounted(mount_dir, backend)

    new_disks = tuple(d for d in pcfg.disks if d.slot != slot)
    new_pcfg = replace(pcfg, disks=new_disks)
    save_pool_config(new_pcfg)

    u_dir = systemd_unit_dir()
    for vcfg in _load_pool_vault_configs(pcfg.name):
        unit_path = u_dir / systemd_escape_mount(vcfg.mount)
        if unit_path.is_file() and (get_share_dir() / "systemd" / "vault.mount.in").is_file():
            render_vault_mount_unit(vcfg, unit_dir=u_dir)

    backend.systemctl(["daemon-reload"])
    print(f"Permanently removed {disk} from pool '{pcfg.name}'.")
    return 0


def _pool_set_disk_state(
    pool_name: str,
    raw_disk: str,
    action: str,
    *,
    simulate: bool,
    backend: SystemBackend,
) -> int:
    disk = _validate_disk_arg(raw_disk)
    if disk is None:
        return 1
    slot = disk[4:]

    try:
        pcfg = load_pool_config(pool_name)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    d_spec = _find_disk_spec_for_slot(pcfg.disks, slot)
    if d_spec is None:
        print(f"ERROR: Disk slot '{slot}' not found in {pcfg.conf_path}.", file=sys.stderr)
        return 1

    if not _require_write_access(Path(pcfg.conf_path), simulate=simulate, backend=backend):
        return 1

    state_map = {
        "cordon": (DiskState.CORDONED, "NC"),
        "drain": (DiskState.DRAINED, "RO"),
        "remove-queue": (DiskState.REMOVING, "RO"),
        "uncordon": (DiskState.NORMAL, "RW"),
    }
    target_state, target_mode = state_map[action]
    updated_disks = tuple(
        replace(d, state=target_state) if d.slot == slot else d for d in pcfg.disks
    )
    updated_pcfg = replace(pcfg, disks=updated_disks)
    disk_mdir = resolve_disk_mount_path(d_spec, pcfg.disk_mount_base)

    if simulate:
        print(
            f"[SIMULATE] Would update {pcfg.conf_path}: {disk} -> {action} "
            f"(branch mode ={target_mode})"
        )
        has_repl_data = False
        for vcfg in _load_pool_vault_configs(pcfg.name):
            branch = os.path.join(disk_mdir, vcfg.branch_subdir)
            print(f"[SIMULATE] Would update vault '{vcfg.name}' ({vcfg.mount}): {branch}={target_mode}")
            if action == "remove-queue" and vcfg.storage.replication >= 1 and os.path.isdir(branch):
                for _r, _d, files in os.walk(branch):
                    if files:
                        has_repl_data = True
                        break
        if action == "remove-queue":
            if not has_repl_data:
                print(f"[SIMULATE] No REPLICATION>=1 units on {disk}; would finalize removal immediately:")
                _finalize_pool_disk_remove(updated_pcfg, slot, simulate=True, backend=backend)
            else:
                print(
                    f"[SIMULATE] Would queue {disk} for non-blocking drain across pool vaults, "
                    "then finalize removal."
                )
        return 0

    save_pool_config(updated_pcfg)
    has_repl_data = False
    trigger_reconcile = False
    for vcfg in _load_pool_vault_configs(pcfg.name):
        _update_vault_branches_for_disk_state(vcfg, slot, target_mode, backend=backend)
        branch = os.path.join(disk_mdir, vcfg.branch_subdir)
        if action == "remove-queue":
            if vcfg.storage.replication >= 1 and os.path.isdir(branch):
                for _r, _d, files in os.walk(branch):
                    if files:
                        has_repl_data = True
                        break
        else:
            if (action == "drain" and vcfg.storage.replication >= 1) or (
                action != "drain" and vcfg.storage.replication > 1
            ):
                trigger_reconcile = True

    backend.systemctl(["daemon-reload"])

    if action == "remove-queue":
        if not has_repl_data:
            print(f"No REPLICATION>=1 units remain on {disk}; finalizing removal immediately.")
            return _finalize_pool_disk_remove(updated_pcfg, slot, simulate=False, backend=backend)
        backend.systemctl(["start", "--no-block", f"pelago-pool-reconcile@{pcfg.name}.service"])
        print(
            f"Queued {disk} in pool '{pcfg.name}' for non-blocking drain + removal."
        )
        print(f"Monitor progress with: pelago pool status {pcfg.name}")
    else:
        if trigger_reconcile:
            backend.systemctl(["start", "--no-block", f"pelago-pool-reconcile@{pcfg.name}.service"])
        print(f"Pool '{pcfg.name}' {disk} set to {action} (branch mode ={target_mode}).")
    return 0


def _pool_reconcile_cmd(
    argv: Sequence[str],
    *,
    simulate: bool,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    pool_arg: str | None = None
    plan_only = False
    use_full_scan = False
    force_prune = False
    use_json = json_output
    use_sim = simulate
    for arg in argv:
        if arg in ("-h", "--help"):
            print(
                "Usage: pelago pool reconcile [<pool>] [--plan] [--full-scan] "
                "[--simulate|--dry-run] [--force-prune] [--json]"
            )
            return 0
        if arg == "--plan":
            plan_only = True
        elif arg == "--full-scan":
            use_full_scan = True
        elif arg == "--force-prune":
            force_prune = True
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg.startswith("-"):
            print(f"Unknown option for pool reconcile: {arg}", file=sys.stderr)
            return 1
        elif pool_arg is None:
            pool_arg = arg
        else:
            print(f"Unexpected argument: {arg}", file=sys.stderr)
            return 1

    try:
        pcfg = load_pool_config(pool_arg)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    from pelago.reconcile import reconcile_pool

    rc = reconcile_pool(
        pcfg.name,
        backend=backend,
        simulate=use_sim,
        plan_only=plan_only,
        json_output=use_json,
        force_prune=force_prune,
        full_scan=use_full_scan,
    )
    return int(rc)


def run_pool_cli(
    argv: Sequence[str],
    *,
    simulate: bool = False,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago pool`."""
    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    sub = argv[0] if argv else "status"
    rest = list(argv[1:]) if argv else []

    if sub in ("-h", "--help", "help"):
        _print_pool_usage()
        return 0
    if sub == "status":
        return _pool_status_cmd(rest, json_output=json_output, backend=active_backend)
    if sub == "init":
        return _pool_init_cmd(rest, simulate=is_sim)
    if sub == "setup":
        return run_pool_setup_cli(rest, simulate=is_sim, backend=active_backend)
    if sub == "reconcile":
        return _pool_reconcile_cmd(
            rest, simulate=is_sim, json_output=json_output, backend=active_backend
        )
    if sub == "import":
        return _pool_import_cmd(rest, simulate=is_sim)
    if sub == "hot-add":
        if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
            print("ERROR: Run with sudo.", file=sys.stderr)
            return 1
        if len(rest) < 2:
            print("Usage: sudo pelago pool hot-add <pool> <diskXX>", file=sys.stderr)
            return 1
        disk = _validate_disk_arg(rest[1])
        if disk is None:
            return 1
        try:
            pcfg = load_pool_config(rest[0])
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        d_spec = _find_disk_spec_for_slot(pcfg.disks, disk[4:])
        mount_dir = (
            resolve_disk_mount_path(d_spec, pcfg.disk_mount_base)
            if d_spec is not None
            else os.path.join(pcfg.disk_mount_base, disk)
        )
        is_managed = True if d_spec is None else d_spec.managed
        unit = systemd_escape_mount(mount_dir)
        if is_sim:
            if is_managed:
                print(f"[SIMULATE] Would start {unit} (mount {mount_dir})")
            else:
                print(f"[SIMULATE] Would verify unmanaged mount {mount_dir}")
        else:
            if is_managed:
                active_backend.systemctl(["start", unit], check=True)
            if not active_backend.is_test_mode and not active_backend.is_mounted(mount_dir):
                print(f"ERROR: {mount_dir} failed to mount.", file=sys.stderr)
                return 1
            if is_managed:
                if os.geteuid() == 0:
                    os.chown(mount_dir, 0, 0)
                os.chmod(mount_dir, 0o755)
        for vcfg in _load_pool_vault_configs(pcfg.name):
            rc = _hot_add_vault_disk(vcfg, disk, simulate=is_sim, backend=active_backend)
            if rc != 0:
                return rc
        return 0
    if sub == "hot-remove":
        if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
            print("ERROR: Run with sudo.", file=sys.stderr)
            return 1
        if len(rest) < 2:
            print("Usage: sudo pelago pool hot-remove <pool> <diskXX>", file=sys.stderr)
            return 1
        disk = _validate_disk_arg(rest[1])
        if disk is None:
            return 1
        try:
            pcfg = load_pool_config(rest[0])
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        d_spec = _find_disk_spec_for_slot(pcfg.disks, disk[4:])
        mount_dir = (
            resolve_disk_mount_path(d_spec, pcfg.disk_mount_base)
            if d_spec is not None
            else os.path.join(pcfg.disk_mount_base, disk)
        )
        is_managed = True if d_spec is None else d_spec.managed
        for vcfg in _load_pool_vault_configs(pcfg.name):
            branch = os.path.join(mount_dir, vcfg.branch_subdir)
            if _is_vault_mounted(vcfg.mount, active_backend):
                cur = _get_live_mergerfs_branches(vcfg.mount, active_backend)
                cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
                if branch.rstrip("/") in cur_paths:
                    if is_sim:
                        print(f"[SIMULATE] Would detach {branch} from vault '{vcfg.name}' ({vcfg.mount})")
                    else:
                        print(f"Detaching {branch} from vault '{vcfg.name}' ({vcfg.mount})...")
                        active_backend.setxattr(
                            os.path.join(vcfg.mount, ".mergerfs"),
                            "user.mergerfs.branches",
                            f"-{branch}",
                        )
        unit = systemd_escape_mount(mount_dir)
        if is_sim:
            if is_managed:
                print(f"[SIMULATE] Would stop {unit} / unmount {mount_dir} and mark immutable if empty.")
            else:
                print(f"[SIMULATE] Unmanaged disk {disk} ({mount_dir}): would leave external mount mounted.")
        else:
            if is_managed:
                res = active_backend.systemctl(["stop", unit])
                if res.returncode != 0:
                    active_backend.run_command(["umount", "-l", mount_dir])
                _lock_if_empty_unmounted(mount_dir, active_backend)
                print(f"Pool '{pcfg.name}' disk {disk} detached from all vaults and unmounted.")
            else:
                print(
                    f"Pool '{pcfg.name}' unmanaged disk {disk} detached from all vaults "
                    "(external mount left intact)."
                )
        return 0
    if sub in ("cordon", "uncordon", "drain"):
        if len(rest) < 2:
            print(f"Usage: sudo pelago pool {sub} <pool> <diskXX>", file=sys.stderr)
            return 1
        return _pool_set_disk_state(
            rest[0], rest[1], sub, simulate=is_sim, backend=active_backend
        )
    if sub == "remove-disk":
        pname = ""
        disk_raw = ""
        skip_drain = False
        for arg in rest:
            if arg == "--skip-drain":
                skip_drain = True
            elif arg.startswith("-"):
                print(f"Unknown option for remove-disk: {arg}", file=sys.stderr)
                return 1
            elif not pname:
                pname = arg
            elif not disk_raw:
                disk_raw = arg
            else:
                print(f"Unexpected arg: {arg}", file=sys.stderr)
                return 1
        if not pname or not disk_raw:
            print("Usage: sudo pelago pool remove-disk <pool> <diskXX> [--skip-drain]", file=sys.stderr)
            return 1
        if skip_drain:
            disk = _validate_disk_arg(disk_raw)
            if disk is None:
                return 1
            try:
                pcfg = load_pool_config(pname)
            except (ConfigError, FileNotFoundError) as exc:
                print(f"ERROR: {exc}", file=sys.stderr)
                return 1
            if not _require_write_access(Path(pcfg.conf_path), simulate=is_sim, backend=active_backend):
                return 1
            return _finalize_pool_disk_remove(
                pcfg, disk[4:], simulate=is_sim, backend=active_backend
            )
        return _pool_set_disk_state(
            pname, disk_raw, "remove-queue", simulate=is_sim, backend=active_backend
        )
    if sub == "stage-add":
        return _pool_stage_add_cmd(rest, simulate=is_sim, backend=active_backend)
    if sub == "stage-remove":
        return _pool_stage_remove_cmd(rest, simulate=is_sim, backend=active_backend)
    if sub == "mirror-add":
        return _pool_mirror_add_cmd(rest, simulate=is_sim, backend=active_backend)
    if sub == "mirror-remove":
        return _pool_mirror_remove_cmd(rest, simulate=is_sim, backend=active_backend)

    print(f"ERROR: Unknown pool subcommand '{sub}'.", file=sys.stderr)
    _print_pool_usage()
    return 1


# --- Seeds, Mirrors, Staging & Stage Evict ---


def _parse_vault_and_path(argv: Sequence[str], vault_name: str | None) -> tuple[str, str, list[str]]:
    """Split optional vault + path positional args flexibly matching 0.5.5."""
    vault_hint = vault_name or ""
    bpath = ""
    extra: list[str] = []
    for arg in argv:
        if not bpath and (arg.startswith("/") or os.path.isdir(arg)):
            bpath = arg
        elif not vault_hint:
            vault_hint = arg
        elif not bpath:
            bpath = arg
        else:
            extra.append(arg)
    return vault_hint, bpath, extra


def _rerender_vault_mount_if_present(vcfg: VaultConfig, backend: SystemBackend) -> None:
    u_dir = systemd_unit_dir()
    unit_path = u_dir / systemd_escape_mount(vcfg.mount)
    if unit_path.is_file() and (get_share_dir() / "systemd" / "vault.mount.in").is_file():
        render_vault_mount_unit(vcfg, unit_dir=u_dir)
        backend.systemctl(["daemon-reload"])


def run_seed_add_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago seed-add` / `pelago branch-add`."""
    mirror_flag = "--mirror" in argv
    stage_flag = "--stage" in argv
    if mirror_flag and stage_flag:
        print("ERROR: Cannot specify both --mirror and --stage.", file=sys.stderr)
        return 1
    filtered = [a for a in argv if a not in ("--mirror", "--stage")]
    if mirror_flag:
        return run_mirror_add_cli(filtered, vault_name=vault_name, simulate=simulate, backend=backend)
    if stage_flag:
        return run_stage_add_cli(filtered, vault_name=vault_name, simulate=simulate, backend=backend)

    vault_hint = vault_name or ""
    pos: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago seed-add [<vault>] <path> [--ro | --mirror | --stage]")
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_hint = argv[idx]
        elif arg == "--ro":
            pass
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for seed-add.", file=sys.stderr)
            return 1
        else:
            pos.append(arg)
        idx += 1

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, vault_hint)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print("Usage: sudo pelago seed-add [<vault>] <path> [--ro]", file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not bpath.startswith("/") or ":" in bpath or "=" in bpath or not os.path.isdir(bpath):
        print(
            f"ERROR: '{bpath}' must be an existing directory without ':' or '='.",
            file=sys.stderr,
        )
        return 1
    if _is_under_or_equal(bpath, vcfg.disk_mount_base):
        print(
            f"ERROR: '{bpath}' is inside pool disk base '{vcfg.disk_mount_base}'; use pool/hot-add.",
            file=sys.stderr,
        )
        return 1
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    if any(s.path == bpath for s in vcfg.mirrors.seeds):
        print(f"Read-only seed '{bpath}' is already configured on vault '{vcfg.name}'.")
        return 0

    if is_sim:
        print(
            f"[SIMULATE] Would add '{bpath}' to mirrors.seeds in {vcfg.conf_path} "
            f"and attach +>{bpath}=RO to {vcfg.mount}."
        )
        return 0

    new_seeds = (*vcfg.mirrors.seeds, SeedSpec(path=bpath))
    updated_vcfg = replace(vcfg, mirrors=replace(vcfg.mirrors, seeds=new_seeds))
    save_vault_config(updated_vcfg)
    _rerender_vault_mount_if_present(updated_vcfg, active_backend)

    if _is_vault_mounted(updated_vcfg.mount, active_backend):
        cur = _get_live_mergerfs_branches(updated_vcfg.mount, active_backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if bpath.rstrip("/") not in cur_paths:
            active_backend.setxattr(
                os.path.join(updated_vcfg.mount, ".mergerfs"),
                "user.mergerfs.branches",
                f"+>{bpath}=RO",
            )
        if updated_vcfg.storage.replication > 1:
            _, svc_unit = _reconcile_unit_names(updated_vcfg)
            active_backend.systemctl(["start", "--no-block", svc_unit])
    print(
        f"Attached read-only seed '{bpath}=RO' to vault '{updated_vcfg.name}' "
        "(source will never be modified or deleted from)."
    )
    return 0


def run_seed_remove_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago seed-remove` / `pelago branch-remove`."""
    mirror_flag = "--mirror" in argv
    stage_flag = "--stage" in argv
    if mirror_flag and stage_flag:
        print("ERROR: Cannot specify both --mirror and --stage.", file=sys.stderr)
        return 1
    filtered = [a for a in argv if a not in ("--mirror", "--stage")]
    if mirror_flag:
        return run_mirror_remove_cli(filtered, vault_name=vault_name, simulate=simulate, backend=backend)
    if stage_flag:
        return run_stage_remove_cli(filtered, vault_name=vault_name, simulate=simulate, backend=backend)

    vault_hint = vault_name or ""
    pos: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago seed-remove [<vault>] <path> [--mirror | --stage]")
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_hint = argv[idx]
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for seed-remove.", file=sys.stderr)
            return 1
        else:
            pos.append(arg)
        idx += 1

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, vault_hint)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print("Usage: sudo pelago seed-remove [<vault>] <path>", file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    new_seeds = tuple(s for s in vcfg.mirrors.seeds if s.path != bpath)
    if len(new_seeds) == len(vcfg.mirrors.seeds):
        print(f"ERROR: '{bpath}' is not in mirrors.seeds for vault '{vcfg.name}'.", file=sys.stderr)
        return 1

    if is_sim:
        print(
            f"[SIMULATE] Would remove '{bpath}' from mirrors.seeds in {vcfg.conf_path} "
            f"and detach -{bpath} from {vcfg.mount}."
        )
        return 0

    updated_vcfg = replace(vcfg, mirrors=replace(vcfg.mirrors, seeds=new_seeds))
    save_vault_config(updated_vcfg)
    _rerender_vault_mount_if_present(updated_vcfg, active_backend)

    if _is_vault_mounted(updated_vcfg.mount, active_backend):
        cur = _get_live_mergerfs_branches(updated_vcfg.mount, active_backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if bpath.rstrip("/") in cur_paths:
            active_backend.setxattr(
                os.path.join(updated_vcfg.mount, ".mergerfs"),
                "user.mergerfs.branches",
                f"-{bpath}",
            )
    print(f"Detached read-only seed '{bpath}' from vault '{updated_vcfg.name}' (files untouched).")
    return 0


def run_branch_add_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """Alias for `pelago seed-add`."""
    return run_seed_add_cli(argv, vault_name=vault_name, simulate=simulate, backend=backend)


def run_branch_remove_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """Alias for `pelago seed-remove`."""
    return run_seed_remove_cli(argv, vault_name=vault_name, simulate=simulate, backend=backend)


def _parse_mirror_options(
    argv: Sequence[str], *, allow_vault_flag: bool, usage: str
) -> tuple[int, list[str], dict[str, Any]]:
    pos: list[str] = []
    opts: dict[str, Any] = {
        "vault_hint": "",
        "transient": False,
        "mode": MirrorMode.MIRROR,
        "min_free": "",
        "has_min_free": False,
        "max_del": 0,
        "has_max_del": False,
        "stale": "",
        "has_stale": False,
        "req_mount": False,
        "has_mount": False,
        "includes": [],
    }
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(usage)
            return 2, [], opts
        if allow_vault_flag and arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["vault_hint"] = argv[idx]
        elif arg == "--mirror":
            pass
        elif arg == "--transient":
            opts["transient"] = True
        elif arg == "--mode":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --mode requires mirror|additive|archive.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            try:
                opts["mode"] = MirrorMode(argv[idx])
            except ValueError:
                print(f"ERROR: Invalid --mode '{argv[idx]}'.", file=sys.stderr)
                return 1, [], opts
        elif arg.startswith("--mode="):
            val = arg.split("=", 1)[1]
            try:
                opts["mode"] = MirrorMode(val)
            except ValueError:
                print(f"ERROR: Invalid --mode '{val}'.", file=sys.stderr)
                return 1, [], opts
        elif arg == "--min-free":
            if idx + 1 >= len(argv):
                print("ERROR: --min-free requires a size.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["min_free"] = argv[idx]
            opts["has_min_free"] = True
        elif arg.startswith("--min-free="):
            opts["min_free"] = arg.split("=", 1)[1]
            opts["has_min_free"] = True
        elif arg == "--max-delete-pct":
            if idx + 1 >= len(argv):
                print("ERROR: --max-delete-pct requires 0..100.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            try:
                val_i = int(argv[idx])
                if not 0 <= val_i <= 100:
                    raise ValueError
            except ValueError:
                print(f"ERROR: Invalid --max-delete-pct '{argv[idx]}'.", file=sys.stderr)
                return 1, [], opts
            opts["max_del"] = val_i
            opts["has_max_del"] = True
        elif arg.startswith("--max-delete-pct="):
            raw_v = arg.split("=", 1)[1]
            try:
                val_i = int(raw_v)
                if not 0 <= val_i <= 100:
                    raise ValueError
            except ValueError:
                print(f"ERROR: Invalid --max-delete-pct '{raw_v}'.", file=sys.stderr)
                return 1, [], opts
            opts["max_del"] = val_i
            opts["has_max_del"] = True
        elif arg == "--stale-after":
            if idx + 1 >= len(argv):
                print("ERROR: --stale-after requires a duration.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["stale"] = argv[idx]
            opts["has_stale"] = True
        elif arg.startswith("--stale-after="):
            opts["stale"] = arg.split("=", 1)[1]
            opts["has_stale"] = True
        elif arg == "--include":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --include requires a relative path prefix.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["includes"].append(argv[idx])
        elif arg.startswith("--include="):
            opts["includes"].append(arg.split("=", 1)[1])
        elif arg == "--require-mount":
            opts["req_mount"] = True
            opts["has_mount"] = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}'.", file=sys.stderr)
            return 1, [], opts
        else:
            pos.append(arg)
        idx += 1
    return 0, pos, opts


def _build_mirror_spec(
    bpath: str,
    scope: str,
    owner: str,
    opts: dict[str, Any],
    *,
    existing_id: str,
    backend: SystemBackend,
) -> MirrorSpec:
    mode: MirrorMode = opts["mode"]
    transient: bool = bool(opts["transient"])
    mf_raw: str = opts["min_free"]
    mf_bytes = 0
    if mf_raw:
        mf_bytes = parse_size(mf_raw)
    max_del = int(opts["max_del"])
    stale_raw: str = opts["stale"]
    stale_sec = parse_duration(stale_raw) if stale_raw else 0
    req_mount: bool = bool(opts["req_mount"])

    if transient:
        if not opts["has_max_del"] and mode != MirrorMode.ADDITIVE:
            max_del = 25
        if not opts["has_min_free"] and not backend.is_test_mode:
            mf_raw = "5G"
            mf_bytes = parse_size("5G")
        if not opts["has_stale"]:
            stale_raw = "14d"
            stale_sec = parse_duration("14d")
        if not opts["has_mount"] and not backend.is_test_mode:
            mnt_t = backend.mirror_mount_target(bpath)
            if mnt_t and mnt_t != "/":
                req_mount = True

    inc_out: list[str] = []
    for raw_i in opts["includes"]:
        for sub_i in str(raw_i).split("|"):
            norm = sub_i.strip().strip("/")
            if not norm or ".." in norm.split("/"):
                raise ConfigError(f"Invalid --include prefix {sub_i!r}.")
            inc_out.append(norm)

    sentinel = read_mirror_sentinel(bpath)
    if sentinel:
        ex_scope = sentinel.get("scope", "")
        ex_owner = sentinel.get("owner", "")
        ex_id = sentinel.get("id", "")
        if (ex_scope and ex_scope != scope) or (ex_owner and ex_owner != owner):
            raise ConfigError(
                f"'{bpath}' already belongs to {ex_scope or 'another'} mirror "
                f"'{ex_owner or 'target'}' (sentinel id={ex_id})."
            )
        mid = ex_id or existing_id or secrets.token_hex(6)
    else:
        mid = existing_id or secrets.token_hex(6)

    return MirrorSpec(
        path=bpath,
        mode=mode,
        transient=transient,
        mirror_id=mid,
        min_free_bytes=mf_bytes,
        max_delete_pct=max_del,
        stale_after_seconds=stale_sec,
        require_mount=req_mount,
        include=tuple(inc_out),
        root_path=bpath,
        scope=scope,
        min_free_raw=mf_raw,
        stale_after_raw=stale_raw,
    )


def run_mirror_add_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago mirror-add`."""
    usage = (
        "Usage: sudo pelago mirror-add [<vault>] <path> [--transient] "
        "[--mode mirror|additive|archive] [--min-free <size>] "
        "[--max-delete-pct <0-100>] [--stale-after <dur>] [--include <prefix>] [--require-mount]"
    )
    rc, pos, opts = _parse_mirror_options(argv, allow_vault_flag=True, usage=usage)
    if rc == 2:
        return 0
    if rc != 0:
        return rc

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, opts["vault_hint"] or vault_name)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print(usage, file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not bpath.startswith("/") or ":" in bpath or "=" in bpath or not os.path.isdir(bpath):
        print(f"ERROR: '{bpath}' must be an existing directory without ':' or '='.", file=sys.stderr)
        return 1
    if bpath == vcfg.mount:
        print(f"ERROR: '{bpath}' cannot equal vault.mount '{vcfg.mount}'.", file=sys.stderr)
        return 1
    if _is_under_or_equal(bpath, vcfg.disk_mount_base):
        print(
            f"ERROR: '{bpath}' is inside pool disk base '{vcfg.disk_mount_base}'.",
            file=sys.stderr,
        )
        return 1
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    existing = next((m for m in vcfg.mirrors.paths if m.path == bpath), None)
    try:
        spec = _build_mirror_spec(
            bpath,
            "vault",
            vcfg.name,
            opts,
            existing_id=existing.mirror_id if existing is not None else "",
            backend=active_backend,
        )
    except (ConfigError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    new_paths = tuple(m for m in vcfg.mirrors.paths if m.path != bpath) + (spec,)
    updated_vcfg = replace(vcfg, mirrors=replace(vcfg.mirrors, paths=new_paths))
    try:
        from pelago.conf import validate_vault_config

        validate_vault_config(updated_vcfg, check_siblings=False)
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if is_sim:
        print(
            f"[SIMULATE] Would add '{bpath}' to mirrors.paths in {vcfg.conf_path} "
            f"and sync vault '{vcfg.name}' into '{bpath}'."
        )
        return 0

    write_mirror_sentinel(bpath, spec.mirror_id, "vault", vcfg.name)
    save_vault_config(updated_vcfg)
    _, svc_unit = _reconcile_unit_names(updated_vcfg)
    active_backend.systemctl(["start", "--no-block", svc_unit])
    verb = "Updated" if existing is not None else "Attached"
    print(
        f"{verb} outbound mirror '{bpath}' on vault '{vcfg.name}' "
        f"(mode={spec.mode.value}, transient={1 if spec.transient else 0})."
    )
    return 0


def run_mirror_remove_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago mirror-remove`."""
    vault_hint = vault_name or ""
    pos: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago mirror-remove [<vault>] <path>")
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_hint = argv[idx]
        elif arg == "--mirror":
            pass
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for mirror-remove.", file=sys.stderr)
            return 1
        else:
            pos.append(arg)
        idx += 1

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, vault_hint)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print("Usage: sudo pelago mirror-remove [<vault>] <path>", file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    remaining = tuple(m for m in vcfg.mirrors.paths if m.path != bpath)
    if len(remaining) == len(vcfg.mirrors.paths):
        print(f"ERROR: '{bpath}' is not in mirrors.paths for vault '{vcfg.name}'.", file=sys.stderr)
        return 1

    if is_sim:
        print(
            f"[SIMULATE] Would remove '{bpath}' from mirrors.paths in {vcfg.conf_path} "
            f"(leaving files at '{bpath}' untouched)."
        )
        return 0

    save_vault_config(replace(vcfg, mirrors=replace(vcfg.mirrors, paths=remaining)))
    print(f"Detached outbound mirror '{bpath}' from vault '{vcfg.name}' (files untouched).")
    return 0


def _chown_chmod_vault_dir(path: str, vcfg: VaultConfig) -> None:
    """Apply vault user/group ownership (when root) and mode 0775 on a writable directory."""
    if os.geteuid() == 0:
        try:
            uid = pwd.getpwnam(vcfg.user).pw_uid
            gid = grp.getgrnam(vcfg.group).gr_gid
            os.chown(path, uid, gid)
        except KeyError:
            pass
    try:
        os.chmod(path, 0o775)
    except OSError:
        pass


def _pool_mirror_add_cmd(
    argv: Sequence[str], *, simulate: bool, backend: SystemBackend
) -> int:
    usage = (
        "Usage: sudo pelago pool mirror-add <pool> <path> [--transient] "
        "[--mode mirror|additive|archive] [--min-free <size>] "
        "[--max-delete-pct <0-100>] [--stale-after <dur>] [--include <prefix>] [--require-mount]"
    )
    rc, pos, opts = _parse_mirror_options(argv, allow_vault_flag=False, usage=usage)
    if rc == 2:
        return 0
    if rc != 0:
        return rc
    if len(pos) < 2:
        print(usage, file=sys.stderr)
        return 1
    pname, bpath_raw = pos[0], pos[1]
    try:
        pcfg = load_pool_config(pname)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not bpath.startswith("/") or ":" in bpath or "=" in bpath or not os.path.isdir(bpath):
        print(f"ERROR: '{bpath}' must be an existing directory without ':' or '='.", file=sys.stderr)
        return 1
    if _is_under_or_equal(bpath, pcfg.disk_mount_base):
        print(
            f"ERROR: '{bpath}' cannot be inside pool disk base '{pcfg.disk_mount_base}'.",
            file=sys.stderr,
        )
        return 1
    if any(s.path == bpath for s in pcfg.staging):
        print(
            f"ERROR: '{bpath}' collides with pool staging in pool '{pcfg.name}'.",
            file=sys.stderr,
        )
        return 1
    if not _require_write_access(Path(pcfg.conf_path), simulate=simulate, backend=backend):
        return 1

    existing = next((m for m in pcfg.mirrors if m.path == bpath), None)
    try:
        spec = _build_mirror_spec(
            bpath,
            "pool",
            pcfg.name,
            opts,
            existing_id=existing.mirror_id if existing is not None else "",
            backend=backend,
        )
    except (ConfigError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if simulate:
        print(f"[SIMULATE] Would add '{bpath}' to pool.mirrors in {pcfg.conf_path}.")
        for vcfg in _load_pool_vault_configs(pcfg.name):
            active = vcfg.mirrors.use_pool_mirror.value == "true" or (
                vcfg.mirrors.use_pool_mirror.value == "auto" and vcfg.storage.replication >= 1
            )
            if active:
                print(
                    f"[SIMULATE] Would enable pool mirror for '{vcfg.name}' at "
                    f"'{bpath}/{vcfg.branch_subdir}' (mode={spec.mode.value}, transient={1 if spec.transient else 0})."
                )
            else:
                print(
                    f"[SIMULATE] Would skip pool mirror for ephemeral vault '{vcfg.name}' "
                    f"(replication={vcfg.storage.replication})."
                )
        return 0

    write_mirror_sentinel(bpath, spec.mirror_id, "pool", pcfg.name)
    new_mirrors = tuple(m for m in pcfg.mirrors if m.path != bpath) + (spec,)
    save_pool_config(replace(pcfg, mirrors=new_mirrors))

    for vcfg in _load_pool_vault_configs(pcfg.name):
        active = vcfg.mirrors.use_pool_mirror.value == "true" or (
            vcfg.mirrors.use_pool_mirror.value == "auto" and vcfg.storage.replication >= 1
        )
        if active:
            dest = os.path.join(bpath, vcfg.branch_subdir)
            backend.mkdir(dest, mode=0o775, parents=True, exist_ok=True)
            _chown_chmod_vault_dir(dest, vcfg)
            print(
                f"Attached pool mirror '{dest}' (mode={spec.mode.value}, "
                f"transient={1 if spec.transient else 0}) to vault '{vcfg.name}'."
            )
        else:
            print(
                f"Skipped pool mirror for ephemeral vault '{vcfg.name}' "
                f"(replication={vcfg.storage.replication})."
            )
    backend.systemctl(["start", "--no-block", f"pelago-pool-reconcile@{pcfg.name}.service"])
    return 0


def _pool_mirror_remove_cmd(
    argv: Sequence[str], *, simulate: bool, backend: SystemBackend
) -> int:
    if any(a in ("-h", "--help") for a in argv):
        print("Usage: sudo pelago pool mirror-remove <pool> <path>")
        return 0
    if len(argv) < 2:
        print("Usage: sudo pelago pool mirror-remove <pool> <path>", file=sys.stderr)
        return 1
    pname, bpath_raw = argv[0], argv[1]
    try:
        pcfg = load_pool_config(pname)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not _require_write_access(Path(pcfg.conf_path), simulate=simulate, backend=backend):
        return 1

    remaining = tuple(m for m in pcfg.mirrors if m.path != bpath)
    if len(remaining) == len(pcfg.mirrors):
        print(f"ERROR: '{bpath}' is not in pool.mirrors for pool '{pcfg.name}'.", file=sys.stderr)
        return 1

    if simulate:
        print(f"[SIMULATE] Would remove '{bpath}' from pool.mirrors in {pcfg.conf_path}.")
        return 0

    save_pool_config(replace(pcfg, mirrors=remaining))
    print(f"Removed pool mirror '{bpath}' from pool '{pcfg.name}' (files untouched).")
    return 0


def _parse_stage_options(
    argv: Sequence[str], *, allow_vault_flag: bool, usage: str
) -> tuple[int, list[str], dict[str, Any]]:
    pos: list[str] = []
    opts: dict[str, Any] = {
        "vault_hint": "",
        "ttl": None,
        "min_free": None,
        "high_water": None,
        "low_water": None,
        "backfill_age": None,
        "backfill_max_pct": None,
    }
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(usage)
            return 2, [], opts
        if allow_vault_flag and arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["vault_hint"] = argv[idx]
        elif arg == "--stage":
            pass
        elif arg == "--ttl":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --ttl requires a duration (e.g. 1h, 30m, 0).", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["ttl"] = argv[idx]
        elif arg.startswith("--ttl="):
            opts["ttl"] = arg.split("=", 1)[1]
        elif arg == "--min-free":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --min-free requires a size (e.g. 50G).", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["min_free"] = argv[idx]
        elif arg.startswith("--min-free="):
            opts["min_free"] = arg.split("=", 1)[1]
        elif arg == "--high-water":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --high-water requires an integer 1..100.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            try:
                opts["high_water"] = int(argv[idx])
            except ValueError:
                print(f"ERROR: Invalid --high-water '{argv[idx]}'.", file=sys.stderr)
                return 1, [], opts
        elif arg.startswith("--high-water="):
            try:
                opts["high_water"] = int(arg.split("=", 1)[1])
            except ValueError:
                print(f"ERROR: Invalid --high-water '{arg}'.", file=sys.stderr)
                return 1, [], opts
        elif arg == "--low-water":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --low-water requires an integer 0..100.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            try:
                opts["low_water"] = int(argv[idx])
            except ValueError:
                print(f"ERROR: Invalid --low-water '{argv[idx]}'.", file=sys.stderr)
                return 1, [], opts
        elif arg.startswith("--low-water="):
            try:
                opts["low_water"] = int(arg.split("=", 1)[1])
            except ValueError:
                print(f"ERROR: Invalid --low-water '{arg}'.", file=sys.stderr)
                return 1, [], opts
        elif arg == "--backfill-age":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --backfill-age requires a duration (e.g. 7d, 0).", file=sys.stderr)
                return 1, [], opts
            idx += 1
            opts["backfill_age"] = argv[idx]
        elif arg.startswith("--backfill-age="):
            opts["backfill_age"] = arg.split("=", 1)[1]
        elif arg == "--backfill-max-pct":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --backfill-max-pct requires an integer 0..100.", file=sys.stderr)
                return 1, [], opts
            idx += 1
            try:
                opts["backfill_max_pct"] = int(argv[idx])
            except ValueError:
                print(f"ERROR: Invalid --backfill-max-pct '{argv[idx]}'.", file=sys.stderr)
                return 1, [], opts
        elif arg.startswith("--backfill-max-pct="):
            try:
                opts["backfill_max_pct"] = int(arg.split("=", 1)[1])
            except ValueError:
                print(f"ERROR: Invalid --backfill-max-pct '{arg}'.", file=sys.stderr)
                return 1, [], opts
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}'.", file=sys.stderr)
            return 1, [], opts
        else:
            pos.append(arg)
        idx += 1
    return 0, pos, opts


def _attach_stage_live(vcfg: VaultConfig, s_dir: str, backend: SystemBackend) -> None:
    backend.mkdir(s_dir, mode=0o775, parents=True, exist_ok=True)
    _chown_chmod_vault_dir(s_dir, vcfg)
    if _is_vault_mounted(vcfg.mount, backend):
        ctrl = os.path.join(vcfg.mount, ".mergerfs")
        cur = _get_live_mergerfs_branches(vcfg.mount, backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if s_dir.rstrip("/") not in cur_paths:
            backend.setxattr(ctrl, "user.mergerfs.branches", f"+<{s_dir}=RW")
        for attr, val in (
            ("user.mergerfs.category.create", "ff"),
            ("user.mergerfs.parallel-direct-writes", "true"),
        ):
            try:
                backend.setxattr(ctrl, attr, val)
            except OSError:
                pass


def _has_non_scratch_stage_files(s_dir: str) -> bool:
    if not os.path.isdir(s_dir):
        return False
    for root, dirs, files in os.walk(s_dir):
        dirs[:] = [
            d
            for d in dirs
            if d not in (".scratch", ".temp") and not d.startswith(".pelago-") and not d.startswith(".rebalance.")
        ]
        for fname in files:
            if not fname.startswith(".pelago-"):
                return True
    return False


def _flush_and_detach_stage(
    vcfg: VaultConfig, s_dir: str, *, skip_flush: bool, backend: SystemBackend
) -> int:
    if not skip_flush and _has_non_scratch_stage_files(s_dir):
        from pelago.reconcile import reconcile_vault

        prev_force = os.environ.get("PELAGO_FORCE_FLUSH_STAGE")
        os.environ["PELAGO_FORCE_FLUSH_STAGE"] = s_dir.rstrip("/")
        try:
            rc = int(reconcile_vault(vcfg.name, backend=backend))
        finally:
            if prev_force is None:
                os.environ.pop("PELAGO_FORCE_FLUSH_STAGE", None)
            else:
                os.environ["PELAGO_FORCE_FLUSH_STAGE"] = prev_force
        if rc != 0:
            return rc
        if _has_non_scratch_stage_files(s_dir):
            _evict_vault_staging_internal(
                vcfg,
                mode="all",
                older_seconds=0,
                target_free_bytes=0,
                force=False,
                simulate=False,
                backend=backend,
                target_stage_dir=s_dir,
            )
        if _has_non_scratch_stage_files(s_dir):
            print(
                f"ERROR: Staging path '{s_dir}' for vault '{vcfg.name}' still has un-flushed files "
                "(use --skip-flush to detach anyway).",
                file=sys.stderr,
            )
            return 1

    if _is_vault_mounted(vcfg.mount, backend):
        ctrl = os.path.join(vcfg.mount, ".mergerfs")
        cur = _get_live_mergerfs_branches(vcfg.mount, backend)
        cur_paths = {item.split("=", 1)[0].rstrip("/") for item in cur.split(":") if item}
        if s_dir.rstrip("/") in cur_paths:
            try:
                backend.setxattr(ctrl, "user.mergerfs.branches", f"-{s_dir}")
            except OSError:
                pass
    return 0


def run_stage_add_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago stage-add` with in-place partial option merging."""
    usage = (
        "Usage: sudo pelago stage-add [<vault>] <path> [--ttl <duration>] [--min-free <size>] "
        "[--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]"
    )
    rc, pos, opts = _parse_stage_options(argv, allow_vault_flag=True, usage=usage)
    if rc == 2:
        return 0
    if rc != 0:
        return rc

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, opts["vault_hint"] or vault_name)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print(usage, file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not bpath.startswith("/") or ":" in bpath or "=" in bpath or not os.path.isdir(bpath):
        print(f"ERROR: '{bpath}' must be an existing directory without ':' or '='.", file=sys.stderr)
        return 1
    if bpath == vcfg.mount:
        print(f"ERROR: '{bpath}' cannot equal vault.mount '{vcfg.mount}'.", file=sys.stderr)
        return 1
    if _is_under_or_equal(bpath, vcfg.disk_mount_base):
        print(f"ERROR: '{bpath}' is inside pool disk base '{vcfg.disk_mount_base}'.", file=sys.stderr)
        return 1
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    existing = next((s for s in vcfg.staging.paths if s.path == bpath), None)
    try:
        merged = merge_stage_spec(
            bpath,
            existing=existing,
            ttl=opts["ttl"],
            min_free=opts["min_free"],
            high_water_pct=opts["high_water"],
            low_water_pct=opts["low_water"],
            backfill_age=opts["backfill_age"],
            backfill_max_pct=opts["backfill_max_pct"],
            scope="vault",
        )
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    new_paths: list[StageSpec] = []
    replaced = False
    for s in vcfg.staging.paths:
        if s.path == bpath:
            new_paths.append(merged)
            replaced = True
        else:
            new_paths.append(s)
    if not replaced:
        new_paths.append(merged)

    updated_vcfg = replace(vcfg, staging=replace(vcfg.staging, paths=tuple(new_paths)))
    try:
        from pelago.conf import resolve_vault_config

        updated_vcfg = resolve_vault_config(
            updated_vcfg, updated_vcfg.pool_config, check_siblings=False
        )
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if is_sim:
        print(
            f"[SIMULATE] Would set '{bpath}' (ttl={merged.ttl_raw}) in staging.paths in "
            f"{vcfg.conf_path} and prepend +<{bpath}=RW (create=ff) to {vcfg.mount}."
        )
        for tip in check_staging_zfs_tuning(bpath, backend=active_backend):
            print(tip)
        return 0

    if existing is not None and merged == existing:
        print(f"Staging path '{bpath}' is already configured on vault '{vcfg.name}'.")
        for tip in check_staging_zfs_tuning(bpath, backend=active_backend):
            print(tip)
        return 0

    save_vault_config(updated_vcfg)
    _rerender_vault_mount_if_present(updated_vcfg, active_backend)
    _attach_stage_live(updated_vcfg, bpath, active_backend)
    if existing is not None:
        print(f"Updated staging tier '{bpath}' (ttl={merged.ttl_raw}) on vault '{vcfg.name}'.")
    else:
        print(
            f"Attached staging tier '{bpath}=RW' (ttl={merged.ttl_raw}, create=ff) "
            f"to vault '{vcfg.name}'."
        )
    for tip in check_staging_zfs_tuning(bpath, backend=active_backend):
        print(tip)
    return 0


def run_stage_remove_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago stage-remove`."""
    vault_hint = vault_name or ""
    skip_flush = False
    pos: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago stage-remove [<vault>] <path> [--skip-flush]")
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_hint = argv[idx]
        elif arg == "--skip-flush":
            skip_flush = True
        elif arg == "--stage":
            pass
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for stage-remove.", file=sys.stderr)
            return 1
        else:
            pos.append(arg)
        idx += 1

    vh2, bpath_raw, extra = _parse_vault_and_path(pos, vault_hint)
    if extra:
        print(f"ERROR: Unexpected argument '{extra[0]}'.", file=sys.stderr)
        return 1
    if not bpath_raw:
        print("Usage: sudo pelago stage-remove [<vault>] <path> [--skip-flush]", file=sys.stderr)
        return 1

    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = simulate or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vh2 or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not _require_write_access(Path(vcfg.conf_path), simulate=is_sim, backend=active_backend):
        return 1

    remaining = tuple(s for s in vcfg.staging.paths if s.path != bpath)
    if len(remaining) == len(vcfg.staging.paths):
        print(f"ERROR: '{bpath}' is not in staging.paths for vault '{vcfg.name}'.", file=sys.stderr)
        return 1

    if is_sim:
        if not skip_flush:
            print(
                f"[SIMULATE] Would flush remaining staged units from '{bpath}' into pool "
                f"before removing from staging.paths in {vcfg.conf_path}."
            )
        print(f"[SIMULATE] Would remove '{bpath}' from staging.paths in {vcfg.conf_path}.")
        return 0

    rc = _flush_and_detach_stage(vcfg, bpath, skip_flush=skip_flush, backend=active_backend)
    if rc != 0:
        return rc

    from pelago.conf import resolve_vault_config

    updated_vcfg = resolve_vault_config(
        replace(vcfg, staging=replace(vcfg.staging, paths=remaining)),
        vcfg.pool_config,
        check_siblings=False,
    )
    save_vault_config(updated_vcfg)
    _rerender_vault_mount_if_present(updated_vcfg, active_backend)
    if _is_vault_mounted(updated_vcfg.mount, active_backend) and not updated_vcfg.resolved_staging:
        try:
            active_backend.setxattr(
                os.path.join(updated_vcfg.mount, ".mergerfs"),
                "user.mergerfs.category.create",
                derive_create_policy(updated_vcfg),
            )
        except OSError:
            pass
    print(f"Detached staging tier '{bpath}' from vault '{updated_vcfg.name}'.")
    return 0


def _pool_stage_add_cmd(
    argv: Sequence[str], *, simulate: bool, backend: SystemBackend
) -> int:
    usage = (
        "Usage: sudo pelago pool stage-add <pool> <path> [--ttl <duration>] [--min-free <size>] "
        "[--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]"
    )
    rc, pos, opts = _parse_stage_options(argv, allow_vault_flag=False, usage=usage)
    if rc == 2:
        return 0
    if rc != 0:
        return rc
    if len(pos) < 2:
        print(usage, file=sys.stderr)
        return 1
    pname, bpath_raw = pos[0], pos[1]
    try:
        pcfg = load_pool_config(pname)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not bpath.startswith("/") or ":" in bpath or "=" in bpath or not os.path.isdir(bpath):
        print(f"ERROR: '{bpath}' must be an existing directory without ':' or '='.", file=sys.stderr)
        return 1
    if _is_under_or_equal(bpath, pcfg.disk_mount_base):
        print(
            f"ERROR: '{bpath}' cannot be inside pool disk base '{pcfg.disk_mount_base}'.",
            file=sys.stderr,
        )
        return 1
    if any(m.path == bpath for m in pcfg.mirrors):
        print(
            f"ERROR: '{bpath}' collides with pool.mirrors in pool '{pcfg.name}'.",
            file=sys.stderr,
        )
        return 1
    if not _require_write_access(Path(pcfg.conf_path), simulate=simulate, backend=backend):
        return 1

    existing = next((s for s in pcfg.staging if s.path == bpath), None)
    try:
        merged = merge_stage_spec(
            bpath,
            existing=existing,
            ttl=opts["ttl"],
            min_free=opts["min_free"],
            high_water_pct=opts["high_water"],
            low_water_pct=opts["low_water"],
            backfill_age=opts["backfill_age"],
            backfill_max_pct=opts["backfill_max_pct"],
            scope="pool",
        )
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    new_staging: list[StageSpec] = []
    replaced = False
    for s in pcfg.staging:
        if s.path == bpath:
            new_staging.append(merged)
            replaced = True
        else:
            new_staging.append(s)
    if not replaced:
        new_staging.append(merged)

    if simulate:
        print(f"[SIMULATE] Would set '{bpath}' (ttl={merged.ttl_raw}) in pool.staging in {pcfg.conf_path}.")
        for vcfg in _load_pool_vault_configs(pcfg.name):
            active = vcfg.staging.use_pool_staging.value == "true" or (
                vcfg.staging.use_pool_staging.value == "auto" and vcfg.storage.replication <= 1
            )
            if active:
                print(
                    f"[SIMULATE] Would enable pool staging for '{vcfg.name}' at "
                    f"'{bpath}/{vcfg.branch_subdir}' (create=ff)."
                )
            else:
                print(
                    f"[SIMULATE] Would skip pool staging for replicated vault '{vcfg.name}' "
                    f"(replication={vcfg.storage.replication})."
                )
        for tip in check_staging_zfs_tuning(bpath, backend=backend):
            print(tip)
        return 0

    if existing is None or merged != existing:
        save_pool_config(replace(pcfg, staging=tuple(new_staging)))

    for vcfg in _load_pool_vault_configs(pcfg.name):
        active = vcfg.staging.use_pool_staging.value == "true" or (
            vcfg.staging.use_pool_staging.value == "auto" and vcfg.storage.replication <= 1
        )
        if active:
            s_dir = os.path.join(bpath, vcfg.branch_subdir)
            _attach_stage_live(vcfg, s_dir, backend)
            _rerender_vault_mount_if_present(vcfg, backend)
            print(f"Attached pool staging '{s_dir}=RW' (ttl={merged.ttl_raw}) to vault '{vcfg.name}'.")
        else:
            print(
                f"Skipped pool staging for replicated vault '{vcfg.name}' "
                f"(replication={vcfg.storage.replication})."
            )
    if existing is not None and merged != existing:
        print(f"Updated pool staging entry '{bpath}' (ttl={merged.ttl_raw}).")
    for tip in check_staging_zfs_tuning(bpath, backend=backend):
        print(tip)
    return 0


def _pool_stage_remove_cmd(
    argv: Sequence[str], *, simulate: bool, backend: SystemBackend
) -> int:
    pname = ""
    bpath_raw = ""
    skip_flush = False
    for arg in argv:
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago pool stage-remove <pool> <path> [--skip-flush]")
            return 0
        if arg == "--skip-flush":
            skip_flush = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for pool stage-remove.", file=sys.stderr)
            return 1
        elif not pname:
            pname = arg
        elif not bpath_raw:
            bpath_raw = arg
        else:
            print(f"ERROR: Unexpected arg '{arg}'.", file=sys.stderr)
            return 1
    if not pname or not bpath_raw:
        print("Usage: sudo pelago pool stage-remove <pool> <path> [--skip-flush]", file=sys.stderr)
        return 1

    try:
        pcfg = load_pool_config(pname)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    bpath = os.path.realpath(os.path.abspath(bpath_raw))
    if not _require_write_access(Path(pcfg.conf_path), simulate=simulate, backend=backend):
        return 1

    remaining = tuple(s for s in pcfg.staging if s.path != bpath)
    if len(remaining) == len(pcfg.staging):
        print(f"ERROR: '{bpath}' is not in pool.staging for pool '{pcfg.name}'.", file=sys.stderr)
        return 1

    if simulate:
        print(f"[SIMULATE] Would remove '{bpath}' from pool.staging in {pcfg.conf_path}.")
        for vcfg in _load_pool_vault_configs(pcfg.name):
            active = vcfg.staging.use_pool_staging.value == "true" or (
                vcfg.staging.use_pool_staging.value == "auto" and vcfg.storage.replication <= 1
            )
            if active and not skip_flush:
                print(
                    f"[SIMULATE] Would flush remaining units from '{bpath}/{vcfg.branch_subdir}' "
                    f"before detaching vault '{vcfg.name}'."
                )
        return 0

    for vcfg in _load_pool_vault_configs(pcfg.name):
        active = vcfg.staging.use_pool_staging.value == "true" or (
            vcfg.staging.use_pool_staging.value == "auto" and vcfg.storage.replication <= 1
        )
        if active:
            rc = _flush_and_detach_stage(
                vcfg, os.path.join(bpath, vcfg.branch_subdir), skip_flush=skip_flush, backend=backend
            )
            if rc != 0:
                return rc

    save_pool_config(replace(pcfg, staging=remaining))
    for vcfg in _load_pool_vault_configs(pcfg.name):
        _rerender_vault_mount_if_present(vcfg, backend)
        if _is_vault_mounted(vcfg.mount, backend) and not vcfg.resolved_staging:
            try:
                backend.setxattr(
                    os.path.join(vcfg.mount, ".mergerfs"),
                    "user.mergerfs.category.create",
                    derive_create_policy(vcfg),
                )
            except OSError:
                pass
    print(f"Removed pool staging '{bpath}' from pool '{pcfg.name}'.")
    return 0


def _evict_vault_staging_internal(
    vcfg: VaultConfig,
    *,
    mode: str,
    older_seconds: int,
    target_free_bytes: int,
    force: bool,
    simulate: bool,
    backend: SystemBackend,
    target_stage_dir: str | None = None,
) -> int:
    specs = resolve_vault_branch_specs(vcfg, backend)
    stage_set = {s.path.rstrip("/") for s in vcfg.resolved_staging}
    disks_cfg = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    drained_or_cordoned = {
        d.slot for d in disks_cfg if d.state in (DiskState.DRAINED, DiskState.CORDONED, DiskState.REMOVING)
    }

    hdd_branches: list[str] = []
    for bpath, bmode in specs:
        clean = bpath.rstrip("/")
        if clean in stage_set:
            continue
        if bmode not in ("RW", "RO"):
            continue
        if not backend.is_dir(clean):
            continue
        slot_guess = branch_disk_name(clean, vcfg.branch_subdir)
        if slot_guess.startswith("disk") and slot_guess[4:] in drained_or_cordoned:
            continue
        hdd_branches.append(clean)

    if not hdd_branches:
        print(
            f"ERROR: No active RW or RO pool branches found for vault '{vcfg.name}'; refusing stage-evict.",
            file=sys.stderr,
        )
        return 1

    eff_r = min(max(1, vcfg.storage.replication), len(hdd_branches))
    now_ep = backend.now_epoch()
    now_ns = now_ep * 1_000_000_000
    evicted_cnt = 0
    evicted_bytes = 0
    skipped_cnt = 0

    priv_mgr = PrivilegeManager(test_mode=backend.is_test_mode)
    with (
        priv_mgr.as_user(vcfg.user, vcfg.group),
        VaultStateDB(vcfg.name, readonly=simulate, vault_user=vcfg.user) as vdb,
    ):
        for st_spec in vcfg.resolved_staging:
            s_dir = st_spec.path
            if target_stage_dir is not None and s_dir.rstrip("/") != target_stage_dir.rstrip("/"):
                continue
            if not os.path.isdir(s_dir):
                continue
            s_root = st_spec.root_path or s_dir
            s_ttl = st_spec.ttl_seconds
            eff_mf_b = (
                st_spec.min_free_bytes
                if st_spec.min_free_bytes is not None
                else vcfg.effective_min_free_bytes
            )
            eff_hw = (
                st_spec.high_water_pct
                if st_spec.high_water_pct is not None
                else vcfg.staging.high_water_pct
            )
            eff_lw = (
                st_spec.low_water_pct
                if st_spec.low_water_pct is not None
                else vcfg.staging.low_water_pct
            )

            cat_map = {e.rel_path: e for e in vdb.list_catalog_entries(s_dir)}
            live_files = scan_files_in_root(s_dir, colocate=vcfg.colocate)

            try:
                dfs = backend.statvfs_info(s_dir, fallback_root=s_root)
                s_total, s_avail = dfs.total_bytes, dfs.avail_bytes
            except OSError:
                s_total, s_avail = 0, 0
            s_used_pct = ((s_total - s_avail) * 100 // s_total) if s_total > 0 else 0
            evict_for_space = (
                mode == "default"
                and not force
                and s_total > 0
                and (s_used_pct >= eff_hw or s_avail < eff_mf_b)
            )

            cands: list[tuple[int, float, bytes, Any, Any]] = []
            for fi in live_files:
                ce = cat_map.get(fi.rel_path)
                if ce is None and not force:
                    skipped_cnt += 1
                    continue
                cands.append(
                    (fi.mtime_ns, ce.synced_at if ce is not None else 0.0, fs_key(fi.rel_path), fi, ce)
                )
            cands.sort(key=lambda item: (item[0], item[1], item[2]))

            tier_evicted = 0
            for _mt, _sy, _k, fi, ce in cands:
                abs_file = os.path.join(s_dir, fi.rel_path)
                try:
                    cur_st = os.lstat(abs_file)
                except OSError:
                    continue
                if not stat.S_ISREG(cur_st.st_mode):
                    continue

                age_sec = max(0, (now_ns - cur_st.st_mtime_ns) // 1_000_000_000)
                eff_mode = "all" if (force and mode == "default") else mode
                if eff_mode == "older":
                    if age_sec < older_seconds:
                        continue
                elif eff_mode == "target":
                    if s_avail >= target_free_bytes:
                        break
                elif eff_mode == "default":
                    if (
                        evict_for_space
                        and s_used_pct < eff_hw
                        and s_used_pct <= eff_lw
                        and s_avail >= eff_mf_b
                    ):
                        evict_for_space = False
                    if age_sec < s_ttl and not evict_for_space:
                        continue

                if ce is not None and not force and not ce.matches_file(
                    cur_st.st_size, cur_st.st_mtime_ns
                ):
                    skipped_cnt += 1
                    continue

                if not simulate and has_open_writer(
                    abs_file,
                    staging_root=s_dir,
                    vault_mount=vcfg.mount,
                    backend=backend,
                ):
                    skipped_cnt += 1
                    continue

                live_cnt = 0
                for br in hdd_branches:
                    h_path = os.path.join(br, fi.rel_path)
                    try:
                        hst = os.lstat(h_path)
                    except OSError:
                        continue
                    if not stat.S_ISREG(hst.st_mode):
                        continue
                    if hst.st_size != cur_st.st_size:
                        continue
                    if ce is not None and ce.legacy_sec_only:
                        if (hst.st_mtime_ns // 1_000_000_000) >= (
                            cur_st.st_mtime_ns // 1_000_000_000
                        ):
                            live_cnt += 1
                    elif hst.st_mtime_ns >= cur_st.st_mtime_ns:
                        live_cnt += 1

                if live_cnt < eff_r or live_cnt < 1:
                    print(
                        f"WARN: Skipping {safe_display(s_dir)}:{safe_display(fi.rel_path)} "
                        f"(live HDD copies={live_cnt} < required={eff_r}).",
                        file=sys.stderr,
                    )
                    skipped_cnt += 1
                    continue

                if simulate:
                    print(
                        f"[SIMULATE] Would evict {safe_display(s_dir)}:{safe_display(fi.rel_path)} "
                        f"({format_human_bytes(cur_st.st_size)}, age={age_sec}s, {live_cnt} live HDD replica(s))"
                    )
                else:
                    try:
                        os.unlink(abs_file)
                    except OSError:
                        skipped_cnt += 1
                        continue
                    if ce is not None:
                        vdb.delete_catalog_entry(s_dir, fi.rel_path)
                    print(
                        f"[STAGE-EVICT] Evicted {safe_display(s_dir)}:{safe_display(fi.rel_path)} "
                        f"({format_human_bytes(cur_st.st_size)}, age={age_sec}s, {live_cnt} live HDD replica(s))"
                    )

                evicted_cnt += 1
                evicted_bytes += cur_st.st_size
                tier_evicted += 1
                s_avail += cur_st.st_size
                if s_total > 0:
                    s_used_pct = max(0, (s_total - s_avail) * 100 // s_total)

            if tier_evicted > 0 and not simulate:
                for root, _dirs, _files in os.walk(s_dir, topdown=False):
                    if root == s_dir:
                        continue
                    rel_r = os.path.relpath(root, s_dir)
                    first_seg = rel_r.split(os.sep, 1)[0]
                    if first_seg in (".scratch", ".temp") or first_seg.startswith(".pelago-"):
                        continue
                    try:
                        os.rmdir(root)
                    except OSError:
                        pass

    print(
        f"Stage evict summary ({vcfg.name}): evicted {evicted_cnt} file(s) "
        f"({format_human_bytes(evicted_bytes)}), skipped {skipped_cnt} un-backed/busy file(s)."
    )
    return 0


def run_stage_evict_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago stage-evict`."""
    usage = (
        "Usage: pelago stage-evict [<vault>] [--all | --older-than <duration> | "
        "--target-free <size>] [--force] [--simulate|--dry-run]"
    )
    vault_hint = vault_name or ""
    mode = "default"
    older_raw = ""
    target_free_raw = ""
    force = False
    is_sim = simulate

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(usage)
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_hint = argv[idx]
        elif arg == "--all":
            if mode != "default":
                print(
                    "ERROR: --all, --older-than, and --target-free are mutually exclusive.",
                    file=sys.stderr,
                )
                return 1
            mode = "all"
        elif arg == "--older-than":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --older-than requires a duration.", file=sys.stderr)
                return 1
            if mode != "default":
                print(
                    "ERROR: --all, --older-than, and --target-free are mutually exclusive.",
                    file=sys.stderr,
                )
                return 1
            idx += 1
            older_raw = argv[idx]
            mode = "older"
        elif arg.startswith("--older-than="):
            if mode != "default":
                print(
                    "ERROR: --all, --older-than, and --target-free are mutually exclusive.",
                    file=sys.stderr,
                )
                return 1
            older_raw = arg.split("=", 1)[1]
            mode = "older"
        elif arg == "--target-free":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: --target-free requires a size (e.g. 100G).", file=sys.stderr)
                return 1
            if mode != "default":
                print(
                    "ERROR: --all, --older-than, and --target-free are mutually exclusive.",
                    file=sys.stderr,
                )
                return 1
            idx += 1
            target_free_raw = argv[idx]
            mode = "target"
        elif arg.startswith("--target-free="):
            if mode != "default":
                print(
                    "ERROR: --all, --older-than, and --target-free are mutually exclusive.",
                    file=sys.stderr,
                )
                return 1
            target_free_raw = arg.split("=", 1)[1]
            mode = "target"
        elif arg == "--force":
            force = True
        elif arg in ("--simulate", "--dry-run"):
            is_sim = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for stage-evict.", file=sys.stderr)
            return 1
        elif not vault_hint:
            vault_hint = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}'.", file=sys.stderr)
            return 1
        idx += 1

    older_sec = 0
    target_free_b = 0
    if mode == "older":
        try:
            older_sec = parse_duration(older_raw)
        except (ValueError, TypeError):
            print(f"ERROR: Invalid --older-than '{older_raw}'.", file=sys.stderr)
            return 1
    elif mode == "target":
        try:
            target_free_b = parse_size(target_free_raw)
        except (ValueError, TypeError):
            print(f"ERROR: Invalid --target-free '{target_free_raw}'.", file=sys.stderr)
            return 1

    active_backend = backend if backend is not None else get_backend(simulate=is_sim)
    is_sim = is_sim or active_backend.is_simulate

    try:
        vcfg = load_vault_config(vault_hint or None)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if not vcfg.resolved_staging:
        print(f"Vault '{vcfg.name}' has no staging tiers configured.")
        return 0
    if vcfg.storage.replication < 1:
        print(
            f"ERROR: Cannot evict staging for vault '{vcfg.name}' with "
            f"REPLICATION={vcfg.storage.replication} (files on staging require flush to HDDs).",
            file=sys.stderr,
        )
        return 1

    v_lock: FileLock | None = None
    p_lock: FileLock | None = None
    try:
        if not is_sim:
            v_lock = _acquire_lock_with_timeout(vault_lock_path(vcfg.name), timeout_seconds=10.0)
            if v_lock is None:
                print(
                    f"ERROR: Reconciler lock is currently held for vault '{vcfg.name}'.",
                    file=sys.stderr,
                )
                return 1
            if vcfg.pool and os.environ.get("PELAGO_HOLD_POOL_LOCK") != "1":
                p_lock = _acquire_lock_with_timeout(pool_lock_path(vcfg.pool), timeout_seconds=10.0)
                if p_lock is None:
                    print(f"ERROR: Pool lock '{vcfg.pool}' is currently busy.", file=sys.stderr)
                    return 1

        return _evict_vault_staging_internal(
            vcfg,
            mode=mode,
            older_seconds=older_sec,
            target_free_bytes=target_free_b,
            force=force,
            simulate=is_sim,
            backend=active_backend,
        )
    finally:
        if p_lock is not None:
            p_lock.release()
        if v_lock is not None:
            v_lock.release()


# --- Config CLI (Reserved) ---


def run_config_cli(
    argv: Sequence[str],
    *,
    simulate: bool = False,
    json_output: bool = False,
) -> int:
    """CLI entrypoint for `pelago config ...` (reserved namespace)."""
    _ = (simulate, json_output)
    if not argv or argv[0] in ("-h", "--help", "help"):
        print(
            "Usage: pelago config <subcommand>\n\n"
            "No config subcommands are currently defined (reserved for future configuration utilities)."
        )
        return 0
    sub = argv[0]
    print(
        f"ERROR: Unknown config subcommand '{sub}'. Run 'pelago config --help' for usage.",
        file=sys.stderr,
    )
    return 1

# --- Replica Conflicts CLI ---


class _ConflictCliError(Exception):
    """Expected user-facing error raised during `pelago conflicts` execution."""

    def __init__(self, message: str, *, rc: int = 1) -> None:
        super().__init__(message)
        self.rc = rc


@dataclass(frozen=True, slots=True)
class _VaultDiskBranch:
    path: str
    disk_root: str
    disk_name: str
    mode: str
    is_cordoned: bool
    is_drained: bool
    is_removing: bool
    online: bool
    avail_bytes: int

    @property
    def is_healthy_rw(self) -> bool:
        return (
            self.online
            and self.mode == "RW"
            and not self.is_cordoned
            and not self.is_drained
            and not self.is_removing
        )


def _print_conflicts_usage() -> None:
    print(
        "Usage:\n"
        "  pelago conflicts [list] [<vault>] [--all] [--status open|resolved|dismissed|all] [--json]\n"
        "  pelago conflicts show <conflict_id> [--vault <vault>] [--json]\n"
        "  pelago conflicts restore <conflict_id> [--vault <vault>] [--to-canonical | --path <dest>] [--simulate] [--json]\n"
        "  pelago conflicts dismiss <conflict_id | --all> [--vault <vault>] [--delete-archive] [--simulate] [--json]\n"
        "  pelago conflicts prune [--vault <vault>] [--older-than <dur>] [--resolved-only | --all] [--simulate] [--json]"
    )


def _format_conflict_ts(ts: float) -> str:
    if ts <= 0.0:
        return "-"
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _validate_safe_relpath(rel_path: str) -> str:
    norm = normalize_relpath(rel_path)
    if not norm or norm == ".":
        return ""
    parts = [p for p in norm.split("/") if p and p != "."]
    if any(p == ".." for p in parts):
        raise _ConflictCliError(f"Unsafe relative path in conflict record: {rel_path!r}")
    return "/".join(parts)


def _conflict_canonical_rel(conflict: ReplicaConflict) -> str:
    u = _validate_safe_relpath(conflict.unit_rel)
    f_raw = normalize_relpath(conflict.file_rel)
    if not f_raw or f_raw == ".":
        return u
    f = _validate_safe_relpath(f_raw)
    if not u:
        return f
    return f"{u}/{f}"


def _resolve_archive_path_in_branch(branch_path: str | Path, archive_rel: str) -> Path | None:
    raw = archive_rel.strip().lstrip("/")
    while raw.startswith("./"):
        raw = raw[2:]
    parts = [seg for seg in raw.split("/") if seg and seg != "."]
    if len(parts) < 2 or parts[0] != CONFLICT_DIR_NAME or any(seg == ".." for seg in parts):
        return None
    return Path(branch_path).joinpath(*parts)


def _discover_vault_disk_branches(
    vcfg: VaultConfig, backend: SystemBackend
) -> list[_VaultDiskBranch]:
    raw_tb = os.environ.get("PELAGO_TEST_BRANCHES", "")
    tb_override = bool(
        backend.is_test_mode and raw_tb and _test_branches_apply_to_vault(vcfg, raw_tb)
    )
    if backend.is_test_mode and raw_tb and not tb_override:
        saved_tb = os.environ.pop("PELAGO_TEST_BRANCHES", None)
        try:
            specs = resolve_vault_branch_specs(vcfg, backend)
        finally:
            if saved_tb is not None:
                os.environ["PELAGO_TEST_BRANCHES"] = saved_tb
    else:
        specs = resolve_vault_branch_specs(vcfg, backend)

    stage_set = {s.path.rstrip("/") for s in vcfg.resolved_staging}
    seed_set = {s.path.rstrip("/") for s in vcfg.mirrors.seeds}
    disks = vcfg.pool_config.disks if vcfg.pool_config is not None else vcfg.disks
    disk_base = (
        vcfg.pool_config.disk_mount_base if vcfg.pool_config is not None else vcfg.disk_mount_base
    )
    allow_unmounted = (
        backend.is_test_mode or os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") == "1"
    )

    ordered_specs: list[tuple[str, str]] = []
    seen_paths: set[str] = set()
    for bpath, mode in specs:
        clean = bpath.rstrip("/") or "/"
        if clean in stage_set or clean in seed_set or clean in seen_paths:
            continue
        seen_paths.add(clean)
        ordered_specs.append((clean, mode))

    if (disk_base or disks) and not tb_override:
        for d in disks:
            d_root = resolve_disk_mount_path(d, disk_base)
            bpath = os.path.join(d_root, vcfg.branch_subdir).rstrip("/") or "/"
            if bpath in seen_paths:
                continue
            if not allow_unmounted and not backend.is_mounted(d_root):
                continue
            mode = (
                "RO"
                if d.state in (DiskState.DRAINED, DiskState.REMOVING)
                else ("NC" if d.state == DiskState.CORDONED else "RW")
            )
            seen_paths.add(bpath)
            ordered_specs.append((bpath, mode))

    branches: list[_VaultDiskBranch] = []
    for bpath, mode in ordered_specs:
        if not backend.is_dir(bpath):
            continue
        d_root = branch_disk_root(bpath, vcfg.branch_subdir)
        d_name = os.path.basename(d_root) or d_root
        matched_spec: DiskSpec | None = None
        for d in disks:
            expected_root = (
                resolve_disk_mount_path(d, disk_base) if (disk_base or d.mount_path) else ""
            )
            if d_name == f"disk{d.slot}" or (expected_root and d_root == expected_root):
                matched_spec = d
                d_name = f"disk{d.slot}"
                break
        is_cordoned = matched_spec.state == DiskState.CORDONED if matched_spec else mode == "NC"
        is_drained = matched_spec.state == DiskState.DRAINED if matched_spec else False
        is_removing = matched_spec.state == DiskState.REMOVING if matched_spec else False
        online = allow_unmounted or backend.is_mounted(d_root)
        avail_b = 0
        if online:
            try:
                avail_b = backend.statvfs_info(bpath, fallback_root=d_root).avail_bytes
            except OSError:
                avail_b = 0
        branches.append(
            _VaultDiskBranch(
                path=bpath,
                disk_root=d_root,
                disk_name=d_name,
                mode=mode,
                is_cordoned=is_cordoned,
                is_drained=is_drained,
                is_removing=is_removing,
                online=online,
                avail_bytes=avail_b,
            )
        )
    return branches


def _resolve_vault_uid_gid(vcfg: VaultConfig) -> tuple[int, int] | None:
    if vcfg.user == "root":
        return None
    try:
        pw = pwd.getpwnam(vcfg.user)
    except KeyError:
        return None
    uid = pw.pw_uid
    gid = grp.getgrnam(vcfg.group).gr_gid if vcfg.group else pw.pw_gid
    return uid, gid


def _precreate_vault_lock(vcfg: VaultConfig, backend: SystemBackend) -> None:
    if backend.is_test_mode or os.geteuid() != 0 or vcfg.user == "root":
        return
    resolved = _resolve_vault_uid_gid(vcfg)
    if resolved is None:
        return
    uid, gid = resolved
    vlock = vault_lock_path(vcfg.name)
    with suppress(OSError):
        vlock.parent.mkdir(parents=True, exist_ok=True)
        if not vlock.exists():
            fd = os.open(vlock, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chown(vlock, uid, gid)


def _prepare_conflict_user_paths(vcfg: VaultConfig, backend: SystemBackend) -> None:
    if backend.is_test_mode or os.geteuid() != 0 or vcfg.user == "root":
        return
    resolved = _resolve_vault_uid_gid(vcfg)
    if resolved is None:
        return
    uid, gid = resolved
    _precreate_vault_lock(vcfg, backend)

    with VaultStateDB(vcfg.name, vault_user=vcfg.user) as vdb:
        for p in (vdb.db_path, Path(f"{vdb.db_path}-journal")):
            with suppress(OSError):
                if p.name.endswith("-journal") and not p.exists():
                    fd = os.open(p, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
                    os.close(fd)
                if p.exists():
                    os.chmod(p, 0o644)
                    os.chown(p, uid, gid)


@contextmanager
def _vault_conflict_write_context(
    vcfg: VaultConfig, backend: SystemBackend
) -> Iterator[VaultStateDB]:
    p_lock: FileLock | None = None
    v_lock: FileLock | None = None
    priv_mgr = PrivilegeManager(test_mode=backend.is_test_mode)
    try:
        if vcfg.pool and os.environ.get("PELAGO_HOLD_POOL_LOCK") != "1":
            try:
                p_lock = _acquire_lock_with_timeout(pool_lock_path(vcfg.pool), timeout_seconds=10.0)
            except PermissionError as exc:
                raise _ConflictCliError(
                    f"Permission denied acquiring pool lock for '{vcfg.pool}' (run with sudo)."
                ) from exc
            if p_lock is None:
                raise _ConflictCliError(f"Pool lock '{vcfg.pool}' is currently busy.")

        _prepare_conflict_user_paths(vcfg, backend)
        with priv_mgr.as_user(vcfg.user, vcfg.group):
            try:
                v_lock = _acquire_lock_with_timeout(
                    vault_lock_path(vcfg.name), timeout_seconds=10.0
                )
            except PermissionError as exc:
                raise _ConflictCliError(
                    f"Permission denied acquiring lock for vault '{vcfg.name}' (run with sudo)."
                ) from exc
            if v_lock is None:
                raise _ConflictCliError(
                    f"Reconciler lock is currently held for vault '{vcfg.name}'."
                )
            try:
                with VaultStateDB(vcfg.name, vault_user=vcfg.user) as vdb:
                    yield vdb
            except (PermissionError, sqlite3.OperationalError) as exc:
                raise _ConflictCliError(
                    f"Cannot update state database for vault '{vcfg.name}': {exc}"
                ) from exc
    finally:
        if v_lock is not None:
            v_lock.release()
        if p_lock is not None:
            p_lock.release()


@contextmanager
def _open_conflict_db(
    vcfg: VaultConfig, backend: SystemBackend, *, simulate: bool
) -> Iterator[VaultStateDB]:
    if simulate:
        with VaultStateDB(vcfg.name, readonly=True) as vdb:
            yield vdb
    else:
        with _vault_conflict_write_context(vcfg, backend) as vdb:
            yield vdb


def _resolve_target_vaults(
    vault_arg: str, *, explicit_all_vaults: bool = False
) -> list[VaultConfig]:
    has_env_conf = bool(os.environ.get("PELAGO_CONF", "").strip())
    if vault_arg and not explicit_all_vaults:
        return [load_vault_config(vault_arg)]
    if has_env_conf and not explicit_all_vaults and not vault_arg:
        return [load_vault_config(None)]
    cdir = get_conf_dir()
    return [load_vault_config(vn, conf_dir=cdir) for vn in list_vaults(cdir)]


def _resolve_vault_and_conflict(
    conflict_id: str, vault_arg: str
) -> tuple[VaultConfig, ReplicaConflict]:
    has_env_conf = bool(os.environ.get("PELAGO_CONF", "").strip())
    if vault_arg or has_env_conf:
        vcfg = load_vault_config(vault_arg or None)
        with VaultStateDB(vcfg.name, readonly=True) as vdb:
            conflict = vdb.get_replica_conflict(conflict_id)
        if conflict is None:
            raise _ConflictCliError(
                f"Conflict '{conflict_id}' not found in vault '{vcfg.name}'."
            )
        return vcfg, conflict

    cdir = get_conf_dir()
    matches: list[tuple[VaultConfig, ReplicaConflict]] = []
    for vn in list_vaults(cdir):
        try:
            vcfg = load_vault_config(vn, conf_dir=cdir)
        except (ConfigError, FileNotFoundError):
            continue
        with VaultStateDB(vcfg.name, readonly=True) as vdb:
            conflict = vdb.get_replica_conflict(conflict_id)
        if conflict is not None:
            matches.append((vcfg, conflict))
    if not matches:
        raise _ConflictCliError(f"Conflict '{conflict_id}' not found.")
    if len(matches) > 1:
        names = ", ".join(v.name for v, _ in matches)
        raise _ConflictCliError(
            f"Conflict '{conflict_id}' found in multiple vaults ({names}); specify --vault."
        )
    return matches[0]


def _conflict_to_dict(c: ReplicaConflict, *, vault_name: str) -> dict[str, Any]:
    return {
        "conflict_id": c.conflict_id,
        "vault": vault_name,
        "unit_rel": safe_display(c.unit_rel),
        "file_rel": safe_display(c.file_rel),
        "canonical_rel": safe_display(_conflict_canonical_rel(c)),
        "reason": c.reason,
        "winner_disk": c.winner_disk,
        "winner_size": c.winner_size,
        "winner_mtime_ns": c.winner_mtime_ns,
        "winner_blake2b": c.winner_blake2b,
        "loser_disk": c.loser_disk,
        "loser_size": c.loser_size,
        "loser_mtime_ns": c.loser_mtime_ns,
        "loser_blake2b": c.loser_blake2b,
        "archive_rel": safe_display(c.archive_rel),
        "archive_disks": list(c.archive_disks),
        "detected_at": c.detected_at,
        "status": c.status,
        "resolved_at": c.resolved_at,
        "note": c.note,
    }


def _locate_archive_candidates(
    conflict: ReplicaConflict,
    branches: Sequence[_VaultDiskBranch],
    backend: SystemBackend,
) -> list[tuple[_VaultDiskBranch, Path]]:
    if not conflict.archive_rel:
        return []
    preferred = set(conflict.archive_disks)
    ordered = [b for b in branches if b.online and b.disk_name in preferred] + [
        b for b in branches if b.online and b.disk_name not in preferred
    ]
    found: list[tuple[_VaultDiskBranch, Path]] = []
    for br in ordered:
        arch_path = _resolve_archive_path_in_branch(br.path, conflict.archive_rel)
        if arch_path is not None and backend.path_exists(arch_path):
            found.append((br, arch_path))
    return found


def _prune_empty_conflict_dirs(conflict_root: Path) -> int:
    if not os.path.isdir(conflict_root) or os.path.islink(conflict_root):
        return 0
    removed = 0
    for cur, _dirs, _files in os.walk(conflict_root, topdown=False):
        with suppress(OSError):
            os.rmdir(cur)
            removed += 1
    return removed


def _remove_archive_from_branches(
    archive_rel: str,
    branches: Sequence[_VaultDiskBranch],
    backend: SystemBackend,
    *,
    simulate: bool,
) -> int:
    if not archive_rel:
        return 0
    removed = 0
    for br in branches:
        if not br.online:
            continue
        arch_path = _resolve_archive_path_in_branch(br.path, archive_rel)
        if arch_path is None or not backend.path_exists(arch_path):
            continue
        removed += 1
        if simulate:
            continue
        if os.path.isdir(arch_path) and not os.path.islink(arch_path):
            shutil.rmtree(arch_path)
        elif os.path.lexists(arch_path):
            os.unlink(arch_path)
        _prune_empty_conflict_dirs(Path(br.path) / CONFLICT_DIR_NAME)
    return removed


def _create_symlink_noreplace(
    target: str,
    dst_path: Path,
    src_st: os.stat_result | None,
    backend: SystemBackend,
    *,
    non_posix: bool,
) -> None:
    if non_posix:
        raise CopyError(
            errno.ENOTSUP, f"Cannot restore symlink onto non-POSIX destination: {dst_path}"
        )
    if backend.is_simulate and isinstance(backend, SimulateOverlayBackend):
        if backend.path_exists(dst_path):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path))
        backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
        backend.simulate_copy(dst_path, dst_path, 0)
        return

    os.makedirs(dst_path.parent, exist_ok=True)
    tmp_link = dst_path.parent / f".pelago-tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    try:
        os.symlink(target, tmp_link)
        if src_st is not None:
            with suppress(OSError):
                if os.geteuid() == 0:
                    os.lchown(tmp_link, src_st.st_uid, src_st.st_gid)
            with suppress(OSError):
                os.utime(
                    tmp_link,
                    ns=(src_st.st_atime_ns, src_st.st_mtime_ns),
                    follow_symlinks=False,
                )
        try:
            backend.renameat2(None, tmp_link, None, dst_path, RENAME_NOREPLACE)
        except OSError as exc:
            if exc.errno == errno.EEXIST:
                raise FileExistsError(
                    errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                ) from exc
            if exc.errno not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):
                raise
            if os.path.lexists(dst_path):
                raise FileExistsError(
                    errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                ) from exc
            os.replace(tmp_link, dst_path)
    finally:
        if os.path.lexists(tmp_link):
            with suppress(OSError):
                os.unlink(tmp_link)


def _trees_identical_for_restore(src_dir: Path, dst_dir: Path) -> bool:
    if not (os.path.isdir(dst_dir) and not os.path.islink(dst_dir)):
        return False
    stack: list[tuple[Path, Path]] = [(src_dir, dst_dir)]
    while stack:
        cur_s, cur_d = stack.pop()
        with os.scandir(cur_s) as sit, os.scandir(cur_d) as dit:
            s_entries = {e.name: e for e in sit if not e.name.startswith(".pelago-tmp.")}
            d_entries = {e.name: e for e in dit if not e.name.startswith(".pelago-tmp.")}
        if s_entries.keys() != d_entries.keys():
            return False
        for name, se in s_entries.items():
            de = d_entries[name]
            sst = se.stat(follow_symlinks=False)
            dst = de.stat(follow_symlinks=False)
            if stat.S_ISDIR(sst.st_mode):
                if not stat.S_ISDIR(dst.st_mode):
                    return False
                stack.append((Path(se.path), Path(de.path)))
            elif stat.S_ISLNK(sst.st_mode):
                if not stat.S_ISLNK(dst.st_mode) or os.readlink(se.path) != os.readlink(de.path):
                    return False
            elif stat.S_ISREG(sst.st_mode):
                if not stat.S_ISREG(dst.st_mode) or sst.st_size != dst.st_size:
                    return False
                if compute_file_blake2b(se.path) != compute_file_blake2b(de.path):
                    return False
            else:
                return False
    return True


def _entry_identity(path: Path) -> tuple[str, str, str]:
    """Return (kind, blake2b, symlink_target) for an existing non-simulated path."""
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode):
        return ("symlink", "", os.readlink(path))
    if stat.S_ISDIR(st.st_mode):
        return ("dir", "", "")
    return ("file", compute_file_blake2b(path), "")


def _matches_archived_entry(
    candidate: Path,
    archived_path: Path,
    archived_kind: str,
    archived_hash: str,
    archived_link: str,
) -> bool:
    st = os.lstat(candidate)
    if stat.S_ISLNK(st.st_mode):
        return archived_kind == "symlink" and os.readlink(candidate) == archived_link
    if stat.S_ISDIR(st.st_mode):
        return archived_kind == "dir" and _trees_identical_for_restore(archived_path, candidate)
    if stat.S_ISREG(st.st_mode):
        return (
            archived_kind == "file"
            and st.st_size == os.lstat(archived_path).st_size
            and compute_file_blake2b(candidate) == archived_hash
        )
    return False


def _remove_verified_duplicate_canonical(
    dup_path: Path,
    archived_path: Path,
    kind: str,
    *,
    non_posix: bool,
    backend: SystemBackend,
) -> None:
    if kind == "file":
        if not safe_remove_copied_file(
            dup_path, archived_path, non_posix=non_posix, backend=backend
        ):
            # Hashes already matched; mtime_ns may differ slightly across copies.
            os.unlink(dup_path)
    elif kind == "symlink":
        os.unlink(dup_path)
    elif kind == "dir":
        safe_remove_copied_tree(dup_path, archived_path, non_posix=non_posix, backend=backend)
        if os.path.isdir(dup_path) and not os.path.islink(dup_path):
            shutil.rmtree(dup_path)


def _archive_canonical_before_restore(
    existing_branches: Sequence[_VaultDiskBranch],
    target_branches: Sequence[_VaultDiskBranch],
    canonical_rel: str,
    *,
    replication: int,
    backend: SystemBackend,
) -> list[str]:
    archived_rels: list[str] = []
    ref_kind = ""
    ref_arch_abs: Path | None = None
    ref_hash = ""
    ref_link = ""

    for br in existing_branches:
        canon_path = Path(br.path) / canonical_rel
        if not os.path.lexists(canon_path):
            continue
        eff_np = backend.is_non_posix(br.path)
        if ref_arch_abs is not None and _matches_archived_entry(
            canon_path, ref_arch_abs, ref_kind, ref_hash, ref_link
        ):
            _remove_verified_duplicate_canonical(
                canon_path, ref_arch_abs, ref_kind, non_posix=eff_np, backend=backend
            )
            continue

        cur_kind, cur_hash, cur_link = _entry_identity(canon_path)
        abs_arch, rel_arch = archive_to_conflicts(
            canon_path,
            br.path,
            canonical_rel,
            disk_label=br.disk_name,
            backend=backend,
            verify_checksum=True,
            non_posix=eff_np,
        )
        if replication > 1 and len(target_branches) > 1:
            replicate_conflict_archive(
                abs_arch,
                rel_arch,
                [tb.path for tb in target_branches],
                backend=backend,
                verify_checksum=True,
                non_posix=eff_np,
            )
        archived_rels.append(rel_arch)
        if ref_arch_abs is None:
            ref_kind = cur_kind
            ref_arch_abs = abs_arch
            ref_hash = cur_hash
            ref_link = cur_link

    return archived_rels


def _conflicts_list_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    json_output: bool,
) -> int:
    vault_arg = vault_name or ""
    pos_vault = ""
    show_all = False
    status_filter = "open"
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(
                "Usage: pelago conflicts [list] [<vault>] [--all] "
                "[--status open|resolved|dismissed|all] [--json]"
            )
            return 0
        if arg in ("--all", "-a"):
            show_all = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg == "--status":
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print("ERROR: Option '--status' requires a status value.", file=sys.stderr)
                return 1
            idx += 1
            status_filter = argv[idx].strip().lower()
        elif arg.startswith("--status="):
            status_filter = arg.split("=", 1)[1].strip().lower()
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for conflicts list.", file=sys.stderr)
            return 1
        elif not pos_vault:
            pos_vault = arg
            vault_arg = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for conflicts list.", file=sys.stderr)
            return 1
        idx += 1

    if status_filter not in ("open", "resolved", "dismissed", "all"):
        print(
            f"ERROR: Invalid --status '{status_filter}' (expected open, resolved, dismissed, or all).",
            file=sys.stderr,
        )
        return 1
    if pos_vault and show_all:
        print("ERROR: --all cannot be combined with a vault name.", file=sys.stderr)
        return 1

    try:
        vaults = _resolve_target_vaults(vault_arg, explicit_all_vaults=show_all)
        db_status: str | None = None if status_filter == "all" else status_filter
        all_rows: list[dict[str, Any]] = []
        open_total = 0
        for vcfg in vaults:
            with VaultStateDB(vcfg.name, readonly=True) as vdb:
                open_total += vdb.count_open_conflicts()
                conflicts = vdb.list_replica_conflicts(status=db_status)
            for c in conflicts:
                all_rows.append(_conflict_to_dict(c, vault_name=vcfg.name))
    except (ConfigError, FileNotFoundError, _ConflictCliError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if use_json:
        print(
            json.dumps(
                {
                    "status_filter": status_filter,
                    "vaults": [v.name for v in vaults],
                    "total": len(all_rows),
                    "open_conflicts": open_total,
                    "conflicts": all_rows,
                },
                indent=2,
            )
        )
        return 0

    if not vaults:
        print("No Pelago vaults configured.")
        return 0
    if not all_rows:
        scope_msg = f" in vault '{vaults[0].name}'" if len(vaults) == 1 and vault_arg else ""
        label = "conflicts" if status_filter == "all" else f"{status_filter} conflicts"
        print(f"No {label}{scope_msg}.")
        return 0

    print(
        f"{'ID':<17}  {'VAULT':<10}  {'STATUS':<9}  {'REASON':<17}  "
        f"{'WINNER->LOSER':<16}  {'DETECTED':<19}  PATH"
    )
    for row in all_rows:
        pair = f"{row['winner_disk'] or '?'} vs {row['loser_disk'] or '?'}"
        print(
            f"{row['conflict_id']:<17}  {row['vault']:<10}  {row['status']:<9}  "
            f"{row['reason']:<17}  {pair:<16}  {_format_conflict_ts(float(row['detected_at'])):<19}  "
            f"{row['canonical_rel']}"
        )
    return 0


def _conflicts_show_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    conflict_id = ""
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: pelago conflicts show <conflict_id> [--vault <vault>] [--json]")
            return 0
        if arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for conflicts show.", file=sys.stderr)
            return 1
        elif not conflict_id:
            conflict_id = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for conflicts show.", file=sys.stderr)
            return 1
        idx += 1

    if not conflict_id:
        print("ERROR: conflicts show requires <conflict_id>.", file=sys.stderr)
        return 1

    try:
        vcfg, conflict = _resolve_vault_and_conflict(conflict_id, vault_arg)
    except (ConfigError, FileNotFoundError, _ConflictCliError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    branches = _discover_vault_disk_branches(vcfg, backend)
    arch_present = [
        br.disk_name for br, _p in _locate_archive_candidates(conflict, branches, backend)
    ]
    canonical_rel = _conflict_canonical_rel(conflict)
    canon_present = [
        br.disk_name
        for br in branches
        if br.online and canonical_rel and backend.path_exists(os.path.join(br.path, canonical_rel))
    ]
    with VaultStateDB(vcfg.name, readonly=True) as vdb:
        manifest = vdb.get_replica_manifest(conflict.unit_rel, conflict.file_rel or ".")

    payload = _conflict_to_dict(conflict, vault_name=vcfg.name)
    payload["archive_present_branches"] = arch_present
    payload["canonical_present_branches"] = canon_present
    payload["canonical_manifest"] = (
        {
            "unit_rel": safe_display(manifest.unit_rel),
            "file_rel": safe_display(manifest.file_rel),
            "entry_type": manifest.entry_type,
            "size_bytes": manifest.size_bytes,
            "mtime_ns": manifest.mtime_ns,
            "blake2b": manifest.blake2b,
            "disks": list(manifest.disks),
            "synced_at": manifest.synced_at,
            "verified_at": manifest.verified_at,
        }
        if manifest is not None
        else None
    )

    if use_json:
        print(json.dumps(payload, indent=2))
        return 0

    print(f"Conflict ID      : {conflict.conflict_id}")
    print(f"Vault            : {vcfg.name}")
    print(f"Status           : {conflict.status}")
    print(f"Reason           : {conflict.reason or '-'}")
    print(f"Canonical Path   : {safe_display(canonical_rel)}")
    print(f"Unit / File Rel  : {safe_display(conflict.unit_rel)} / {safe_display(conflict.file_rel)}")
    print(
        f"Winner           : {conflict.winner_disk or '-'} "
        f"({format_human_bytes(conflict.winner_size)}, mtime_ns={conflict.winner_mtime_ns}, "
        f"blake2b={conflict.winner_blake2b or '-'})"
    )
    print(
        f"Loser            : {conflict.loser_disk or '-'} "
        f"({format_human_bytes(conflict.loser_size)}, mtime_ns={conflict.loser_mtime_ns}, "
        f"blake2b={conflict.loser_blake2b or '-'})"
    )
    print(f"Archive Rel      : {safe_display(conflict.archive_rel) or '-'}")
    print(f"Archive Disks DB : {', '.join(conflict.archive_disks) or '-'}")
    arch_disk_str = "(none)" if not conflict.archive_rel else (", ".join(arch_present) or "(missing)")
    print(f"Archive On Disk  : {arch_disk_str}")
    print(f"Canonical On Disk: {', '.join(canon_present) or '(absent)'}")
    print(f"Detected At      : {_format_conflict_ts(conflict.detected_at)}")
    if conflict.resolved_at > 0.0:
        print(f"Resolved At      : {_format_conflict_ts(conflict.resolved_at)}")
    if conflict.note:
        print(f"Note             : {conflict.note}")
    return 0


def _pick_restore_target_branches(
    vcfg: VaultConfig,
    conflict: ReplicaConflict,
    branches: Sequence[_VaultDiskBranch],
    canonical_rel: str,
    backend: SystemBackend,
) -> tuple[list[_VaultDiskBranch], list[_VaultDiskBranch]]:
    healthy_rw = [b for b in branches if b.is_healthy_rw]
    if not healthy_rw:
        raise _ConflictCliError(f"No healthy RW branches available for vault '{vcfg.name}'.")

    existing_canon = [
        b for b in healthy_rw if backend.path_exists(os.path.join(b.path, canonical_rel))
    ]
    eff_replicas = min(max(1, vcfg.storage.replication), len(healthy_rw))
    if vcfg.storage.replication <= 1:
        eff_replicas = 1

    targets = list(existing_canon)
    if len(targets) < eff_replicas:
        seen = {b.path for b in targets}
        preferred_order = sorted(
            (b for b in healthy_rw if b.path not in seen),
            key=lambda b: (
                0
                if b.disk_name == conflict.loser_disk
                else (1 if b.disk_name == conflict.winner_disk else 2),
                -b.avail_bytes,
                b.disk_name,
            ),
        )
        for cand in preferred_order:
            targets.append(cand)
            if len(targets) >= eff_replicas:
                break
    return targets, existing_canon


def _upsert_restored_dir_manifest(
    vdb: VaultStateDB,
    vcfg: VaultConfig,
    conflict: ReplicaConflict,
    sample_dir: Path,
    target_branches: Sequence[_VaultDiskBranch],
    backend: SystemBackend,
) -> None:
    file_rel_base = normalize_relpath(conflict.file_rel)
    if not file_rel_base:
        file_rel_base = "."
    vdb.delete_replica_manifest_entries([(conflict.unit_rel, file_rel_base)])
    scanned = scan_unit_entries(sample_dir, vcfg.colocate, backend=backend)
    disks_csv = ",".join(tb.disk_name for tb in target_branches)
    now_ts = float(backend.now())
    entries: list[ReplicaManifestEntry] = []
    for sub_rel, info in scanned.items():
        if info.entry_type not in ("file", "symlink") or info.is_excluded:
            continue
        if file_rel_base == ".":
            entry_file_rel = sub_rel
        else:
            entry_file_rel = f"{file_rel_base}/{sub_rel}" if sub_rel != "." else file_rel_base
        entry_abs = sample_dir if sub_rel == "." else (sample_dir / sub_rel)
        digest = compute_file_blake2b(entry_abs) if info.entry_type == "file" else ""
        entries.append(
            ReplicaManifestEntry(
                unit_rel=conflict.unit_rel,
                file_rel=entry_file_rel,
                entry_type=info.entry_type,
                size_bytes=info.size_bytes,
                mtime_ns=info.mtime_ns,
                blake2b=digest,
                symlink_target=info.symlink_target,
                disks_csv=disks_csv,
                synced_at=now_ts,
                verified_at=now_ts,
            )
        )
    vdb.upsert_replica_manifest_batch(entries)


def _conflicts_restore_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    simulate: bool,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    conflict_id = ""
    to_canonical = False
    custom_path = ""
    use_sim = simulate or backend.is_simulate
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(
                "Usage: pelago conflicts restore <conflict_id> [--vault <vault>] "
                "[--to-canonical | --path <dest>] [--simulate] [--json]"
            )
            return 0
        if arg == "--to-canonical":
            to_canonical = True
        elif arg == "--path":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--path' requires a destination path.", file=sys.stderr)
                return 1
            idx += 1
            custom_path = argv[idx]
        elif arg.startswith("--path="):
            custom_path = arg.split("=", 1)[1]
            if not custom_path:
                print("ERROR: Option '--path=' requires a destination path.", file=sys.stderr)
                return 1
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for conflicts restore.", file=sys.stderr)
            return 1
        elif not conflict_id:
            conflict_id = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for conflicts restore.", file=sys.stderr)
            return 1
        idx += 1

    if to_canonical and custom_path:
        print("ERROR: --to-canonical and --path are mutually exclusive.", file=sys.stderr)
        return 1
    if not conflict_id:
        print("ERROR: conflicts restore requires <conflict_id>.", file=sys.stderr)
        return 1

    try:
        vcfg, conflict = _resolve_vault_and_conflict(conflict_id, vault_arg)
        if not conflict.archive_rel:
            detail = f" ({conflict.note})" if conflict.note else ""
            raise _ConflictCliError(
                f"Cannot restore: no archived payload exists for {conflict.conflict_id}{detail}."
            )
        canonical_rel = _conflict_canonical_rel(conflict)
        if not custom_path and not canonical_rel:
            raise _ConflictCliError(
                f"Conflict '{conflict_id}' has no canonical path for --to-canonical."
            )

        branches = _discover_vault_disk_branches(vcfg, backend)
        candidates = _locate_archive_candidates(conflict, branches, backend)
        if not candidates:
            raise _ConflictCliError(
                f"Archived conflict payload '{safe_display(conflict.archive_rel)}' "
                f"not found on any branch of vault '{vcfg.name}'."
            )
        _src_branch, src_archive = candidates[0]

        src_is_link = os.path.islink(src_archive)
        src_is_dir = (not src_is_link) and backend.is_dir(src_archive)
        src_is_reg = (not src_is_link) and (not src_is_dir)

        if custom_path:
            dest_p = Path(custom_path)
            if (not os.path.islink(dest_p)) and backend.is_dir(dest_p) and not src_is_dir:
                fallback_name = Path(canonical_rel).name if canonical_rel else src_archive.name
                dst_target = dest_p / fallback_name
            else:
                dst_target = dest_p
            if backend.path_exists(dst_target):
                raise _ConflictCliError(f"Destination path already exists: {dst_target}")

            if use_sim:
                note_str = f"restored to {dst_target}"
                payload: dict[str, Any] = {
                    "conflict_id": conflict.conflict_id,
                    "vault": vcfg.name,
                    "simulate": True,
                    "target": "path",
                    "canonical_rel": safe_display(canonical_rel),
                    "dest_path": safe_display(str(dst_target)),
                    "restored_to": [safe_display(str(dst_target))],
                    "archived_canonical": [],
                    "blake2b": "",
                    "status": "resolved",
                    "note": note_str,
                }
                if use_json:
                    print(json.dumps(payload, indent=2))
                else:
                    print(
                        f"[SIMULATE] Would restore {conflict.conflict_id} "
                        f"({safe_display(str(src_archive))}) -> {safe_display(str(dst_target))}"
                    )
                return 0

            restored_hash = ""
            with _vault_conflict_write_context(vcfg, backend) as vdb:
                eff_np = backend.is_non_posix(
                    dst_target.parent if dst_target.parent.exists() else dst_target
                )
                if src_is_dir:
                    copy_tree_verified(
                        src_archive,
                        dst_target,
                        backend=backend,
                        verify_checksum=True,
                        non_posix=eff_np,
                        allow_overwrite=False,
                        exclude_names=frozenset(),
                    )
                elif src_is_link:
                    _create_symlink_noreplace(
                        os.readlink(src_archive),
                        dst_target,
                        os.lstat(src_archive),
                        backend,
                        non_posix=eff_np,
                    )
                else:
                    fres = copy_file_verified(
                        src_archive,
                        dst_target,
                        backend=backend,
                        verify_checksum=True,
                        non_posix=eff_np,
                        preserve_owner=True,
                        atomic=True,
                        noreplace=True,
                    )
                    restored_hash = fres.blake2b
                note_str = f"restored to {dst_target}"
                vdb.update_conflict_status(conflict.conflict_id, "resolved", note=note_str)

            payload = {
                "conflict_id": conflict.conflict_id,
                "vault": vcfg.name,
                "simulate": False,
                "target": "path",
                "canonical_rel": safe_display(canonical_rel),
                "dest_path": safe_display(str(dst_target)),
                "restored_to": [safe_display(str(dst_target))],
                "archived_canonical": [],
                "blake2b": restored_hash,
                "status": "resolved",
                "note": note_str,
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"[CONFLICTS] Restored {conflict.conflict_id} to {safe_display(str(dst_target))}"
                )
            return 0

        # Default target: --to-canonical
        target_branches, existing_canon = _pick_restore_target_branches(
            vcfg, conflict, branches, canonical_rel, backend
        )
        if use_sim:
            note_str = (
                f"restored to canonical across {','.join(tb.disk_name for tb in target_branches)}"
            )
            sim_archived = [
                safe_display(os.path.join(eb.path, canonical_rel)) for eb in existing_canon
            ]
            payload = {
                "conflict_id": conflict.conflict_id,
                "vault": vcfg.name,
                "simulate": True,
                "target": "canonical",
                "canonical_rel": safe_display(canonical_rel),
                "dest_path": "",
                "restored_to": [tb.disk_name for tb in target_branches],
                "archived_canonical": sim_archived,
                "blake2b": conflict.loser_blake2b if src_is_reg else "",
                "status": "resolved",
                "note": note_str,
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"[SIMULATE] Would restore {conflict.conflict_id} ({safe_display(canonical_rel)}) "
                    f"onto {', '.join(tb.disk_name for tb in target_branches)}"
                    + (
                        f" after archiving {len(existing_canon)} canonical copy(s)"
                        if existing_canon
                        else ""
                    )
                )
            return 0

        restored_hash = ""
        archived_rels: list[str] = []
        with _vault_conflict_write_context(vcfg, backend) as vdb:
            if existing_canon:
                archived_rels = _archive_canonical_before_restore(
                    existing_canon,
                    target_branches,
                    canonical_rel,
                    replication=vcfg.storage.replication,
                    backend=backend,
                )

            if src_is_reg:
                src_st = os.lstat(src_archive)
                restored_hash = compute_file_blake2b(src_archive)
                for tb in target_branches:
                    dst_canon = Path(tb.path) / canonical_rel
                    copy_file_verified(
                        src_archive,
                        dst_canon,
                        backend=backend,
                        verify_checksum=True,
                        expected_blake2b=restored_hash,
                        non_posix=backend.is_non_posix(tb.path),
                        preserve_owner=True,
                        atomic=True,
                        noreplace=True,
                    )
                now_ts = float(backend.now())
                vdb.upsert_replica_manifest(
                    ReplicaManifestEntry(
                        unit_rel=conflict.unit_rel,
                        file_rel=conflict.file_rel or ".",
                        entry_type="file",
                        size_bytes=src_st.st_size,
                        mtime_ns=src_st.st_mtime_ns,
                        blake2b=restored_hash,
                        disks_csv=",".join(tb.disk_name for tb in target_branches),
                        synced_at=now_ts,
                        verified_at=now_ts,
                    )
                )
            elif src_is_link:
                src_st = os.lstat(src_archive)
                link_target = os.readlink(src_archive)
                posix_disks: list[str] = []
                for tb in target_branches:
                    eff_np = backend.is_non_posix(tb.path)
                    if eff_np:
                        continue
                    dst_canon = Path(tb.path) / canonical_rel
                    _create_symlink_noreplace(
                        link_target, dst_canon, src_st, backend, non_posix=False
                    )
                    posix_disks.append(tb.disk_name)
                if not posix_disks:
                    raise _ConflictCliError(
                        "Cannot restore symlink onto non-POSIX target branches."
                    )
                now_ts = float(backend.now())
                vdb.upsert_replica_manifest(
                    ReplicaManifestEntry(
                        unit_rel=conflict.unit_rel,
                        file_rel=conflict.file_rel or ".",
                        entry_type="symlink",
                        size_bytes=src_st.st_size,
                        mtime_ns=src_st.st_mtime_ns,
                        symlink_target=link_target,
                        disks_csv=",".join(posix_disks),
                        synced_at=now_ts,
                        verified_at=now_ts,
                    )
                )
            else:
                for tb in target_branches:
                    dst_canon = Path(tb.path) / canonical_rel
                    copy_tree_verified(
                        src_archive,
                        dst_canon,
                        backend=backend,
                        verify_checksum=True,
                        non_posix=backend.is_non_posix(tb.path),
                        allow_overwrite=False,
                        exclude_names=frozenset(),
                    )
                _upsert_restored_dir_manifest(
                    vdb, vcfg, conflict, src_archive, target_branches, backend
                )

            note_str = (
                f"restored to canonical across {','.join(tb.disk_name for tb in target_branches)}"
            )
            if archived_rels:
                note_str += f" (previous canonical archived: {', '.join(archived_rels)})"
            vdb.update_conflict_status(conflict.conflict_id, "resolved", note=note_str)

        payload = {
            "conflict_id": conflict.conflict_id,
            "vault": vcfg.name,
            "simulate": False,
            "target": "canonical",
            "canonical_rel": safe_display(canonical_rel),
            "dest_path": "",
            "restored_to": [tb.disk_name for tb in target_branches],
            "archived_canonical": [safe_display(r) for r in archived_rels],
            "blake2b": restored_hash,
            "status": "resolved",
            "note": note_str,
        }
        if use_json:
            print(json.dumps(payload, indent=2))
        else:
            print(
                f"[CONFLICTS] Restored {conflict.conflict_id} ({safe_display(canonical_rel)}) "
                f"across {', '.join(tb.disk_name for tb in target_branches)}"
            )
        return 0
    except (ConfigError, FileNotFoundError, OSError, CopyError, _ConflictCliError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


def _conflicts_dismiss_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    simulate: bool,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    conflict_id = ""
    dismiss_all = False
    delete_archive = False
    use_sim = simulate or backend.is_simulate
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(
                "Usage: pelago conflicts dismiss <conflict_id | --all> [--vault <vault>] "
                "[--delete-archive] [--simulate] [--json]"
            )
            return 0
        if arg == "--all":
            dismiss_all = True
        elif arg == "--delete-archive":
            delete_archive = True
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for conflicts dismiss.", file=sys.stderr)
            return 1
        elif not conflict_id:
            conflict_id = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for conflicts dismiss.", file=sys.stderr)
            return 1
        idx += 1

    if dismiss_all and conflict_id:
        print("ERROR: --all cannot be combined with <conflict_id>.", file=sys.stderr)
        return 1
    if not dismiss_all and not conflict_id:
        print("ERROR: conflicts dismiss requires <conflict_id> or --all.", file=sys.stderr)
        return 1

    try:
        targets_by_vault: list[tuple[VaultConfig, list[ReplicaConflict]]] = []
        if dismiss_all:
            for vcfg in _resolve_target_vaults(vault_arg, explicit_all_vaults=False):
                with VaultStateDB(vcfg.name, readonly=True) as vdb:
                    items = vdb.list_replica_conflicts(status="open")
                if items:
                    targets_by_vault.append((vcfg, items))
        else:
            vcfg, conflict = _resolve_vault_and_conflict(conflict_id, vault_arg)
            targets_by_vault.append((vcfg, [conflict]))

        results: list[dict[str, Any]] = []
        deleted_files_total = 0

        for vcfg, items in targets_by_vault:
            need_branches = delete_archive and any(c.archive_rel for c in items)
            branches = _discover_vault_disk_branches(vcfg, backend) if need_branches else []
            target_ids = {c.conflict_id for c in items}
            with _open_conflict_db(vcfg, backend, simulate=use_sim) as vdb:
                all_c = vdb.list_replica_conflicts()
                remaining_open = {
                    c.archive_rel
                    for c in all_c
                    if c.status == "open" and c.conflict_id not in target_ids and c.archive_rel
                }
                for c in items:
                    if not use_sim:
                        vdb.update_conflict_status(c.conflict_id, "dismissed")
                    skipped_shared = bool(
                        delete_archive and c.archive_rel and c.archive_rel in remaining_open
                    )
                    del_cnt = (
                        _remove_archive_from_branches(
                            c.archive_rel, branches, backend, simulate=use_sim
                        )
                        if (delete_archive and c.archive_rel and not skipped_shared)
                        else 0
                    )
                    deleted_files_total += del_cnt
                    results.append(
                        {
                            "conflict_id": c.conflict_id,
                            "vault": vcfg.name,
                            "archive_rel": safe_display(c.archive_rel),
                            "deleted_files": del_cnt,
                            "skipped_shared": skipped_shared,
                        }
                    )
    except (ConfigError, FileNotFoundError, OSError, _ConflictCliError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if use_json:
        print(
            json.dumps(
                {
                    "simulate": use_sim,
                    "delete_archive": delete_archive,
                    "dismissed": results,
                    "dismissed_count": len(results),
                    "deleted_archive_files": deleted_files_total,
                },
                indent=2,
            )
        )
        return 0

    if not results:
        print("No open conflicts to dismiss.")
        return 0

    prefix = "[SIMULATE] Would dismiss" if use_sim else "[CONFLICTS] Dismissed"
    print(f"{prefix} {len(results)} conflict(s) (archive copies removed: {deleted_files_total}).")
    for item in results:
        if item["skipped_shared"]:
            print(
                f"  {item['conflict_id']}: kept shared archive '{item['archive_rel']}' "
                "(referenced by another open conflict)"
            )
    return 0


def _conflicts_prune_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    simulate: bool,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    older_raw = ""
    older_sec: int | None = None
    include_all = False
    resolved_only_flag = False
    use_sim = simulate or backend.is_simulate
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print(
                "Usage: pelago conflicts prune [--vault <vault>] [--older-than <dur>] "
                "[--resolved-only | --all] [--simulate] [--json]"
            )
            return 0
        if arg == "--resolved-only":
            resolved_only_flag = True
        elif arg == "--all":
            include_all = True
        elif arg == "--older-than":
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print("ERROR: Option '--older-than' requires a duration.", file=sys.stderr)
                return 1
            idx += 1
            older_raw = argv[idx]
        elif arg.startswith("--older-than="):
            older_raw = arg.split("=", 1)[1]
            if not older_raw:
                print("ERROR: Option '--older-than=' requires a duration.", file=sys.stderr)
                return 1
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for conflicts prune.", file=sys.stderr)
            return 1
        elif not vault_arg:
            vault_arg = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for conflicts prune.", file=sys.stderr)
            return 1
        idx += 1

    if include_all and resolved_only_flag:
        print("ERROR: --resolved-only and --all are mutually exclusive.", file=sys.stderr)
        return 1
    if older_raw:
        try:
            older_sec = parse_duration(older_raw)
        except (ValueError, TypeError) as exc:
            print(f"ERROR: Invalid --older-than '{older_raw}': {exc}", file=sys.stderr)
            return 1

    try:
        vaults = _resolve_target_vaults(vault_arg, explicit_all_vaults=False)
        now_ts = backend.now()
        pruned_rows: list[dict[str, Any]] = []
        deleted_files_total = 0

        for vcfg in vaults:
            branches = _discover_vault_disk_branches(vcfg, backend)

            with _open_conflict_db(vcfg, backend, simulate=use_sim) as vdb:
                all_c = vdb.list_replica_conflicts()
                to_prune: list[ReplicaConflict] = []
                for c in all_c:
                    if not include_all and c.status == "open":
                        continue
                    if older_sec is not None:
                        ref_ts = (
                            c.resolved_at
                            if (c.status != "open" and c.resolved_at > 0.0)
                            else c.detected_at
                        )
                        if (now_ts - ref_ts) < older_sec:
                            continue
                    to_prune.append(c)
                prune_ids = {c.conflict_id for c in to_prune}
                kept_archives = {
                    c.archive_rel
                    for c in all_c
                    if c.conflict_id not in prune_ids and c.archive_rel
                }
                for c in to_prune:
                    if not use_sim:
                        vdb.delete_replica_conflict(c.conflict_id)
                    skipped_ref = bool(c.archive_rel and c.archive_rel in kept_archives)
                    del_cnt = (
                        _remove_archive_from_branches(
                            c.archive_rel, branches, backend, simulate=use_sim
                        )
                        if (c.archive_rel and not skipped_ref)
                        else 0
                    )
                    deleted_files_total += del_cnt
                    pruned_rows.append(
                        {
                            "conflict_id": c.conflict_id,
                            "vault": vcfg.name,
                            "status": c.status,
                            "archive_rel": safe_display(c.archive_rel),
                            "deleted_files": del_cnt,
                            "skipped_referenced": skipped_ref,
                        }
                    )
                if not use_sim:
                    for br in branches:
                        if br.online:
                            _prune_empty_conflict_dirs(Path(br.path) / CONFLICT_DIR_NAME)
    except (ConfigError, FileNotFoundError, OSError, _ConflictCliError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if use_json:
        print(
            json.dumps(
                {
                    "simulate": use_sim,
                    "include_all": include_all,
                    "older_than_seconds": older_sec,
                    "pruned": pruned_rows,
                    "pruned_count": len(pruned_rows),
                    "deleted_archive_files": deleted_files_total,
                },
                indent=2,
            )
        )
        return 0

    if not pruned_rows:
        print("No conflict records matched prune criteria.")
        return 0

    prefix = "[SIMULATE] Would prune" if use_sim else "[CONFLICTS] Pruned"
    print(
        f"{prefix} {len(pruned_rows)} conflict record(s) "
        f"(archive copies removed: {deleted_files_total})."
    )
    return 0


def _split_conflicts_subcommand(argv: Sequence[str]) -> tuple[str, list[str]]:
    raw = list(argv)
    if not raw:
        return "list", []

    val_flags = ("-v", "--vault", "--status", "--older-than", "--path")
    sub_names = ("list", "show", "restore", "dismiss", "prune")
    idx = 0
    while idx < len(raw):
        tok = raw[idx]
        if tok in val_flags:
            idx += 2
            continue
        if tok.startswith("-"):
            idx += 1
            continue
        if tok == "help":
            rest = raw[:idx] + raw[idx + 1 :]
            if rest and rest[0] in sub_names:
                return rest[0], ["--help"]
            return "help", []
        if tok in sub_names:
            return tok, raw[:idx] + raw[idx + 1 :]
        return "positional", raw

    if "-h" in raw or "--help" in raw:
        return "help", []
    return "list", raw


def run_conflicts_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago conflicts [list|show|restore|dismiss|prune]`."""
    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    sub, rest = _split_conflicts_subcommand(argv)

    if sub == "help":
        _print_conflicts_usage()
        return 0
    if sub == "positional":
        first = rest[0]
        known_vaults = set(list_vaults())
        env_conf = os.environ.get("PELAGO_CONF", "").strip()
        if first in known_vaults or first.endswith(".toml") or (env_conf and Path(env_conf).stem == first):
            sub = "list"
        else:
            print(f"ERROR: Unknown conflicts subcommand '{first}'.", file=sys.stderr)
            _print_conflicts_usage()
            return 1

    if sub == "list":
        return _conflicts_list_cmd(rest, vault_name=vault_name, json_output=json_output)
    if sub == "show":
        return _conflicts_show_cmd(
            rest, vault_name=vault_name, json_output=json_output, backend=active_backend
        )
    if sub == "restore":
        return _conflicts_restore_cmd(
            rest,
            vault_name=vault_name,
            simulate=simulate,
            json_output=json_output,
            backend=active_backend,
        )
    if sub == "dismiss":
        return _conflicts_dismiss_cmd(
            rest,
            vault_name=vault_name,
            simulate=simulate,
            json_output=json_output,
            backend=active_backend,
        )
    if sub == "prune":
        return _conflicts_prune_cmd(
            rest,
            vault_name=vault_name,
            simulate=simulate,
            json_output=json_output,
            backend=active_backend,
        )

    print(f"ERROR: Unknown conflicts subcommand '{sub}'.", file=sys.stderr)
    _print_conflicts_usage()
    return 1


# --- Vault State DB Health & Repair CLI ---


def _print_db_usage() -> None:
    print(
        "Usage:\n"
        "  pelago db status [<vault> | --all] [--json]\n"
        "  pelago db repair <vault> [--force] [--simulate] [--json]"
    )


def _inspect_vault_db_record(
    vcfg: VaultConfig,
    *,
    backend: SystemBackend,
) -> dict[str, Any]:
    db_health, integrity_summary = _collect_vault_db_and_integrity(vcfg, backend=backend)
    alerts: list[str] = []
    if db_health["status"] == "corrupt":
        alerts.append("DB-ERROR")
    if integrity_summary is not None:
        if int(integrity_summary.get("overdue_files", 0)) > 0:
            alerts.append("INTEGRITY-OVERDUE")
        if bool(integrity_summary.get("budget_deficit", False)):
            alerts.append("INTEGRITY-BUDGET")
    return {
        **db_health,
        "integrity_active": vcfg.integrity_active,
        "verify_deadline_seconds": vcfg.integrity.verify_deadline_seconds,
        "integrity": integrity_summary,
        "alerts": alerts,
    }


def _format_db_status_table(records: Sequence[dict[str, Any]]) -> str:
    header = (
        f"{'VAULT':<12}  {'HEALTH':<18}  {'SCHEMA':<6}  {'JOURNAL/SYNC':<14}  "
        f"{'SIZE':<10}  {'MANIFEST':>8}  {'DIR_CACHE':>9}  {'CONFLICTS':>9}  INTEGRITY"
    )
    lines: list[str] = [header]
    for r in records:
        status = str(r["status"])
        health_col = "[DB-ERROR] corrupt" if status == "corrupt" else status
        schema_col = f"v{r['schema_version']}" if r["schema_version"] else "-"
        jmode = str(r["journal_mode"] or "")
        smode = str(r["sync_mode"] or "")
        mode_col = f"{jmode}/{smode}" if (jmode or smode) else "-"
        sz = int(r["size_bytes"])
        size_col = format_human_bytes(sz) if (sz > 0 or status != "missing") else "-"
        mf_col = str(int(r["manifest_rows"])) if status == "ok" else "-"
        dc_col = str(int(r["dir_cache_rows"])) if status == "ok" else "-"
        cf_col = str(int(r["conflict_rows"])) if status == "ok" else "-"
        ig = r.get("integrity")
        if status == "corrupt":
            ig_col = "[DB-ERROR]"
        elif status == "missing":
            ig_col = "uninitialized"
        elif not r.get("integrity_active"):
            ig_col = "disabled"
        elif isinstance(ig, dict):
            budget_tag = "DEFICIT [INTEGRITY-BUDGET]" if ig.get("budget_deficit") else "OK"
            ov = int(ig.get("overdue_files", 0))
            ov_tag = f"{ov} [INTEGRITY-OVERDUE]" if ov > 0 else "0"
            ig_col = (
                f"baselined {int(ig.get('baselined_files', 0))}/{int(ig.get('tracked_files', 0))}, "
                f"overdue {ov_tag}, budget {budget_tag}"
            )
        else:
            ig_col = "-"
        lines.append(
            f"{r['vault']!s:<12}  {health_col:<18}  {schema_col:<6}  {mode_col:<14}  "
            f"{size_col:<10}  {mf_col:>8}  {dc_col:>9}  {cf_col:>9}  {ig_col}"
        )

    for r in records:
        lines.append(f"  {r['vault']} path: {r['db_path']} ({int(r['size_bytes'])} B)")
        if r["status"] == "corrupt":
            detail = r.get("detail") or "database corruption detected"
            lines.append(
                f"    [DB-ERROR] {detail} — run: pelago db repair {r['vault']}"
            )
        ig = r.get("integrity")
        if isinstance(ig, dict):
            ov = int(ig.get("overdue_files", 0))
            if ov > 0:
                age_s = format_duration(int(ig.get("oldest_unverified_age_seconds", 0)))
                lines.append(
                    f"    [INTEGRITY-OVERDUE] {ov} file(s) overdue "
                    f"(verified_within_deadline={int(ig.get('verified_within_deadline', 0))}/"
                    f"{int(ig.get('baselined_files', 0))}, oldest_age={age_s})"
                )
            if ig.get("budget_deficit"):
                req_b = format_human_bytes(int(ig.get("required_bytes_per_pass", 0)))
                got_b = format_human_bytes(int(ig.get("achieved_bytes_per_pass", 0)))
                lines.append(
                    f"    [INTEGRITY-BUDGET] budget deficit streak="
                    f"{int(ig.get('budget_deficit_streak', 0))} "
                    f"(req={req_b}/pass, got={got_b}/pass)"
                )
    return "\n".join(lines)


def _db_status_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    explicit_vault = bool(vault_name)
    pos_vault = ""
    show_all = False
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: pelago db status [<vault> | --all] [--json]")
            return 0
        if arg in ("--all", "-a"):
            show_all = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
            explicit_vault = True
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
            explicit_vault = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for db status.", file=sys.stderr)
            return 1
        elif not pos_vault:
            pos_vault = arg
            vault_arg = arg
            explicit_vault = True
        else:
            print(f"ERROR: Unexpected argument '{arg}' for db status.", file=sys.stderr)
            return 1
        idx += 1

    if explicit_vault and show_all:
        print("ERROR: --all cannot be combined with a vault name.", file=sys.stderr)
        return 1

    has_env_conf = bool(os.environ.get("PELAGO_CONF", "").strip())
    if (vault_arg or has_env_conf) and not show_all:
        try:
            vcfg = load_vault_config(vault_arg or None)
        except FileNotFoundError as exc:
            print(
                f"ERROR: Configuration file not found: {exc.filename or vault_arg}",
                file=sys.stderr,
            )
            return 1
        except ConfigError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        rec = _inspect_vault_db_record(vcfg, backend=backend)
        if use_json:
            print(json.dumps(rec, indent=2))
        else:
            print(_format_db_status_table([rec]))
        return 1 if rec["status"] == "corrupt" else 0

    cdir = get_conf_dir()
    vaults = list_vaults(cdir)
    if not vaults:
        if use_json:
            print(json.dumps({"vaults": [], "corrupt_vaults": []}, indent=2))
        else:
            print(f"No Pelago vaults configured in {cdir}.")
        return 0

    records: list[dict[str, Any]] = []
    for vn in vaults:
        try:
            vcfg = load_vault_config(vn, conf_dir=cdir)
        except (ConfigError, FileNotFoundError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        records.append(_inspect_vault_db_record(vcfg, backend=backend))

    corrupt_vaults = [str(r["vault"]) for r in records if r["status"] == "corrupt"]
    if use_json:
        print(json.dumps({"vaults": records, "corrupt_vaults": corrupt_vaults}, indent=2))
    else:
        print(_format_db_status_table(records))
    return 1 if corrupt_vaults else 0


def _db_repair_cmd(
    argv: Sequence[str],
    *,
    vault_name: str | None,
    simulate: bool,
    json_output: bool,
    backend: SystemBackend,
) -> int:
    vault_arg = vault_name or ""
    force = False
    use_sim = simulate or backend.is_simulate
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            print("Usage: pelago db repair <vault> [--force] [--simulate] [--json]")
            return 0
        if arg in ("-f", "--force"):
            force = True
        elif arg in ("--simulate", "--dry-run"):
            use_sim = True
        elif arg == "--json":
            use_json = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1] or argv[idx + 1].startswith("-"):
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for db repair.", file=sys.stderr)
            return 1
        elif not vault_arg:
            vault_arg = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}' for db repair.", file=sys.stderr)
            return 1
        idx += 1

    has_env_conf = bool(os.environ.get("PELAGO_CONF", "").strip())
    if not vault_arg and not has_env_conf:
        print("ERROR: db repair requires <vault>.", file=sys.stderr)
        return 1

    try:
        vcfg = load_vault_config(vault_arg or None)
    except FileNotFoundError as exc:
        print(
            f"ERROR: Configuration file not found: {exc.filename or vault_arg}",
            file=sys.stderr,
        )
        return 1
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    next_steps = [
        f"pelago reconcile {vcfg.name}",
        f"pelago scrub {vcfg.name} --seed-missing",
    ]

    if use_sim:
        health = VaultStateDB.inspect_db_health(vcfg.name)
        if health.status == "ok" and not force:
            payload: dict[str, Any] = {
                "vault": vcfg.name,
                "db_path": safe_display(health.db_path),
                "previous_status": health.status,
                "previous_detail": health.detail,
                "forced": force,
                "simulate": True,
                "action": "skipped_healthy",
                "repaired": False,
                "quarantine_path": "",
                "next_steps": [],
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"[SIMULATE] Database for vault '{vcfg.name}' is healthy "
                    f"({safe_display(health.db_path)}); no repair needed (pass --force to quarantine)."
                )
            return 0
        if health.status == "missing" and not force:
            payload = {
                "vault": vcfg.name,
                "db_path": safe_display(health.db_path),
                "previous_status": health.status,
                "previous_detail": health.detail,
                "forced": force,
                "simulate": True,
                "action": "skipped_missing",
                "repaired": False,
                "quarantine_path": "",
                "next_steps": next_steps,
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"[SIMULATE] No state database exists for vault '{vcfg.name}' "
                    f"({safe_display(health.db_path)}); nothing to quarantine."
                )
            return 0
        payload = {
            "vault": vcfg.name,
            "db_path": safe_display(health.db_path),
            "previous_status": health.status,
            "previous_detail": health.detail,
            "forced": force,
            "simulate": True,
            "action": "would_quarantine",
            "repaired": False,
            "quarantine_path": "",
            "next_steps": next_steps,
        }
        if use_json:
            print(json.dumps(payload, indent=2))
        else:
            print(
                f"[SIMULATE] Would quarantine state database for vault '{vcfg.name}' "
                f"({safe_display(health.db_path)}) and recreate fresh schema v3 DB."
            )
            print(
                f"Next steps: automatic re-baselining on 'pelago reconcile {vcfg.name}' "
                f"or 'pelago scrub {vcfg.name} --seed-missing'"
            )
        return 0

    db_path = get_state_dir() / "vaults" / f"{vcfg.name}.db"
    if not _require_write_access(db_path, simulate=False, backend=backend):
        return 1

    priv_mgr = PrivilegeManager(test_mode=backend.is_test_mode)
    _precreate_vault_lock(vcfg, backend)
    v_lock = FileLock(vault_lock_path(vcfg.name), exclusive=True, blocking=False)
    try:
        with priv_mgr.as_user(vcfg.user, vcfg.group):
            try:
                v_lock.acquire()
            except PermissionError as exc:
                print(
                    f"ERROR: Permission denied acquiring lock for vault '{vcfg.name}' "
                    f"(run with sudo): {exc}",
                    file=sys.stderr,
                )
                return 1
            except (BlockingIOError, OSError) as exc:
                if isinstance(exc, BlockingIOError) or exc.errno in (
                    errno.EAGAIN,
                    errno.EWOULDBLOCK,
                ):
                    print(
                        f"ERROR: Reconciler lock is currently held for vault '{vcfg.name}'; "
                        "retry when idle.",
                        file=sys.stderr,
                    )
                    return 1
                raise

        health = VaultStateDB.inspect_db_health(vcfg.name)
        if health.status == "ok" and not force:
            payload = {
                "vault": vcfg.name,
                "db_path": safe_display(health.db_path),
                "previous_status": health.status,
                "previous_detail": health.detail,
                "forced": False,
                "simulate": False,
                "action": "skipped_healthy",
                "repaired": False,
                "quarantine_path": "",
                "next_steps": [],
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"Database for vault '{vcfg.name}' is healthy "
                    f"(status=ok, schema=v{health.schema_version or '?'}, "
                    f"path={safe_display(health.db_path)}); no repair needed "
                    "(pass --force to quarantine and recreate)."
                )
            return 0

        if health.status == "missing" and not force:
            payload = {
                "vault": vcfg.name,
                "db_path": safe_display(health.db_path),
                "previous_status": health.status,
                "previous_detail": health.detail,
                "forced": False,
                "simulate": False,
                "action": "skipped_missing",
                "repaired": False,
                "quarantine_path": "",
                "next_steps": next_steps,
            }
            if use_json:
                print(json.dumps(payload, indent=2))
            else:
                print(
                    f"No state database exists for vault '{vcfg.name}' "
                    f"({safe_display(health.db_path)}); nothing to quarantine. "
                    f"Run 'pelago reconcile {vcfg.name}' or 'pelago scrub {vcfg.name} --seed-missing'."
                )
            return 0

        q_path = VaultStateDB.quarantine_corrupt_db(
            vcfg.name,
            vault_user=vcfg.user,
            vault_group=vcfg.group,
        )
        if q_path is None and force:
            with VaultStateDB(
                vcfg.name,
                vault_user=vcfg.user or None,
                auto_import=False,
            ):
                pass
            if os.geteuid() == 0 and (vcfg.user or vcfg.group):
                resolved = _resolve_vault_uid_gid(vcfg)
                if resolved is not None:
                    uid, gid = resolved
                    for p in (db_path, Path(f"{db_path}-journal")):
                        if p.exists():
                            os.chmod(p, 0o644)
                            os.chown(p, uid, gid)

        q_disp = safe_display(str(q_path)) if q_path is not None else ""
        payload = {
            "vault": vcfg.name,
            "db_path": safe_display(health.db_path),
            "previous_status": health.status,
            "previous_detail": health.detail,
            "forced": force,
            "simulate": False,
            "action": "quarantined" if q_path is not None else "initialized",
            "repaired": True,
            "quarantine_path": q_disp,
            "next_steps": next_steps,
        }
        if use_json:
            print(json.dumps(payload, indent=2))
        else:
            if q_disp:
                print(f"[DB-REPAIR] Quarantined state database for vault '{vcfg.name}':")
                print(f"  Quarantined : {q_disp}")
            else:
                print(f"[DB-REPAIR] Initialized fresh state database for vault '{vcfg.name}':")
            print(f"  Recreated   : {safe_display(health.db_path)} (fresh schema v3)")
            print("Next steps:")
            print(
                f"  - Automatic re-baselining will run on the next 'pelago reconcile {vcfg.name}' pass"
            )
            print(f"  - Or seed baselines immediately: pelago scrub {vcfg.name} --seed-missing")
        return 0
    except (PermissionError, OSError, sqlite3.DatabaseError) as exc:
        print(
            f"ERROR: Failed to repair state database for vault '{vcfg.name}': {exc}",
            file=sys.stderr,
        )
        return 1
    finally:
        v_lock.release()


def _split_db_subcommand(argv: Sequence[str]) -> tuple[str, list[str]]:
    raw = list(argv)
    if not raw:
        return "status", []

    val_flags = ("-v", "--vault")
    sub_names = ("status", "repair")
    idx = 0
    while idx < len(raw):
        tok = raw[idx]
        if tok in val_flags:
            idx += 2
            continue
        if tok.startswith("-"):
            idx += 1
            continue
        if tok == "help":
            rest = raw[:idx] + raw[idx + 1 :]
            if rest and rest[0] in sub_names:
                return rest[0], ["--help"]
            return "help", []
        if tok in sub_names:
            return tok, raw[:idx] + raw[idx + 1 :]
        return tok, raw[:idx] + raw[idx + 1 :]

    if "-h" in raw or "--help" in raw:
        return "help", []
    return "status", raw


def run_db_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago db [status|repair]`."""
    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    sub, rest = _split_db_subcommand(argv)

    if sub == "help":
        _print_db_usage()
        return 0
    if sub == "status":
        return _db_status_cmd(
            rest,
            vault_name=vault_name,
            json_output=json_output,
            backend=active_backend,
        )
    if sub == "repair":
        return _db_repair_cmd(
            rest,
            vault_name=vault_name,
            simulate=simulate,
            json_output=json_output,
            backend=active_backend,
        )

    print(f"ERROR: Unknown db subcommand '{sub}'.", file=sys.stderr)
    _print_db_usage()
    return 1
