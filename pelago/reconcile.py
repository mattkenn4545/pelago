"""Pool and vault reconciliation engine for Pelago 1.2.0."""

from __future__ import annotations

import errno
import hashlib
import json
import math
import os
import shutil
import sqlite3
import stat
import sys
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Literal, Protocol

from pelago import get_conf_dir, get_log_dir, get_share_dir, get_state_dir
from pelago.conf import (
    ConfigError,
    atomic_write_text,
    build_mergerfs_options,
    derive_create_policy,
    list_vaults,
    load_pool_config,
    load_vault_config,
    save_pool_config,
    vaults_in_pool,
)
from pelago.copier import (
    CONFLICT_DIR_NAME,
    DEFAULT_SYNC_EXCLUDES,
    NON_POSIX_MTIME_TOLERANCE_NS,
    SafeRemoveResult,
    TransferCancelledError,
    archive_to_conflicts,
    compute_file_blake2b,
    copy_file_verified,
    copy_tree_verified,
    execute_transfer_job,
    replicate_conflict_archive,
    safe_remove_copied_file,
    safe_remove_copied_tree,
    sync_dir_incremental,
)
from pelago.models import (
    ActiveTransfer,
    BalanceStrategy,
    BranchInfo,
    ColocateConfig,
    DbHealthStatus,
    DiskSpec,
    DiskState,
    FileInfo,
    IntegrityHealthSummary,
    MirrorMode,
    MirrorSpec,
    PoolConfig,
    PoolSnapshot,
    ReapEvent,
    ReplicaConflict,
    ReplicaManifestEntry,
    ScrubIssue,
    ScrubReport,
    SplitClass,
    TransferJob,
    TransferKind,
    TransferResult,
    UnitEntryInfo,
    UnitInfo,
    VaultConfig,
    format_bytes,
    format_duration,
    format_human_bytes,
    parse_size,
    resolve_disk_mount_path,
)
from pelago.planner import (
    active_rw_branches,
    analyze_replicas,
    build_plan_dict,
    check_preemption,
    compute_balance_plan,
    compute_reapable_headroom,
    effective_priority,
    find_split_units,
    pick_destination_branch_for_size,
    plan_equalizer_moves,
    plan_reap_candidates,
    resolve_vault_role,
)
from pelago.scanner import (
    branch_disk_name,
    branch_unit_exists,
    classify_path,
    classify_path_detail,
    classify_unit_for_relpath,
    compute_tree_digest,
    file_matches_filters,
    find_open_writers,
    has_open_writer,
    is_ignored_entry_name,
    normalize_relpath,
    scan_branch_units,
    scan_files_in_root,
    scan_pool_snapshot,
    scan_unit_entries,
    unit_has_excluded_on_any_branch,
)
from pelago.scheduler import OnCompleteFn, SpindleScheduler
from pelago.state_db import (
    LogSilenceState,
    MirrorStateRecord,
    PoolStateDB,
    VaultStateDB,
    list_staged_relpaths_across_pool,
)
from pelago.sys_ops import (
    RENAME_EXCHANGE,
    FileLock,
    PrivilegeManager,
    SimulateOverlayBackend,
    SystemBackend,
    fs_key,
    get_backend,
    make_disk_busy_yield_cb,
    mirror_lock_path,
    pool_lock_path,
    safe_display,
    set_io_priority_idle,
    systemd_escape_mount,
    vault_lock_path,
)

__all__ = [
    "reconcile_pool",
    "reconcile_vault",
    "run_rebalance_cli",
    "run_scrub_cli",
    "scrub_vault",
]

_NS_PER_SEC = 1_000_000_000
_ORPHAN_MAX_AGE_SEC = 3600
_PROGRESS_DB_INTERVAL_SEC = 0.5


def _sanitize_json(obj: object) -> object:
    """Recursively sanitize surrogateescape strings before JSON serialization."""
    if isinstance(obj, str):
        return safe_display(obj)
    if isinstance(obj, dict):
        return {_sanitize_json(k): _sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_json(item) for item in obj]
    return obj


def _format_ts(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _effective_parallel_limit(vault: VaultConfig) -> int:
    if vault.rebalance.parallel is not None:
        return max(1, min(32, vault.rebalance.parallel))
    return min(8, max(2, os.cpu_count() or 4))


def _resolve_backend(backend: SystemBackend | None, simulate: bool) -> SystemBackend:
    if backend is None:
        return get_backend(simulate=simulate)
    if simulate and not backend.is_simulate:
        return SimulateOverlayBackend(backend)
    return backend


def _sim_overlay(backend: SystemBackend) -> SimulateOverlayBackend | None:
    if backend.is_simulate and isinstance(backend, SimulateOverlayBackend):
        return backend
    return None


@dataclass(slots=True)
class _SimCounters:
    copy_count: int = 0
    copy_bytes: int = 0
    delete_count: int = 0
    delete_bytes: int = 0
    reap_count: int = 0
    reap_bytes: int = 0
    mirror_copy_count: int = 0
    mirror_copy_bytes: int = 0
    mirror_delete_count: int = 0
    mirror_delete_bytes: int = 0
    mirror_archive_count: int = 0
    mirror_archive_bytes: int = 0
    stage_flush_count: int = 0
    stage_flush_bytes: int = 0
    stage_sync_count: int = 0
    stage_sync_bytes: int = 0
    stage_evict_count: int = 0
    stage_evict_bytes: int = 0
    stage_backfill_count: int = 0
    stage_backfill_bytes: int = 0


class _VaultLogger:
    """Per-vault logger implementing 0.5.5 [NO-CHANGE]/[RESUME] log silencing."""

    def __init__(
        self,
        vault: VaultConfig,
        backend: SystemBackend,
        db: VaultStateDB | None,
        *,
        simulate: bool,
        verbose: bool = False,
        quiet_stdout: bool = False,
    ) -> None:
        self.vault = vault
        self.backend = backend
        self.db = db
        self.simulate = simulate
        self.verbose = verbose
        self.quiet_stdout = quiet_stdout
        self.quiet_after = vault.rebalance.log_quiet_after_seconds
        self.log_path = get_log_dir() / f"{vault.name}.log"
        self.had_change = False
        self.resume_checked = False
        self.passive_lines: list[tuple[str, str, str]] = []
        self._lock = threading.Lock()

    def _emit_line(self, line: str, *, to_file: bool = True) -> None:
        disp = safe_display(line)
        if not self.quiet_stdout:
            print(disp, flush=True)
        if not to_file or self.simulate:
            return
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.log_path, "a", encoding="utf-8", errors="replace") as fh:
                fh.write(disp + "\n")
        except OSError:
            pass

    def _mark_active_locked(self) -> None:
        if self.simulate:
            return
        self.had_change = True
        if not self.resume_checked:
            self.resume_checked = True
            now_ep = float(self.backend.now())
            if self.db is not None:
                st = self.db.get_log_silence("reconcile")
                if st is not None and st.silenced and st.suppressed_count > 0:
                    elapsed = max(0, int(now_ep - st.first_ts))
                    self._emit_line(
                        f"[{_format_ts(now_ep)}] [RESUME] Vault '{self.vault.name}' active again "
                        f"after {st.suppressed_count} silenced no-change check(s) "
                        f"({format_duration(elapsed)}) in state {st.tag}."
                    )
                self.db.set_log_silence(
                    LogSilenceState(
                        channel="reconcile",
                        sig="ACTIVE",
                        tag="ACTIVE",
                        first_ts=now_ep,
                        silenced=False,
                        suppressed_count=0,
                        updated_at=now_ep,
                    )
                )
        if self.passive_lines:
            ts_str = _format_ts(self.backend.now())
            for _tag, pmsg, _key in self.passive_lines:
                self._emit_line(f"[{ts_str}] {pmsg}")
            self.passive_lines.clear()

    def log(self, msg: str) -> None:
        """Emit an active state-changing log line."""
        with self._lock:
            if self.simulate:
                if not self.quiet_stdout:
                    print(safe_display(f"[SIMULATE] {msg}"), flush=True)
                return
            self._mark_active_locked()
            self._emit_line(f"[{_format_ts(self.backend.now())}] {msg}")

    def log_passive(self, tag: str, msg: str, key: str = "") -> None:
        """Buffer a passive/unchanged log line for [NO-CHANGE] silencing."""
        with self._lock:
            if self.simulate:
                if not self.quiet_stdout:
                    print(safe_display(f"[SIMULATE] {msg}"), flush=True)
                return
            if self.had_change:
                self._emit_line(f"[{_format_ts(self.backend.now())}] {msg}")
                return
            self.passive_lines.append((tag, msg, f"{tag}:{key or msg}"))

    def flush_raw_passive(self) -> None:
        """Emit buffered passive lines without altering log_silence (mirrors-only)."""
        with self._lock:
            if self.simulate or not self.passive_lines:
                return
            ts_str = _format_ts(self.backend.now())
            for _tag, pmsg, _key in self.passive_lines:
                self._emit_line(f"[{ts_str}] {pmsg}")
            self.passive_lines.clear()

    def finalize(self) -> None:
        """Commit final log-silence state and flush or suppress passive lines."""
        with self._lock:
            if self.simulate:
                return
            now_ep = float(self.backend.now())
            if self.had_change:
                if not self.resume_checked and self.db is not None:
                    self.db.set_log_silence(
                        LogSilenceState(
                            channel="reconcile",
                            sig="ACTIVE",
                            tag="ACTIVE",
                            first_ts=now_ep,
                            silenced=False,
                            suppressed_count=0,
                            updated_at=now_ep,
                        )
                    )
                return

            if not self.passive_lines:
                if self.db is not None:
                    st = self.db.get_log_silence("reconcile")
                    if st is None or st.sig != "IDLE":
                        self.db.set_log_silence(
                            LogSilenceState(
                                channel="reconcile",
                                sig="IDLE",
                                tag="IDLE",
                                first_ts=now_ep,
                                silenced=False,
                                suppressed_count=0,
                                updated_at=now_ep,
                            )
                        )
                return

            primary_tag = self.passive_lines[0][0] or "UNCHANGED"
            uniq_keys = sorted({item[2] for item in self.passive_lines})
            digest = hashlib.sha256("\n".join(uniq_keys).encode("utf-8", errors="surrogateescape"))
            cur_sig = f"{primary_tag}:{digest.hexdigest()[:12]}"

            st = self.db.get_log_silence("reconcile") if self.db is not None else None
            ts_str = _format_ts(now_ep)

            if self.quiet_after < 0 or st is None or st.sig != cur_sig:
                for _tag, pmsg, _key in self.passive_lines:
                    self._emit_line(f"[{ts_str}] {pmsg}")
                if self.db is not None:
                    self.db.set_log_silence(
                        LogSilenceState(
                            channel="reconcile",
                            sig=cur_sig,
                            tag=primary_tag,
                            first_ts=now_ep,
                            silenced=False,
                            suppressed_count=0,
                            updated_at=now_ep,
                        )
                    )
            else:
                elapsed = max(0, int(now_ep - st.first_ts))
                if st.silenced:
                    if self.db is not None:
                        self.db.set_log_silence(
                            LogSilenceState(
                                channel="reconcile",
                                sig=cur_sig,
                                tag=primary_tag,
                                first_ts=st.first_ts,
                                silenced=True,
                                suppressed_count=st.suppressed_count + 1,
                                updated_at=now_ep,
                            )
                        )
                    if sys.stdout.isatty():
                        for _tag, pmsg, _key in self.passive_lines:
                            print(safe_display(f"[{ts_str}] {pmsg}"), flush=True)
                elif elapsed >= self.quiet_after:
                    self._emit_line(
                        f"[{ts_str}] [NO-CHANGE] Vault '{self.vault.name}' unchanged for "
                        f"{format_duration(elapsed)} (state: {primary_tag}); "
                        "silencing reconciler logs until state changes."
                    )
                    if self.db is not None:
                        self.db.set_log_silence(
                            LogSilenceState(
                                channel="reconcile",
                                sig=cur_sig,
                                tag=primary_tag,
                                first_ts=st.first_ts,
                                silenced=True,
                                suppressed_count=1,
                                updated_at=now_ep,
                            )
                        )
                else:
                    for _tag, pmsg, _key in self.passive_lines:
                        self._emit_line(f"[{ts_str}] {pmsg}")
            self.passive_lines.clear()


def _log_lock_busy(vault: VaultConfig, backend: SystemBackend, msg: str) -> None:
    if sys.stdout.isatty() or vault.rebalance.log_quiet_after_seconds < 0:
        print(safe_display(msg), flush=True)
        return
    now_ep = float(backend.now())
    try:
        with VaultStateDB(vault.name, vault_user=vault.user) as db:
            st = db.get_log_silence("busy")
            if st is None or st.sig != "BUSY":
                print(safe_display(msg), flush=True)
                db.set_log_silence(
                    LogSilenceState(
                        channel="busy",
                        sig="BUSY",
                        tag="BUSY",
                        first_ts=now_ep,
                        silenced=False,
                        suppressed_count=0,
                        updated_at=now_ep,
                    )
                )
            elif st.silenced:
                db.set_log_silence(
                    LogSilenceState(
                        channel="busy",
                        sig="BUSY",
                        tag="BUSY",
                        first_ts=st.first_ts,
                        silenced=True,
                        suppressed_count=st.suppressed_count + 1,
                        updated_at=now_ep,
                    )
                )
            elif now_ep - st.first_ts >= vault.rebalance.log_quiet_after_seconds:
                elapsed = max(0, int(now_ep - st.first_ts))
                print(
                    safe_display(
                        f"[{_format_ts(now_ep)}] [NO-CHANGE] Vault '{vault.name}' reconciler "
                        f"still running after {format_duration(elapsed)}; "
                        "silencing further busy notices until pass finishes."
                    ),
                    flush=True,
                )
                db.set_log_silence(
                    LogSilenceState(
                        channel="busy",
                        sig="BUSY",
                        tag="BUSY",
                        first_ts=st.first_ts,
                        silenced=True,
                        suppressed_count=1,
                        updated_at=now_ep,
                    )
                )
            else:
                print(safe_display(msg), flush=True)
    except OSError:
        print(safe_display(msg), flush=True)


def _load_pool_vault_list(vault: VaultConfig) -> list[VaultConfig]:
    if not vault.pool:
        return [vault]
    pools_map = {vault.pool: vault.pool_config} if vault.pool_config is not None else None
    out: list[VaultConfig] = []
    seen: set[str] = set()
    for vname in vaults_in_pool(vault.pool):
        if vname == vault.name:
            out.append(vault)
            seen.add(vname)
            continue
        try:
            sib = load_vault_config(vname, pools=pools_map)
        except (ConfigError, OSError):
            continue
        out.append(sib)
        seen.add(vname)
    if vault.name not in seen:
        out.append(vault)
    return out


def _build_snapshot_for_vault(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    backend: SystemBackend,
    *,
    dir_cache_dbs: Mapping[str, VaultStateDB] | None = None,
    full_scan: bool = False,
) -> PoolSnapshot:
    """Build PoolSnapshot, isolating PELAGO_TEST_BRANCHES so sibling vaults auto-resolve."""
    if not backend.is_test_mode or len(pool_vaults) <= 1 or not os.environ.get("PELAGO_TEST_BRANCHES"):
        return scan_pool_snapshot(
            pool_vaults if vault.pool else [vault],
            backend=backend,
            pool_name=vault.pool or vault.name,
            dir_cache_dbs=dir_cache_dbs,
            full_scan=full_scan,
        )

    primary_snap = scan_pool_snapshot(
        [vault],
        backend=backend,
        pool_name=vault.pool or vault.name,
        dir_cache_dbs=dir_cache_dbs,
        full_scan=full_scan,
    )
    siblings = [v for v in pool_vaults if v.name != vault.name]
    saved = os.environ.pop("PELAGO_TEST_BRANCHES", None)
    try:
        sib_snap = scan_pool_snapshot(
            siblings,
            backend=backend,
            pool_name=vault.pool or vault.name,
            dir_cache_dbs=dir_cache_dbs,
            full_scan=full_scan,
        )
    finally:
        if saved is not None:
            os.environ["PELAGO_TEST_BRANCHES"] = saved

    disk_stats = dict(sib_snap.disk_stats)
    disk_stats.update(primary_snap.disk_stats)
    vault_branches = dict(sib_snap.vault_branches)
    vault_branches.update(primary_snap.vault_branches)
    branch_units = dict(sib_snap.branch_units)
    branch_units.update(primary_snap.branch_units)
    reapable_by_disk = dict(sib_snap.reapable_by_disk)
    for k, v in primary_snap.reapable_by_disk.items():
        reapable_by_disk[k] = reapable_by_disk.get(k, 0) + v
    reapable_units = {k: list(v) for k, v in sib_snap.reapable_units_by_disk.items()}
    for k, units in primary_snap.reapable_units_by_disk.items():
        reapable_units.setdefault(k, []).extend(units)
    dirty_unit_rels = {k: set(v) for k, v in sib_snap.dirty_unit_rels.items()}
    for k, urels in primary_snap.dirty_unit_rels.items():
        dirty_unit_rels.setdefault(k, set()).update(urels)
    dir_cache_used = set(sib_snap.dir_cache_used) | set(primary_snap.dir_cache_used)

    return PoolSnapshot(
        pool_name=primary_snap.pool_name,
        captured_at=primary_snap.captured_at,
        disk_stats=disk_stats,
        vault_branches=vault_branches,
        branch_units=branch_units,
        reapable_by_disk=reapable_by_disk,
        reapable_units_by_disk=reapable_units,
        dirty_unit_rels=dirty_unit_rels,
        dir_cache_used=dir_cache_used,
    )


def _emit_db_corruption_error(
    vault_name: str,
    detail: object,
    *,
    backend: SystemBackend | None = None,
    logged_set: set[str] | None = None,
) -> None:
    """Emit [DB-ERROR] notice with recovery command once per vault."""
    if logged_set is not None:
        if vault_name in logged_set:
            return
        logged_set.add(vault_name)
    msg = (
        f"[DB-ERROR] Vault '{vault_name}' SQLite database is corrupt ({detail}). "
        f"Run: pelago db repair {vault_name}"
    )
    print(msg, file=sys.stderr, flush=True)
    ts = _format_ts(backend.now() if backend is not None else time.time())
    log_path = get_log_dir() / f"{vault_name}.log"
    with suppress(OSError):
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "a", encoding="utf-8", errors="replace") as fh:
            fh.write(f"[{ts}] {msg}\n")


def _open_checked_vault_db(
    vault: VaultConfig,
    *,
    readonly: bool,
    run_quick_check: bool = True,
) -> VaultStateDB:
    """Open VaultStateDB and verify integrity (catching 0-byte and quick_check failures)."""
    db_path = get_state_dir() / "vaults" / f"{vault.name}.db"
    if db_path.exists() or db_path.is_symlink():
        if not db_path.is_file():
            raise sqlite3.DatabaseError("database path is not a regular file")
        try:
            if db_path.stat().st_size == 0:
                raise sqlite3.DatabaseError("empty 0-byte database file")
        except OSError as exc:
            raise sqlite3.DatabaseError(str(exc)) from exc
    db = VaultStateDB(vault.name, readonly=readonly, vault_user=vault.user)
    try:
        if run_quick_check and db.exists:
            ok, qc_detail = db.quick_integrity_check()
            if not ok:
                raise sqlite3.DatabaseError(f"PRAGMA quick_check failed: {qc_detail}")
    except BaseException:
        db.close()
        raise
    return db


def _open_dir_cache_dbs(
    vaults: Sequence[VaultConfig],
    *,
    readonly: bool,
    priv_mgr: PrivilegeManager | None = None,
    checked_ok: set[str] | None = None,
    corrupt_vaults: dict[str, str] | None = None,
    strict_vaults: set[str] | None = None,
) -> dict[str, VaultStateDB]:
    """Open dir_cache DB handles for dir_cache_active vaults, isolating DB corruption per vault."""
    dbs: dict[str, VaultStateDB] = {}
    for v in vaults:
        if not v.dir_cache_active:
            continue
        db_path = get_state_dir() / "vaults" / f"{v.name}.db"
        is_strict = strict_vaults is None or v.name in strict_vaults
        if readonly and not (db_path.exists() or db_path.is_symlink()):
            continue
        if not is_strict and not (db_path.exists() or db_path.is_symlink()):
            continue
        try:
            if priv_mgr is not None and not readonly and is_strict:
                with priv_mgr.as_user(v.user, v.group):
                    db = _open_checked_vault_db(v, readonly=False, run_quick_check=True)
            else:
                db = _open_checked_vault_db(
                    v,
                    readonly=readonly or (not is_strict),
                    run_quick_check=True,
                )
        except (sqlite3.DatabaseError, OSError) as exc:
            if is_strict and corrupt_vaults is not None:
                corrupt_vaults[v.name] = str(exc)
            continue
        if checked_ok is not None:
            checked_ok.add(v.name)
        dbs[v.name] = db
    return dbs


def _close_dir_cache_dbs(dbs: Mapping[str, VaultStateDB]) -> None:
    """Close all opened dir_cache DB handles safely."""
    for db in dbs.values():
        with suppress(sqlite3.Error, OSError):
            db.close()


def _is_vault_mounted(vault: VaultConfig, backend: SystemBackend) -> bool:
    if backend.is_test_mode or os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") == "1":
        return True
    mnt = backend.find_mount_for_path(vault.mount)
    if mnt is None:
        return False
    return (
        os.path.normpath(mnt.mount_point) == os.path.normpath(vault.mount)
        and mnt.fstype == "fuse.mergerfs"
    )


def _precreate_user_lock(lock_path: Path, uid: int, gid: int) -> None:
    """Pre-create and chown a lockfile as root before dropping privileges."""
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        if not lock_path.exists():
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chown(lock_path, uid, gid)
    except OSError:
        pass


def _prepare_user_paths(vault: VaultConfig, backend: SystemBackend) -> None:
    """Ensure vault-owned DB/log/lock paths exist with VAULT_USER ownership before priv drop."""
    if backend.is_test_mode or os.geteuid() != 0 or vault.user == "root":
        return
    import grp
    import pwd

    try:
        pw = pwd.getpwnam(vault.user)
        uid = pw.pw_uid
        gid = grp.getgrnam(vault.group).gr_gid if vault.group else pw.pw_gid
    except KeyError:
        return

    log_dir = get_log_dir()
    log_file = log_dir / f"{vault.name}.log"
    with suppress(OSError):
        log_dir.mkdir(parents=True, exist_ok=True)

    _precreate_user_lock(vault_lock_path(vault.name), uid, gid)
    _precreate_user_lock(mirror_lock_path(f"vault:{vault.name}"), uid, gid)
    for ms in vault.resolved_mirrors:
        _precreate_user_lock(mirror_lock_path(ms.path), uid, gid)

    try:
        with _open_checked_vault_db(vault, readonly=False, run_quick_check=True) as db:
            for p in (db.db_path, Path(f"{db.db_path}-journal")):
                with suppress(OSError):
                    if p.name.endswith("-journal") and not p.exists():
                        fd = os.open(p, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
                        os.close(fd)
                    if p.exists():
                        os.chmod(p, 0o644)
                        os.chown(p, uid, gid)
    except sqlite3.DatabaseError as exc:
        _emit_db_corruption_error(vault.name, exc, backend=backend)

    try:
        if not log_file.exists():
            fd = os.open(log_file, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chmod(log_file, 0o644)
        os.chown(log_file, uid, gid)
    except OSError:
        pass


_ExecJobFn = Callable[
    [TransferJob, threading.Event, Callable[[int, int], None] | None], TransferResult
]


def _run_scheduled_jobs(
    scheduler: SpindleScheduler,
    jobs: Sequence[TransferJob],
    db: VaultStateDB | None,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None = None,
    on_complete: OnCompleteFn | None = None,
    exec_fn: _ExecJobFn | None = None,
) -> list[TransferResult]:
    """Run jobs via SpindleScheduler while publishing live active_transfers to VaultStateDB."""
    if not jobs:
        return []
    if simulate:
        if exec_fn is None:
            return scheduler.run(
                jobs,
                on_complete=on_complete,
                preempt_cb=preempt_cb,
                install_signal_handlers=False,
            )

        def _sim_worker(job: TransferJob, cancel_ev: threading.Event) -> TransferResult:
            return exec_fn(job, cancel_ev, None)

        return scheduler.run(
            jobs,
            worker_fn=_sim_worker,
            on_complete=on_complete,
            preempt_cb=preempt_cb,
            install_signal_handlers=False,
        )

    pid = os.getpid()

    def _worker(job: TransferJob, cancel_ev: threading.Event) -> TransferResult:
        src_lbl = (
            os.path.basename(job.src_disk.rstrip("/"))
            if job.src_disk
            else os.path.basename(job.src_branch.rstrip("/")) or job.src_branch
        )
        dst_lbl = (
            f"mirror:{os.path.basename(job.dst_branch.rstrip('/'))}"
            if job.kind == TransferKind.MIRROR
            else (
                os.path.basename(job.dst_disk.rstrip("/"))
                if job.dst_disk
                else os.path.basename(job.dst_branch.rstrip("/")) or job.dst_branch
            )
        )
        started = time.time()
        last_db_push = 0.0
        if db is not None:
            with suppress(OSError, Exception):
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id=job.job_id,
                        kind=job.kind,
                        vault=job.vault,
                        src_label=src_lbl,
                        dst_label=dst_lbl,
                        unit_type=job.unit_type,
                        rel_path=job.rel_path,
                        total_bytes=job.size_bytes,
                        bytes_done=0,
                        started_at=started,
                        updated_at=started,
                        pid=pid,
                    )
                )

        def _prog(done: int, total: int) -> None:
            nonlocal last_db_push
            if db is None:
                return
            now_mono = time.monotonic()
            if done >= total or (now_mono - last_db_push) >= _PROGRESS_DB_INTERVAL_SEC:
                last_db_push = now_mono
                with suppress(OSError, Exception):
                    db.update_transfer_progress(job.job_id, done)

        try:
            if exec_fn is not None:
                return exec_fn(job, cancel_ev, _prog if db is not None else None)
            return execute_transfer_job(
                job,
                backend=scheduler.backend,
                cancel_event=cancel_ev,
                progress_cb=_prog if db is not None else None,
            )
        finally:
            if db is not None:
                with suppress(OSError, Exception):
                    db.delete_active_transfer(job.job_id)

    return scheduler.run(
        jobs,
        worker_fn=_worker,
        on_complete=on_complete,
        preempt_cb=preempt_cb,
    )


def _disk_labels_from_roots(
    roots: Sequence[str],
    branch_subdir: str,
) -> str:
    labels: list[str] = []
    seen: set[str] = set()
    for r in roots:
        lbl = branch_disk_name(r, branch_subdir) or os.path.basename(r.rstrip("/"))
        if lbl and lbl not in seen:
            seen.add(lbl)
            labels.append(lbl)
    return ",".join(labels)


def _select_conflict_archive_roots(
    primary_br: BranchInfo,
    healthy_rw: Sequence[BranchInfo],
    target_replicas: int,
) -> list[str]:
    """Select up to target_replicas writable branch roots to replicate a conflict archive."""
    cap = max(1, target_replicas)
    rw_paths = [b.path for b in healthy_rw]
    out: list[str] = []
    if primary_br.path in rw_paths:
        out.append(primary_br.path)
    for b in sorted(healthy_rw, key=lambda x: (x.disk_name, x.path)):
        if b.path not in out:
            out.append(b.path)
        if len(out) >= cap:
            break
    if not out and not primary_br.is_seed and primary_br.mode != "RO":
        out.append(primary_br.path)
    return out[:cap]


class _LogSink(Protocol):
    """Minimal structured logger interface accepted by conflict recorder."""

    def log(self, message: str, /) -> None: ...


def _make_conflict_recorder(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _LogSink | None,
    *,
    simulate: bool,
    default_branch_root: str = "",
) -> Callable[[ReplicaConflict], None]:
    """Build a thread-safe ReplicaConflict recorder + multi-disk archive replicator."""
    healthy_rw = active_rw_branches(vault, snapshot)
    healthy_ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    target_replicas = min(vault.storage.replication, len(healthy_rw) + len(healthy_ro))

    def _record(conf: ReplicaConflict) -> None:
        final_conf = conf
        if vault.storage.replication > 1 and target_replicas >= 1 and conf.archive_rel and healthy_rw:
            src_abs: Path | None = None
            cand_roots: list[str] = []
            if default_branch_root:
                cand_roots.append(default_branch_root)
            for b in healthy_rw:
                if b.path not in cand_roots:
                    cand_roots.append(b.path)
            for cr in cand_roots:
                cand_p = Path(cr) / conf.archive_rel
                if backend.path_exists(cand_p):
                    src_abs = cand_p
                    break
            if src_abs is not None:
                tgt_roots = [b.path for b in healthy_rw][:target_replicas]
                if (
                    default_branch_root
                    and os.path.normpath(os.fspath(src_abs)).startswith(
                        os.path.normpath(default_branch_root).rstrip("/") + "/"
                    )
                    and default_branch_root not in tgt_roots
                ):
                    tgt_roots = [default_branch_root, *tgt_roots][:target_replicas]
                with suppress(OSError):
                    arch_roots = replicate_conflict_archive(
                        src_abs,
                        conf.archive_rel,
                        tgt_roots,
                        backend=backend,
                        verify_checksum=vault.rebalance.verify_checksum,
                        non_posix=any(backend.is_non_posix(r) for r in tgt_roots),
                    )
                    if arch_roots:
                        final_conf = replace(
                            conf,
                            archive_disks_csv=_disk_labels_from_roots(
                                arch_roots, vault.branch_subdir
                            ),
                        )
        if db is not None and not simulate:
            with suppress(OSError, Exception):
                db.record_replica_conflict(final_conf)
        if logger is not None:
            loc = (
                f"{safe_display(final_conf.unit_rel)}/{safe_display(final_conf.file_rel)}"
                if final_conf.file_rel and final_conf.file_rel != "."
                else safe_display(final_conf.unit_rel or final_conf.file_rel)
            )
            logger.log(
                f"[CONFLICT] Preserved colliding {loc} -> {safe_display(final_conf.archive_rel)} "
                f"({final_conf.reason})"
            )

    return _record


def _resolve_job_disk_label(
    branch_path: str,
    disk_hint: str,
    fallback_parent: Path,
    branch_subdir: str,
    *,
    is_migrate_source: bool = False,
) -> str:
    """Resolve clean disk/source label for conflict archival and DB attribution."""
    if branch_path:
        clean_bp = branch_path.rstrip("/")
        clean_sub = branch_subdir.strip("/")
        if is_migrate_source and clean_sub and os.path.basename(clean_bp) != clean_sub:
            return os.path.basename(clean_bp) or "migrate-src"
        lbl = branch_disk_name(branch_path, branch_subdir)
        if lbl:
            return lbl
    if disk_hint:
        return os.path.basename(disk_hint.rstrip("/")) or disk_hint
    return fallback_parent.name or "source"


def _execute_never_clobber_file_job(
    job: TransferJob,
    *,
    backend: SystemBackend,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    conflict_recorder: Callable[[ReplicaConflict], None] | None,
    branch_subdir: str,
    started_at: float,
    copied_files_out: dict[str, tuple[tuple[str, int, int, str], ...]] | None = None,
) -> TransferResult:
    """Copy/move a single file safely using noreplace + .pelago-conflicts/ preservation."""
    src_path = Path(job.src_path)
    dst_path = Path(job.dst_path)
    rel_for_conflict = job.rel_path.strip("/") if job.rel_path else dst_path.name
    branch_root = Path(job.dst_branch) if job.dst_branch else dst_path.parent
    conflict_root = branch_root / CONFLICT_DIR_NAME
    dst_disk_lbl = _resolve_job_disk_label(
        job.dst_branch, job.dst_disk, branch_root, branch_subdir
    )
    src_disk_lbl = _resolve_job_disk_label(
        job.src_branch,
        job.src_disk,
        src_path.parent,
        branch_subdir,
        is_migrate_source=(job.kind == TransferKind.MIGRATE),
    )
    unit_rel_c, file_rel_c = (
        (rel_for_conflict, ".")
        if "/" not in rel_for_conflict
        else (rel_for_conflict.rsplit("/", 1)[0], rel_for_conflict.rsplit("/", 1)[1])
    )
    sim_backend = _sim_overlay(backend)

    def _emit_conflict(
        *,
        reason: str,
        arch_rel: str,
        win_sz: int,
        win_mt: int,
        win_b2: str,
        lose_sz: int,
        lose_mt: int,
        lose_b2: str,
        winner_disk: str = src_disk_lbl,
        loser_disk: str = dst_disk_lbl,
    ) -> None:
        if conflict_recorder is None:
            return
        conflict_recorder(
            ReplicaConflict(
                conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                unit_rel=unit_rel_c,
                file_rel=file_rel_c,
                reason=reason,
                winner_disk=winner_disk,
                winner_size=win_sz,
                winner_mtime_ns=win_mt,
                winner_blake2b=win_b2,
                loser_disk=loser_disk,
                loser_size=lose_sz,
                loser_mtime_ns=lose_mt,
                loser_blake2b=lose_b2,
                archive_rel=arch_rel,
                archive_disks_csv=dst_disk_lbl,
                detected_at=float(backend.now()),
                status="open",
            )
        )

    for attempt in range(2):
        if not backend.path_exists(dst_path):
            try:
                fres = copy_file_verified(
                    src_path,
                    dst_path,
                    backend=backend,
                    verify_checksum=job.verify_checksum,
                    non_posix=job.non_posix,
                    cancel_event=cancel_event,
                    progress_cb=progress_cb,
                    noreplace=True,
                )
            except FileExistsError:
                if attempt == 0:
                    continue
                raise
            if copied_files_out is not None and fres.blake2b:
                copied_files_out[job.job_id] = (
                    (".", fres.src_size, fres.src_mtime_ns, fres.blake2b),
                )
            if job.remove_source:
                safe_remove_copied_file(
                    src_path,
                    dst_path,
                    non_posix=job.non_posix,
                    backend=backend,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=fres.bytes_copied,
                files_copied=1,
                elapsed_seconds=time.monotonic() - started_at,
            )

        if sim_backend is not None:
            norm_src = sim_backend._norm(src_path)
            if os.path.lexists(src_path) and not sim_backend._is_under_deleted(norm_src):
                s_st = os.lstat(src_path)
                src_size = s_st.st_size
                src_mtime_ns = s_st.st_mtime_ns
                src_on_disk = True
            elif norm_src in sim_backend.virtual_files:
                src_size = sim_backend.virtual_files[norm_src]
                src_mtime_ns = int(sim_backend.now() * _NS_PER_SEC)
                src_on_disk = False
            else:
                raise FileNotFoundError(
                    errno.ENOENT, os.strerror(errno.ENOENT), os.fspath(src_path)
                )

            norm_dst = sim_backend._norm(dst_path)
            dst_on_disk = (
                norm_dst not in sim_backend.virtual_files
                and os.path.lexists(dst_path)
                and not sim_backend._is_under_deleted(norm_dst)
                and os.path.isfile(dst_path)
                and not os.path.islink(dst_path)
            )
            reason = "type-conflict"
            lose_sz = 0
            lose_mt = 0
            if sim_backend.is_file(dst_path) and dst_on_disk:
                reason = "content-conflict"
                d_st = os.lstat(dst_path)
                lose_sz = d_st.st_size
                lose_mt = d_st.st_mtime_ns
                if (
                    src_on_disk
                    and src_size == d_st.st_size
                    and compute_file_blake2b(src_path, cancel_event=cancel_event)
                    == compute_file_blake2b(dst_path, cancel_event=cancel_event)
                ):
                    if job.remove_source:
                        safe_remove_copied_file(
                            src_path,
                            dst_path,
                            non_posix=job.non_posix,
                            backend=backend,
                        )
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=0,
                        files_copied=0,
                        elapsed_seconds=time.monotonic() - started_at,
                    )
                same_mtime = d_st.st_mtime_ns == src_mtime_ns or (
                    job.non_posix
                    and abs(d_st.st_mtime_ns - src_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
                )
                if (d_st.st_mtime_ns > src_mtime_ns and not (job.non_posix and same_mtime)) or (
                    same_mtime and d_st.st_size > src_size
                ):
                    if job.remove_source:
                        _abs_arch, arch_rel = archive_to_conflicts(
                            src_path,
                            branch_root,
                            rel_for_conflict,
                            disk_label=src_disk_lbl,
                            conflict_root=conflict_root,
                            backend=backend,
                            verify_checksum=job.verify_checksum,
                            non_posix=job.non_posix,
                        )
                        win_b2 = (
                            compute_file_blake2b(dst_path, cancel_event=cancel_event)
                            if job.verify_checksum
                            else ""
                        )
                        lose_b2 = (
                            compute_file_blake2b(src_path, cancel_event=cancel_event)
                            if (job.verify_checksum and src_on_disk)
                            else ""
                        )
                        _emit_conflict(
                            reason="content-conflict",
                            arch_rel=arch_rel,
                            win_sz=d_st.st_size,
                            win_mt=d_st.st_mtime_ns,
                            win_b2=win_b2,
                            lose_sz=src_size,
                            lose_mt=src_mtime_ns,
                            lose_b2=lose_b2,
                            winner_disk=dst_disk_lbl,
                            loser_disk=src_disk_lbl,
                        )
                        if src_on_disk:
                            safe_remove_copied_file(
                                src_path,
                                expected_size=src_size,
                                expected_mtime_ns=src_mtime_ns,
                                non_posix=job.non_posix,
                                backend=backend,
                            )
                        else:
                            sim_backend.simulate_delete(src_path, src_size)
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=0,
                        files_copied=0,
                        elapsed_seconds=time.monotonic() - started_at,
                    )

            _abs_arch, arch_rel = archive_to_conflicts(
                dst_path,
                branch_root,
                rel_for_conflict,
                disk_label=dst_disk_lbl,
                conflict_root=conflict_root,
                backend=backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
            )
            _emit_conflict(
                reason=reason,
                arch_rel=arch_rel,
                win_sz=src_size,
                win_mt=src_mtime_ns,
                win_b2="",
                lose_sz=lose_sz,
                lose_mt=lose_mt,
                lose_b2="",
            )
            sim_backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
            sim_backend.simulate_copy(src_path, dst_path, src_size)
            if progress_cb is not None:
                progress_cb(src_size, src_size)
            if job.remove_source:
                safe_remove_copied_file(
                    src_path,
                    dst_path,
                    non_posix=job.non_posix,
                    backend=backend,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=src_size,
                files_copied=1,
                elapsed_seconds=time.monotonic() - started_at,
            )

        s_st = os.lstat(src_path)
        d_st = os.lstat(dst_path)
        if not stat.S_ISREG(d_st.st_mode):
            _abs_arch, arch_rel = archive_to_conflicts(
                dst_path,
                branch_root,
                rel_for_conflict,
                disk_label=dst_disk_lbl,
                conflict_root=conflict_root,
                backend=backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
            )
            _emit_conflict(
                reason="type-conflict",
                arch_rel=arch_rel,
                win_sz=s_st.st_size,
                win_mt=s_st.st_mtime_ns,
                win_b2="",
                lose_sz=0,
                lose_mt=d_st.st_mtime_ns,
                lose_b2="",
            )
            continue

        s_b2 = compute_file_blake2b(src_path, cancel_event=cancel_event)
        d_b2 = compute_file_blake2b(dst_path, cancel_event=cancel_event)
        if s_st.st_size == d_st.st_size and s_b2 == d_b2:
            eff_mt = max(s_st.st_mtime_ns, d_st.st_mtime_ns)
            if s_st.st_mtime_ns > d_st.st_mtime_ns:
                with suppress(OSError):
                    os.utime(dst_path, ns=(s_st.st_atime_ns, s_st.st_mtime_ns))
            if copied_files_out is not None and d_b2:
                copied_files_out[job.job_id] = ((".", d_st.st_size, eff_mt, d_b2),)
            if job.remove_source:
                safe_remove_copied_file(
                    src_path,
                    dst_path,
                    non_posix=job.non_posix,
                    backend=backend,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=0,
                files_copied=0,
                elapsed_seconds=time.monotonic() - started_at,
            )

        same_mtime = d_st.st_mtime_ns == s_st.st_mtime_ns or (
            job.non_posix
            and abs(d_st.st_mtime_ns - s_st.st_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
        )
        if (d_st.st_mtime_ns > s_st.st_mtime_ns and not (job.non_posix and same_mtime)) or (
            same_mtime and d_st.st_size > s_st.st_size
        ):
            # Destination wins: keep dst; if removing source, archive losing src to .pelago-conflicts/ first.
            if job.remove_source:
                _abs_arch, arch_rel = archive_to_conflicts(
                    src_path,
                    branch_root,
                    rel_for_conflict,
                    disk_label=src_disk_lbl,
                    conflict_root=conflict_root,
                    backend=backend,
                    verify_checksum=job.verify_checksum,
                    non_posix=job.non_posix,
                )
                _emit_conflict(
                    reason="content-conflict",
                    arch_rel=arch_rel,
                    win_sz=d_st.st_size,
                    win_mt=d_st.st_mtime_ns,
                    win_b2=d_b2,
                    lose_sz=s_st.st_size,
                    lose_mt=s_st.st_mtime_ns,
                    lose_b2=s_b2,
                    winner_disk=dst_disk_lbl,
                    loser_disk=src_disk_lbl,
                )
                safe_remove_copied_file(
                    src_path,
                    expected_size=s_st.st_size,
                    expected_mtime_ns=s_st.st_mtime_ns,
                    non_posix=job.non_posix,
                    backend=backend,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=0,
                files_copied=0,
                elapsed_seconds=time.monotonic() - started_at,
            )

        _abs_arch, arch_rel = archive_to_conflicts(
            dst_path,
            branch_root,
            rel_for_conflict,
            disk_label=dst_disk_lbl,
            conflict_root=conflict_root,
            backend=backend,
            verify_checksum=job.verify_checksum,
            non_posix=job.non_posix,
        )
        _emit_conflict(
            reason="content-conflict",
            arch_rel=arch_rel,
            win_sz=s_st.st_size,
            win_mt=s_st.st_mtime_ns,
            win_b2=s_b2,
            lose_sz=d_st.st_size,
            lose_mt=d_st.st_mtime_ns,
            lose_b2=d_b2,
        )

    raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path))


def _execute_never_clobber_job(
    job: TransferJob,
    *,
    backend: SystemBackend,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    conflict_recorder: Callable[[ReplicaConflict], None] | None,
    branch_subdir: str,
    copied_files_out: dict[str, tuple[tuple[str, int, int, str], ...]] | None = None,
) -> TransferResult:
    """Execute EQUALIZE/EVACUATE/CONSOLIDATE/MIGRATE jobs with never-clobber & DB conflict logging."""
    t0 = time.monotonic()
    try:
        if job.unit_type == "dir":
            src_path_obj = Path(job.src_path)
            dst_path_obj = Path(job.dst_path)
            dst_disk_lbl = _resolve_job_disk_label(
                job.dst_branch, job.dst_disk, dst_path_obj.parent, branch_subdir
            )
            src_disk_lbl = _resolve_job_disk_label(
                job.src_branch,
                job.src_disk,
                src_path_obj.parent,
                branch_subdir,
                is_migrate_source=(job.kind == TransferKind.MIGRATE),
            )
            conflict_arch_root = (
                Path(job.dst_branch) / CONFLICT_DIR_NAME if job.dst_branch else None
            )
            src_pre_manifest = (
                _collect_tree_fileinfo_manifest(src_path_obj, backend=backend)
                if job.remove_source
                else {}
            )
            tres = copy_tree_verified(
                job.src_path,
                job.dst_path,
                backend=backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                update_only=job.update_only,
                atomic_swap=False,
                allow_overwrite=False,
                conflict_archive_root=conflict_arch_root,
                conflict_disk_label=dst_disk_lbl,
                conflict_recorder=conflict_recorder,
                conflict_unit_rel=job.rel_path,
            )
            if copied_files_out is not None and tres.copied_files:
                copied_files_out[job.job_id] = tres.copied_files
            if job.remove_source:
                dst_branch_root = Path(job.dst_branch) if job.dst_branch else dst_path_obj.parent
                dst_manifest = _collect_tree_fileinfo_manifest(dst_path_obj, backend=backend)
                _reconcile_removed_source_tree(
                    src_root=src_path_obj,
                    dst_root=dst_path_obj,
                    dst_branch_root=dst_branch_root,
                    unit_rel=job.rel_path,
                    src_disk_label=src_disk_lbl,
                    dst_disk_label=dst_disk_lbl,
                    src_pre_manifest=src_pre_manifest,
                    dst_manifest=dst_manifest,
                    conflict_arch_root=conflict_arch_root,
                    conflict_recorder=conflict_recorder,
                    backend=backend,
                    verify_checksum=job.verify_checksum,
                    non_posix=job.non_posix,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=tres.bytes_copied,
                files_copied=tres.files_copied,
                elapsed_seconds=time.monotonic() - t0,
            )

        return _execute_never_clobber_file_job(
            job,
            backend=backend,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            conflict_recorder=conflict_recorder,
            branch_subdir=branch_subdir,
            started_at=t0,
            copied_files_out=copied_files_out,
        )
    except TransferCancelledError:
        return TransferResult(
            job=job,
            success=False,
            elapsed_seconds=time.monotonic() - t0,
            cancelled=True,
            error="cancelled",
        )
    except OSError as exc:
        return TransferResult(
            job=job,
            success=False,
            elapsed_seconds=time.monotonic() - t0,
            cancelled=False,
            error=str(exc),
        )


def _record_unit_transfer_manifest(
    db: VaultStateDB,
    *,
    unit_rel: str,
    copied_files: Sequence[tuple[str, int, int, str]],
    src_disk_name: str,
    dst_disk_name: str,
    src_removed: bool,
    now_ts: float,
) -> None:
    """Capture inline BLAKE2b baselines and update disks_csv in replica_manifest after unit transfer."""
    existing = db.get_replica_manifest_for_unit(unit_rel)
    copied_map = {rel: (sz, mt, b2) for rel, sz, mt, b2 in copied_files}
    upserts: list[ReplicaManifestEntry] = []

    for f_rel, (sz, mt, b2) in copied_map.items():
        old = existing.get(f_rel)
        if old is not None:
            disks = list(old.disks)
        elif src_disk_name and not src_removed:
            disks = [src_disk_name]
        else:
            disks = []
        if src_removed and src_disk_name:
            disks = [d for d in disks if d != src_disk_name]
        if dst_disk_name and dst_disk_name not in disks:
            disks.append(dst_disk_name)

        if b2:
            eff_b2 = b2
            eff_verified = now_ts
        elif old is not None and old.size_bytes == sz and old.mtime_ns == mt and old.blake2b:
            eff_b2 = old.blake2b
            eff_verified = old.verified_at
        else:
            eff_b2 = ""
            eff_verified = 0.0

        upserts.append(
            ReplicaManifestEntry(
                unit_rel=unit_rel,
                file_rel=f_rel,
                entry_type="file",
                size_bytes=sz,
                mtime_ns=mt,
                blake2b=eff_b2,
                symlink_target="",
                disks_csv=",".join(disks),
                synced_at=now_ts,
                verified_at=eff_verified,
            )
        )

    if src_removed and src_disk_name:
        for f_rel, old in existing.items():
            if f_rel in copied_map:
                continue
            if src_disk_name in old.disks:
                disks = [d for d in old.disks if d != src_disk_name]
                if dst_disk_name and dst_disk_name not in disks:
                    disks.append(dst_disk_name)
                upserts.append(
                    replace(
                        old,
                        disks_csv=",".join(disks),
                        synced_at=now_ts,
                    )
                )

    if upserts:
        db.upsert_replica_manifest_batch(upserts, chunk_size=2000)


def _unit_and_file_rel(rel_path: str, colocate: ColocateConfig) -> tuple[str, str]:
    """Return (unit_rel, file_rel) for a vault-relative file path."""
    utype, unit_rel = classify_unit_for_relpath(rel_path, colocate)
    if utype == "file" or rel_path == unit_rel:
        return unit_rel, "."
    prefix = f"{unit_rel}/"
    file_rel = rel_path[len(prefix) :] if rel_path.startswith(prefix) else "."
    return unit_rel, file_rel


def _strip_disks_from_unit_manifest(
    db: VaultStateDB,
    unit_rel: str,
    removed_disks: set[str],
    *,
    now_ts: float | None = None,
) -> None:
    """Remove evicted/pruned disk labels from all replica_manifest rows of unit_rel."""
    if not removed_disks:
        return
    cur_m = db.get_replica_manifest_for_unit(unit_rel)
    if not cur_m:
        return
    upserts: list[ReplicaManifestEntry] = []
    for row in cur_m.values():
        kept = [d for d in row.disks if d not in removed_disks]
        if len(kept) != len(row.disks):
            upserts.append(
                replace(
                    row,
                    disks_csv=",".join(kept),
                    synced_at=now_ts if now_ts is not None else row.synced_at,
                )
            )
    if upserts:
        db.upsert_replica_manifest_batch(upserts, chunk_size=2000)


def _can_preempt(vault: VaultConfig, backend: SystemBackend, *, simulate: bool) -> bool:
    if simulate or not vault.pool:
        return False
    return not (backend.is_test_mode and os.environ.get("PELAGO_TEST_PREEMPT") != "1")


def _find_unbacked_warm_vaults(
    vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager | None = None,
) -> set[str]:
    """Return vault names that have un-backed warm staging files ready for sync."""
    urgent: set[str] = set()
    now_epoch = backend.now_epoch()

    def _scan_one(sib: VaultConfig) -> bool:
        warm_specs = [
            sp
            for sp in sib.resolved_staging
            if sp.ttl_seconds > 0 and backend.is_dir(sp.path)
        ]
        if not warm_specs:
            return False
        branches = snapshot.vault_branches.get(sib.name, ())
        hdd_count = sum(
            1
            for b in branches
            if not b.is_staging
            and not b.is_cordoned
            and not b.is_removing
            and b.mode in ("RW", "RO")
        )
        eff_r = min(max(1, sib.storage.replication), max(1, hdd_count))
        sync_delay = sib.staging.sync_delay_seconds

        try:
            with VaultStateDB(sib.name, readonly=True, vault_user=sib.user) as sdb:
                for sp in warm_specs:
                    s_dir = sp.path.rstrip("/")
                    try:
                        files = scan_files_in_root(s_dir, colocate=sib.colocate)
                    except OSError:
                        continue
                    for fi in files:
                        idle_sec = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
                        if idle_sec < sync_delay:
                            continue
                        if (
                            sdb.verify_catalog_entry_matches(
                                s_dir,
                                fi.rel_path,
                                fi.size_bytes,
                                fi.mtime_ns,
                                required_replicas=eff_r,
                            )
                            is None
                        ):
                            return True
        except OSError:
            return False
        return False

    candidates = [
        sib
        for sib in vaults
        if sib.rebalance.enabled
        and sib.warm_retention_active
        and sib.storage.replication >= 1
        and sib.resolved_staging
    ]
    if not candidates:
        return urgent

    if priv_mgr is not None and priv_mgr.active_worker_threads == 0:
        with priv_mgr.as_root():
            for sib in candidates:
                if _scan_one(sib):
                    urgent.add(sib.name)
    else:
        for sib in candidates:
            if _scan_one(sib):
                urgent.add(sib.name)
    return urgent


def _adjust_test_df_after_reap(
    target_branch: str, reap_branch: str, freed_bytes: int, backend: SystemBackend
) -> None:
    """Adjust branch-local .pelago-test-df when TestBackend isolates vault df files."""
    if not backend.is_test_mode or backend.is_simulate or freed_bytes <= 0:
        return
    tgt_df = Path(target_branch) / ".pelago-test-df"
    if not tgt_df.is_file():
        return
    reap_df = Path(reap_branch) / ".pelago-test-df"
    if reap_df.is_file():
        try:
            if tgt_df.samefile(reap_df):
                return
        except OSError:
            pass
    try:
        parts = tgt_df.read_text(encoding="utf-8").strip().split()
        if len(parts) >= 2:
            tot = int(parts[0])
            used = max(0, int(parts[1]) - freed_bytes)
            atomic_write_text(tgt_df, f"{tot} {used}\n", mode=0o644)
    except (OSError, ValueError):
        pass


def _reap_space_on_disk(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    disk_root: str,
    slot: str,
    target_avail: int,
    cur_avail: int,
    reason: str,
    *,
    target_branch: str,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    logger: _VaultLogger,
    counters: _SimCounters,
    simulate: bool,
) -> bool:
    if not vault.pool or vault.storage.replication < 1:
        return False
    deficit = target_avail - cur_avail
    if deficit <= 0:
        return True

    candidates = plan_reap_candidates(disk_root, deficit, pool_vaults, snapshot)
    if not candidates:
        return False

    sim_backend = _sim_overlay(backend)
    freed = 0
    for rv_name, r_br, unit in candidates:
        if rv_name == vault.name:
            continue
        unit_path = Path(r_br.path) / unit.rel_path
        if sim_backend is not None and sim_backend._is_under_deleted(sim_backend._norm(unit_path)):
            continue
        logger.log(
            f"[WARN] [REAP] Reaping {unit.unit_type} disk{slot}:{unit.rel_path} "
            f"({format_bytes(unit.size_bytes)}) from REPLICATION=-1 vault '{rv_name}' "
            f"for '{vault.name}' ({reason})"
        )
        if simulate:
            if sim_backend is not None:
                sim_backend.simulate_delete(unit_path, unit.size_bytes, root=disk_root)
            counters.reap_count += 1
            counters.reap_bytes += unit.size_bytes
        else:
            with priv_mgr.as_root():
                if unit.unit_type == "dir":
                    shutil.rmtree(unit_path, ignore_errors=False)
                else:
                    os.unlink(unit_path)
                _adjust_test_df_after_reap(target_branch, r_br.path, unit.size_bytes, backend)
                with PoolStateDB(vault.pool) as pdb:
                    pdb.record_reap(
                        ReapEvent(
                            timestamp=float(backend.now()),
                            pool_name=vault.pool,
                            src_vault=rv_name,
                            target_vault=vault.name,
                            disk=f"disk{slot}",
                            unit_type=unit.unit_type,
                            rel_path=unit.rel_path,
                            size_bytes=unit.size_bytes,
                        )
                    )
        snapshot.apply_reap(rv_name, r_br.path, unit.rel_path, unit.size_bytes, disk_root)
        freed += unit.size_bytes
        if freed >= deficit:
            break

    return freed >= deficit


# ---------------------------------------------------------------------------
# Stage 2: Crash Recovery
# ---------------------------------------------------------------------------


def _run_crash_recovery(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
) -> None:
    if db is not None and not simulate:
        db.clear_stale_transfers(max_age_seconds=float(_ORPHAN_MAX_AGE_SEC), check_dead_pid=True)

    now_sec = backend.now()
    rw = active_rw_branches(vault, snapshot)
    sim_backend = _sim_overlay(backend)

    # Remove interrupted .rebalance.* and stale .pelago-tmp.* on RW branches
    for br in rw:
        br_path = Path(br.path)
        if not br_path.is_dir():
            continue
        try:
            with os.scandir(br_path) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
        except OSError:
            continue
        for entry in entries:
            if entry.name.startswith(".rebalance."):
                logger.log(f"[RECOVERY] Removing interrupted rebalance staging path: {entry.path}")
                if not simulate:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(entry.path, ignore_errors=True)
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)
            elif entry.name.startswith((".pelago-tmp.", ".pelago-backfill.")):
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if now_sec - st.st_mtime >= _ORPHAN_MAX_AGE_SEC and not simulate:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(entry.path, ignore_errors=True)
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)

    # Remove interrupted .rebalance.* and stale .pelago-backfill.* > 3600s in staging dirs
    for st_spec in vault.resolved_staging:
        s_path = Path(st_spec.path)
        if not s_path.is_dir():
            continue
        try:
            with os.scandir(s_path) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
        except OSError:
            continue
        for entry in entries:
            if entry.name.startswith(".rebalance."):
                logger.log(f"[RECOVERY] Removing interrupted staging path: {entry.path}")
                if not simulate:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(entry.path, ignore_errors=True)
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)
            elif entry.name.startswith((".pelago-tmp.", ".pelago-backfill.")):
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if now_sec - st.st_mtime >= _ORPHAN_MAX_AGE_SEC and not simulate:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(entry.path, ignore_errors=True)
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)

    # Single-copy (replication <= 1) file unit duplicate deduplication
    if vault.storage.replication <= 1 and len(rw) >= 2:
        _dedup_single_copy_duplicates(
            vault,
            snapshot,
            backend,
            db,
            logger,
            counters,
            rw=rw,
            simulate=simulate,
            sim_backend=sim_backend,
        )


def _classify_crash_recovery_pair(
    prev_file: Path,
    cur_file: Path,
    prev_br: BranchInfo,
    br: BranchInfo,
    prev_unit: UnitInfo,
    unit: UnitInfo,
    vault: VaultConfig,
    backend: SystemBackend,
    *,
    simulate: bool,
    sim_backend: SimulateOverlayBackend | None,
) -> tuple[bool, bool, str, int, int, int, int, str, str, bool, bool] | None:
    """Inspect a duplicate file-unit pair and return (ok, is_identical, reason, ...)."""
    prev_virtual = sim_backend is not None and (
        sim_backend._norm(prev_file) in sim_backend.virtual_files
        or sim_backend._is_under_deleted(sim_backend._norm(prev_file))
        or not os.path.lexists(prev_file)
    )
    cur_virtual = sim_backend is not None and (
        sim_backend._norm(cur_file) in sim_backend.virtual_files
        or sim_backend._is_under_deleted(sim_backend._norm(cur_file))
        or not os.path.lexists(cur_file)
    )

    if simulate and (prev_virtual or cur_virtual):
        prev_sz = prev_unit.size_bytes
        cur_sz = unit.size_bytes
        is_identical = prev_sz == cur_sz
        reason = "" if is_identical else "content-conflict"
        return (
            False,
            is_identical,
            reason,
            prev_sz,
            cur_sz,
            prev_unit.max_mtime_ns,
            unit.max_mtime_ns,
            "",
            "",
            False,
            False,
        )

    try:
        prev_st = os.lstat(prev_file)
    except OSError:
        if not simulate:
            try:
                os.lstat(cur_file)
            except OSError:
                return None
            return (True, False, "", 0, 0, 0, 0, "", "", False, False)
        return None

    try:
        cur_st = os.lstat(cur_file)
    except OSError:
        return None

    prev_is_reg = stat.S_ISREG(prev_st.st_mode)
    cur_is_reg = stat.S_ISREG(cur_st.st_mode)
    prev_is_lnk = stat.S_ISLNK(prev_st.st_mode)
    cur_is_lnk = stat.S_ISLNK(cur_st.st_mode)

    if not simulate and (
        (
            prev_is_reg
            and has_open_writer(
                prev_file,
                staging_root=prev_br.path,
                vault_mount=vault.mount,
                backend=backend,
            )
        )
        or (
            cur_is_reg
            and has_open_writer(
                cur_file,
                staging_root=br.path,
                vault_mount=vault.mount,
                backend=backend,
            )
        )
    ):
        return None

    prev_sz = int(prev_st.st_size)
    cur_sz = int(cur_st.st_size)
    prev_mt = int(prev_st.st_mtime_ns)
    cur_mt = int(cur_st.st_mtime_ns)
    prev_b2 = ""
    cur_b2 = ""

    if prev_is_reg and cur_is_reg:
        if prev_sz != cur_sz:
            is_identical = False
            reason = "content-conflict"
        else:
            try:
                prev_b2 = compute_file_blake2b(prev_file)
                cur_b2 = compute_file_blake2b(cur_file)
            except OSError:
                return None
            is_identical = prev_b2 == cur_b2
            reason = "" if is_identical else "content-conflict"
    elif prev_is_lnk and cur_is_lnk:
        try:
            is_identical = os.readlink(prev_file) == os.readlink(cur_file)
        except OSError:
            return None
        reason = "" if is_identical else "content-conflict"
    else:
        is_identical = False
        reason = (
            "type-conflict"
            if stat.S_IFMT(prev_st.st_mode) != stat.S_IFMT(cur_st.st_mode)
            else "content-conflict"
        )

    return (
        False,
        is_identical,
        reason,
        prev_sz,
        cur_sz,
        prev_mt,
        cur_mt,
        prev_b2,
        cur_b2,
        prev_is_reg,
        cur_is_reg,
    )


def _dedup_single_copy_duplicates(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    rw: Sequence[BranchInfo],
    simulate: bool,
    sim_backend: SimulateOverlayBackend | None,
) -> None:
    """Deduplicate identical file-unit leftovers and conflict-archive differing ones."""
    seen: dict[str, tuple[BranchInfo, UnitInfo]] = {}
    for br in rw:
        units = list(snapshot.branch_units.get((vault.name, br.path), {}).values())
        units.sort(key=lambda u: fs_key(u.rel_path))
        for unit in units:
            if unit.unit_type != "file" or unit.has_excluded:
                continue
            if unit.rel_path not in seen:
                seen[unit.rel_path] = (br, unit)
                continue
            prev_br, prev_unit = seen[unit.rel_path]
            prev_file = Path(prev_br.path) / prev_unit.rel_path
            cur_file = Path(br.path) / unit.rel_path

            info = _classify_crash_recovery_pair(
                prev_file,
                cur_file,
                prev_br,
                br,
                prev_unit,
                unit,
                vault,
                backend,
                simulate=simulate,
                sim_backend=sim_backend,
            )
            if info is None:
                continue
            (
                replace_seen_only,
                is_identical,
                reason,
                prev_sz,
                cur_sz,
                prev_mt,
                cur_mt,
                prev_b2,
                cur_b2,
                prev_is_reg,
                cur_is_reg,
            ) = info
            if replace_seen_only:
                seen[unit.rel_path] = (br, unit)
                continue

            if is_identical:
                keep_cur = cur_mt > prev_mt or (
                    cur_mt == prev_mt and br.avail_bytes >= prev_br.avail_bytes
                )
                victim_br, victim_u = (prev_br, prev_unit) if keep_cur else (br, unit)
                keep_br = br if keep_cur else prev_br
                victim_file = Path(victim_br.path) / victim_u.rel_path
                logger.log(
                    f"[RECOVERY] Removing identical duplicate file "
                    f"{victim_br.path}/{victim_u.rel_path} (keeping copy on {keep_br.path})"
                )
                if simulate:
                    if sim_backend is not None:
                        sim_backend.simulate_delete(
                            victim_file, victim_u.size_bytes, root=victim_br.disk_root
                        )
                    counters.delete_count += 1
                    counters.delete_bytes += victim_u.size_bytes
                else:
                    with suppress(OSError):
                        os.unlink(victim_file)
                snapshot.apply_delete(
                    vault.name,
                    victim_br.path,
                    victim_u.rel_path,
                    victim_u.size_bytes,
                    victim_br.disk_root,
                )
                if keep_cur:
                    seen[unit.rel_path] = (br, unit)
                continue

            prev_disk_lbl = _resolve_job_disk_label(
                prev_br.path, prev_br.disk_name, Path(prev_br.path), vault.branch_subdir
            )
            cur_disk_lbl = _resolve_job_disk_label(
                br.path, br.disk_name, Path(br.path), vault.branch_subdir
            )
            keep_cur = (cur_mt, cur_sz) > (prev_mt, prev_sz) or (
                (cur_mt, cur_sz) == (prev_mt, prev_sz) and cur_disk_lbl < prev_disk_lbl
            )
            victim_br, victim_u, victim_file, victim_disk_lbl = (
                (prev_br, prev_unit, prev_file, prev_disk_lbl)
                if keep_cur
                else (br, unit, cur_file, cur_disk_lbl)
            )
            keep_br, keep_disk_lbl = (
                (br, cur_disk_lbl) if keep_cur else (prev_br, prev_disk_lbl)
            )
            victim_sz, victim_mt = (prev_sz, prev_mt) if keep_cur else (cur_sz, cur_mt)
            keep_sz, keep_mt = (cur_sz, cur_mt) if keep_cur else (prev_sz, prev_mt)

            if simulate:
                logger.log(
                    f"[RECOVERY] (simulate) Would archive conflicting duplicate "
                    f"{victim_br.path}/{victim_u.rel_path} -> {CONFLICT_DIR_NAME}/ "
                    f"(keeping {keep_br.path}, reason={reason})"
                )
                if sim_backend is not None:
                    sim_backend.simulate_delete(
                        victim_file, victim_u.size_bytes, root=victim_br.disk_root
                    )
                counters.delete_count += 1
                counters.delete_bytes += victim_u.size_bytes
                snapshot.apply_delete(
                    vault.name,
                    victim_br.path,
                    victim_u.rel_path,
                    victim_u.size_bytes,
                    victim_br.disk_root,
                )
                if keep_cur:
                    seen[unit.rel_path] = (br, unit)
                continue

            if prev_is_reg and not prev_b2:
                try:
                    prev_b2 = compute_file_blake2b(prev_file)
                except OSError:
                    continue
            if cur_is_reg and not cur_b2:
                try:
                    cur_b2 = compute_file_blake2b(cur_file)
                except OSError:
                    continue
            victim_b2 = prev_b2 if keep_cur else cur_b2
            keep_b2 = cur_b2 if keep_cur else prev_b2

            try:
                _abs_arch, arch_rel = archive_to_conflicts(
                    victim_file,
                    victim_br.path,
                    victim_u.rel_path,
                    disk_label=victim_disk_lbl,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=backend.is_non_posix(victim_br.disk_root),
                )
            except OSError as exc:
                logger.log(
                    f"[ERROR] Failed archiving conflicting duplicate "
                    f"{victim_br.path}/{victim_u.rel_path}: {exc}"
                )
                continue

            with suppress(OSError):
                os.unlink(victim_file)

            recorder = _make_conflict_recorder(
                vault,
                snapshot,
                backend,
                db,
                logger,
                simulate=simulate,
                default_branch_root=victim_br.path,
            )
            recorder(
                ReplicaConflict(
                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                    unit_rel=victim_u.rel_path,
                    file_rel=".",
                    reason=reason,
                    winner_disk=keep_disk_lbl,
                    winner_size=keep_sz,
                    winner_mtime_ns=keep_mt,
                    winner_blake2b=keep_b2,
                    loser_disk=victim_disk_lbl,
                    loser_size=victim_sz,
                    loser_mtime_ns=victim_mt,
                    loser_blake2b=victim_b2,
                    archive_rel=arch_rel,
                    archive_disks_csv=victim_disk_lbl,
                    detected_at=float(backend.now()),
                    status="open",
                )
            )
            snapshot.apply_delete(
                vault.name,
                victim_br.path,
                victim_u.rel_path,
                victim_u.size_bytes,
                victim_br.disk_root,
            )
            if keep_cur:
                seen[unit.rel_path] = (br, unit)


# ---------------------------------------------------------------------------
# Stage 3: Spanning Dirs, Empty Shadows, Split Consolidation, Headroom Reap
# ---------------------------------------------------------------------------


def _mirror_rel_dir_across_branches(
    rel_dir: str,
    rw_branches: Sequence[BranchInfo],
    vault: VaultConfig,
    *,
    simulate: bool,
) -> None:
    if simulate or not rel_dir or not rw_branches:
        return
    ref_mode = 0o775
    ref_uid: int | None = None
    ref_gid: int | None = None
    for br in rw_branches:
        cand = Path(br.path) / rel_dir
        if cand.is_dir():
            try:
                st = os.lstat(cand)
                ref_mode = stat.S_IMODE(st.st_mode)
                ref_uid = st.st_uid
                ref_gid = st.st_gid
            except OSError:
                pass
            break

    import grp
    import pwd

    is_root = os.geteuid() == 0
    fallback_uid: int | None = None
    fallback_gid: int | None = None
    if is_root and ref_uid is None:
        with suppress(KeyError):
            pw = pwd.getpwnam(vault.user)
            fallback_uid = pw.pw_uid
            fallback_gid = grp.getgrnam(vault.group).gr_gid if vault.group else pw.pw_gid

    for br in rw_branches:
        target = Path(br.path) / rel_dir
        if not target.is_dir():
            try:
                os.makedirs(target, exist_ok=True)
                os.chmod(target, ref_mode)
                if is_root:
                    uid = ref_uid if ref_uid is not None else fallback_uid
                    gid = ref_gid if ref_gid is not None else fallback_gid
                    if uid is not None and gid is not None:
                        os.chown(target, uid, gid)
            except OSError:
                pass


def _sync_spanning_dirs(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    *,
    simulate: bool,
) -> None:
    if simulate:
        return
    rw = active_rw_branches(vault, snapshot)
    if not rw:
        return

    # Pre-seed rule prefixes that act as spanning dirs
    for prefix, depth in vault.colocate.rules:
        parts = [p for p in prefix.split("/") if p]
        if depth == 0 or depth > len(parts):
            cur = ""
            for part in parts:
                cur = f"{cur}/{part}" if cur else part
                _mirror_rel_dir_across_branches(cur, rw, vault, simulate=simulate)

    if vault.colocate.depth == 0 and not vault.colocate.rules:
        return

    visited: set[str] = set()
    queue: list[str] = [""]
    q_idx = 0
    while q_idx < len(queue):
        rel_parent = queue[q_idx]
        q_idx += 1
        for br in rw:
            scan_dir = Path(br.path) / rel_parent if rel_parent else Path(br.path)
            if not scan_dir.is_dir():
                continue
            try:
                with os.scandir(scan_dir) as it:
                    entries = sorted(it, key=lambda e: os.fsencode(e.name))
            except OSError:
                continue
            for entry in entries:
                if is_ignored_entry_name(entry.name):
                    continue
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                except OSError:
                    continue
                child_rel = f"{rel_parent}/{entry.name}" if rel_parent else entry.name
                if child_rel in visited:
                    continue
                cls, _eff_depth, is_rule_root_zero = classify_path_detail(
                    child_rel, vault.colocate
                )
                if cls == SplitClass.SPAN:
                    visited.add(child_rel)
                    _mirror_rel_dir_across_branches(child_rel, rw, vault, simulate=simulate)
                    queue.append(child_rel)
                elif is_rule_root_zero:
                    visited.add(child_rel)
                    _mirror_rel_dir_across_branches(child_rel, rw, vault, simulate=simulate)


def _dir_has_files_or_symlinks(dir_path: Path) -> bool:
    stack: list[Path] = [dir_path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode):
                        stack.append(Path(entry.path))
                    elif stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                        return True
        except OSError:
            continue
    return False


def _remove_empty_dir_tree(dir_path: Path) -> None:
    if not dir_path.is_dir() or dir_path.is_symlink():
        return
    try:
        with os.scandir(dir_path) as it:
            entries = list(it)
    except OSError:
        return
    for entry in entries:
        if entry.is_dir(follow_symlinks=False):
            _remove_empty_dir_tree(Path(entry.path))
    with suppress(OSError):
        os.rmdir(dir_path)


def _prune_empty_unit_shadows(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    *,
    simulate: bool,
) -> None:
    if simulate or (vault.colocate.depth == 0 and not vault.colocate.rules):
        return
    rw = active_rw_branches(vault, snapshot)
    populated: set[str] = set()
    for br in rw:
        for unit in snapshot.branch_units.get((vault.name, br.path), {}).values():
            if unit.unit_type == "dir":
                populated.add(unit.rel_path)
    for rel in sorted(populated, key=fs_key):
        for br in rw:
            shadow_dir = Path(br.path) / rel
            if shadow_dir.is_dir() and not _dir_has_files_or_symlinks(shadow_dir):
                _remove_empty_dir_tree(shadow_dir)


def _hardlink_or_copy_tree(
    src_dir: Path,
    dst_dir: Path,
    *,
    backend: SystemBackend,
    verify_checksum: bool,
    non_posix: bool,
) -> None:
    """Populate stage dir from existing destination unit via hardlinks when possible."""
    try:
        shutil.copytree(src_dir, dst_dir, symlinks=True, copy_function=os.link, dirs_exist_ok=True)
    except OSError:
        copy_tree_verified(
            src_dir,
            dst_dir,
            backend=backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            update_only=True,
            atomic_swap=False,
        )


def _atomic_swap_dirs(stage_dir: Path, dst_path: Path, backend: SystemBackend) -> None:
    """Atomically swap stage_dir into dst_path using RENAME_EXCHANGE with safe fallback."""
    if not os.path.lexists(dst_path):
        os.replace(stage_dir, dst_path)
        return
    if os.path.isdir(dst_path) and not os.path.islink(dst_path):
        try:
            backend.renameat2(None, stage_dir, None, dst_path, RENAME_EXCHANGE)
        except OSError as exc:
            if exc.errno not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):
                raise
        else:
            shutil.rmtree(stage_dir, ignore_errors=True)
            return
        old_tmp = dst_path.parent / f".pelago-old.{uuid.uuid4().hex[:10]}"
        os.replace(dst_path, old_tmp)
        try:
            os.replace(stage_dir, dst_path)
        except BaseException:
            if not os.path.lexists(dst_path) and os.path.lexists(old_tmp):
                with suppress(OSError):
                    os.replace(old_tmp, dst_path)
            raise
        shutil.rmtree(old_tmp, ignore_errors=True)
    else:
        os.replace(stage_dir, dst_path)


def _collect_tree_fileinfo_manifest(
    root_dir: Path,
    *,
    backend: SystemBackend | None = None,
) -> dict[str, FileInfo]:
    """Capture regular file and symlink metadata manifest under root_dir."""
    manifest: dict[str, FileInfo] = {}
    sim_backend = _sim_overlay(backend) if backend is not None else None
    if sim_backend is not None:
        if not sim_backend.is_dir(root_dir):
            return manifest
        sim_entries = scan_unit_entries(root_dir, ColocateConfig(depth=1), backend=sim_backend)
        for rel, ent in sim_entries.items():
            if rel == "." or ent.entry_type == "dir":
                continue
            manifest[rel] = FileInfo(
                rel_path=rel,
                size_bytes=ent.size_bytes if ent.entry_type == "file" else 0,
                mtime_ns=ent.mtime_ns,
                is_symlink=(ent.entry_type == "symlink"),
                symlink_target=ent.symlink_target,
            )
        return manifest

    if not os.path.isdir(root_dir) or os.path.islink(root_dir):
        return manifest
    stack: list[tuple[Path, str]] = [(root_dir, "")]
    while stack:
        cur_dir, rel_prefix = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            if (
                entry.name == ".pelago-meta"
                or entry.name == CONFLICT_DIR_NAME
                or entry.name.startswith(".rebalance.")
            ):
                continue
            rel = f"{rel_prefix}/{entry.name}" if rel_prefix else entry.name
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                stack.append((Path(entry.path), rel))
            elif stat.S_ISLNK(st.st_mode):
                try:
                    target = os.readlink(entry.path)
                except OSError:
                    continue
                manifest[rel] = FileInfo(
                    rel_path=rel,
                    size_bytes=0,
                    mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    ino=st.st_ino,
                    dev=st.st_dev,
                    is_symlink=True,
                    symlink_target=target,
                )
            elif stat.S_ISREG(st.st_mode):
                manifest[rel] = FileInfo(
                    rel_path=rel,
                    size_bytes=st.st_size,
                    mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    ino=st.st_ino,
                    dev=st.st_dev,
                    is_symlink=False,
                )
    return manifest


def _reconcile_removed_source_tree(
    *,
    src_root: Path,
    dst_root: Path,
    dst_branch_root: Path,
    unit_rel: str,
    src_disk_label: str,
    dst_disk_label: str,
    src_pre_manifest: Mapping[str, FileInfo],
    dst_manifest: Mapping[str, FileInfo],
    conflict_arch_root: Path | None,
    conflict_recorder: Callable[[ReplicaConflict], None] | None,
    backend: SystemBackend,
    verify_checksum: bool,
    non_posix: bool,
) -> SafeRemoveResult:
    """Archive losing/type-colliding unchanged source entries before safe source removal."""
    sim_backend = _sim_overlay(backend)
    removal_manifest: dict[str, FileInfo] = dict(dst_manifest)
    virtual_to_delete: list[tuple[Path, int]] = []

    for rpath, pre_fi in src_pre_manifest.items():
        d_fi = dst_manifest.get(rpath)
        src_entry_p = src_root / rpath
        dst_entry_p = dst_root / rpath
        src_is_virtual = (
            sim_backend is not None and sim_backend._norm(src_entry_p) in sim_backend.virtual_files
        )
        dst_is_virtual = (
            sim_backend is not None and sim_backend._norm(dst_entry_p) in sim_backend.virtual_files
        )
        if (
            sim_backend is not None
            and dst_is_virtual
            and d_fi is not None
            and d_fi.is_symlink == pre_fi.is_symlink
            and d_fi.size_bytes == pre_fi.size_bytes
            and d_fi.symlink_target == pre_fi.symlink_target
        ):
            removal_manifest[rpath] = pre_fi
            if src_is_virtual:
                virtual_to_delete.append((src_entry_p, pre_fi.size_bytes))
            continue

        same_or_newer_mt = d_fi is not None and (
            d_fi.mtime_ns >= pre_fi.mtime_ns
            or (
                non_posix
                and abs(d_fi.mtime_ns - pre_fi.mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
            )
        )
        if d_fi is not None and same_or_newer_mt and (
            (
                not pre_fi.is_symlink
                and not d_fi.is_symlink
                and pre_fi.size_bytes == d_fi.size_bytes
                and (
                    not verify_checksum
                    or src_is_virtual
                    or compute_file_blake2b(src_entry_p) == compute_file_blake2b(dst_entry_p)
                )
            )
            or (
                pre_fi.is_symlink
                and d_fi.is_symlink
                and pre_fi.symlink_target == d_fi.symlink_target
            )
        ):
            removal_manifest[rpath] = pre_fi
            if src_is_virtual:
                virtual_to_delete.append((src_entry_p, pre_fi.size_bytes))
            continue

        # Never discard or archive concurrently modified source entries.
        unchanged = False
        if src_is_virtual and sim_backend is not None:
            unchanged = sim_backend.virtual_files.get(sim_backend._norm(src_entry_p)) == pre_fi.size_bytes
        else:
            try:
                cur_st = os.lstat(src_entry_p)
            except OSError:
                continue
            if pre_fi.is_symlink and stat.S_ISLNK(cur_st.st_mode):
                with suppress(OSError):
                    unchanged = (
                        cur_st.st_mtime_ns == pre_fi.mtime_ns
                        and os.readlink(src_entry_p) == pre_fi.symlink_target
                    )
            elif not pre_fi.is_symlink and stat.S_ISREG(cur_st.st_mode):
                unchanged = (
                    cur_st.st_size == pre_fi.size_bytes
                    and cur_st.st_mtime_ns == pre_fi.mtime_ns
                )
        if not unchanged:
            continue

        reason_c = (
            "type-conflict"
            if (d_fi is None or d_fi.is_symlink != pre_fi.is_symlink)
            else "content-conflict"
        )
        full_rel_c = f"{unit_rel}/{rpath}" if unit_rel else rpath
        loser_b2 = (
            compute_file_blake2b(src_entry_p)
            if (verify_checksum and not src_is_virtual and not pre_fi.is_symlink)
            else ""
        )
        winner_b2 = (
            compute_file_blake2b(dst_entry_p)
            if (
                verify_checksum
                and not dst_is_virtual
                and d_fi is not None
                and not d_fi.is_symlink
            )
            else ""
        )
        rel_a = ""
        if conflict_arch_root is not None:
            _abs_a, rel_a = archive_to_conflicts(
                src_entry_p,
                dst_branch_root,
                full_rel_c,
                disk_label=src_disk_label,
                conflict_root=conflict_arch_root,
                backend=backend,
                verify_checksum=verify_checksum,
                non_posix=non_posix,
            )
        if conflict_recorder is not None:
            conflict_recorder(
                ReplicaConflict(
                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                    unit_rel=unit_rel,
                    file_rel=rpath,
                    reason=reason_c,
                    winner_disk=dst_disk_label,
                    winner_size=d_fi.size_bytes if d_fi is not None else 0,
                    winner_mtime_ns=d_fi.mtime_ns if d_fi is not None else 0,
                    winner_blake2b=winner_b2,
                    loser_disk=src_disk_label,
                    loser_size=pre_fi.size_bytes,
                    loser_mtime_ns=pre_fi.mtime_ns,
                    loser_blake2b=loser_b2,
                    archive_rel=rel_a,
                    archive_disks_csv=dst_disk_label if rel_a else "",
                    detected_at=float(backend.now()),
                    status="open",
                )
            )
        removal_manifest[rpath] = pre_fi
        if src_is_virtual:
            virtual_to_delete.append((src_entry_p, pre_fi.size_bytes))

    for vp, vsz in virtual_to_delete:
        if sim_backend is not None:
            sim_backend.simulate_delete(vp, vsz)

    if os.path.isdir(src_root) and not os.path.islink(src_root):
        return safe_remove_copied_tree(
            src_root,
            manifest=removal_manifest,
            non_posix=non_posix,
            backend=backend,
        )

    if sim_backend is not None and not src_pre_manifest or (
        sim_backend is not None
        and len(virtual_to_delete) == len(src_pre_manifest)
        and sim_backend.is_dir(src_root)
    ):
        assert sim_backend is not None
        sim_backend.simulate_delete(src_root, 0)
    return SafeRemoveResult(
        target_dir=os.fspath(src_root),
        files_removed=len(virtual_to_delete),
    )


def _consolidate_split_units(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    modified_units: set[str] | None = None,
) -> bool:
    if vault.storage.replication != 1:
        return True
    _prune_empty_unit_shadows(vault, snapshot, simulate=simulate)
    splits = find_split_units(vault, snapshot)
    if not splits:
        return True

    sim_backend = _sim_overlay(backend)
    min_free = vault.effective_min_free_bytes
    all_branch_paths = [
        b.path for b in snapshot.vault_branches.get(vault.name, ()) if not b.is_staging
    ]

    for rel in splits:
        if unit_has_excluded_on_any_branch(
            all_branch_paths, rel, vault.colocate, backend=backend
        ):
            continue
        rw = active_rw_branches(vault, snapshot)
        frags: list[tuple[BranchInfo, UnitInfo]] = []
        skip_su = False
        for br in rw:
            unit = snapshot.branch_units.get((vault.name, br.path), {}).get(rel)
            if unit is None:
                continue
            if unit.has_excluded:
                skip_su = True
                break
            if unit.size_bytes > 0 or unit.file_count > 0:
                frags.append((br, unit))

        if skip_su or len(frags) < 2:
            continue

        total_frag_bytes = sum(u.size_bytes for _, u in frags)
        frag_by_branch = {br.path: u for br, u in frags}

        best_dst: BranchInfo | None = None
        best_post_avail = -1
        for br in rw:
            existing_u = frag_by_branch.get(br.path)
            existing_sz = existing_u.size_bytes if existing_u is not None else 0
            needed = total_frag_bytes - existing_sz
            if br.avail_bytes >= needed + min_free:
                post_avail = br.avail_bytes - needed
                if best_dst is None or post_avail > best_post_avail:
                    best_dst = br
                    best_post_avail = post_avail

        if best_dst is None and vault.pool:
            # Try reaping REPLICATION=-1 space on the branch with max avail
            cand_br = max(rw, key=lambda b: b.avail_bytes, default=None)
            if cand_br is not None:
                existing_u = frag_by_branch.get(cand_br.path)
                needed = total_frag_bytes - (existing_u.size_bytes if existing_u else 0)
                slot = cand_br.slot or cand_br.disk_name.removeprefix("disk")
                if _reap_space_on_disk(
                    vault,
                    pool_vaults,
                    snapshot,
                    cand_br.disk_root,
                    slot,
                    needed + min_free,
                    cand_br.avail_bytes,
                    "consolidate",
                    target_branch=cand_br.path,
                    backend=backend,
                    priv_mgr=priv_mgr,
                    logger=logger,
                    counters=counters,
                    simulate=simulate,
                ):
                    best_dst = next(
                        (b for b in active_rw_branches(vault, snapshot) if b.path == cand_br.path),
                        None,
                    )

        if best_dst is None:
            logger.log_passive(
                "WARN",
                f"[CONSOLIDATE] Skipping split unit '{rel}': no single branch has "
                f"{format_bytes(total_frag_bytes)} + safety floor available.",
                key=f"CONSOLIDATE-SKIP:{rel}",
            )
            continue

        logger.log(
            f"[CONSOLIDATE] Unifying split unit '{rel}' ({len(frags)} fragments) "
            f"onto {best_dst.disk_name}"
        )

        src_frags = [(br, u) for br, u in frags if br.path != best_dst.path]
        if simulate:
            dst_unit_path = Path(best_dst.path) / rel
            for f_br, f_u in src_frags:
                if sim_backend is not None:
                    sim_backend.simulate_copy(
                        Path(f_br.path) / rel,
                        dst_unit_path,
                        f_u.size_bytes,
                        dst_root=best_dst.disk_root,
                    )
                    sim_backend.simulate_delete(
                        Path(f_br.path) / rel,
                        f_u.size_bytes,
                        root=f_br.disk_root,
                    )
                counters.copy_count += 1
                counters.copy_bytes += f_u.size_bytes
                counters.delete_count += 1
                counters.delete_bytes += f_u.size_bytes
                snapshot.apply_delete(
                    vault.name, f_br.path, rel, f_u.size_bytes, f_br.disk_root
                )
                cur_dst_u = snapshot.branch_units.get((vault.name, best_dst.path), {}).get(rel)
                merged_u = UnitInfo(
                    unit_type="dir",
                    rel_path=rel,
                    size_bytes=(cur_dst_u.size_bytes if cur_dst_u else 0) + f_u.size_bytes,
                    file_count=(cur_dst_u.file_count if cur_dst_u else 0) + f_u.file_count,
                    max_mtime_ns=max(
                        cur_dst_u.max_mtime_ns if cur_dst_u else 0, f_u.max_mtime_ns
                    ),
                    branch_path=best_dst.path,
                    disk_name=best_dst.disk_name,
                )
                snapshot.apply_copy(vault.name, best_dst.path, merged_u, best_dst.disk_root)
            continue

        dst_unit_path = Path(best_dst.path) / rel
        dst_unit_path.parent.mkdir(parents=True, exist_ok=True)
        if dst_unit_path.is_dir() and not _dir_has_files_or_symlinks(dst_unit_path):
            _remove_empty_dir_tree(dst_unit_path)

        dst_np = backend.is_non_posix(best_dst.path)
        stage_dir = Path(best_dst.path) / f".rebalance.consolidate-{uuid.uuid4().hex[:10]}"
        stage_dir.mkdir(parents=True, exist_ok=True)
        transfer_id = f"cons-{vault.name}-{uuid.uuid4().hex[:8]}"
        if db is not None:
            with suppress(OSError, Exception):
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id=transfer_id,
                        kind=TransferKind.CONSOLIDATE,
                        vault=vault.name,
                        src_label="split",
                        dst_label=best_dst.disk_name,
                        unit_type="dir",
                        rel_path=rel,
                        total_bytes=total_frag_bytes,
                        bytes_done=0,
                        started_at=time.time(),
                        updated_at=time.time(),
                        pid=os.getpid(),
                    )
                )
        try:
            frag_pre_manifests = {
                f_br.path: _collect_tree_fileinfo_manifest(
                    Path(f_br.path) / rel, backend=backend
                )
                for f_br, _ in src_frags
            }

            if dst_unit_path.is_dir():
                _hardlink_or_copy_tree(
                    dst_unit_path,
                    stage_dir,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=dst_np,
                )

            conflict_recorder = _make_conflict_recorder(
                vault,
                snapshot,
                backend,
                db,
                logger,
                simulate=simulate,
                default_branch_root=best_dst.path,
            )
            conflict_arch_root = Path(best_dst.path) / CONFLICT_DIR_NAME

            copied_so_far = 0
            cons_copied: list[tuple[str, tuple[tuple[str, int, int, str], ...]]] = []
            for f_br, f_u in src_frags:
                src_np = backend.is_non_posix(f_br.path)
                tres = copy_tree_verified(
                    Path(f_br.path) / rel,
                    stage_dir,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=src_np or dst_np,
                    update_only=True,
                    atomic_swap=False,
                    allow_overwrite=False,
                    conflict_archive_root=conflict_arch_root,
                    conflict_disk_label=best_dst.disk_name,
                    conflict_recorder=conflict_recorder,
                    conflict_unit_rel=rel,
                )
                if tres.copied_files:
                    cons_copied.append((f_br.disk_name, tres.copied_files))
                copied_so_far += f_u.size_bytes
                if db is not None:
                    with suppress(OSError, Exception):
                        db.update_transfer_progress(transfer_id, copied_so_far)

            _atomic_swap_dirs(stage_dir, dst_unit_path, backend)
            dst_manifest = _collect_tree_fileinfo_manifest(dst_unit_path, backend=backend)

            preserved_by_disk: dict[str, bool] = {}
            for f_br, f_u in src_frags:
                src_np = backend.is_non_posix(f_br.path)
                rem_res = _reconcile_removed_source_tree(
                    src_root=Path(f_br.path) / rel,
                    dst_root=dst_unit_path,
                    dst_branch_root=Path(best_dst.path),
                    unit_rel=rel,
                    src_disk_label=f_br.disk_name,
                    dst_disk_label=best_dst.disk_name,
                    src_pre_manifest=frag_pre_manifests.get(f_br.path, {}),
                    dst_manifest=dst_manifest,
                    conflict_arch_root=conflict_arch_root,
                    conflict_recorder=conflict_recorder,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=src_np or dst_np,
                )
                preserved_by_disk[f_br.disk_name] = rem_res.files_preserved > 0
                if rem_res.files_preserved == 0:
                    snapshot.apply_delete(
                        vault.name, f_br.path, rel, f_u.size_bytes, f_br.disk_root
                    )

            if vault.integrity_active and db is not None and not simulate:
                now_cons = float(backend.now())
                for src_dname, cfiles in cons_copied:
                    _record_unit_transfer_manifest(
                        db,
                        unit_rel=rel,
                        copied_files=cfiles,
                        src_disk_name=src_dname,
                        dst_disk_name=best_dst.disk_name,
                        src_removed=not preserved_by_disk.get(src_dname, False),
                        now_ts=now_cons,
                    )
            if modified_units is not None:
                modified_units.add(rel)

            dst_total_bytes = sum(
                fi.size_bytes for fi in dst_manifest.values() if not fi.is_symlink
            )
            dst_file_count = sum(1 for fi in dst_manifest.values() if not fi.is_symlink)
            dst_max_mtime = max((fi.mtime_ns for fi in dst_manifest.values()), default=0)
            merged_u = UnitInfo(
                unit_type="dir",
                rel_path=rel,
                size_bytes=dst_total_bytes,
                file_count=dst_file_count,
                max_mtime_ns=dst_max_mtime,
                branch_path=best_dst.path,
                disk_name=best_dst.disk_name,
            )
            snapshot.apply_copy(vault.name, best_dst.path, merged_u, best_dst.disk_root)
            logger.log(f"[CONSOLIDATE] Unified '{rel}' onto {best_dst.disk_name}.")
        except OSError as exc:
            logger.log(f"[ERROR] Failed consolidating '{rel}' onto {best_dst.disk_name}: {exc}")
            return False
        finally:
            if stage_dir.exists():
                shutil.rmtree(stage_dir, ignore_errors=True)
            if db is not None:
                with suppress(OSError, Exception):
                    db.delete_active_transfer(transfer_id)

    _prune_empty_unit_shadows(vault, snapshot, simulate=simulate)
    return True


def _enforce_min_free_headroom(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
) -> None:
    if vault.storage.replication < 1 or not vault.pool:
        return
    min_free = vault.effective_min_free_bytes
    for br in active_rw_branches(vault, snapshot):
        if br.avail_bytes < min_free:
            slot = br.slot or br.disk_name.removeprefix("disk")
            _reap_space_on_disk(
                vault,
                pool_vaults,
                snapshot,
                br.disk_root,
                slot,
                min_free,
                br.avail_bytes,
                "min-free headroom",
                target_branch=br.path,
                backend=backend,
                priv_mgr=priv_mgr,
                logger=logger,
                counters=counters,
                simulate=simulate,
            )


def _sim_incoming_write(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    incoming_size: int,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    logger: _VaultLogger,
    counters: _SimCounters,
) -> None:
    if incoming_size <= 0:
        return
    logger.log(
        f"Simulating incoming write of {format_bytes(incoming_size)} into '{vault.name}'..."
    )
    sim_backend = _sim_overlay(backend)
    min_free = vault.effective_min_free_bytes
    rem = incoming_size
    while rem > 0:
        rw = active_rw_branches(vault, snapshot)
        if not rw:
            break
        best_br = max(rw, key=lambda b: b.avail_bytes)
        headroom = best_br.avail_bytes - min_free
        if headroom > 0:
            take = min(rem, headroom)
            if sim_backend is not None:
                sim_backend.adjust_avail_delta(best_br.disk_root, -take)
            snapshot._adjust_disk_avail(best_br.disk_root, -take)
            rem -= take
            continue

        reaped_ok = False
        for br in rw:
            slot = br.slot or br.disk_name.removeprefix("disk")
            if _reap_space_on_disk(
                vault,
                pool_vaults,
                snapshot,
                br.disk_root,
                slot,
                min_free + rem,
                br.avail_bytes,
                "incoming write",
                target_branch=br.path,
                backend=backend,
                priv_mgr=priv_mgr,
                logger=logger,
                counters=counters,
                simulate=True,
            ):
                reaped_ok = True
                break
            updated_br = next(
                (b for b in active_rw_branches(vault, snapshot) if b.path == br.path), None
            )
            if updated_br is not None and updated_br.avail_bytes > min_free:
                reaped_ok = True
                break

        if not reaped_ok:
            logger.log(
                f"[WARN] Insufficient reclaimable space: {format_bytes(rem)} "
                "of simulated incoming write could not fit."
            )
            break


# ---------------------------------------------------------------------------
# Stage 4: REPLICATION > 1 & Drained Branch Evacuation
# ---------------------------------------------------------------------------


def _nonwarm_staging_set(vault: VaultConfig) -> set[str]:
    if vault.warm_retention_active:
        return {s.path.rstrip("/") for s in vault.resolved_staging if s.ttl_seconds <= 0}
    return {s.path.rstrip("/") for s in vault.resolved_staging}


def _replica_sig(branch_path: str, unit: UnitInfo, *, non_posix: bool) -> str:
    if unit.unit_type == "file":
        return f"{unit.size_bytes}:{unit.max_mtime_ns // _NS_PER_SEC if non_posix else unit.max_mtime_ns}"
    return compute_tree_digest(Path(branch_path) / unit.rel_path, include_mtime_ns=not non_posix)


_TYPE_PRIORITY: dict[str, int] = {"file": 3, "dir": 2, "symlink": 1}


def _meta_matches(
    sz1: int,
    mt1: int,
    sz2: int,
    mt2: int,
    *,
    non_posix: bool,
) -> bool:
    if sz1 != sz2:
        return False
    if non_posix:
        return abs(mt1 - mt2) <= NON_POSIX_MTIME_TOLERANCE_NS
    return mt1 == mt2


def _unit_root_info(
    unit_abs: str | Path,
    sim_backend: SimulateOverlayBackend | None,
) -> tuple[Literal["file", "dir", "symlink", ""], int, int]:
    """Return (entry_type, size_bytes, mtime_ns) for a unit root path."""
    unit_str = os.fspath(unit_abs)
    if sim_backend is not None:
        norm_u = sim_backend._norm(unit_str)
        now_ns = int(sim_backend.now() * _NS_PER_SEC)
        if norm_u in sim_backend.virtual_files:
            return "file", sim_backend.virtual_files[norm_u], now_ns
        if sim_backend._is_under_deleted(norm_u):
            return "", 0, 0
        if norm_u in sim_backend.created_dirs:
            return "dir", 0, now_ns
        prefix = norm_u.rstrip("/") + "/"
        if any(vp.startswith(prefix) for vp in sim_backend.virtual_files) or any(
            cd.startswith(prefix) for cd in sim_backend.created_dirs
        ):
            return "dir", 0, now_ns
    try:
        st = os.lstat(unit_str)
    except OSError:
        return "", 0, 0
    if stat.S_ISDIR(st.st_mode):
        return "dir", 0, st.st_mtime_ns
    if stat.S_ISLNK(st.st_mode):
        return "symlink", st.st_size, st.st_mtime_ns
    if stat.S_ISREG(st.st_mode):
        return "file", st.st_size, st.st_mtime_ns
    return "", 0, 0


def _discover_vault_unit_rels(
    vault: VaultConfig,
    relevant_branches: Sequence[BranchInfo],
    snapshot: PoolSnapshot,
    db: VaultStateDB | None,
    backend: SystemBackend,
    *,
    full_scan: bool = False,
) -> list[str]:
    """Discover all pre-existing unit relpaths across branches, overlay, and replica_manifest."""
    all_rels: set[str] = set()
    sim_backend = _sim_overlay(backend)
    cfg = vault.colocate
    manifest_rels = set(db.list_manifest_unit_rels()) if db is not None else set()
    all_rels.update(manifest_rels)
    all_rels.update(snapshot.dirty_unit_rels.get(vault.name, ()))

    for br in relevant_branches:
        for rel in snapshot.branch_units.get((vault.name, br.path), {}):
            all_rels.add(rel)

        # Also catch 0-byte unit files, unit symlinks, empty UNIT dirs, and overlay-only units.
        broot = Path(br.path)
        if sim_backend is not None:
            norm_br = sim_backend._norm(br.path)
            prefix = norm_br.rstrip("/") + "/"
            for v_path in sim_backend.virtual_files:
                if not v_path.startswith(prefix):
                    continue
                rel = normalize_relpath(v_path[len(prefix) :])
                if not rel:
                    continue
                parts = rel.split("/")
                if any(is_ignored_entry_name(p) for p in parts):
                    continue
                utype, u_rel = classify_unit_for_relpath(rel, cfg)
                if utype == "file" and not file_matches_filters(parts[-1], cfg):
                    continue
                all_rels.add(u_rel)

    skip_fl_walk = (
        vault.name in snapshot.dir_cache_used
        and not full_scan
        and bool(manifest_rels)
    )
    if skip_fl_walk and cfg.depth == 0 and not cfg.rules:
        return sorted(all_rels, key=fs_key)

    for br in relevant_branches:
        broot = Path(br.path)
        if not os.path.isdir(broot):
            continue
        if cfg.depth == 0 and not cfg.rules:
            stack: list[tuple[Path, str]] = [(broot, "")]
            while stack:
                cur_abs, cur_rel = stack.pop()
                try:
                    with os.scandir(cur_abs) as it:
                        entries = list(it)
                except OSError:
                    continue
                for entry in entries:
                    if is_ignored_entry_name(entry.name):
                        continue
                    child_rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                    if sim_backend is not None and sim_backend._is_under_deleted(
                        sim_backend._norm(entry.path)
                    ):
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode):
                        stack.append((Path(entry.path), child_rel))
                    elif (stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode)) and file_matches_filters(
                        entry.name, cfg
                    ):
                        all_rels.add(child_rel)
            continue

        span_stack: list[tuple[Path, str]] = [(broot, "")]
        while span_stack:
            cur_abs, cur_rel = span_stack.pop()
            try:
                with os.scandir(cur_abs) as it:
                    entries = list(it)
            except OSError:
                continue
            for entry in entries:
                if is_ignored_entry_name(entry.name):
                    continue
                child_rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                if sim_backend is not None and sim_backend._is_under_deleted(
                    sim_backend._norm(entry.path)
                ):
                    continue
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                    if file_matches_filters(entry.name, cfg):
                        all_rels.add(child_rel)
                elif stat.S_ISDIR(st.st_mode):
                    cls = classify_path(child_rel, cfg)
                    if cls == SplitClass.SPAN:
                        span_stack.append((Path(entry.path), child_rel))
                    elif cls == SplitClass.FILE_LEVEL:
                        if skip_fl_walk:
                            continue
                        f_stack: list[tuple[Path, str]] = [(Path(entry.path), child_rel)]
                        while f_stack:
                            fa, fr = f_stack.pop()
                            try:
                                with os.scandir(fa) as fit:
                                    f_entries = list(fit)
                            except OSError:
                                continue
                            for fe in f_entries:
                                if is_ignored_entry_name(fe.name):
                                    continue
                                f_child = f"{fr}/{fe.name}"
                                if sim_backend is not None and sim_backend._is_under_deleted(
                                    sim_backend._norm(fe.path)
                                ):
                                    continue
                                try:
                                    fst = fe.stat(follow_symlinks=False)
                                except OSError:
                                    continue
                                if stat.S_ISDIR(fst.st_mode):
                                    f_stack.append((Path(fe.path), f_child))
                                elif (
                                    stat.S_ISREG(fst.st_mode) or stat.S_ISLNK(fst.st_mode)
                                ) and file_matches_filters(fe.name, cfg):
                                    all_rels.add(f_child)
                    else:
                        if child_rel not in all_rels and _dir_has_files_or_symlinks(Path(entry.path)):
                            all_rels.add(child_rel)

    return sorted(all_rels, key=fs_key)


def _dir_has_open_writer(
    dir_abs: Path,
    branch_path: str,
    vault_mount: str,
    backend: SystemBackend,
) -> bool:
    """Return True if any regular file inside dir_abs has an active open writer."""
    if not os.path.isdir(dir_abs) or os.path.islink(dir_abs):
        return False
    stack: list[Path] = [dir_abs]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            if is_ignored_entry_name(entry.name):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                stack.append(Path(entry.path))
            elif stat.S_ISREG(st.st_mode) and has_open_writer(
                entry.path,
                staging_root=branch_path,
                vault_mount=vault_mount,
                backend=backend,
            ):
                return True
    return False


def _entry_is_excluded(
    file_rel: str,
    entry: UnitEntryInfo,
    branch_entries: dict[str, UnitEntryInfo],
) -> bool:
    if entry.is_excluded:
        return True
    if file_rel == "." or "/" not in file_rel:
        return False
    cur = ""
    for seg in file_rel.split("/")[:-1]:
        cur = f"{cur}/{seg}" if cur else seg
        anc = branch_entries.get(cur)
        if anc is not None and anc.is_excluded:
            return True
    return False


def _place_symlink_safe(
    target: str,
    dst_path: Path,
    *,
    mtime_ns: int,
    non_posix: bool,
    backend: SystemBackend,
    replace_expected_target: str | None = None,
) -> bool:
    """Create or safely replace a symlink without clobbering unexpected entries."""
    if non_posix:
        return False
    sim_backend = _sim_overlay(backend)
    if sim_backend is not None:
        sim_backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
        sim_backend.simulate_copy(dst_path, dst_path, 0)
        return True

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if replace_expected_target is None:
        if os.path.lexists(dst_path):
            if os.path.islink(dst_path):
                with suppress(OSError):
                    if os.readlink(dst_path) == target:
                        return True
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path))
        os.symlink(target, dst_path)
    else:
        if os.path.lexists(dst_path):
            if not os.path.islink(dst_path):
                raise FileExistsError(
                    errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                )
            if os.readlink(dst_path) != replace_expected_target:
                raise FileExistsError(
                    errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                )
        tmp_lnk = dst_path.parent / f".pelago-tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        try:
            os.symlink(target, tmp_lnk)
            os.replace(tmp_lnk, dst_path)
        finally:
            if os.path.lexists(tmp_lnk):
                with suppress(OSError):
                    os.unlink(tmp_lnk)

    if mtime_ns > 0:
        with suppress(OSError):
            os.utime(dst_path, ns=(mtime_ns, mtime_ns), follow_symlinks=False)
    return True


def _recompute_branch_unit_info(
    vault: VaultConfig,
    br: BranchInfo,
    unit_rel: str,
    root_type: Literal["file", "dir", "symlink", ""],
    backend: SystemBackend,
    sim_backend: SimulateOverlayBackend | None,
) -> UnitInfo | None:
    """Build updated UnitInfo for snapshot from on-disk/overlay entries."""
    if not root_type:
        return None
    entries = scan_unit_entries(
        os.path.join(br.path, unit_rel),
        vault.colocate,
        unit_rel=unit_rel,
        branch_path=br.path,
        backend=backend,
    )
    if sim_backend is not None:
        # Remove deleted entries under virtual deletes cleanly
        norm_u = sim_backend._norm(os.path.join(br.path, unit_rel))
        if sim_backend._is_under_deleted(norm_u) and norm_u not in sim_backend.virtual_files:
            return None
    if root_type in ("file", "symlink"):
        ent = entries.get(".")
        if ent is None or ent.is_excluded:
            return None
        return UnitInfo(
            unit_type="file",
            rel_path=unit_rel,
            size_bytes=ent.size_bytes if root_type == "file" else 0,
            file_count=1,
            max_mtime_ns=ent.mtime_ns,
            has_excluded=False,
            branch_path=br.path,
            disk_name=br.disk_name,
        )
    tot_sz = 0
    f_cnt = 0
    max_mt = 0
    has_exc = False
    for sub_rel, ent in entries.items():
        if _entry_is_excluded(sub_rel, ent, entries):
            has_exc = True
        if ent.entry_type == "file":
            tot_sz += ent.size_bytes
            f_cnt += 1
            max_mt = max(max_mt, ent.mtime_ns)
    if f_cnt == 0 and not has_exc:
        return None
    return UnitInfo(
        unit_type="dir",
        rel_path=unit_rel,
        size_bytes=tot_sz,
        file_count=f_cnt,
        max_mtime_ns=max_mt,
        has_excluded=has_exc,
        branch_path=br.path,
        disk_name=br.disk_name,
    )


@dataclass(slots=True)
class _ResolvedFilePlan:
    unit_rel: str
    file_rel: str
    full_rel: str
    entry_type: Literal["file", "symlink"]
    win_br: BranchInfo
    win_entry: UnitEntryInfo
    blake2b: str
    symlink_target: str
    present_paths: set[str]
    outdated_targets: dict[str, tuple[int, int]]
    target_branches: list[BranchInfo]
    manifest_row: ReplicaManifestEntry | None
    has_pending_copy: bool = False
    needs_manifest_upsert: bool = False
    hashed_this_pass: bool = False


@dataclass(slots=True)
class _PlannedCopyOp:
    file_plan: _ResolvedFilePlan
    dst_br: BranchInfo
    mode: Literal["create", "fast_forward"]
    exp_dst_size: int = 0
    exp_dst_mtime_ns: int = 0


def _build_manifest_entry_from_plan(
    fp: _ResolvedFilePlan,
    *,
    healthy_rw: Sequence[BranchInfo],
    healthy_ro: Sequence[BranchInfo],
    failed_dests: set[tuple[str, str, str]],
    raced_skips: set[tuple[str, str, str]],
    unit_has_skipped_or_blocked: set[str],
    now_ts: float,
) -> ReplicaManifestEntry | None:
    """Build ReplicaManifestEntry if any tracked field changed vs manifest_row."""
    if fp.unit_rel in unit_has_skipped_or_blocked and any(
        (fp.unit_rel, fp.file_rel, b.path) in raced_skips for b in fp.target_branches
    ):
        return None
    present_healthy_disks = [
        b.disk_name
        for b in fp.target_branches
        if b.path in fp.present_paths
        and b.path not in fp.outdated_targets
        and (fp.unit_rel, fp.file_rel, b.path) not in failed_dests
        and (fp.unit_rel, fp.file_rel, b.path) not in raced_skips
    ]
    for b in (*healthy_rw, *healthy_ro):
        if (
            b.path in fp.present_paths
            and b.path not in fp.outdated_targets
            and b.disk_name not in present_healthy_disks
        ):
            present_healthy_disks.append(b.disk_name)
    disks_csv = ",".join(dict.fromkeys(present_healthy_disks))
    m_old = fp.manifest_row
    if not fp.blake2b:
        eff_verified_at = 0.0
    elif fp.hashed_this_pass:
        eff_verified_at = now_ts
    elif m_old is not None and m_old.blake2b == fp.blake2b:
        eff_verified_at = m_old.verified_at
    else:
        eff_verified_at = now_ts

    new_entry = ReplicaManifestEntry(
        unit_rel=fp.unit_rel,
        file_rel=fp.file_rel,
        entry_type=fp.entry_type,
        size_bytes=fp.win_entry.size_bytes if fp.entry_type == "file" else 0,
        mtime_ns=fp.win_entry.mtime_ns,
        blake2b=fp.blake2b,
        symlink_target=fp.symlink_target,
        disks_csv=disks_csv,
        synced_at=now_ts,
        verified_at=eff_verified_at,
    )
    if (
        m_old is None
        or m_old.entry_type != new_entry.entry_type
        or m_old.size_bytes != new_entry.size_bytes
        or m_old.mtime_ns != new_entry.mtime_ns
        or m_old.blake2b != new_entry.blake2b
        or m_old.symlink_target != new_entry.symlink_target
        or m_old.disks_csv != new_entry.disks_csv
        or m_old.verified_at != new_entry.verified_at
    ):
        return new_entry
    return None


def _collect_unit_replica_ctx(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    rel_path: str,
) -> tuple[UnitInfo, list[BranchInfo], list[BranchInfo], BranchInfo] | None:
    """Gather healthy RW/RO branches and authoritative newest copy for rel_path."""
    nonwarm_set = _nonwarm_staging_set(vault)
    healthy_rw: list[BranchInfo] = []
    healthy_ro: list[BranchInfo] = []
    src_candidates: list[tuple[BranchInfo, UnitInfo]] = []

    for br in snapshot.vault_branches.get(vault.name, ()):
        if br.is_staging and br.path.rstrip("/") not in nonwarm_set:
            continue
        unit = snapshot.branch_units.get((vault.name, br.path), {}).get(rel_path)
        if unit is None or (unit.has_excluded and (vault.storage.replication <= 1 or unit.unit_type == "file")):
            continue
        is_healthy_rw = (
            br.mode == "RW"
            and not br.is_staging
            and not br.is_seed
            and not br.is_cordoned
            and not br.is_drained
            and not br.is_removing
        )
        is_healthy_ro = (
            br.mode == "RO" and not br.is_staging and not br.is_drained and not br.is_removing
        )
        if is_healthy_rw:
            healthy_rw.append(br)
        elif is_healthy_ro:
            healthy_ro.append(br)
        src_candidates.append((br, unit))

    if not src_candidates:
        return None
    auth_br, auth_unit = max(
        src_candidates,
        key=lambda item: (item[1].max_mtime_ns, item[1].size_bytes, not item[0].is_staging),
    )
    return auth_unit, healthy_rw, healthy_ro, auth_br


def _sync_replicas(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    scheduler: SpindleScheduler,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None,
    full_scan: bool = False,
) -> bool:
    for seed in vault.mirrors.seeds:
        if not backend.is_dir(seed.path):
            logger.log_passive(
                "WARN",
                "[WARN] One or more configured SEED_PATHS paths are missing/unmounted; "
                "skipping replication reconciliation.",
                key="SEED-MISSING",
            )
            return True

    if vault.storage.replication <= 1:
        return True

    healthy_rw = active_rw_branches(vault, snapshot)
    healthy_ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    total_healthy = len(healthy_rw) + len(healthy_ro)
    if total_healthy < 1:
        return True

    nonwarm_set = _nonwarm_staging_set(vault)
    relevant_branches = [
        br
        for br in snapshot.vault_branches.get(vault.name, ())
        if not (br.is_staging and br.path.rstrip("/") not in nonwarm_set)
    ]
    if len(relevant_branches) < 2 and (db is None or not db.list_manifest_unit_rels()):
        return True

    target_replicas = min(vault.storage.replication, total_healthy)
    healthy_rw_paths = {b.path for b in healthy_rw}
    healthy_ro_paths = {b.path for b in healthy_ro}
    healthy_paths = healthy_rw_paths | healthy_ro_paths
    sim_backend = _sim_overlay(backend)
    min_free = vault.effective_min_free_bytes
    role = resolve_vault_role(vault, pool_vaults)

    sorted_rels = _discover_vault_unit_rels(
        vault, relevant_branches, snapshot, db, backend, full_scan=full_scan
    )
    if not sorted_rels:
        return True

    now_ts = float(backend.now())
    dir_cache_used = vault.name in snapshot.dir_cache_used
    dirty_units = snapshot.dirty_unit_rels.get(vault.name, set())
    open_conflict_units = (
        {c.unit_rel for c in db.list_replica_conflicts(status="open")}
        if db is not None
        else set()
    )

    changes = 0
    manifest_deletes_buf: list[tuple[str, str]] = []
    manifest_upserts_buf: list[ReplicaManifestEntry] = []
    pending_plans: dict[tuple[str, str], _ResolvedFilePlan] = {}
    over_rep_units: dict[str, tuple[list[_ResolvedFilePlan], Literal["file", "dir", "symlink"]]] = {}
    pending_copies: list[_PlannedCopyOp] = []
    modified_units: set[str] = set()
    unit_target_branches: dict[str, list[BranchInfo]] = {}
    unit_root_types: dict[str, Literal["file", "dir", "symlink", ""]] = {}
    unit_dirs_to_sync: dict[str, dict[str, tuple[int, os.stat_result | None]]] = {}
    unit_has_skipped_or_blocked: set[str] = set()
    sim_archived_paths: set[str] = set()
    failed_dests: set[tuple[str, str, str]] = set()
    raced_skips: set[tuple[str, str, str]] = set()

    def _flush_manifest_buffers(*, force: bool = False) -> None:
        if db is None or simulate:
            return
        if len(manifest_deletes_buf) >= 2000 or (force and manifest_deletes_buf):
            db.delete_replica_manifest_entries(manifest_deletes_buf, chunk_size=2000)
            manifest_deletes_buf.clear()
        if len(manifest_upserts_buf) >= 2000 or (force and manifest_upserts_buf):
            db.upsert_replica_manifest_batch(manifest_upserts_buf, chunk_size=2000)
            manifest_upserts_buf.clear()

    def _archive_and_record_conflict(
        *,
        unit_rel_c: str,
        file_rel_c: str,
        full_rel_c: str,
        reason: str,
        win_br: BranchInfo,
        win_size: int,
        win_mtime_ns: int,
        win_b2: str,
        lose_br: BranchInfo,
        lose_size: int,
        lose_mtime_ns: int,
        lose_b2: str,
    ) -> bool:
        nonlocal changes
        src_entry_p = Path(lose_br.path) / full_rel_c
        writable_arch_root = (
            Path(lose_br.path)
            if lose_br.path in healthy_rw_paths
            else (Path(healthy_rw[0].path) if healthy_rw else Path(lose_br.path))
        )
        ts_lbl = datetime.fromtimestamp(backend.now()).strftime("%Y%m%d-%H%M%S")
        tok = uuid.uuid4().hex[:4]
        try:
            abs_arch, arch_rel = archive_to_conflicts(
                src_entry_p,
                writable_arch_root,
                full_rel_c,
                disk_label=lose_br.disk_name,
                timestamp_label=ts_lbl,
                token=tok,
                conflict_root=writable_arch_root / CONFLICT_DIR_NAME,
                backend=backend,
                verify_checksum=vault.rebalance.verify_checksum,
                non_posix=backend.is_non_posix(lose_br.path)
                or backend.is_non_posix(writable_arch_root),
            )
        except OSError as exc:
            logger.log(
                f"[ERROR] Failed archiving conflict for '{safe_display(full_rel_c)}' "
                f"on {lose_br.disk_name}: {exc}"
            )
            return False

        if sim_backend is not None:
            sim_archived_paths.add(sim_backend._norm(src_entry_p))

        arch_roots_sel = _select_conflict_archive_roots(
            lose_br if lose_br.path in healthy_rw_paths else healthy_rw[0] if healthy_rw else lose_br,
            healthy_rw,
            target_replicas,
        )
        arch_roots: tuple[str, ...] = (os.fspath(writable_arch_root),)
        if arch_roots_sel:
            with suppress(OSError):
                rep_roots = replicate_conflict_archive(
                    abs_arch,
                    arch_rel,
                    arch_roots_sel,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=any(backend.is_non_posix(r) for r in arch_roots_sel),
                )
                if rep_roots:
                    arch_roots = rep_roots

        arch_csv = _disk_labels_from_roots(arch_roots, vault.branch_subdir)
        if db is not None and not simulate:
            db.record_replica_conflict(
                ReplicaConflict(
                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                    unit_rel=unit_rel_c,
                    file_rel=file_rel_c,
                    reason=reason,
                    winner_disk=win_br.disk_name,
                    winner_size=win_size,
                    winner_mtime_ns=win_mtime_ns,
                    winner_blake2b=win_b2,
                    loser_disk=lose_br.disk_name,
                    loser_size=lose_size,
                    loser_mtime_ns=lose_mtime_ns,
                    loser_blake2b=lose_b2,
                    archive_rel=arch_rel,
                    archive_disks_csv=arch_csv,
                    detected_at=float(backend.now()),
                    status="open",
                )
            )
        logger.log(
            f"[CONFLICT] {lose_br.disk_name}:{safe_display(full_rel_c)} "
            f"({reason}; winner={win_br.disk_name}) -> archived at {safe_display(arch_rel)}"
        )
        changes += 1
        return True

    def _safe_hash_disk(path: Path) -> tuple[bool, str]:
        if sim_backend is not None:
            norm_p = sim_backend._norm(path)
            if norm_p in sim_backend.virtual_files or sim_backend._is_under_deleted(norm_p):
                return False, ""
        if not os.path.isfile(path) or os.path.islink(path):
            return False, ""
        return True, compute_file_blake2b(path)

    for unit_rel in sorted_rels:
        existing_branches = [
            br
            for br in relevant_branches
            if branch_unit_exists(br.path, unit_rel, backend=backend)
        ]
        unit_manifest = db.get_replica_manifest_for_unit(unit_rel) if db is not None else {}

        if not existing_branches:
            if unit_manifest:
                for f_rel in unit_manifest:
                    manifest_deletes_buf.append((unit_rel, f_rel))
                _flush_manifest_buffers(force=False)
            continue

        existing_healthy = [br for br in existing_branches if br.path in healthy_paths]
        existing_healthy_names = {br.disk_name for br in existing_healthy}
        if (
            dir_cache_used
            and not full_scan
            and unit_rel not in dirty_units
            and unit_rel not in open_conflict_units
            and bool(unit_manifest)
            and len(existing_branches) == len(existing_healthy)
            and len(existing_healthy) == target_replicas
            and all(
                not (
                    (
                        u_inf := snapshot.branch_units.get((vault.name, br.path), {}).get(
                            unit_rel
                        )
                    )
                    is not None
                    and u_inf.has_excluded
                )
                for br in existing_healthy
            )
            and all(set(m_row.disks) == existing_healthy_names for m_row in unit_manifest.values())
        ):
            continue

        unit_modified = False

        # Inspect unit root types to detect root-level file-vs-dir-vs-symlink collisions.
        root_infos: list[tuple[BranchInfo, Literal["file", "dir", "symlink"], int, int]] = []
        for br in existing_branches:
            rtype, rsz, rmt = _unit_root_info(Path(br.path) / unit_rel, sim_backend)
            if rtype:
                root_infos.append((br, rtype, rsz, rmt))
        if not root_infos:
            continue

        distinct_root_types = {item[1] for item in root_infos}
        winning_root_type: Literal["file", "dir", "symlink"] = root_infos[0][1]
        skip_unit = False

        if len(distinct_root_types) > 1:
            # Estimate effective directory size/mtime for deterministic tie-breaking.
            scored_roots: list[tuple[BranchInfo, Literal["file", "dir", "symlink"], int, int]] = []
            for br, rtype, rsz, rmt in root_infos:
                if rtype == "dir":
                    u_info = snapshot.branch_units.get((vault.name, br.path), {}).get(unit_rel)
                    eff_sz = u_info.size_bytes if u_info is not None else 0
                    eff_mt = max(rmt, u_info.max_mtime_ns if u_info is not None else 0)
                    scored_roots.append((br, rtype, eff_sz, eff_mt))
                else:
                    scored_roots.append((br, rtype, rsz, rmt))

            win_br_r, winning_root_type, win_sz_r, win_mt_r = min(
                scored_roots,
                key=lambda item: (
                    -item[3],
                    -_TYPE_PRIORITY[item[1]],
                    -item[2],
                    item[0].disk_name,
                ),
            )
            win_b2_r = ""
            if winning_root_type == "file":
                ok_h, h_val = _safe_hash_disk(Path(win_br_r.path) / unit_rel)
                if ok_h:
                    win_b2_r = h_val

            for lose_br, lose_type, lose_sz, lose_mt in scored_roots:
                if lose_type == winning_root_type:
                    continue
                if lose_br.mode == "RO" or lose_br.is_seed or lose_br.is_cordoned:
                    skip_unit = True
                    unit_has_skipped_or_blocked.add(unit_rel)
                    continue
                if lose_type == "dir" and _dir_has_open_writer(
                    Path(lose_br.path) / unit_rel, lose_br.path, vault.mount, backend
                ):
                    logger.log(
                        f"[SKIP] Deferring type-conflict on {lose_br.disk_name}:{safe_display(unit_rel)} "
                        "(active open writer)."
                    )
                    skip_unit = True
                    unit_has_skipped_or_blocked.add(unit_rel)
                    continue
                lose_b2_r = ""
                if lose_type == "file":
                    ok_lh, lh_val = _safe_hash_disk(Path(lose_br.path) / unit_rel)
                    if ok_lh:
                        lose_b2_r = lh_val
                if not _archive_and_record_conflict(
                    unit_rel_c=unit_rel,
                    file_rel_c=".",
                    full_rel_c=unit_rel,
                    reason="type-conflict",
                    win_br=win_br_r,
                    win_size=win_sz_r,
                    win_mtime_ns=win_mt_r,
                    win_b2=win_b2_r,
                    lose_br=lose_br,
                    lose_size=lose_sz,
                    lose_mtime_ns=lose_mt,
                    lose_b2=lose_b2_r,
                ):
                    return False
                unit_modified = True

            if skip_unit:
                if unit_modified:
                    modified_units.add(unit_rel)
                continue

            if winning_root_type in ("file", "symlink"):
                for f_rel in unit_manifest:
                    if f_rel != ".":
                        manifest_deletes_buf.append((unit_rel, f_rel))
                        unit_modified = True
            else:
                if "." in unit_manifest:
                    manifest_deletes_buf.append((unit_rel, "."))
                    unit_modified = True
                for lose_br, lose_type, _lsz, _lmt in scored_roots:
                    if lose_type != "dir" and lose_br.path in healthy_rw_paths:
                        if sim_backend is not None:
                            sim_backend.mkdir(
                                Path(lose_br.path) / unit_rel, parents=True, exist_ok=True
                            )
                        else:
                            os.makedirs(Path(lose_br.path) / unit_rel, exist_ok=True)
                        unit_modified = True

        unit_root_types[unit_rel] = winning_root_type

        # Scan entries per branch after root-type normalization.
        branch_entries: dict[str, dict[str, UnitEntryInfo]] = {}
        for br in existing_branches:
            unit_p = Path(br.path) / unit_rel
            if sim_backend is not None and sim_backend._norm(unit_p) in sim_archived_paths:
                branch_entries[br.path] = {}
                continue
            if not branch_unit_exists(br.path, unit_rel, backend=backend):
                branch_entries[br.path] = {}
                continue
            branch_entries[br.path] = scan_unit_entries(
                unit_p,
                vault.colocate,
                unit_rel=unit_rel,
                branch_path=br.path,
                backend=backend,
            )

        all_file_rels = sorted(
            set(unit_manifest.keys())
            | {k for emap in branch_entries.values() for k in emap},
            key=lambda k: (0 if k == "." else 1, k.count("/"), fs_key(k)),
        )

        global_blocked_prefixes: set[str] = set()
        excluded_dir_prefixes: set[str] = set()
        branch_blocked_prefixes: dict[str, set[str]] = {}
        unit_file_plans: list[_ResolvedFilePlan] = []
        unit_dirs: dict[str, tuple[int, os.stat_result | None]] = {}

        if winning_root_type == "dir":
            best_root_mt = 0
            best_root_st: os.stat_result | None = None
            for br in existing_branches:
                u_abs = Path(br.path) / unit_rel
                if os.path.isdir(u_abs) and not os.path.islink(u_abs):
                    with suppress(OSError):
                        rst = os.lstat(u_abs)
                        if rst.st_mtime_ns >= best_root_mt:
                            best_root_mt = rst.st_mtime_ns
                            best_root_st = rst
            unit_dirs[""] = (best_root_mt, best_root_st)

        def _starts_with_any(rel_p: str, prefixes: set[str]) -> bool:
            return any(rel_p.startswith(pref) for pref in prefixes)

        for file_rel in all_file_rels:
            if winning_root_type != "dir" and file_rel != ".":
                continue
            if _starts_with_any(file_rel, global_blocked_prefixes):
                if file_rel in unit_manifest:
                    manifest_deletes_buf.append((unit_rel, file_rel))
                    unit_modified = True
                continue
            if _starts_with_any(file_rel, excluded_dir_prefixes):
                unit_has_skipped_or_blocked.add(unit_rel)
                continue

            full_rel = f"{unit_rel}/{file_rel}" if file_rel != "." else unit_rel
            present_entries: list[tuple[BranchInfo, UnitEntryInfo]] = []
            for br in existing_branches:
                b_blk = branch_blocked_prefixes.get(br.path)
                if b_blk and _starts_with_any(file_rel, b_blk):
                    continue
                ent = branch_entries.get(br.path, {}).get(file_rel)
                if ent is not None:
                    present_entries.append((br, ent))

            # Rule (a): Per-file exclusion & active open-writer guard
            excluded_hit = any(
                _entry_is_excluded(file_rel, ent, branch_entries.get(br.path, {}))
                for br, ent in present_entries
            )
            if excluded_hit:
                unit_has_skipped_or_blocked.add(unit_rel)
                if any(ent.entry_type == "dir" for _, ent in present_entries):
                    excluded_dir_prefixes.add(f"{file_rel}/")
                continue

            open_hit = False
            for br, ent in present_entries:
                if ent.entry_type == "file":
                    abs_f = Path(br.path) / full_rel
                    if has_open_writer(
                        abs_f,
                        staging_root=br.path,
                        vault_mount=vault.mount,
                        backend=backend,
                    ):
                        open_hit = True
                        break
            if open_hit:
                unit_has_skipped_or_blocked.add(unit_rel)
                continue

            # Rule (b): Confirmed epall delete (absent on ALL online branches)
            if not present_entries:
                if file_rel in unit_manifest:
                    manifest_deletes_buf.append((unit_rel, file_rel))
                    unit_modified = True
                continue

            manifest_row = unit_manifest.get(file_rel)

            # Rule (c): Type collision at file_rel
            entry_types = {ent.entry_type for _, ent in present_entries}
            if len(entry_types) > 1:
                win_br_e, win_ent_e = min(
                    present_entries,
                    key=lambda item: (
                        -item[1].mtime_ns,
                        -_TYPE_PRIORITY[item[1].entry_type],
                        -item[1].size_bytes,
                        item[0].disk_name,
                    ),
                )
                win_b2_e = ""
                if win_ent_e.entry_type == "file":
                    ok_w, w_val = _safe_hash_disk(Path(win_br_e.path) / full_rel)
                    if ok_w:
                        win_b2_e = w_val

                type_blocked = False
                kept_entries: list[tuple[BranchInfo, UnitEntryInfo]] = []
                for br, ent in present_entries:
                    if ent.entry_type == win_ent_e.entry_type:
                        kept_entries.append((br, ent))
                        continue
                    if br.mode == "RO" or br.is_seed or br.is_cordoned:
                        type_blocked = True
                        unit_has_skipped_or_blocked.add(unit_rel)
                        continue
                    if ent.entry_type == "dir" and _dir_has_open_writer(
                        Path(br.path) / full_rel, br.path, vault.mount, backend
                    ):
                        logger.log(
                            f"[SKIP] Deferring type-conflict on {br.disk_name}:{safe_display(full_rel)} "
                            "(active open writer)."
                        )
                        type_blocked = True
                        unit_has_skipped_or_blocked.add(unit_rel)
                        continue
                    lose_b2_e = ""
                    if ent.entry_type == "file":
                        ok_l, l_val = _safe_hash_disk(Path(br.path) / full_rel)
                        if ok_l:
                            lose_b2_e = l_val
                    if not _archive_and_record_conflict(
                        unit_rel_c=unit_rel,
                        file_rel_c=file_rel,
                        full_rel_c=full_rel,
                        reason="type-conflict",
                        win_br=win_br_e,
                        win_size=win_ent_e.size_bytes if win_ent_e.entry_type == "file" else 0,
                        win_mtime_ns=win_ent_e.mtime_ns,
                        win_b2=win_b2_e,
                        lose_br=br,
                        lose_size=ent.size_bytes if ent.entry_type == "file" else 0,
                        lose_mtime_ns=ent.mtime_ns,
                        lose_b2=lose_b2_e,
                    ):
                        return False
                    unit_modified = True
                    if ent.entry_type == "dir":
                        branch_blocked_prefixes.setdefault(br.path, set()).add(f"{file_rel}/")

                if type_blocked or not kept_entries:
                    continue
                if win_ent_e.entry_type in ("file", "symlink"):
                    global_blocked_prefixes.add(f"{file_rel}/")
                present_entries = kept_entries

            resolved_type = present_entries[0][1].entry_type
            if resolved_type == "dir":
                max_dir_mt = max(ent.mtime_ns for _, ent in present_entries)
                dir_st: os.stat_result | None = None
                for br, ent in present_entries:
                    d_abs = Path(br.path) / full_rel
                    if os.path.isdir(d_abs) and not os.path.islink(d_abs):
                        with suppress(OSError):
                            st_cand = os.lstat(d_abs)
                            if dir_st is None or ent.mtime_ns == max_dir_mt:
                                dir_st = st_cand
                unit_dirs[file_rel] = (max_dir_mt, dir_st)
                continue

            if resolved_type == "symlink":
                distinct_targets = {ent.symlink_target for _, ent in present_entries}
                present_set = {br.path for br, _ in present_entries}
                outdated_links: dict[str, tuple[int, int]] = {}
                if len(distinct_targets) == 1:
                    win_br_s, win_ent_s = min(
                        present_entries,
                        key=lambda item: (
                            0 if item[0].path in healthy_paths else 1,
                            -item[1].mtime_ns,
                            item[0].disk_name,
                        ),
                    )
                else:
                    # 3-way symlink check against manifest
                    ff_sym_ok = False
                    if manifest_row is not None and manifest_row.entry_type == "symlink":
                        unmod_s = [
                            (b, e)
                            for b, e in present_entries
                            if e.symlink_target == manifest_row.symlink_target
                        ]
                        mod_s = [
                            (b, e)
                            for b, e in present_entries
                            if e.symlink_target != manifest_row.symlink_target
                        ]
                        mod_targets = {e.symlink_target for _, e in mod_s}
                        if unmod_s and len(mod_targets) == 1:
                            ff_sym_ok = True
                            win_br_s, win_ent_s = min(
                                mod_s,
                                key=lambda item: (
                                    0 if item[0].path in healthy_paths else 1,
                                    -item[1].mtime_ns,
                                    item[0].disk_name,
                                ),
                            )
                            for ub, ue in unmod_s:
                                if ub.path in healthy_rw_paths:
                                    outdated_links[ub.path] = (ue.size_bytes, ue.mtime_ns)
                    if not ff_sym_ok:
                        win_br_s, win_ent_s = min(
                            present_entries,
                            key=lambda item: (-item[1].mtime_ns, -item[1].size_bytes, item[0].disk_name),
                        )
                        for lose_br, lose_ent in present_entries:
                            if (
                                lose_br.path == win_br_s.path
                                or lose_ent.symlink_target == win_ent_s.symlink_target
                            ):
                                continue
                            if lose_br.mode == "RO" or lose_br.is_seed or lose_br.is_cordoned:
                                unit_has_skipped_or_blocked.add(unit_rel)
                                continue
                            if not _archive_and_record_conflict(
                                unit_rel_c=unit_rel,
                                file_rel_c=file_rel,
                                full_rel_c=full_rel,
                                reason="content-conflict",
                                win_br=win_br_s,
                                win_size=0,
                                win_mtime_ns=win_ent_s.mtime_ns,
                                win_b2="",
                                lose_br=lose_br,
                                lose_size=0,
                                lose_mtime_ns=lose_ent.mtime_ns,
                                lose_b2="",
                            ):
                                return False
                            unit_modified = True
                            present_set.discard(lose_br.path)

                unit_file_plans.append(
                    _ResolvedFilePlan(
                        unit_rel=unit_rel,
                        file_rel=file_rel,
                        full_rel=full_rel,
                        entry_type="symlink",
                        win_br=win_br_s,
                        win_entry=win_ent_s,
                        blake2b="",
                        symlink_target=win_ent_s.symlink_target,
                        present_paths=present_set,
                        outdated_targets=outdated_links,
                        target_branches=[],
                        manifest_row=manifest_row,
                    )
                )
                continue

            # Regular file 3-way resolution
            any_np = any(backend.is_non_posix(br.path) for br, _ in present_entries)
            _ref_br, ref_ent = present_entries[0]
            all_meta_same = all(
                _meta_matches(
                    ent.size_bytes,
                    ent.mtime_ns,
                    ref_ent.size_bytes,
                    ref_ent.mtime_ns,
                    non_posix=any_np or backend.is_non_posix(br.path),
                )
                for br, ent in present_entries[1:]
            )

            present_set_f = {br.path for br, _ in present_entries}
            outdated_f: dict[str, tuple[int, int]] = {}
            resolved_b2 = ""
            hashed_f_this_pass = False

            if all_meta_same:
                win_br_f, win_ent_f = min(
                    present_entries,
                    key=lambda item: (
                        0 if item[0].path in healthy_paths else 1,
                        0 if not item[0].is_staging else 1,
                        -item[1].mtime_ns,
                        item[0].disk_name,
                    ),
                )
                if (
                    manifest_row is not None
                    and manifest_row.entry_type == "file"
                    and manifest_row.blake2b
                    and _meta_matches(
                        manifest_row.size_bytes,
                        manifest_row.mtime_ns,
                        win_ent_f.size_bytes,
                        win_ent_f.mtime_ns,
                        non_posix=any_np,
                    )
                ):
                    resolved_b2 = manifest_row.blake2b
            else:
                # Metadata differs -> hash present copies on disk
                hashed_entries: list[tuple[BranchInfo, UnitEntryInfo, str, bool]] = []
                hash_err = False
                for br, ent in present_entries:
                    abs_f = Path(br.path) / full_rel
                    try:
                        on_disk_ok, b2 = _safe_hash_disk(abs_f)
                    except OSError as exc:
                        logger.log(
                            f"[SKIP] Skipping '{safe_display(full_rel)}' on {br.disk_name}: {exc}"
                        )
                        hash_err = True
                        break
                    sig_b2 = b2 if on_disk_ok else f"__sim_sz_{ent.size_bytes}_{ent.mtime_ns}"
                    hashed_entries.append((br, ent, sig_b2, on_disk_ok))
                if hash_err:
                    unit_has_skipped_or_blocked.add(unit_rel)
                    continue

                distinct_sigs = {item[2] for item in hashed_entries}
                if len(distinct_sigs) == 1:
                    # Identical BLAKE2b across copies -> converge mtime_ns cleanly (ZERO conflict!)
                    max_mt = max(item[1].mtime_ns for item in hashed_entries)
                    win_br_f, win_ent_raw, win_sig, win_on_disk = min(
                        hashed_entries,
                        key=lambda item: (
                            0 if item[0].path in healthy_paths else 1,
                            -item[1].mtime_ns,
                            item[0].disk_name,
                        ),
                    )
                    win_ent_f = replace(win_ent_raw, mtime_ns=max_mt)
                    resolved_b2 = win_sig if win_on_disk else ""
                    hashed_f_this_pass = bool(resolved_b2)
                    win_atime_ns = max_mt
                    if win_on_disk:
                        with suppress(OSError):
                            win_atime_ns = os.lstat(Path(win_br_f.path) / full_rel).st_atime_ns
                    for br, ent, _sig, on_disk_ok in hashed_entries:
                        if br.path not in healthy_rw_paths or not on_disk_ok:
                            continue
                        br_np = any_np or backend.is_non_posix(br.path)
                        tol = NON_POSIX_MTIME_TOLERANCE_NS if br_np else 0
                        if abs(ent.mtime_ns - max_mt) > tol:
                            if not simulate:
                                with suppress(OSError):
                                    os.utime(
                                        Path(br.path) / full_rel,
                                        ns=(win_atime_ns, max_mt),
                                    )
                            logger.log(
                                f"[MTIME-SYNC] Converged mtime on {br.disk_name}:{safe_display(full_rel)} "
                                "(identical BLAKE2b)."
                            )
                            changes += 1
                            unit_modified = True
                else:
                    # Hashes differ -> check 3-way fast-forward against replica_manifest
                    ff_ok = False
                    if manifest_row is not None and manifest_row.entry_type == "file":
                        unmod_f: list[tuple[BranchInfo, UnitEntryInfo, str, bool]] = []
                        mod_f: list[tuple[BranchInfo, UnitEntryInfo, str, bool]] = []
                        for br, ent, sig, on_disk_ok in hashed_entries:
                            if manifest_row.blake2b and on_disk_ok:
                                is_unmod = (
                                    ent.size_bytes == manifest_row.size_bytes
                                    and sig == manifest_row.blake2b
                                )
                            else:
                                is_unmod = _meta_matches(
                                    ent.size_bytes,
                                    ent.mtime_ns,
                                    manifest_row.size_bytes,
                                    manifest_row.mtime_ns,
                                    non_posix=any_np or backend.is_non_posix(br.path),
                                )
                            if is_unmod:
                                unmod_f.append((br, ent, sig, on_disk_ok))
                            else:
                                mod_f.append((br, ent, sig, on_disk_ok))

                        mod_sigs = {item[2] for item in mod_f}
                        if unmod_f and len(mod_sigs) == 1:
                            ff_ok = True
                            win_br_f, win_ent_f, win_sig, win_on_disk = min(
                                mod_f,
                                key=lambda item: (
                                    0 if item[0].path in healthy_paths else 1,
                                    -item[1].mtime_ns,
                                    item[0].disk_name,
                                ),
                            )
                            resolved_b2 = win_sig if win_on_disk else ""
                            hashed_f_this_pass = bool(resolved_b2)
                            for ubr, uent, _usig, _uod in unmod_f:
                                if ubr.path in healthy_rw_paths:
                                    outdated_f[ubr.path] = (uent.size_bytes, uent.mtime_ns)

                    if not ff_ok:
                        # True divergent content conflict
                        win_br_f, win_ent_f, win_sig, win_on_disk = min(
                            hashed_entries,
                            key=lambda item: (
                                -item[1].mtime_ns,
                                -item[1].size_bytes,
                                item[0].disk_name,
                            ),
                        )
                        resolved_b2 = win_sig if win_on_disk else ""
                        hashed_f_this_pass = bool(resolved_b2)
                        for lose_br, lose_ent, lose_sig, lose_on_disk in hashed_entries:
                            if lose_br.path == win_br_f.path:
                                continue
                            if (
                                lose_sig == win_sig
                                and lose_ent.size_bytes == win_ent_f.size_bytes
                            ):
                                if (
                                    not simulate
                                    and lose_on_disk
                                    and lose_br.path in healthy_rw_paths
                                    and lose_ent.mtime_ns != win_ent_f.mtime_ns
                                ):
                                    with suppress(OSError):
                                        os.utime(
                                            Path(lose_br.path) / full_rel,
                                            ns=(win_ent_f.mtime_ns, win_ent_f.mtime_ns),
                                        )
                                    unit_modified = True
                                continue
                            if (
                                lose_br.mode == "RO"
                                or lose_br.is_seed
                                or lose_br.is_cordoned
                            ):
                                unit_has_skipped_or_blocked.add(unit_rel)
                                continue
                            if not _archive_and_record_conflict(
                                unit_rel_c=unit_rel,
                                file_rel_c=file_rel,
                                full_rel_c=full_rel,
                                reason="content-conflict",
                                win_br=win_br_f,
                                win_size=win_ent_f.size_bytes,
                                win_mtime_ns=win_ent_f.mtime_ns,
                                win_b2=resolved_b2,
                                lose_br=lose_br,
                                lose_size=lose_ent.size_bytes,
                                lose_mtime_ns=lose_ent.mtime_ns,
                                lose_b2=lose_sig if lose_on_disk else "",
                            ):
                                return False
                            unit_modified = True
                            present_set_f.discard(lose_br.path)

            unit_file_plans.append(
                _ResolvedFilePlan(
                    unit_rel=unit_rel,
                    file_rel=file_rel,
                    full_rel=full_rel,
                    entry_type="file",
                    win_br=win_br_f,
                    win_entry=win_ent_f,
                    blake2b=resolved_b2,
                    symlink_target="",
                    present_paths=present_set_f,
                    outdated_targets=outdated_f,
                    target_branches=[],
                    manifest_row=manifest_row,
                    hashed_this_pass=hashed_f_this_pass,
                )
            )

        # Select target branches for unit_rel:
        # Keep ALL existing healthy branches holding unit_rel; pick clean additional branches ONLY if < target_replicas.
        chosen_targets = list(existing_healthy)
        if len(chosen_targets) < target_replicas and unit_file_plans:
            needed_new_bytes = sum(
                fp.win_entry.size_bytes for fp in unit_file_plans if fp.entry_type == "file"
            )
            while len(chosen_targets) < target_replicas:
                excluded_brs = {b.path for b in chosen_targets}
                dst_br = pick_destination_branch_for_size(
                    vault,
                    snapshot,
                    needed_new_bytes,
                    rel_path=unit_rel,
                    excluded_branches=excluded_brs,
                    role=role,
                    pool_vaults=pool_vaults,
                    backend=backend,
                )
                if dst_br is None and vault.pool and priv_mgr.active_worker_threads == 0:
                    avail_cands = [
                        b
                        for b in active_rw_branches(vault, snapshot)
                        if b.path not in excluded_brs
                        and not branch_unit_exists(b.path, unit_rel, backend=backend)
                    ]
                    cand_br = max(avail_cands, key=lambda b: b.avail_bytes, default=None)
                    if cand_br is not None:
                        slot = cand_br.slot or cand_br.disk_name.removeprefix("disk")
                        if _reap_space_on_disk(
                            vault,
                            pool_vaults,
                            snapshot,
                            cand_br.disk_root,
                            slot,
                            needed_new_bytes + min_free,
                            cand_br.avail_bytes,
                            f"replication target={target_replicas}",
                            target_branch=cand_br.path,
                            backend=backend,
                            priv_mgr=priv_mgr,
                            logger=logger,
                            counters=counters,
                            simulate=simulate,
                        ):
                            dst_br = next(
                                (
                                    b
                                    for b in active_rw_branches(vault, snapshot)
                                    if b.path == cand_br.path
                                    and b.avail_bytes >= needed_new_bytes + min_free
                                    and not branch_unit_exists(b.path, unit_rel, backend=backend)
                                ),
                                None,
                            )
                if dst_br is None:
                    logger.log_passive(
                        "WARN",
                        f"[WARN] Insufficient free space to replicate '{safe_display(unit_rel)}' "
                        f"to {target_replicas} copies.",
                        key=f"REPL-NOSPC:{unit_rel}",
                    )
                    break
                chosen_targets.append(dst_br)

        # Queue per-file copies and immediate symlink syncs across writable target branches
        for fp in unit_file_plans:
            fp.target_branches = list(chosen_targets)

            if fp.entry_type == "symlink":
                for dst_br in chosen_targets:
                    if dst_br.path not in healthy_rw_paths:
                        continue
                    dst_np = backend.is_non_posix(dst_br.path)
                    if dst_np:
                        continue
                    need_link = (dst_br.path not in fp.present_paths) or (
                        dst_br.path in fp.outdated_targets
                    )
                    if not need_link:
                        continue
                    exp_old_tgt = (
                        fp.win_entry.symlink_target
                        if dst_br.path not in fp.outdated_targets
                        else (fp.manifest_row.symlink_target if fp.manifest_row else None)
                    )
                    try:
                        placed = _place_symlink_safe(
                            fp.symlink_target,
                            Path(dst_br.path) / fp.full_rel,
                            mtime_ns=fp.win_entry.mtime_ns,
                            non_posix=dst_np,
                            backend=backend,
                            replace_expected_target=(
                                exp_old_tgt if dst_br.path in fp.outdated_targets else None
                            ),
                        )
                        if placed:
                            fp.present_paths.add(dst_br.path)
                            fp.outdated_targets.pop(dst_br.path, None)
                            logger.log(
                                f"[REPLICATE] Synced symlink {fp.win_br.disk_name}:{safe_display(fp.full_rel)} "
                                f"-> {dst_br.disk_name}"
                            )
                            if simulate:
                                counters.copy_count += 1
                            changes += 1
                            unit_modified = True
                    except FileExistsError:
                        unit_has_skipped_or_blocked.add(unit_rel)
                continue

            for dst_br in chosen_targets:
                if dst_br.path not in healthy_rw_paths:
                    continue
                if dst_br.path in fp.outdated_targets:
                    exp_sz, exp_mt = fp.outdated_targets[dst_br.path]
                    pending_copies.append(
                        _PlannedCopyOp(
                            file_plan=fp,
                            dst_br=dst_br,
                            mode="fast_forward",
                            exp_dst_size=exp_sz,
                            exp_dst_mtime_ns=exp_mt,
                        )
                    )
                    fp.has_pending_copy = True
                    unit_modified = True
                elif dst_br.path not in fp.present_paths:
                    pending_copies.append(
                        _PlannedCopyOp(
                            file_plan=fp,
                            dst_br=dst_br,
                            mode="create",
                        )
                    )
                    fp.has_pending_copy = True
                    unit_modified = True

        # Flush already-converged plans immediately in 2000-row chunks and drop them from memory;
        # keep only pending Step B plans and over-replicated units (needed for Step C3 pruning).
        for fp in unit_file_plans:
            if fp.has_pending_copy:
                pending_plans[(fp.unit_rel, fp.file_rel)] = fp
            else:
                ent_up = _build_manifest_entry_from_plan(
                    fp,
                    healthy_rw=healthy_rw,
                    healthy_ro=healthy_ro,
                    failed_dests=failed_dests,
                    raced_skips=raced_skips,
                    unit_has_skipped_or_blocked=unit_has_skipped_or_blocked,
                    now_ts=now_ts,
                )
                if ent_up is not None:
                    manifest_upserts_buf.append(ent_up)
                    unit_modified = True

        if unit_dirs and unit_file_plans:
            has_missing_dir = any(
                d_rel != ""
                and t_br.path in healthy_rw_paths
                and not backend.path_exists(Path(t_br.path) / unit_rel / d_rel)
                for d_rel in unit_dirs
                for t_br in chosen_targets
            )
            if has_missing_dir:
                unit_modified = True
            if unit_modified or unit_rel in dirty_units:
                unit_dirs_to_sync[unit_rel] = unit_dirs

        if unit_modified:
            modified_units.add(unit_rel)
            unit_target_branches[unit_rel] = chosen_targets
            unit_root_types[unit_rel] = winning_root_type

        if len(existing_healthy) > target_replicas and target_replicas >= 1 and unit_file_plans:
            over_rep_units[unit_rel] = (unit_file_plans, winning_root_type)
            unit_root_types[unit_rel] = winning_root_type
            unit_target_branches.setdefault(unit_rel, chosen_targets)

        _flush_manifest_buffers(force=False)

    # Flush remaining Step A deletes/upserts before Step B copies begin
    _flush_manifest_buffers(force=True)

    # Step B: Execute file copy ops in disjoint-spindle waves with -1 pool reaping
    copied_hashes: dict[str, str] = {}
    op_by_job_id: dict[str, _PlannedCopyOp] = {}

    def _run_file_copy_job(
        job: TransferJob,
        cancel_ev: threading.Event,
        prog_cb: Callable[[int, int], None] | None,
    ) -> TransferResult:
        t0 = time.monotonic()
        op = op_by_job_id[job.job_id]
        fp = op.file_plan
        src_p = Path(job.src_path)
        dst_p = Path(job.dst_path)

        try:
            if sim_backend is not None:
                sim_backend.mkdir(dst_p.parent, parents=True, exist_ok=True)
                sim_backend.simulate_copy(src_p, dst_p, job.size_bytes)
                if prog_cb is not None:
                    prog_cb(job.size_bytes, job.size_bytes)
                return TransferResult(
                    job=job,
                    success=True,
                    bytes_copied=job.size_bytes,
                    files_copied=1,
                    elapsed_seconds=time.monotonic() - t0,
                )

            if op.mode == "create":
                try:
                    fres = copy_file_verified(
                        src_p,
                        dst_p,
                        backend=backend,
                        verify_checksum=job.verify_checksum,
                        expected_blake2b=fp.blake2b or None,
                        non_posix=job.non_posix,
                        cancel_event=cancel_ev,
                        progress_cb=prog_cb,
                        noreplace=True,
                    )
                    if fres.blake2b:
                        copied_hashes[job.job_id] = fres.blake2b
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=fres.bytes_copied,
                        files_copied=1,
                        elapsed_seconds=time.monotonic() - t0,
                    )
                except FileExistsError:
                    # Mid-copy race at destination: never overwrite blindly.
                    raced_skips.add((fp.unit_rel, fp.file_rel, op.dst_br.path))
                    unit_has_skipped_or_blocked.add(fp.unit_rel)
                    logger.log(
                        f"[SKIP] Destination '{safe_display(fp.full_rel)}' appeared on "
                        f"{op.dst_br.disk_name} mid-sync; deferring to next pass."
                    )
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=0,
                        files_copied=0,
                        elapsed_seconds=time.monotonic() - t0,
                    )

            # mode == "fast_forward": copy to temporary stage file, verify dst didn't change, replace
            dst_p.parent.mkdir(parents=True, exist_ok=True)
            stage_f = dst_p.parent / f".pelago-tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"
            try:
                fres = copy_file_verified(
                    src_p,
                    stage_f,
                    backend=backend,
                    verify_checksum=job.verify_checksum,
                    expected_blake2b=fp.blake2b or None,
                    non_posix=job.non_posix,
                    cancel_event=cancel_ev,
                    progress_cb=prog_cb,
                    atomic=False,
                    sync_file=True,
                    sync_parent_dir=False,
                )
                try:
                    cur_dst_st = os.lstat(dst_p)
                except OSError:
                    cur_dst_st = None
                if (
                    cur_dst_st is None
                    or not stat.S_ISREG(cur_dst_st.st_mode)
                    or cur_dst_st.st_size != op.exp_dst_size
                    or cur_dst_st.st_mtime_ns != op.exp_dst_mtime_ns
                    or has_open_writer(
                        dst_p,
                        staging_root=op.dst_br.path,
                        vault_mount=vault.mount,
                        backend=backend,
                    )
                ):
                    raced_skips.add((fp.unit_rel, fp.file_rel, op.dst_br.path))
                    unit_has_skipped_or_blocked.add(fp.unit_rel)
                    logger.log(
                        f"[SKIP] Destination '{safe_display(fp.full_rel)}' changed on "
                        f"{op.dst_br.disk_name} mid-sync; preserving concurrent write."
                    )
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=0,
                        files_copied=0,
                        elapsed_seconds=time.monotonic() - t0,
                    )
                os.replace(stage_f, dst_p)
                with suppress(OSError):
                    dfd = os.open(dst_p.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
                    try:
                        os.fsync(dfd)
                    finally:
                        os.close(dfd)
                if fres.blake2b:
                    copied_hashes[job.job_id] = fres.blake2b
                return TransferResult(
                    job=job,
                    success=True,
                    bytes_copied=fres.bytes_copied,
                    files_copied=1,
                    elapsed_seconds=time.monotonic() - t0,
                )
            finally:
                if os.path.lexists(stage_f):
                    with suppress(OSError):
                        os.unlink(stage_f)
        except TransferCancelledError:
            return TransferResult(
                job=job,
                success=False,
                elapsed_seconds=time.monotonic() - t0,
                cancelled=True,
                error="cancelled",
            )
        except OSError as exc:
            return TransferResult(
                job=job,
                success=False,
                elapsed_seconds=time.monotonic() - t0,
                cancelled=False,
                error=str(exc),
            )

    remaining_ops = list(pending_copies)
    while remaining_ops:
        wave_jobs: list[TransferJob] = []
        wave_reservations: dict[str, tuple[BranchInfo, int]] = {}
        busy_disks: set[str] = set()
        inflight_file_keys: set[str] = set()
        next_remaining: list[_PlannedCopyOp] = []

        for op in remaining_ops:
            fp = op.file_plan
            src_disk = "" if fp.win_br.is_staging else fp.win_br.disk_root
            dst_disk = op.dst_br.disk_root
            if (
                (src_disk and src_disk in busy_disks)
                or dst_disk in busy_disks
                or fp.full_rel in inflight_file_keys
            ):
                next_remaining.append(op)
                continue

            net_needed = (
                fp.win_entry.size_bytes
                if op.mode == "create"
                else max(0, fp.win_entry.size_bytes - op.exp_dst_size)
            )
            cur_br = next(
                (b for b in active_rw_branches(vault, snapshot) if b.path == op.dst_br.path),
                op.dst_br,
            )
            cur_st = snapshot.disk_stats.get(dst_disk)
            cur_avail = cur_st.avail_bytes if cur_st is not None else cur_br.avail_bytes
            if (
                cur_avail < net_needed + min_free
                and vault.pool
                and priv_mgr.active_worker_threads == 0
            ):
                slot = cur_br.slot or cur_br.disk_name.removeprefix("disk")
                _reap_space_on_disk(
                    vault,
                    pool_vaults,
                    snapshot,
                    dst_disk,
                    slot,
                    net_needed + min_free,
                    cur_avail,
                    f"replication target={target_replicas}",
                    target_branch=op.dst_br.path,
                    backend=backend,
                    priv_mgr=priv_mgr,
                    logger=logger,
                    counters=counters,
                    simulate=simulate,
                )
                cur_st = snapshot.disk_stats.get(dst_disk)
                cur_avail = cur_st.avail_bytes if cur_st is not None else cur_br.avail_bytes

            if cur_avail < net_needed + min_free:
                failed_dests.add((fp.unit_rel, fp.file_rel, op.dst_br.path))
                unit_has_skipped_or_blocked.add(fp.unit_rel)
                logger.log_passive(
                    "WARN",
                    f"[WARN] Insufficient free space on {op.dst_br.disk_name} to replicate "
                    f"'{safe_display(fp.full_rel)}'.",
                    key=f"REPL-NOSPC:{fp.unit_rel}",
                )
                continue

            if op.mode == "fast_forward":
                logger.log(
                    f"[REPLICATE-SYNC] Updating {op.dst_br.disk_name}:{safe_display(fp.full_rel)} "
                    f"from {fp.win_br.disk_name}"
                )
            else:
                logger.log(
                    f"[REPLICATE] Copying file {fp.win_br.disk_name}:{safe_display(fp.full_rel)} "
                    f"({format_bytes(fp.win_entry.size_bytes)}) -> {op.dst_br.disk_name}"
                )

            if src_disk:
                busy_disks.add(src_disk)
            busy_disks.add(dst_disk)
            inflight_file_keys.add(fp.full_rel)
            snapshot._adjust_disk_avail(dst_disk, -net_needed)
            jid = f"rep-{vault.name}-{uuid.uuid4().hex[:8]}"
            job = TransferJob(
                job_id=jid,
                kind=TransferKind.REPLICATE,
                vault=vault.name,
                src_path=os.path.join(fp.win_br.path, fp.full_rel),
                dst_path=os.path.join(op.dst_br.path, fp.full_rel),
                rel_path=fp.full_rel,
                unit_type="file",
                size_bytes=fp.win_entry.size_bytes,
                src_disk=src_disk,
                dst_disk=dst_disk,
                src_branch=fp.win_br.path,
                dst_branch=op.dst_br.path,
                verify_checksum=vault.rebalance.verify_checksum,
                non_posix=backend.is_non_posix(fp.win_br.path)
                or backend.is_non_posix(op.dst_br.path),
                atomic_swap=False,
                update_only=False,
                remove_source=False,
            )
            op_by_job_id[jid] = op
            wave_reservations[jid] = (op.dst_br, net_needed)
            wave_jobs.append(job)

        if not wave_jobs:
            break

        wave_results = _run_scheduled_jobs(
            scheduler,
            wave_jobs,
            db,
            simulate=simulate,
            preempt_cb=preempt_cb,
            exec_fn=_run_file_copy_job,
        )
        for jid, (res_br, res_bytes) in wave_reservations.items():
            snapshot._adjust_disk_avail(res_br.disk_root, res_bytes)

        for res in wave_results:
            op = op_by_job_id[res.job.job_id]
            fp = op.file_plan
            if not res.success:
                if res.cancelled:
                    return True
                logger.log(
                    f"[ERROR] Replication failed for '{safe_display(res.job.rel_path)}': {res.error}"
                )
                return False
            if (fp.unit_rel, fp.file_rel, op.dst_br.path) not in raced_skips:
                fp.present_paths.add(op.dst_br.path)
                fp.outdated_targets.pop(op.dst_br.path, None)
                if res.job.job_id in copied_hashes:
                    if not fp.blake2b:
                        fp.blake2b = copied_hashes[res.job.job_id]
                    fp.hashed_this_pass = True
                elif fp.blake2b and res.files_copied > 0:
                    fp.hashed_this_pass = True
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += res.bytes_copied
                if res.files_copied > 0:
                    changes += 1
                    modified_units.add(fp.unit_rel)

        remaining_ops = next_remaining

    # Step C1: Ensure empty dirs exist across target_branches and sync directory mtimes bottom-up
    # (ONLY runs on modified/dirty units with payload; zero walks on idle passes).
    for unit_rel, dirs_map in unit_dirs_to_sync.items():
        tgt_brs = unit_target_branches.get(unit_rel, [])
        if not tgt_brs:
            continue
        ordered_dirs = sorted(
            dirs_map.keys(),
            key=lambda d: (0 if d != "" else 1, -d.count("/"), fs_key(d)),
        )
        # Create missing dirs top-down first
        for d_rel in reversed(ordered_dirs):
            if d_rel == "":
                continue
            _mt, src_st = dirs_map[d_rel]
            for t_br in tgt_brs:
                if t_br.path not in healthy_rw_paths:
                    continue
                d_abs = Path(t_br.path) / unit_rel / d_rel
                if sim_backend is not None:
                    if not sim_backend.path_exists(d_abs):
                        sim_backend.mkdir(d_abs, parents=True, exist_ok=True)
                elif not os.path.lexists(d_abs):
                    try:
                        os.makedirs(d_abs, exist_ok=True)
                        if src_st is not None:
                            with suppress(OSError):
                                os.chmod(d_abs, stat.S_IMODE(src_st.st_mode))
                            if os.geteuid() == 0:
                                with suppress(OSError):
                                    os.chown(d_abs, src_st.st_uid, src_st.st_gid)
                    except OSError:
                        pass
        # Sync directory mtimes bottom-up strictly for modified/dirty units
        if not simulate and (unit_rel in modified_units or unit_rel in dirty_units):
            for d_rel in ordered_dirs:
                target_mt, src_st = dirs_map[d_rel]
                if target_mt <= 0:
                    continue
                target_at = src_st.st_atime_ns if src_st is not None else target_mt
                for t_br in tgt_brs:
                    if t_br.path not in healthy_rw_paths:
                        continue
                    d_abs = Path(t_br.path) / unit_rel / d_rel if d_rel else Path(t_br.path) / unit_rel
                    if not os.path.isdir(d_abs) or os.path.islink(d_abs):
                        continue
                    try:
                        dst_dir_st = os.lstat(d_abs)
                        t_np = backend.is_non_posix(t_br.path)
                        tol = NON_POSIX_MTIME_TOLERANCE_NS if t_np else 0
                        if abs(dst_dir_st.st_mtime_ns - target_mt) > tol:
                            os.utime(d_abs, ns=(target_at, target_mt))
                    except OSError:
                        pass

    # Step C2: Flush deferred Step B manifest entries in 2000-row chunks and refresh modified units
    post_step_b_ts = float(backend.now())
    for fp in pending_plans.values():
        ent_up = _build_manifest_entry_from_plan(
            fp,
            healthy_rw=healthy_rw,
            healthy_ro=healthy_ro,
            failed_dests=failed_dests,
            raced_skips=raced_skips,
            unit_has_skipped_or_blocked=unit_has_skipped_or_blocked,
            now_ts=post_step_b_ts,
        )
        if ent_up is not None:
            manifest_upserts_buf.append(ent_up)
            modified_units.add(fp.unit_rel)
            _flush_manifest_buffers(force=False)
    _flush_manifest_buffers(force=True)
    pending_plans.clear()

    # Refresh snapshot unit inventory strictly for modified units (zero extra walks on idle passes)
    for unit_rel in modified_units:
        tgt_brs = unit_target_branches.get(unit_rel, [])
        r_type = unit_root_types.get(unit_rel, "")
        for br in tgt_brs:
            u_new = _recompute_branch_unit_info(vault, br, unit_rel, r_type, backend, sim_backend)
            if u_new is not None:
                snapshot.apply_copy(vault.name, br.path, u_new, br.disk_root)

    # Step C3: Phase C Excess-Replica Pruning (strictly on over-replicated units after verified sync)
    if over_rep_units and target_replicas >= 1:
        plan = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
        surplus_map = {t.branch_path: t.free_surplus_bytes for t in plan.targets}

        for unit_rel, (unit_plans, r_type) in over_rep_units.items():
            cur_healthy = [
                b
                for b in [*healthy_rw, *healthy_ro]
                if branch_unit_exists(b.path, unit_rel, backend=backend)
            ]
            if len(cur_healthy) <= target_replicas:
                continue

            cur_rw = [b for b in cur_healthy if b.path in healthy_rw_paths]
            pruned_disks: set[str] = set()
            while len(cur_healthy) > target_replicas and cur_rw:
                eligible_victims: list[BranchInfo] = []
                for cand in cur_rw:
                    # Never prune a branch holding excluded entries, open writers, or raced/skipped entries.
                    cand_entries = scan_unit_entries(
                        os.path.join(cand.path, unit_rel),
                        vault.colocate,
                        unit_rel=unit_rel,
                        branch_path=cand.path,
                        backend=backend,
                    )
                    if any(
                        _entry_is_excluded(srel, ent, cand_entries)
                        for srel, ent in cand_entries.items()
                    ):
                        continue
                    if any(
                        ent.entry_type == "file"
                        and has_open_writer(
                            os.path.join(cand.path, unit_rel, srel)
                            if srel != "."
                            else os.path.join(cand.path, unit_rel),
                            staging_root=cand.path,
                            vault_mount=vault.mount,
                            backend=backend,
                        )
                        for srel, ent in cand_entries.items()
                    ):
                        continue
                    # Verify >= target_replicas OTHER healthy branches hold verified matching copies
                    # of every file/symlink in unit_rel!
                    other_healthy = [b for b in cur_healthy if b.path != cand.path]
                    all_verified_elsewhere = True
                    for fp in unit_plans:
                        if (fp.unit_rel, fp.file_rel, cand.path) in raced_skips:
                            all_verified_elsewhere = False
                            break
                        verified_others = [
                            b
                            for b in other_healthy
                            if b.path in fp.present_paths
                            and b.path not in fp.outdated_targets
                            and (fp.unit_rel, fp.file_rel, b.path) not in failed_dests
                            and (fp.unit_rel, fp.file_rel, b.path) not in raced_skips
                        ]
                        if len(verified_others) < target_replicas:
                            all_verified_elsewhere = False
                            break
                    if all_verified_elsewhere:
                        eligible_victims.append(cand)

                if not eligible_victims:
                    break

                victim = min(
                    eligible_victims,
                    key=lambda b: (surplus_map.get(b.path, 0), b.path),
                )
                auth_br = next(
                    (b for b in cur_healthy if b.path != victim.path),
                    victim,
                )
                v_unit_info = snapshot.branch_units.get((vault.name, victim.path), {}).get(unit_rel)
                v_sz = v_unit_info.size_bytes if v_unit_info is not None else 0
                u_type_lbl = "dir" if r_type == "dir" else "file"

                logger.log(
                    f"[REPLICATE-PRUNE] Removing excess {u_type_lbl} replica "
                    f"{victim.disk_name}:{safe_display(unit_rel)} (target={target_replicas})"
                )
                victim_path = Path(victim.path) / unit_rel
                if simulate:
                    if sim_backend is not None:
                        sim_backend.simulate_delete(victim_path, v_sz, root=victim.disk_root)
                    counters.delete_count += 1
                    counters.delete_bytes += v_sz
                else:
                    if r_type == "dir":
                        safe_remove_copied_tree(
                            victim_path,
                            Path(auth_br.path) / unit_rel,
                            non_posix=backend.is_non_posix(victim.path),
                            backend=backend,
                        )
                    elif r_type == "symlink":
                        with suppress(OSError):
                            os.unlink(victim_path)
                    else:
                        safe_remove_copied_file(
                            victim_path,
                            Path(auth_br.path) / unit_rel,
                            non_posix=backend.is_non_posix(victim.path),
                            backend=backend,
                        )
                snapshot.apply_delete(vault.name, victim.path, unit_rel, v_sz, victim.disk_root)
                cur_healthy.remove(victim)
                cur_rw.remove(victim)
                pruned_disks.add(victim.disk_name)
                for fp in unit_plans:
                    fp.present_paths.discard(victim.path)
                changes += 1

            if pruned_disks and db is not None and not simulate:
                cur_unit_manifest = db.get_replica_manifest_for_unit(unit_rel)
                prune_updates: list[ReplicaManifestEntry] = []
                for fp in unit_plans:
                    cur_m = cur_unit_manifest.get(fp.file_rel)
                    if cur_m is not None:
                        kept_disks = [d for d in cur_m.disks if d not in pruned_disks]
                        prune_updates.append(replace(cur_m, disks_csv=",".join(kept_disks)))
                if prune_updates:
                    db.upsert_replica_manifest_batch(prune_updates, chunk_size=2000)

    if changes > 0 and not simulate:
        _prune_empty_unit_shadows(vault, snapshot, simulate=False)
        _sync_spanning_dirs(vault, snapshot, simulate=False)
    return True


def _verified_healthy_branches_for_unit(
    vault: VaultConfig,
    healthy_all: Sequence[BranchInfo],
    dbr: BranchInfo,
    unit: UnitInfo,
    backend: SystemBackend,
    sim_backend: SimulateOverlayBackend | None,
) -> list[BranchInfo]:
    """Return healthy branches holding a verified copy of every non-excluded entry in dbr's unit."""
    if unit.unit_type == "file":
        src_p = Path(dbr.path) / unit.rel_path
        src_st: os.stat_result | None = None
        if os.path.isfile(src_p) and not os.path.islink(src_p):
            with suppress(OSError):
                src_st = os.lstat(src_p)
        verified: list[BranchInfo] = []
        for hbr in healthy_all:
            hp = Path(hbr.path) / unit.rel_path
            if not backend.is_file(hp):
                continue
            if sim_backend is not None or src_st is None:
                verified.append(hbr)
                continue
            try:
                hst = os.lstat(hp)
            except OSError:
                continue
            np_flag = backend.is_non_posix(dbr.path) or backend.is_non_posix(hbr.path)
            if stat.S_ISREG(hst.st_mode) and _meta_matches(
                src_st.st_size, src_st.st_mtime_ns, hst.st_size, hst.st_mtime_ns, non_posix=np_flag
            ):
                verified.append(hbr)
        return verified

    src_entries = scan_unit_entries(
        Path(dbr.path) / unit.rel_path,
        vault.colocate,
        unit_rel=unit.rel_path,
        branch_path=dbr.path,
        backend=backend,
    )
    req_entries = {
        srel: ent
        for srel, ent in src_entries.items()
        if ent.entry_type in ("file", "symlink") and not _entry_is_excluded(srel, ent, src_entries)
    }
    verified_dirs: list[BranchInfo] = []
    for hbr in healthy_all:
        if not backend.is_dir(Path(hbr.path) / unit.rel_path):
            continue
        if not req_entries:
            verified_dirs.append(hbr)
            continue
        h_entries = scan_unit_entries(
            Path(hbr.path) / unit.rel_path,
            vault.colocate,
            unit_rel=unit.rel_path,
            branch_path=hbr.path,
            backend=backend,
        )
        np_flag = backend.is_non_posix(dbr.path) or backend.is_non_posix(hbr.path)
        all_match = True
        for srel, sent in req_entries.items():
            hent = h_entries.get(srel)
            if hent is None or hent.entry_type != sent.entry_type:
                all_match = False
                break
            if sent.entry_type == "symlink":
                if hent.symlink_target != sent.symlink_target:
                    all_match = False
                    break
            elif sim_backend is not None:
                if hent.size_bytes != sent.size_bytes:
                    all_match = False
                    break
            elif not _meta_matches(
                sent.size_bytes, sent.mtime_ns, hent.size_bytes, hent.mtime_ns, non_posix=np_flag
            ):
                all_match = False
                break
        if all_match:
            verified_dirs.append(hbr)
    return verified_dirs


def _drain_standalone_symlinks(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    dbr: BranchInfo,
    tgt_replicas: int,
    role: object,
    backend: SystemBackend,
    sim_backend: SimulateOverlayBackend | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
) -> int:
    """Drain standalone symlinks from a drained/removing branch onto healthy RW branches."""
    if not backend.is_dir(dbr.path):
        return 0
    rw = active_rw_branches(vault, snapshot)
    ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_staging and not b.is_drained and not b.is_removing
    ]
    non_staged_healthy = [*rw, *ro]
    if not rw:
        return 0

    drained_root = Path(dbr.path)
    symlinks: list[tuple[str, Path, str]] = []
    stack: list[tuple[Path, str]] = [(drained_root, "")]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
        except OSError:
            continue
        for entry in entries:
            if entry.name in DEFAULT_SYNC_EXCLUDES or entry.name.startswith(".rebalance."):
                continue
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
            ep = Path(entry.path)
            if sim_backend is not None and sim_backend._is_under_deleted(sim_backend._norm(ep)):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISLNK(st.st_mode):
                try:
                    target = os.readlink(ep)
                except OSError:
                    continue
                symlinks.append((rel, ep, target))
            elif stat.S_ISDIR(st.st_mode):
                stack.append((ep, rel))

    changes = 0
    for rel, src_p, target in symlinks:
        existing_healthy: list[BranchInfo] = []
        for hbr in non_staged_healthy:
            cand = Path(hbr.path) / rel
            if cand.is_symlink():
                with suppress(OSError):
                    if os.readlink(cand) == target:
                        existing_healthy.append(hbr)

        needed = max(0, (1 if vault.storage.replication == 1 else tgt_replicas) - len(existing_healthy))
        if needed > 0:
            used_paths = {b.path for b in existing_healthy}
            for _ in range(needed):
                dst_br = pick_destination_branch_for_size(
                    vault,
                    snapshot,
                    0,
                    rel_path=rel,
                    excluded_branches=used_paths,
                    role=role,  # type: ignore[arg-type]
                    pool_vaults=pool_vaults,
                    backend=backend,
                )
                if dst_br is None:
                    break
                used_paths.add(dst_br.path)
                dst_p = Path(dst_br.path) / rel
                logger.log(
                    f"[DRAIN] Copying symlink {dbr.disk_name}:{rel} -> {dst_br.disk_name}"
                )
                if simulate:
                    if sim_backend is not None:
                        sim_backend.simulate_copy(src_p, dst_p, 0)
                    counters.copy_count += 1
                    existing_healthy.append(dst_br)
                else:
                    try:
                        dst_p.parent.mkdir(parents=True, exist_ok=True)
                        if os.path.lexists(dst_p):
                            if not (dst_p.is_symlink() and os.readlink(dst_p) == target):
                                continue
                        else:
                            os.symlink(target, dst_p)
                        existing_healthy.append(dst_br)
                    except OSError as exc:
                        logger.log(f"[WARN] Failed copying symlink '{rel}' to {dst_br.disk_name}: {exc}")

        req = 1 if vault.storage.replication == 1 else max(1, tgt_replicas)
        if len(existing_healthy) >= req:
            logger.log(f"[DRAIN] Removing drained symlink {dbr.disk_name}:{rel}")
            if simulate:
                if sim_backend is not None:
                    sim_backend.simulate_delete(src_p, 0, root=dbr.disk_root)
                counters.delete_count += 1
            else:
                with suppress(OSError):
                    os.unlink(src_p)
            changes += 1
        else:
            logger.log_passive(
                "WARN",
                f"[WARN] Deferring drain removal of symlink {dbr.disk_name}:{rel}.",
                key=f"DRAIN-LNK:{rel}",
            )
    return changes


def _sync_single_copy_manifest(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB,
    *,
    full_scan: bool = False,
    modified_units: Sequence[str] | set[str] = (),
) -> None:
    """Keep replica_manifest synced for single-copy/unreplicated (rep 0 or 1) integrity-active vaults."""
    if not vault.integrity_active or vault.storage.replication not in (0, 1):
        return

    nonwarm_set = _nonwarm_staging_set(vault)
    relevant_branches = [
        br
        for br in snapshot.vault_branches.get(vault.name, ())
        if not (br.is_staging and br.path.rstrip("/") not in nonwarm_set)
    ]
    if not relevant_branches:
        return

    healthy_rw = active_rw_branches(vault, snapshot)
    healthy_ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_staging and not b.is_drained and not b.is_removing
    ]
    healthy_paths = {b.path for b in (*healthy_rw, *healthy_ro)}

    dir_cache_used = vault.name in snapshot.dir_cache_used
    dirty_units = snapshot.dirty_unit_rels.get(vault.name, set())
    mod_set = set(modified_units)

    manifest_rels = set(db.list_manifest_unit_rels())
    if dir_cache_used and not full_scan:
        live_snapshot_rels: set[str] = set()
        for br in relevant_branches:
            live_snapshot_rels.update(snapshot.branch_units.get((vault.name, br.path), {}).keys())
        sorted_rels = sorted(
            (manifest_rels - live_snapshot_rels)
            | (live_snapshot_rels - manifest_rels)
            | dirty_units
            | mod_set,
            key=fs_key,
        )
    else:
        sorted_rels = _discover_vault_unit_rels(
            vault, relevant_branches, snapshot, db, backend, full_scan=full_scan
        )

    if not sorted_rels:
        return

    now_ts = float(backend.now())
    upserts_buf: list[ReplicaManifestEntry] = []
    deletes_buf: list[tuple[str, str]] = []

    def _flush(*, force: bool = False) -> None:
        if len(deletes_buf) >= 2000 or (force and deletes_buf):
            db.delete_replica_manifest_entries(deletes_buf, chunk_size=2000)
            deletes_buf.clear()
        if len(upserts_buf) >= 2000 or (force and upserts_buf):
            db.upsert_replica_manifest_batch(upserts_buf, chunk_size=2000)
            upserts_buf.clear()

    for unit_rel in sorted_rels:
        existing_branches = [
            br for br in relevant_branches if branch_unit_exists(br.path, unit_rel, backend=backend)
        ]
        unit_manifest = db.get_replica_manifest_for_unit(unit_rel)
        if not existing_branches:
            for f_rel in unit_manifest:
                deletes_buf.append((unit_rel, f_rel))
            _flush(force=False)
            continue

        branch_entries: dict[str, dict[str, UnitEntryInfo]] = {}
        for br in existing_branches:
            branch_entries[br.path] = scan_unit_entries(
                os.path.join(br.path, unit_rel),
                vault.colocate,
                unit_rel=unit_rel,
                branch_path=br.path,
                backend=backend,
            )

        present_file_rels = {f_rel for emap in branch_entries.values() for f_rel in emap}
        for f_rel in unit_manifest:
            if f_rel not in present_file_rels:
                deletes_buf.append((unit_rel, f_rel))

        for file_rel in sorted(
            present_file_rels, key=lambda k: (0 if k == "." else 1, k.count("/"), fs_key(k))
        ):
            present_items: list[tuple[BranchInfo, UnitEntryInfo]] = []
            for br in existing_branches:
                ent = branch_entries[br.path].get(file_rel)
                if ent is not None and ent.entry_type in ("file", "symlink"):
                    present_items.append((br, ent))
            if not present_items:
                continue

            full_rel = f"{unit_rel}/{file_rel}" if file_rel != "." else unit_rel
            if any(
                _entry_is_excluded(file_rel, ent, branch_entries[br.path])
                for br, ent in present_items
            ):
                continue
            if any(
                ent.entry_type == "file"
                and has_open_writer(
                    Path(br.path) / full_rel,
                    staging_root=br.path,
                    vault_mount=vault.mount,
                    backend=backend,
                )
                for br, ent in present_items
            ):
                continue

            _win_br, win_ent = min(
                present_items,
                key=lambda item: (
                    0 if item[0].path in healthy_paths else 1,
                    0 if item[1].entry_type == "file" else 1,
                    -item[1].mtime_ns,
                    -item[1].size_bytes,
                    item[0].disk_name,
                ),
            )
            any_np = any(backend.is_non_posix(br.path) for br, _ in present_items)
            disks_list: list[str] = []
            for br, ent in present_items:
                if ent.entry_type != win_ent.entry_type:
                    continue
                if win_ent.entry_type == "symlink":
                    if ent.symlink_target == win_ent.symlink_target:
                        disks_list.append(br.disk_name)
                elif _meta_matches(
                    ent.size_bytes,
                    ent.mtime_ns,
                    win_ent.size_bytes,
                    win_ent.mtime_ns,
                    non_posix=any_np or backend.is_non_posix(br.path),
                ):
                    disks_list.append(br.disk_name)
            disks_csv = ",".join(dict.fromkeys(disks_list))
            m_old = unit_manifest.get(file_rel)
            if (
                m_old is not None
                and m_old.entry_type == win_ent.entry_type
                and m_old.symlink_target == win_ent.symlink_target
                and m_old.entry_type == "file"
                and m_old.blake2b
                and _meta_matches(
                    m_old.size_bytes,
                    m_old.mtime_ns,
                    win_ent.size_bytes,
                    win_ent.mtime_ns,
                    non_posix=any_np,
                )
            ):
                eff_b2 = m_old.blake2b
                eff_ver = m_old.verified_at
                eff_sz = m_old.size_bytes
                eff_mt = m_old.mtime_ns
            else:
                eff_b2 = ""
                eff_ver = 0.0
                eff_sz = win_ent.size_bytes if win_ent.entry_type == "file" else 0
                eff_mt = win_ent.mtime_ns

            entry_type_lit: Literal["file", "symlink"] = (
                "file" if win_ent.entry_type == "file" else "symlink"
            )
            new_entry = ReplicaManifestEntry(
                unit_rel=unit_rel,
                file_rel=file_rel,
                entry_type=entry_type_lit,
                size_bytes=eff_sz,
                mtime_ns=eff_mt,
                blake2b=eff_b2,
                symlink_target=win_ent.symlink_target,
                disks_csv=disks_csv,
                synced_at=now_ts,
                verified_at=eff_ver,
            )
            if (
                m_old is None
                or m_old.entry_type != new_entry.entry_type
                or m_old.size_bytes != new_entry.size_bytes
                or m_old.mtime_ns != new_entry.mtime_ns
                or m_old.blake2b != new_entry.blake2b
                or m_old.symlink_target != new_entry.symlink_target
                or m_old.disks_csv != new_entry.disks_csv
                or m_old.verified_at != new_entry.verified_at
            ):
                upserts_buf.append(new_entry)
        _flush(force=False)

    _flush(force=True)


def _drain_branches(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    scheduler: SpindleScheduler,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None,
    modified_units: set[str] | None = None,
) -> bool:
    drained = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if (b.is_drained or b.is_removing) and not b.is_staging and not b.is_seed
    ]
    if not drained:
        return True
    if vault.storage.replication <= 0:
        logger.log_passive(
            "DRAIN-SKIP",
            f"[DRAIN-SKIP] Vault '{vault.name}' has REPLICATION={vault.storage.replication} "
            "(ephemeral); skipping drain.",
            key=f"DRAIN-SKIP:{vault.storage.replication}",
        )
        return True

    sim_backend = _sim_overlay(backend)
    drain_changes = 0
    min_free = vault.effective_min_free_bytes
    role = resolve_vault_role(vault, pool_vaults)
    all_branch_paths = [
        b.path for b in snapshot.vault_branches.get(vault.name, ()) if not b.is_staging
    ]
    conflict_recorder = _make_conflict_recorder(
        vault,
        snapshot,
        backend,
        db,
        logger,
        simulate=simulate,
    )
    copied_files_out: dict[str, tuple[tuple[str, int, int, str], ...]] = {}

    def _drain_exec_fn(
        job: TransferJob,
        cancel_ev: threading.Event,
        prog_cb: Callable[[int, int], None] | None,
    ) -> TransferResult:
        return _execute_never_clobber_job(
            job,
            backend=backend,
            cancel_event=cancel_ev,
            progress_cb=prog_cb,
            conflict_recorder=conflict_recorder,
            branch_subdir=vault.branch_subdir,
            copied_files_out=copied_files_out,
        )

    def _scan_drained_units(dbr: BranchInfo) -> list[UnitInfo]:
        scanned = scan_branch_units(
            dbr.path,
            vault.colocate,
            disk_name=dbr.disk_name,
            include_zero_size=True,
        )
        if sim_backend is not None:
            scanned = [
                u
                for u in scanned
                if not sim_backend._is_under_deleted(sim_backend._norm(Path(dbr.path) / u.rel_path))
            ]
        return scanned

    if vault.storage.replication > 1:
        rep_summary = analyze_replicas(vault, snapshot)
        tgt_r = rep_summary.target_replicas
        rw_all = active_rw_branches(vault, snapshot)
        ro_all = [
            b
            for b in snapshot.vault_branches.get(vault.name, ())
            if b.mode == "RO" and not b.is_staging and not b.is_drained and not b.is_removing
        ]
        healthy_all = [*rw_all, *ro_all]

        for dbr in drained:
            units = _scan_drained_units(dbr)
            for unit in units:
                if unit.has_excluded:
                    continue
                if unit.size_bytes == 0:
                    existing_h: list[BranchInfo] = []
                    for hbr in healthy_all:
                        hp = Path(hbr.path) / unit.rel_path
                        if (unit.unit_type == "file" and backend.is_file(hp)) or (
                            unit.unit_type == "dir" and backend.is_dir(hp)
                        ):
                            existing_h.append(hbr)
                    need_cnt = max(0, tgt_r - len(existing_h))
                    if need_cnt > 0:
                        used_p = {b.path for b in existing_h}
                        for _ in range(need_cnt):
                            dst_br = pick_destination_branch_for_size(
                                vault,
                                snapshot,
                                0,
                                rel_path=unit.rel_path,
                                excluded_branches=used_p,
                                role=role,
                                pool_vaults=pool_vaults,
                                backend=backend,
                            )
                            if dst_br is None:
                                break
                            used_p.add(dst_br.path)
                            src_ep = os.path.join(dbr.path, unit.rel_path)
                            dst_ep = os.path.join(dst_br.path, unit.rel_path)
                            logger.log(
                                f"[REPLICATE] Copying zero-size {unit.unit_type} {dbr.disk_name}:{unit.rel_path} "
                                f"-> {dst_br.disk_name}"
                            )
                            job = TransferJob(
                                job_id=f"drain0-{vault.name}-{uuid.uuid4().hex[:8]}",
                                kind=TransferKind.REPLICATE,
                                vault=vault.name,
                                src_path=src_ep,
                                dst_path=dst_ep,
                                rel_path=unit.rel_path,
                                unit_type=unit.unit_type,
                                size_bytes=0,
                                src_disk=dbr.disk_root,
                                dst_disk=dst_br.disk_root,
                                src_branch=dbr.path,
                                dst_branch=dst_br.path,
                                verify_checksum=vault.rebalance.verify_checksum,
                                non_posix=backend.is_non_posix(dbr.path) or backend.is_non_posix(dst_br.path),
                                atomic_swap=False,
                            )
                            res = _execute_never_clobber_job(
                                job,
                                backend=backend,
                                cancel_event=None,
                                progress_cb=None,
                                conflict_recorder=conflict_recorder,
                                branch_subdir=vault.branch_subdir,
                            )
                            if res.success:
                                existing_h.append(dst_br)
                                snapshot.apply_copy(vault.name, dst_br.path, unit, dst_br.disk_root)
                                if simulate:
                                    counters.copy_count += 1
                    if len(existing_h) >= tgt_r >= 1:
                        auth_br = existing_h[0]
                        logger.log(
                            f"[DRAIN] Removing drained {unit.unit_type} {dbr.disk_name}:{unit.rel_path} "
                            f"({len(existing_h)} healthy replica(s) verified)"
                        )
                        src_p = Path(dbr.path) / unit.rel_path
                        if simulate:
                            if sim_backend is not None:
                                sim_backend.simulate_delete(src_p, 0, root=dbr.disk_root)
                            counters.delete_count += 1
                        elif unit.unit_type == "dir":
                            safe_remove_copied_tree(
                                src_p,
                                Path(auth_br.path) / unit.rel_path,
                                non_posix=backend.is_non_posix(dbr.path),
                                backend=backend,
                            )
                        else:
                            safe_remove_copied_file(
                                src_p,
                                Path(auth_br.path) / unit.rel_path,
                                non_posix=backend.is_non_posix(dbr.path),
                                backend=backend,
                            )
                        snapshot.apply_delete(vault.name, dbr.path, unit.rel_path, 0, dbr.disk_root)
                        if db is not None and not simulate:
                            _strip_disks_from_unit_manifest(
                                db, unit.rel_path, {dbr.disk_name}, now_ts=float(backend.now())
                            )
                        if modified_units is not None:
                            modified_units.add(unit.rel_path)
                        drain_changes += 1
                    else:
                        logger.log_passive(
                            "WARN",
                            f"[WARN] Deferring drain removal of {dbr.disk_name}:{unit.rel_path} "
                            f"(healthy={len(existing_h)} < target={tgt_r}).",
                            key=f"DRAIN-DEFER:{unit.rel_path}",
                        )
                    continue

                verified_healthy = _verified_healthy_branches_for_unit(
                    vault, healthy_all, dbr, unit, backend, sim_backend
                )
                healthy_cnt = len(verified_healthy)
                if healthy_cnt >= tgt_r >= 1:
                    auth_br = verified_healthy[0]
                    logger.log(
                        f"[DRAIN] Removing drained {unit.unit_type} {dbr.disk_name}:{unit.rel_path} "
                        f"({healthy_cnt} healthy replica(s) verified)"
                    )
                    src_p = Path(dbr.path) / unit.rel_path
                    if simulate:
                        if sim_backend is not None:
                            sim_backend.simulate_delete(src_p, unit.size_bytes, root=dbr.disk_root)
                        counters.delete_count += 1
                        counters.delete_bytes += unit.size_bytes
                    else:
                        if unit.unit_type == "dir":
                            safe_remove_copied_tree(
                                src_p,
                                Path(auth_br.path) / unit.rel_path,
                                non_posix=backend.is_non_posix(dbr.path),
                                backend=backend,
                            )
                        else:
                            safe_remove_copied_file(
                                src_p,
                                Path(auth_br.path) / unit.rel_path,
                                non_posix=backend.is_non_posix(dbr.path),
                                backend=backend,
                            )
                    snapshot.apply_delete(
                        vault.name, dbr.path, unit.rel_path, unit.size_bytes, dbr.disk_root
                    )
                    if db is not None and not simulate:
                        _strip_disks_from_unit_manifest(
                            db, unit.rel_path, {dbr.disk_name}, now_ts=float(backend.now())
                        )
                    if modified_units is not None:
                        modified_units.add(unit.rel_path)
                    drain_changes += 1
                else:
                    logger.log_passive(
                        "WARN",
                        f"[WARN] Deferring drain removal of {dbr.disk_name}:{unit.rel_path} "
                        f"(healthy={healthy_cnt} < target={tgt_r}).",
                        key=f"DRAIN-DEFER:{unit.rel_path}",
                    )
            drain_changes += _drain_standalone_symlinks(
                vault,
                pool_vaults,
                snapshot,
                dbr,
                tgt_r,
                role,
                backend,
                sim_backend,
                logger,
                counters,
                simulate=simulate,
            )
    else:
        # REPLICATION == 1: parallel disjoint-spindle move from drained branches to healthy RW
        pending: list[tuple[BranchInfo, UnitInfo]] = []
        for dbr in drained:
            for unit in _scan_drained_units(dbr):
                if unit.has_excluded:
                    continue
                if unit_has_excluded_on_any_branch(
                    all_branch_paths, unit.rel_path, vault.colocate, backend=backend
                ):
                    continue
                pending.append((dbr, unit))

        while pending:
            wave_jobs: list[tuple[TransferJob, BranchInfo, BranchInfo, UnitInfo]] = []
            busy: set[str] = set()
            next_pending: list[tuple[BranchInfo, UnitInfo]] = []

            for dbr, unit in pending:
                if dbr.disk_root in busy:
                    next_pending.append((dbr, unit))
                    continue
                dst_br = pick_destination_branch_for_size(
                    vault,
                    snapshot,
                    unit.size_bytes,
                    rel_path=unit.rel_path,
                    busy_disks=busy,
                    role=role,
                    pool_vaults=pool_vaults,
                    backend=backend,
                )
                if dst_br is None and vault.pool:
                    cands = [
                        b
                        for b in active_rw_branches(vault, snapshot)
                        if b.disk_root not in busy
                        and not branch_unit_exists(b.path, unit.rel_path, backend=backend)
                    ]
                    if not cands:
                        cands = [
                            b
                            for b in active_rw_branches(vault, snapshot)
                            if b.disk_root not in busy
                        ]
                    cand_br = max(cands, key=lambda b: b.avail_bytes, default=None)
                    if cand_br is not None:
                        slot = cand_br.slot or cand_br.disk_name.removeprefix("disk")
                        if _reap_space_on_disk(
                            vault,
                            pool_vaults,
                            snapshot,
                            cand_br.disk_root,
                            slot,
                            unit.size_bytes + min_free,
                            cand_br.avail_bytes,
                            "drain",
                            target_branch=cand_br.path,
                            backend=backend,
                            priv_mgr=priv_mgr,
                            logger=logger,
                            counters=counters,
                            simulate=simulate,
                        ):
                            dst_br = next(
                                (
                                    b
                                    for b in active_rw_branches(vault, snapshot)
                                    if b.path == cand_br.path
                                    and b.avail_bytes >= unit.size_bytes + min_free
                                ),
                                None,
                            )

                if dst_br is None:
                    # If clean branch lacked rel_path uniqueness (all RW branches already hold unit_rel),
                    # safely fall back to union-merge + .pelago-conflicts/ preservation.
                    dst_br = pick_destination_branch_for_size(
                        vault,
                        snapshot,
                        unit.size_bytes,
                        rel_path="",
                        busy_disks=busy,
                        role=role,
                        pool_vaults=pool_vaults,
                        backend=backend,
                    )

                if dst_br is None:
                    if not busy:
                        logger.log_passive(
                            "WARN",
                            f"[WARN] Insufficient free space on healthy RW branches "
                            f"to drain '{unit.rel_path}'.",
                            key=f"DRAIN-NOSPC:{unit.rel_path}",
                        )
                    else:
                        next_pending.append((dbr, unit))
                    continue

                logger.log(
                    f"[DRAIN] Moving {unit.unit_type} {dbr.disk_name}:{unit.rel_path} "
                    f"({format_bytes(unit.size_bytes)}) -> {dst_br.disk_name}"
                )
                busy.add(dbr.disk_root)
                busy.add(dst_br.disk_root)
                snapshot._adjust_disk_avail(dst_br.disk_root, -unit.size_bytes)
                job = TransferJob(
                    job_id=f"drain-{vault.name}-{uuid.uuid4().hex[:8]}",
                    kind=TransferKind.EVACUATE,
                    vault=vault.name,
                    src_path=os.path.join(dbr.path, unit.rel_path),
                    dst_path=os.path.join(dst_br.path, unit.rel_path),
                    rel_path=unit.rel_path,
                    unit_type=unit.unit_type,
                    size_bytes=unit.size_bytes,
                    src_disk=dbr.disk_root,
                    dst_disk=dst_br.disk_root,
                    src_branch=dbr.path,
                    dst_branch=dst_br.path,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=backend.is_non_posix(dbr.path) or backend.is_non_posix(dst_br.path),
                    atomic_swap=False,
                    update_only=(unit.unit_type == "dir"),
                    remove_source=True,
                )
                wave_jobs.append((job, dbr, dst_br, unit))

            if not wave_jobs:
                break

            results = _run_scheduled_jobs(
                scheduler,
                [item[0] for item in wave_jobs],
                db,
                simulate=simulate,
                preempt_cb=preempt_cb,
                exec_fn=_drain_exec_fn,
            )
            ctx_map = {item[0].job_id: (item[1], item[2], item[3]) for item in wave_jobs}
            for res in results:
                src_b, dst_b, u = ctx_map[res.job.job_id]
                snapshot._adjust_disk_avail(dst_b.disk_root, u.size_bytes)
                if not res.success:
                    if res.cancelled:
                        return True
                    logger.log(f"[ERROR] Drain failed for '{u.rel_path}': {res.error}")
                    return False
                src_removed = not backend.path_exists(res.job.src_path)
                if src_removed:
                    snapshot.apply_move(
                        vault.name, src_b.path, dst_b.path, u, src_b.disk_root, dst_b.disk_root
                    )
                else:
                    snapshot.apply_copy(vault.name, dst_b.path, u, dst_b.disk_root)
                if vault.integrity_active and db is not None and not simulate:
                    _record_unit_transfer_manifest(
                        db,
                        unit_rel=u.rel_path,
                        copied_files=copied_files_out.get(res.job.job_id, ()),
                        src_disk_name=src_b.disk_name,
                        dst_disk_name=dst_b.disk_name,
                        src_removed=src_removed,
                        now_ts=float(backend.now()),
                    )
                if modified_units is not None:
                    modified_units.add(u.rel_path)
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += res.bytes_copied
                    if src_removed:
                        counters.delete_count += 1
                        counters.delete_bytes += u.size_bytes
                drain_changes += 1

            pending = next_pending

        for dbr in drained:
            drain_changes += _drain_standalone_symlinks(
                vault,
                pool_vaults,
                snapshot,
                dbr,
                1,
                role,
                backend,
                sim_backend,
                logger,
                counters,
                simulate=simulate,
            )

    if drain_changes > 0 and not simulate:
        _prune_empty_unit_shadows(vault, snapshot, simulate=False)
        _sync_spanning_dirs(vault, snapshot, simulate=False)
    return True


# ---------------------------------------------------------------------------
# Stage 5: Unified Parallel Staging Engine
# ---------------------------------------------------------------------------


def _prune_staging_scratch(
    s_dir: str,
    s_root: str,
    scratch_ttl_sec: int,
    backend: SystemBackend,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
) -> None:
    s_path = Path(s_dir)
    if not s_path.is_dir():
        return
    now_epoch = backend.now_epoch()
    sim_backend = _sim_overlay(backend)
    scratch_dirs: list[Path] = []
    stack: list[Path] = [s_path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
        except OSError:
            continue
        for entry in entries:
            try:
                if not entry.is_dir(follow_symlinks=False):
                    continue
            except OSError:
                continue
            if entry.name in (".scratch", ".temp"):
                scratch_dirs.append(Path(entry.path))
            else:
                stack.append(Path(entry.path))

    for sc_dir in scratch_dirs:
        f_stack: list[Path] = [sc_dir]
        while f_stack:
            cur = f_stack.pop()
            try:
                with os.scandir(cur) as it:
                    entries = sorted(it, key=lambda e: os.fsencode(e.name))
            except OSError:
                continue
            for entry in entries:
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISDIR(st.st_mode):
                    f_stack.append(Path(entry.path))
                elif stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                    age = max(0, now_epoch - int(st.st_mtime))
                    if age < scratch_ttl_sec:
                        continue
                    rel = os.path.relpath(entry.path, s_path)
                    sz = st.st_size if stat.S_ISREG(st.st_mode) else 0
                    logger.log(
                        f"[STAGE-SCRATCH] Removing expired scratch file {s_dir}:{rel} "
                        f"({format_bytes(sz)}, age={age}s >= {scratch_ttl_sec}s)"
                    )
                    if simulate:
                        if sim_backend is not None:
                            sim_backend.simulate_delete(entry.path, sz, root=s_root)
                        counters.delete_count += 1
                        counters.delete_bytes += sz
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)
        if not simulate:
            try:
                with os.scandir(sc_dir) as it:
                    children = [Path(e.path) for e in it if e.is_dir(follow_symlinks=False)]
                for child in children:
                    if not _dir_has_files_or_symlinks(child):
                        _remove_empty_dir_tree(child)
            except OSError:
                pass


def _prune_empty_staging_subdirs(s_dir: str, *, simulate: bool) -> None:
    if simulate:
        return
    root = Path(s_dir)
    if not root.is_dir():
        return
    try:
        with os.scandir(root) as it:
            children = [
                Path(e.path)
                for e in it
                if e.is_dir(follow_symlinks=False)
                and e.name not in (".scratch", ".temp")
                and not e.name.startswith(".pelago-")
                and not e.name.startswith(".rebalance.")
            ]
    except OSError:
        return
    for child in children:
        _prune_empty_staging_subdirs_rec(child)


def _prune_empty_staging_subdirs_rec(cur: Path) -> None:
    try:
        with os.scandir(cur) as it:
            entries = list(it)
    except OSError:
        return
    for entry in entries:
        if entry.is_dir(follow_symlinks=False) and entry.name not in (".scratch", ".temp"):
            _prune_empty_staging_subdirs_rec(Path(entry.path))
    with suppress(OSError):
        os.rmdir(cur)


def _file_hdd_replicas(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    rel_path: str,
    exp_size: int,
    exp_mtime_ns: int,
    backend: SystemBackend,
) -> list[BranchInfo]:
    """Return healthy RW/RO HDD branches currently holding an up-to-date replica."""
    sim_backend = _sim_overlay(backend)
    found: list[BranchInfo] = []
    for br in snapshot.vault_branches.get(vault.name, ()):
        if br.is_staging or br.is_drained or br.is_cordoned or br.is_removing:
            continue
        if br.mode not in ("RW", "RO"):
            continue
        dst_file = Path(br.path) / rel_path
        if sim_backend is not None:
            norm_d = sim_backend._norm(dst_file)
            if sim_backend._is_under_deleted(norm_d):
                continue
            if norm_d in sim_backend.virtual_files:
                if sim_backend.virtual_files[norm_d] == exp_size:
                    found.append(br)
                continue
        if dst_file.is_file():
            try:
                st = os.lstat(dst_file)
            except OSError:
                continue
            non_posix = backend.is_non_posix(br.path)
            mtime_ok = (
                abs(st.st_mtime_ns - exp_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
                if non_posix
                else st.st_mtime_ns >= exp_mtime_ns
            )
            if st.st_size == exp_size and mtime_ok:
                found.append(br)
    return found


def _stage_df_metrics(
    s_dir: str,
    s_root: str,
    backend: SystemBackend,
) -> tuple[int, int, int]:
    st = backend.statvfs_info(s_dir, fallback_root=s_root)
    tot = st.total_bytes
    av = st.avail_bytes
    used_pct = ((tot - av) * 100 // tot) if tot > 0 else 0
    return tot, av, used_pct


def _adjust_sim_stage_avail(
    sim_backend: SimulateOverlayBackend | None,
    s_dir: str,
    s_root: str,
    delta: int,
) -> None:
    if sim_backend is None or delta == 0:
        return
    sim_backend.adjust_avail_delta(s_dir, delta)
    if s_root != s_dir:
        sim_backend.adjust_avail_delta(s_root, delta)


def _reclaim_pool_staging_space(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    s_root: str,
    s_dir: str,
    eff_hw: int,
    eff_lw: int,
    eff_minfree: int,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    max_mtime_ns: int | None = None,
) -> int:
    """Reclaim sibling vaults' backed warm staging files on shared pool staging."""
    if not vault.pool:
        return 0
    priv_mgr._assert_single_threaded()
    s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
    if s_total <= 0 or (s_used_pct < eff_hw and s_avail >= eff_minfree):
        return 0

    siblings = [sib for sib in pool_vaults if sib.name != vault.name]
    if not siblings:
        return 0
    sib_map = {sib.name: sib for sib in siblings}

    with priv_mgr.as_root():
        all_sib_cats = list_staged_relpaths_across_pool([s.name for s in siblings])

    candidates: list[tuple[int, float, VaultConfig, str, FileInfo]] = []
    for sib_name, entries in all_sib_cats.items():
        sib = sib_map.get(sib_name)
        if sib is None or not sib.warm_retention_active or sib.storage.replication < 1:
            continue
        sib_sdir = ""
        for sp in sib.resolved_staging:
            if sp.scope == "pool" and (sp.root_path or sp.path).rstrip("/") == s_root.rstrip("/"):
                sib_sdir = sp.path.rstrip("/")
                break
        if not sib_sdir or not backend.is_dir(sib_sdir):
            continue
        for entry in entries:
            if entry.stage_root.rstrip("/") != sib_sdir:
                continue
            probe_fpath = Path(sib_sdir) / entry.rel_path
            if _sim_overlay(backend) is not None:
                sim_b = _sim_overlay(backend)
                assert sim_b is not None
                if sim_b._is_under_deleted(sim_b._norm(probe_fpath)):
                    continue
            if not probe_fpath.is_file():
                continue
            try:
                st = os.lstat(probe_fpath)
            except OSError:
                continue
            if not entry.matches_file(st.st_size, st.st_mtime_ns):
                continue
            if max_mtime_ns is not None and st.st_mtime_ns > max_mtime_ns:
                continue
            candidates.append(
                (
                    st.st_mtime_ns,
                    entry.synced_at,
                    sib,
                    sib_sdir,
                    FileInfo(
                        rel_path=entry.rel_path,
                        size_bytes=st.st_size,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        ino=st.st_ino,
                        dev=st.st_dev,
                    ),
                )
            )

    if not candidates:
        return 0

    candidates.sort(key=lambda item: (item[0], item[1], fs_key(item[4].rel_path)))
    now_epoch = backend.now_epoch()
    reclaimed = 0
    sim_backend = _sim_overlay(backend)

    for _mt_ns, _syn, sib, sib_sdir, fi in candidates:
        if s_used_pct < eff_hw and s_used_pct <= eff_lw and s_avail >= eff_minfree:
            break

        cand_fpath = os.path.join(sib_sdir, fi.rel_path)
        if not simulate:
            with priv_mgr.as_root(), priv_mgr.as_user(sib.user, sib.group):
                if has_open_writer(
                    cand_fpath, staging_root=sib_sdir, vault_mount=sib.mount, backend=backend
                ):
                    continue

        sib_healthy = [
            b
            for b in snapshot.vault_branches.get(sib.name, ())
            if not b.is_staging and not b.is_drained and not b.is_cordoned and not b.is_removing
        ]
        eff_r = min(max(1, sib.storage.replication), len(sib_healthy)) if sib_healthy else 1
        live_hdd = _file_hdd_replicas(sib, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend)
        if len(live_hdd) < eff_r or len(live_hdd) < 1:
            continue

        age = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
        if simulate:
            if sim_backend is not None:
                sim_backend.simulate_delete(cand_fpath, fi.size_bytes, root=s_root)
                _adjust_sim_stage_avail(sim_backend, sib_sdir, s_root, fi.size_bytes)
                if s_dir != sib_sdir:
                    sim_backend.adjust_avail_delta(s_dir, fi.size_bytes)
            counters.stage_evict_count += 1
            counters.stage_evict_bytes += fi.size_bytes
            counters.delete_count += 1
            counters.delete_bytes += fi.size_bytes
        else:
            with priv_mgr.as_root(), priv_mgr.as_user(sib.user, sib.group):
                removed = safe_remove_copied_file(
                    cand_fpath,
                    expected_size=fi.size_bytes,
                    expected_mtime_ns=fi.mtime_ns,
                    non_posix=backend.is_non_posix(sib_sdir),
                    backend=backend,
                )
                if not removed:
                    continue
                with VaultStateDB(sib.name, vault_user=sib.user) as sdb:
                    sdb.delete_catalog_entry(sib_sdir, fi.rel_path)

        snapshot.apply_delete(sib.name, sib_sdir, fi.rel_path, fi.size_bytes, s_root)
        reclaimed += fi.size_bytes
        logger.log(
            f"[STAGE-RECLAIM] Evicted sibling ({sib.name}) warm file {sib_sdir}:{fi.rel_path} "
            f"({format_bytes(fi.size_bytes)}) (age={age}s, verified {len(live_hdd)} live HDD replica(s))"
        )
        if not simulate:
            _prune_empty_staging_subdirs(sib_sdir, simulate=False)
        s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)

    return reclaimed


def _verify_and_evict_stage_file(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    s_dir: str,
    s_root: str,
    fi: FileInfo,
    reason: str,
    age_sec: int,
    eff_r: int,
    origin: str,
    *,
    log_tag: str,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    simulate: bool,
) -> int:
    fpath = os.path.join(s_dir, fi.rel_path)
    sim_backend = _sim_overlay(backend)
    if sim_backend is not None and sim_backend._is_under_deleted(sim_backend._norm(fpath)):
        return 0
    if not os.path.isfile(fpath):
        return 0
    if not simulate and has_open_writer(
        fpath, staging_root=s_dir, vault_mount=vault.mount, backend=backend
    ):
        logger.log(f"[STAGE-DEFER] Skipping eviction of {s_dir}:{fi.rel_path} (active open writer FD)")
        return 0

    live_hdd = _file_hdd_replicas(vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend)
    if len(live_hdd) < eff_r or len(live_hdd) < 1:
        logger.log_passive(
            "WARN",
            f"[WARN] [{log_tag}] Deferring eviction of {s_dir}:{fi.rel_path} "
            f"(live HDD copies={len(live_hdd)} < required={eff_r}).",
            key=f"STAGE-DEFER:{s_dir}:{fi.rel_path}",
        )
        return 0

    if simulate:
        if sim_backend is not None:
            sim_backend.simulate_delete(fpath, fi.size_bytes, root=s_root)
            _adjust_sim_stage_avail(sim_backend, s_dir, s_root, fi.size_bytes)
        if log_tag == "STAGE-FLUSH":
            counters.stage_flush_count += 1
            counters.stage_flush_bytes += fi.size_bytes
        else:
            counters.stage_evict_count += 1
            counters.stage_evict_bytes += fi.size_bytes
        counters.delete_count += 1
        counters.delete_bytes += fi.size_bytes
    else:
        removed = safe_remove_copied_file(
            fpath,
            expected_size=fi.size_bytes,
            expected_mtime_ns=fi.mtime_ns,
            non_posix=backend.is_non_posix(s_dir),
            backend=backend,
        )
        if not removed:
            return 0
        if db is not None:
            db.delete_catalog_entry(s_dir, fi.rel_path)

    snapshot.apply_delete(vault.name, s_dir, fi.rel_path, fi.size_bytes, s_root)
    logger.log(
        f"[{log_tag}] Evicted ({reason}, age={age_sec}s, origin={origin}) "
        f"{s_dir}:{fi.rel_path} ({format_bytes(fi.size_bytes)}) "
        f"(verified {len(live_hdd)} live HDD replica(s))"
    )
    return fi.size_bytes


def _run_unified_staging(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    scheduler: SpindleScheduler,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None,
    modified_units: set[str] | None = None,
) -> bool:
    """Unified parallel staging engine: scratch prune, write-through sync, warm LRU, write-gate."""
    if not vault.resolved_staging:
        return True

    scratch_ttl = vault.staging.scratch_ttl_seconds
    sync_delay = vault.staging.sync_delay_seconds
    force_stage_env = os.environ.get("PELAGO_FORCE_FLUSH_STAGE", "")
    min_free = vault.effective_min_free_bytes
    role = resolve_vault_role(vault, pool_vaults)
    sim_backend = _sim_overlay(backend)
    total_changes = 0
    manifest_upserts_buf: list[ReplicaManifestEntry] = []

    def _flush_stage_manifest(*, force: bool = False) -> None:
        if db is None or simulate:
            return
        if len(manifest_upserts_buf) >= 2000 or (force and manifest_upserts_buf):
            db.upsert_replica_manifest_batch(manifest_upserts_buf, chunk_size=2000)
            manifest_upserts_buf.clear()

    def _stage_manifest_upsert(
        fi: FileInfo, disks: Sequence[str], b2: str, now_ts: float
    ) -> None:
        if not vault.integrity_active or db is None or simulate or not disks:
            return
        unit_rel_u, file_rel_u = _unit_and_file_rel(fi.rel_path, vault.colocate)
        disks_csv = ",".join(dict.fromkeys(disks))
        cur_m = db.get_replica_manifest(unit_rel_u, file_rel_u)
        if b2:
            eff_b2 = b2
            eff_ver = now_ts
        elif (
            cur_m is not None
            and cur_m.blake2b
            and cur_m.size_bytes == fi.size_bytes
            and cur_m.mtime_ns == fi.mtime_ns
        ):
            eff_b2 = cur_m.blake2b
            eff_ver = cur_m.verified_at
        else:
            eff_b2 = ""
            eff_ver = 0.0
        new_ent = ReplicaManifestEntry(
            unit_rel=unit_rel_u,
            file_rel=file_rel_u,
            entry_type="file",
            size_bytes=fi.size_bytes,
            mtime_ns=fi.mtime_ns,
            blake2b=eff_b2,
            symlink_target="",
            disks_csv=disks_csv,
            synced_at=now_ts,
            verified_at=eff_ver,
        )
        if (
            cur_m is None
            or cur_m.size_bytes != new_ent.size_bytes
            or cur_m.mtime_ns != new_ent.mtime_ns
            or cur_m.blake2b != new_ent.blake2b
            or cur_m.disks_csv != new_ent.disks_csv
            or cur_m.verified_at != new_ent.verified_at
        ):
            manifest_upserts_buf.append(new_ent)
            _flush_stage_manifest(force=False)
        if modified_units is not None:
            modified_units.add(unit_rel_u)

    for spec in vault.resolved_staging:
        s_dir = spec.path.rstrip("/")
        s_root = (spec.root_path or s_dir).rstrip("/")
        if not backend.is_dir(s_dir):
            continue

        eff_ttl = spec.ttl_seconds
        eff_minfree = spec.min_free_bytes if spec.min_free_bytes is not None else min_free
        eff_hw = (
            spec.high_water_pct
            if spec.high_water_pct is not None
            else vault.staging.high_water_pct
        )
        eff_lw = (
            spec.low_water_pct if spec.low_water_pct is not None else vault.staging.low_water_pct
        )
        force_dir = force_stage_env == s_dir
        retain_after_sync = vault.warm_retention_active and eff_ttl > 0

        _prune_staging_scratch(
            s_dir, s_root, scratch_ttl, backend, logger, counters, simulate=simulate
        )

        # Non-warm staging reclaims sibling pool space early when in space violation
        if not retain_after_sync and spec.scope == "pool":
            reclaimed = _reclaim_pool_staging_space(
                vault,
                pool_vaults,
                snapshot,
                s_root,
                s_dir,
                eff_hw,
                eff_lw,
                eff_minfree,
                backend,
                priv_mgr,
                logger,
                counters,
                simulate=simulate,
            )
            if reclaimed > 0:
                total_changes += 1

        raw_files = scan_files_in_root(s_dir, colocate=vault.colocate)
        if sim_backend is not None:
            raw_files = [
                f
                for f in raw_files
                if not sim_backend._is_under_deleted(
                    sim_backend._norm(os.path.join(s_dir, f.rel_path))
                )
            ]

        if db is not None and not simulate and retain_after_sync:
            db.prune_missing_catalog_entries(s_dir, {f.rel_path for f in raw_files})

        rw = active_rw_branches(vault, snapshot)
        ro = [
            b
            for b in snapshot.vault_branches.get(vault.name, ())
            if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
        ]
        max_r = len(rw) + len(ro)
        if max_r == 0:
            continue
        eff_r = min(vault.storage.replication, max_r) if vault.storage.replication > 1 else 1

        open_writers: set[str] = set()
        if raw_files and not simulate:
            open_writers = find_open_writers(
                [os.path.join(s_dir, f.rel_path) for f in raw_files],
                staging_root=s_dir,
                vault_mount=vault.mount,
                backend=backend,
            )

        now_epoch = backend.now_epoch()
        s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
        space_viol = s_total > 0 and (s_used_pct >= eff_hw or s_avail < eff_minfree)

        # Sort oldest-first for deterministic flush/eviction ordering
        files_sorted = sorted(raw_files, key=lambda f: (f.mtime_ns, fs_key(f.rel_path)))

        # Track co-located unit ownership across staging files
        unit_owners: dict[str, list[BranchInfo]] = {}
        sync_queue: list[tuple[FileInfo, str, BranchInfo, int]] = []
        s_dir_changes = 0

        for fi in files_sorted:
            fpath = os.path.join(s_dir, fi.rel_path)
            if fpath in open_writers:
                continue

            idle_sec = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))

            if retain_after_sync and db is not None:
                cat = db.verify_catalog_entry_matches(
                    s_dir, fi.rel_path, fi.size_bytes, fi.mtime_ns, required_replicas=eff_r
                )
                if cat is not None:
                    continue

            if retain_after_sync:
                if not force_dir and not space_viol and idle_sec < sync_delay:
                    continue
            else:
                if not force_dir and not space_viol and idle_sec < eff_ttl:
                    continue

            live_hdd = _file_hdd_replicas(
                vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
            )
            if len(live_hdd) >= eff_r:
                # Catalog-wipe zero-recopy verification or immediate flush of already-replicated file
                disks_list = [b.disk_name for b in live_hdd]
                now_f = float(backend.now())
                _stage_manifest_upsert(fi, disks_list, "", now_f)
                if retain_after_sync:
                    if db is not None and not simulate:
                        db.record_verified_replicas(
                            s_dir,
                            fi.rel_path,
                            fi.size_bytes,
                            fi.mtime_ns,
                            disks_list,
                            ctime_ns=fi.ctime_ns,
                            ino=fi.ino,
                            synced_at=now_f,
                            origin="write",
                        )
                    logger.log(
                        f"[STAGE-CATALOG] Verified existing HDD replica(s) for "
                        f"{s_dir}:{fi.rel_path} -> {','.join(disks_list)}"
                    )
                    s_dir_changes += 1
                    total_changes += 1
                    if force_dir or idle_sec >= eff_ttl:
                        fl_reason = "force" if force_dir else "ttl"
                        freed_b = _verify_and_evict_stage_file(
                            vault,
                            snapshot,
                            s_dir,
                            s_root,
                            fi,
                            fl_reason,
                            idle_sec,
                            eff_r,
                            "write",
                            log_tag="STAGE-FLUSH",
                            backend=backend,
                            db=db,
                            logger=logger,
                            counters=counters,
                            simulate=simulate,
                        )
                        if freed_b > 0:
                            s_avail += freed_b
                            if s_total > 0:
                                s_used_pct = (s_total - s_avail) * 100 // s_total
                            space_viol = s_total > 0 and (
                                s_used_pct >= eff_hw or s_avail < eff_minfree
                            )
                else:
                    # Non-warm REPLICATION > 1 where HDD replicas already exist
                    freed_b = _verify_and_evict_stage_file(
                        vault,
                        snapshot,
                        s_dir,
                        s_root,
                        fi,
                        "force" if force_dir else ("high-water" if space_viol else "ttl"),
                        idle_sec,
                        eff_r,
                        "write",
                        log_tag="STAGE-FLUSH",
                        backend=backend,
                        db=db,
                        logger=logger,
                        counters=counters,
                        simulate=simulate,
                    )
                    if freed_b > 0:
                        s_dir_changes += 1
                        total_changes += 1
                continue

            # Need (eff_r - len(live_hdd)) copies onto RW HDD branches
            needed = eff_r - len(live_hdd)
            utype, unit_rel = classify_unit_for_relpath(fi.rel_path, vault.colocate)
            clean_set = {b.path for b in live_hdd}
            target_branches: list[BranchInfo] = []

            # 1) Check existing or already-planned co-located unit owner branches first
            rw_now = active_rw_branches(vault, snapshot)
            owner_cands: list[BranchInfo] = []
            for br in rw_now:
                if br.path in clean_set:
                    continue
                if utype == "dir":
                    if (
                        unit_rel in snapshot.branch_units.get((vault.name, br.path), {})
                        or (Path(br.path) / unit_rel).is_dir()
                        or br in unit_owners.get(unit_rel, ())
                    ):
                        owner_cands.append(br)
                elif (Path(br.path) / fi.rel_path).is_file():
                    owner_cands.append(br)

            skipped_owners = 0
            for ob in owner_cands:
                if ob.avail_bytes < fi.size_bytes + min_free and vault.pool:
                    slot = ob.slot or ob.disk_name.removeprefix("disk")
                    _reap_space_on_disk(
                        vault,
                        pool_vaults,
                        snapshot,
                        ob.disk_root,
                        slot,
                        fi.size_bytes + min_free,
                        ob.avail_bytes,
                        "stage-sync",
                        target_branch=ob.path,
                        backend=backend,
                        priv_mgr=priv_mgr,
                        logger=logger,
                        counters=counters,
                        simulate=simulate,
                    )
                cur_ob = next(
                    (b for b in active_rw_branches(vault, snapshot) if b.path == ob.path), None
                )
                clean_set.add(ob.path)
                if cur_ob is not None and cur_ob.avail_bytes >= fi.size_bytes + min_free:
                    target_branches.append(cur_ob)
                    if len(target_branches) >= needed:
                        break
                else:
                    skipped_owners += 1

            # 2) Fill remaining target branches via planner
            while len(target_branches) < needed and (
                len(live_hdd) + len(target_branches) + skipped_owners
            ) < eff_r:
                picked = pick_destination_branch_for_size(
                    vault,
                    snapshot,
                    fi.size_bytes,
                    excluded_branches=clean_set,
                    role=role,
                    pool_vaults=pool_vaults,
                )
                if picked is None and vault.pool:
                    cands = [
                        b
                        for b in active_rw_branches(vault, snapshot)
                        if b.path not in clean_set
                    ]
                    cand_br = max(cands, key=lambda b: b.avail_bytes, default=None)
                    if cand_br is not None:
                        slot = cand_br.slot or cand_br.disk_name.removeprefix("disk")
                        if _reap_space_on_disk(
                            vault,
                            pool_vaults,
                            snapshot,
                            cand_br.disk_root,
                            slot,
                            fi.size_bytes + min_free,
                            cand_br.avail_bytes,
                            "stage-sync",
                            target_branch=cand_br.path,
                            backend=backend,
                            priv_mgr=priv_mgr,
                            logger=logger,
                            counters=counters,
                            simulate=simulate,
                        ):
                            picked = next(
                                (
                                    b
                                    for b in active_rw_branches(vault, snapshot)
                                    if b.path == cand_br.path
                                    and b.avail_bytes >= fi.size_bytes + min_free
                                ),
                                None,
                            )
                if picked is None:
                    break
                target_branches.append(picked)
                clean_set.add(picked.path)

            if not target_branches:
                if live_hdd and db is not None and not simulate:
                    now_f = float(backend.now())
                    hdd_names = [b.disk_name for b in live_hdd]
                    if retain_after_sync:
                        db.record_verified_replicas(
                            s_dir,
                            fi.rel_path,
                            fi.size_bytes,
                            fi.mtime_ns,
                            hdd_names,
                            ctime_ns=fi.ctime_ns,
                            ino=fi.ino,
                            synced_at=now_f,
                            origin="write",
                        )
                    _stage_manifest_upsert(fi, hdd_names, "", now_f)
                tag_lbl = "STAGE-SYNC" if retain_after_sync else "STAGE-FLUSH"
                logger.log_passive(
                    "WARN",
                    f"[WARN] [{tag_lbl}] Deferred syncing {s_dir}:{fi.rel_path} "
                    f"(replicas={len(live_hdd)} < target={eff_r}).",
                    key=f"STAGE-NOSPC:{fi.rel_path}",
                )
                continue

            if utype == "dir":
                unit_owners.setdefault(unit_rel, []).extend(target_branches)

            # Reserve HDD destination capacity in snapshot for subsequent file planning
            for dst_b in target_branches:
                cur_u = snapshot.branch_units.get((vault.name, dst_b.path), {}).get(unit_rel)
                new_u = UnitInfo(
                    unit_type=utype,
                    rel_path=unit_rel,
                    size_bytes=(cur_u.size_bytes if cur_u else 0) + fi.size_bytes,
                    file_count=(cur_u.file_count if cur_u else 0) + 1,
                    max_mtime_ns=max(cur_u.max_mtime_ns if cur_u else 0, fi.mtime_ns),
                    branch_path=dst_b.path,
                    disk_name=dst_b.disk_name,
                )
                snapshot.apply_copy(vault.name, dst_b.path, new_u, dst_b.disk_root)
                sync_queue.append((fi, unit_rel, dst_b, idle_sec))

        # Execute ALL planned STAGE_SYNC jobs in ONE unified SpindleScheduler pass!
        if sync_queue:
            copied_hashes: dict[str, str] = {}

            def _stage_sync_exec_fn(
                job: TransferJob,
                cancel_ev: threading.Event,
                prog_cb: Callable[[int, int], None] | None,
                *,
                hashes_out: dict[str, str] = copied_hashes,
            ) -> TransferResult:
                t0 = time.monotonic()
                try:
                    fres = copy_file_verified(
                        job.src_path,
                        job.dst_path,
                        backend=backend,
                        verify_checksum=job.verify_checksum,
                        non_posix=job.non_posix,
                        cancel_event=cancel_ev,
                        progress_cb=prog_cb,
                        noreplace=job.noreplace,
                    )
                    if fres.blake2b:
                        hashes_out[job.job_id] = fres.blake2b
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=fres.bytes_copied,
                        files_copied=1,
                        elapsed_seconds=time.monotonic() - t0,
                    )
                except TransferCancelledError:
                    return TransferResult(
                        job=job,
                        success=False,
                        elapsed_seconds=time.monotonic() - t0,
                        cancelled=True,
                        error="cancelled",
                    )
                except OSError as exc:
                    return TransferResult(
                        job=job,
                        success=False,
                        elapsed_seconds=time.monotonic() - t0,
                        cancelled=False,
                        error=str(exc),
                    )

            jobs: list[TransferJob] = []
            job_meta: dict[str, tuple[FileInfo, BranchInfo, int]] = {}
            for fi, _unit_rel, dst_b, idle_s in sync_queue:
                jid = f"stage-{vault.name}-{uuid.uuid4().hex[:8]}"
                job = TransferJob(
                    job_id=jid,
                    kind=TransferKind.STAGE_SYNC,
                    vault=vault.name,
                    src_path=os.path.join(s_dir, fi.rel_path),
                    dst_path=os.path.join(dst_b.path, fi.rel_path),
                    rel_path=fi.rel_path,
                    unit_type="file",
                    size_bytes=fi.size_bytes,
                    src_disk="",  # NVMe staging feeds multiple HDD spindles in parallel
                    dst_disk=dst_b.disk_root,
                    src_branch=s_dir,
                    dst_branch=dst_b.path,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=backend.is_non_posix(s_dir) or backend.is_non_posix(dst_b.path),
                    atomic_swap=False,
                    update_only=False,
                    remove_source=False,
                )
                jobs.append(job)
                job_meta[jid] = (fi, dst_b, idle_s)

            results = _run_scheduled_jobs(
                scheduler,
                jobs,
                db,
                simulate=simulate,
                preempt_cb=preempt_cb,
                exec_fn=_stage_sync_exec_fn if not simulate else None,
            )

            # Group results per file for catalog & verified immediate unlink
            results_by_file: dict[str, list[tuple[TransferResult, BranchInfo, int]]] = {}
            for res in results:
                fi, dst_b, idle_s = job_meta[res.job.job_id]
                results_by_file.setdefault(fi.rel_path, []).append((res, dst_b, idle_s))

            for fi in files_sorted:
                per_file = results_by_file.get(fi.rel_path)
                if not per_file:
                    continue
                had_mod = False
                had_err = False
                idle_s = per_file[0][2]
                dst_disks: list[str] = []
                file_b2 = ""
                for res, dst_b, _idle in per_file:
                    if not res.success:
                        utype_u, unit_rel_u = classify_unit_for_relpath(
                            fi.rel_path, vault.colocate
                        )
                        cur_u = snapshot.branch_units.get((vault.name, dst_b.path), {}).get(
                            unit_rel_u
                        )
                        if cur_u is not None:
                            if utype_u == "file":
                                snapshot.apply_delete(
                                    vault.name, dst_b.path, unit_rel_u, fi.size_bytes, dst_b.disk_root
                                )
                            else:
                                rem_sz = max(0, cur_u.size_bytes - fi.size_bytes)
                                rem_fc = max(0, cur_u.file_count - 1)
                                if rem_fc == 0:
                                    snapshot.apply_delete(
                                        vault.name,
                                        dst_b.path,
                                        unit_rel_u,
                                        cur_u.size_bytes,
                                        dst_b.disk_root,
                                    )
                                else:
                                    snapshot.apply_copy(
                                        vault.name,
                                        dst_b.path,
                                        replace(cur_u, size_bytes=rem_sz, file_count=rem_fc),
                                        dst_b.disk_root,
                                    )
                        if res.cancelled:
                            _flush_stage_manifest(force=True)
                            return True
                        if "modified" in res.error.lower() or "changed" in res.error.lower():
                            had_mod = True
                        else:
                            had_err = True
                            logger.log(
                                f"[ERROR] Failed syncing staged file '{fi.rel_path}': {res.error}"
                            )
                    else:
                        dst_disks.append(dst_b.disk_name)
                        if not file_b2 and res.job.job_id in copied_hashes:
                            file_b2 = copied_hashes[res.job.job_id]
                        if simulate:
                            if retain_after_sync:
                                counters.stage_sync_count += 1
                                counters.stage_sync_bytes += fi.size_bytes
                            else:
                                counters.stage_flush_count += 1
                                counters.stage_flush_bytes += fi.size_bytes
                            counters.copy_count += 1
                            counters.copy_bytes += fi.size_bytes

                if had_mod:
                    logger.log(
                        f"[STAGE-DEFER] Staging file {s_dir}:{fi.rel_path} changed mid-sync; "
                        "will re-sync cleanly next pass."
                    )
                    continue
                if had_err:
                    _flush_stage_manifest(force=True)
                    return False

                live_hdd = _file_hdd_replicas(
                    vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                )
                all_clean_disks = list(
                    dict.fromkeys([*(b.disk_name for b in live_hdd), *dst_disks])
                )
                now_f = float(backend.now())
                _stage_manifest_upsert(fi, all_clean_disks, file_b2, now_f)

                if retain_after_sync:
                    if len(live_hdd) >= eff_r and db is not None and not simulate:
                        db.record_verified_replicas(
                            s_dir,
                            fi.rel_path,
                            fi.size_bytes,
                            fi.mtime_ns,
                            all_clean_disks,
                            blake2b=file_b2,
                            ctime_ns=fi.ctime_ns,
                            ino=fi.ino,
                            synced_at=now_f,
                            origin="write",
                        )
                    logger.log(
                        f"[STAGE-SYNC] Replicated {s_dir}:{fi.rel_path} "
                        f"({format_bytes(fi.size_bytes)}) -> {','.join(all_clean_disks)} "
                        "(retained warm on staging)"
                    )
                    s_dir_changes += 1
                    total_changes += 1
                else:
                    # Immediate offload / non-warm write-back flush
                    fl_reason = (
                        "force"
                        if force_dir
                        else ("high-water" if idle_s < eff_ttl and space_viol else "ttl")
                    )
                    if len(live_hdd) >= eff_r and len(live_hdd) >= 1:
                        logger.log(
                            f"[STAGE-FLUSH] Moving ({fl_reason}, idle={idle_s}s) file "
                            f"{s_dir}:{fi.rel_path} ({format_bytes(fi.size_bytes)}) "
                            f"-> {','.join(all_clean_disks)}"
                        )
                        fpath = os.path.join(s_dir, fi.rel_path)
                        if simulate:
                            if sim_backend is not None:
                                sim_backend.simulate_delete(fpath, fi.size_bytes, root=s_root)
                                _adjust_sim_stage_avail(sim_backend, s_dir, s_root, fi.size_bytes)
                            counters.delete_count += 1
                            counters.delete_bytes += fi.size_bytes
                            snapshot.apply_delete(
                                vault.name, s_dir, fi.rel_path, fi.size_bytes, s_root
                            )
                            s_dir_changes += 1
                            total_changes += 1
                        else:
                            if safe_remove_copied_file(
                                fpath,
                                expected_size=fi.size_bytes,
                                expected_mtime_ns=fi.mtime_ns,
                                non_posix=backend.is_non_posix(s_dir),
                                backend=backend,
                            ):
                                snapshot.apply_delete(
                                    vault.name, s_dir, fi.rel_path, fi.size_bytes, s_root
                                )
                                s_dir_changes += 1
                                total_changes += 1

        _flush_stage_manifest(force=True)

        # Warm retention Stage 2 (TTL + high-water->low-water hysteresis + min_free) & Stage 3 (pool reclaim)
        if retain_after_sync:
            now_epoch = backend.now_epoch()
            s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
            evict_for_space = s_total > 0 and (s_used_pct >= eff_hw or s_avail < eff_minfree)

            if db is not None and not simulate:
                cat_entries = db.list_catalog_entries(s_dir)
            else:
                # In simulate mode or without DB, consider catalog + newly synced files
                db_entries = db.list_catalog_entries(s_dir) if db is not None else []
                cat_map = {e.rel_path: e for e in db_entries}
                for fi in files_sorted:
                    if fi.rel_path not in cat_map:
                        live_hdd = _file_hdd_replicas(
                            vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                        )
                        if len(live_hdd) >= eff_r:
                            from pelago.state_db import CatalogEntry

                            cat_map[fi.rel_path] = CatalogEntry(
                                stage_root=s_dir,
                                rel_path=fi.rel_path,
                                size_bytes=fi.size_bytes,
                                mtime_ns=fi.mtime_ns,
                                disks_csv=",".join(b.disk_name for b in live_hdd),
                                synced_at=float(now_epoch),
                                origin="write",
                            )
                cat_entries = list(cat_map.values())

            evict_cands: list[tuple[int, float, FileInfo, str]] = []
            for ce in cat_entries:
                fpath = os.path.join(s_dir, ce.rel_path)
                if sim_backend is not None and sim_backend._is_under_deleted(
                    sim_backend._norm(fpath)
                ):
                    continue
                if not os.path.isfile(fpath):
                    continue
                try:
                    st = os.lstat(fpath)
                except OSError:
                    continue
                if not ce.matches_file(st.st_size, st.st_mtime_ns):
                    continue
                evict_cands.append(
                    (
                        st.st_mtime_ns,
                        ce.synced_at,
                        FileInfo(
                            rel_path=ce.rel_path,
                            size_bytes=st.st_size,
                            mtime_ns=st.st_mtime_ns,
                            ctime_ns=st.st_ctime_ns,
                            ino=st.st_ino,
                            dev=st.st_dev,
                        ),
                        ce.origin,
                    )
                )

            evict_cands.sort(key=lambda item: (item[0], item[1], fs_key(item[2].rel_path)))

            # First pass: evict forced or TTL-expired own files unconditionally
            remaining_cands: list[tuple[int, float, FileInfo, str]] = []
            for item in evict_cands:
                _mt_ns, _syn, fi, orig = item
                age = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
                if not force_dir and age < eff_ttl:
                    remaining_cands.append(item)
                    continue
                ev_reason = "force" if force_dir else "ttl"
                freed_b = _verify_and_evict_stage_file(
                    vault,
                    snapshot,
                    s_dir,
                    s_root,
                    fi,
                    ev_reason,
                    age,
                    eff_r,
                    orig,
                    log_tag="STAGE-EVICT",
                    backend=backend,
                    db=db,
                    logger=logger,
                    counters=counters,
                    simulate=simulate,
                )
                if freed_b > 0:
                    s_avail += freed_b
                    if s_total > 0:
                        s_used_pct = (s_total - s_avail) * 100 // s_total
                    s_dir_changes += 1
                    total_changes += 1

            # Second pass: space-driven hysteresis LRU (global pool-wide order when scope=="pool")
            s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
            evict_for_space = s_total > 0 and (s_used_pct >= eff_hw or s_avail < eff_minfree)

            if evict_for_space and spec.scope == "pool" and remaining_cands:
                oldest_own_mt = remaining_cands[0][0]
                reclaimed = _reclaim_pool_staging_space(
                    vault,
                    pool_vaults,
                    snapshot,
                    s_root,
                    s_dir,
                    eff_hw,
                    eff_lw,
                    eff_minfree,
                    backend,
                    priv_mgr,
                    logger,
                    counters,
                    simulate=simulate,
                    max_mtime_ns=oldest_own_mt,
                )
                if reclaimed > 0:
                    s_dir_changes += 1
                    total_changes += 1
                s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
                evict_for_space = s_total > 0 and (s_used_pct >= eff_hw or s_avail < eff_minfree)

            for _mt_ns, _syn, fi, orig in remaining_cands:
                if not evict_for_space or (
                    s_used_pct < eff_hw and s_used_pct <= eff_lw and s_avail >= eff_minfree
                ):
                    break

                age = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
                ev_reason = (
                    "min-free" if (s_total > 0 and s_avail < eff_minfree) else "high-water"
                )
                freed_b = _verify_and_evict_stage_file(
                    vault,
                    snapshot,
                    s_dir,
                    s_root,
                    fi,
                    ev_reason,
                    age,
                    eff_r,
                    orig,
                    log_tag="STAGE-EVICT",
                    backend=backend,
                    db=db,
                    logger=logger,
                    counters=counters,
                    simulate=simulate,
                )
                if freed_b > 0:
                    s_avail += freed_b
                    if s_total > 0:
                        s_used_pct = (s_total - s_avail) * 100 // s_total
                    s_dir_changes += 1
                    total_changes += 1

            s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
            if spec.scope == "pool" and s_total > 0 and (
                s_used_pct >= eff_hw or s_avail < eff_minfree
            ):
                reclaimed = _reclaim_pool_staging_space(
                    vault,
                    pool_vaults,
                    snapshot,
                    s_root,
                    s_dir,
                    eff_hw,
                    eff_lw,
                    eff_minfree,
                    backend,
                    priv_mgr,
                    logger,
                    counters,
                    simulate=simulate,
                )
                if reclaimed > 0:
                    s_dir_changes += 1
                    total_changes += 1

        if s_dir_changes > 0 and not simulate:
            _prune_empty_staging_subdirs(s_dir, simulate=False)

    if total_changes > 0 and not simulate:
        _sync_spanning_dirs(vault, snapshot, simulate=False)

    _update_staging_write_gate(vault, pool_vaults, snapshot, backend, logger, simulate=simulate)
    return True


def _update_staging_write_gate(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    logger: _VaultLogger,
    *,
    simulate: bool,
) -> None:
    if not vault.resolved_staging:
        return
    min_free = vault.effective_min_free_bytes
    rw = active_rw_branches(vault, snapshot)
    ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    pool_headroom = sum(max(0, br.avail_bytes - min_free) for br in rw)

    reapable_bytes = 0
    if vault.storage.replication >= 1 and vault.pool:
        reap_sum = compute_reapable_headroom(pool_vaults, snapshot)
        rw_roots = {br.disk_root for br in rw}
        reapable_bytes = sum(
            amt for d_root, amt in reap_sum.by_disk.items() if d_root in rw_roots
        )

    avail_r = len(rw) + len(ro)
    eff_r = max(1, vault.storage.replication)
    max_r = min(eff_r, avail_r) if avail_r > 0 else eff_r
    sim_backend = _sim_overlay(backend)
    unreplicated_needed = 0

    for spec in vault.resolved_staging:
        s_dir = spec.path.rstrip("/")
        if not backend.is_dir(s_dir):
            continue
        retain = vault.warm_retention_active and spec.ttl_seconds > 0
        files = scan_files_in_root(s_dir, colocate=vault.colocate)
        for fi in files:
            fpath = os.path.join(s_dir, fi.rel_path)
            if sim_backend is not None and sim_backend._is_under_deleted(
                sim_backend._norm(fpath)
            ):
                continue
            if retain and vault.storage.replication >= 1:
                live_hdd = _file_hdd_replicas(
                    vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                )
                if max_r > len(live_hdd):
                    unreplicated_needed += fi.size_bytes * (max_r - len(live_hdd))
            else:
                if vault.storage.replication <= 1:
                    unreplicated_needed += fi.size_bytes
                else:
                    live_hdd = _file_hdd_replicas(
                        vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                    )
                    if max_r > len(live_hdd):
                        unreplicated_needed += fi.size_bytes * (max_r - len(live_hdd))

    eff_headroom = pool_headroom + reapable_bytes - unreplicated_needed
    desired_mode = "NC" if eff_headroom <= 0 else "RW"
    if desired_mode == "NC":
        logger.log_passive(
            "WARN",
            f"[WARN] [STAGE-GATE] Effective pool headroom exhausted "
            f"(headroom={format_bytes(pool_headroom)}, reapable={format_bytes(reapable_bytes)}, "
            f"staged_needed={format_bytes(unreplicated_needed)}); gating staging to =NC.",
            key="STAGE-GATE",
        )

    if simulate:
        return

    ctrl = os.path.join(vault.mount, ".mergerfs")
    can_xattr = (not backend.is_test_mode and backend.is_mounted(vault.mount)) or os.path.exists(
        ctrl
    )
    if not can_xattr:
        return

    cur_branches = ""
    for attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
        try:
            cur_branches = os.fsdecode(backend.getxattr(ctrl, attr))
            if cur_branches:
                break
        except OSError:
            continue

    for spec in vault.resolved_staging:
        s_dir = spec.path.rstrip("/")
        if f":{s_dir}={desired_mode}:" in f":{cur_branches}:":
            continue
        with suppress(OSError):
            if f":{s_dir}:" in f":{cur_branches}:" or f":{s_dir}=" in f":{cur_branches}:":
                backend.setxattr(ctrl, "user.mergerfs.branches", f"-{s_dir}")
            cmd_val = f"+<{s_dir}=RW" if desired_mode == "RW" else f"+>{s_dir}=NC"
            backend.setxattr(ctrl, "user.mergerfs.branches", cmd_val)


# ---------------------------------------------------------------------------
# Stage 6: REMOVING_DISKS Finalization, Equalizer Waves & Stage 4 Backfill
# ---------------------------------------------------------------------------


def _dir_has_vault_payload(dir_path: Path, sim_backend: SimulateOverlayBackend | None) -> bool:
    if not dir_path.is_dir():
        return False
    stack: list[Path] = [dir_path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            if entry.name in DEFAULT_SYNC_EXCLUDES or entry.name.startswith(".rebalance."):
                continue
            if sim_backend is not None and sim_backend._is_under_deleted(
                sim_backend._norm(entry.path)
            ):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                stack.append(Path(entry.path))
            elif stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                return True
    return False


def _render_vault_mount_unit(
    vault: VaultConfig,
    pool_cfg: PoolConfig,
    backend: SystemBackend,
) -> None:
    """Re-render /etc/systemd/system/<vault>.mount after removing a pool disk."""
    if backend.is_test_mode or backend.is_simulate:
        return
    vault_unit = systemd_escape_mount(vault.mount)
    unit_path = Path("/etc/systemd/system") / vault_unit
    tpl_path = get_share_dir() / "systemd" / "vault.mount.in"
    if not unit_path.is_file() or not tpl_path.is_file():
        return

    mount_base = pool_cfg.disk_mount_base.rstrip("/")
    disk_units = [
        systemd_escape_mount(resolve_disk_mount_path(d, mount_base))
        for d in pool_cfg.disks
        if d.managed
    ]
    unmanaged_units = [
        systemd_escape_mount(resolve_disk_mount_path(d, mount_base))
        for d in pool_cfg.disks
        if not d.managed
    ]

    parts: list[str] = []
    req_mounts: list[str] = []
    for sp in vault.resolved_staging:
        parts.append(f"{sp.path.rstrip('/')}=RW")
        req_mounts.append(sp.path.rstrip("/"))
    for d in pool_cfg.disks:
        mode = (
            "RO"
            if d.state in (DiskState.DRAINED, DiskState.REMOVING)
            else ("NC" if d.state == DiskState.CORDONED else "RW")
        )
        mdir = resolve_disk_mount_path(d, mount_base)
        parts.append(f"{mdir}/{vault.branch_subdir}={mode}")
    for seed in vault.mirrors.seeds:
        parts.append(f"{seed.path.rstrip('/')}=RO")
        req_mounts.append(seed.path.rstrip("/"))

    extra_lines: list[str] = []
    if unmanaged_units:
        extra_lines.append(f"After=local-fs.target {' '.join(unmanaged_units)}")
    if req_mounts:
        extra_lines.append(f"RequiresMountsFor={' '.join(req_mounts)}")
    extra_req = "\n".join(extra_lines)
    tpl = tpl_path.read_text(encoding="utf-8")
    rendered = (
        tpl.replace("@VAULT_NAME@", vault.name)
        .replace("@DISK_UNITS@", " ".join(disk_units))
        .replace("@EXTRA_REQUIRES_MOUNTS@", extra_req)
        .replace("@MERGERFS_WHAT@", ":".join(parts))
        .replace("@VAULT_MOUNT@", vault.mount)
        .replace("@MERGERFS_OPTIONS@", build_mergerfs_options(vault))
    )
    atomic_write_text(unit_path, rendered if rendered.endswith("\n") else rendered + "\n", mode=0o644)


def _finalize_removing_disk(
    pool_cfg: PoolConfig,
    disk_spec: DiskSpec,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    logger: _VaultLogger,
) -> PoolConfig:
    """Atomically detach mergerfs branch, disable/remove disk unit, and update pool TOML."""
    mount_base = pool_cfg.disk_mount_base.rstrip("/")
    mount_dir = resolve_disk_mount_path(disk_spec, mount_base)

    for sv in pool_vaults:
        branch = f"{mount_dir}/{sv.branch_subdir}"
        if not backend.is_test_mode and backend.is_mounted(sv.mount):
            ctrl = f"{sv.mount}/.mergerfs"
            with suppress(OSError):
                cur = ""
                for attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
                    try:
                        cur = os.fsdecode(backend.getxattr(ctrl, attr))
                        if cur:
                            break
                    except OSError:
                        continue
                if f":{branch}:" in f":{cur}:" or f":{branch}=" in f":{cur}:":
                    backend.setxattr(ctrl, "user.mergerfs.branches", f"-{branch}")

    if disk_spec.managed and not backend.is_test_mode:
        d_unit = systemd_escape_mount(mount_dir)
        res = backend.systemctl(["disable", "--now", d_unit])
        if res.returncode != 0 and backend.is_mounted(mount_dir):
            backend.run_command(["umount", "-l", mount_dir])
        unit_file = Path("/etc/systemd/system") / d_unit
        if unit_file.is_file():
            with suppress(OSError):
                unit_file.unlink()
        if not backend.is_mounted(mount_dir) and os.path.isdir(mount_dir):
            try:
                if not os.listdir(mount_dir):
                    backend.run_command(["chattr", "+i", mount_dir])
            except OSError:
                pass

    remaining_disks = tuple(d for d in pool_cfg.disks if d.slot != disk_spec.slot)
    updated_pool = replace(pool_cfg, disks=remaining_disks)
    save_pool_config(updated_pool)

    for sv in pool_vaults:
        _render_vault_mount_unit(sv, updated_pool, backend)
    if not backend.is_test_mode:
        backend.systemctl(["daemon-reload"])

    # Prune removed disk branches from shared in-memory snapshot
    snapshot.disk_stats.pop(mount_dir, None)
    for vname, brs in list(snapshot.vault_branches.items()):
        kept: list[BranchInfo] = []
        for b in brs:
            if b.disk_root == mount_dir:
                snapshot.branch_units.pop((vname, b.path), None)
            else:
                kept.append(b)
        snapshot.vault_branches[vname] = kept

    logger.log(f"[REMOVE-DISK] Permanently removed disk{disk_spec.slot} from pool '{pool_cfg.name}'.")
    return updated_pool


def _evaluate_removing_disks(
    vault: VaultConfig,
    pool_cfg: PoolConfig | None,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    logger: _VaultLogger,
    *,
    simulate: bool,
    is_pool_pass: bool = False,
) -> PoolConfig | None:
    """Finalize drained REMOVING disks or chain sibling systemd drain when needed."""
    if not vault.pool or pool_cfg is None:
        return pool_cfg
    removing = [d for d in pool_cfg.disks if d.state == DiskState.REMOVING]
    if not removing:
        return pool_cfg

    priv_mgr._assert_single_threaded()
    sim_backend = _sim_overlay(backend)
    updated_pool = pool_cfg

    with priv_mgr.as_root():
        for d_spec in removing:
            pending_vault = ""
            mount_dir = resolve_disk_mount_path(d_spec, updated_pool.disk_mount_base)
            for sv in pool_vaults:
                if sv.storage.replication <= 0:
                    continue
                r_dir = Path(mount_dir) / sv.branch_subdir
                if simulate and sv.name == vault.name:
                    # Use snapshot for current vault under simulation
                    br_units = snapshot.branch_units.get((sv.name, str(r_dir)), {})
                    if any(u.size_bytes > 0 for u in br_units.values()):
                        pending_vault = sv.name
                        break
                    continue
                if _dir_has_vault_payload(r_dir, sim_backend):
                    pending_vault = sv.name
                    break

            if pending_vault:
                if pending_vault != vault.name and not is_pool_pass:
                    logger.log(
                        f"[REMOVE-DISK] Chaining drain for disk{d_spec.slot} "
                        f"to vault '{pending_vault}'."
                    )
                    if not simulate:
                        backend.systemctl(
                            ["start", "--no-block", f"pelago-reconcile@{pending_vault}.service"]
                        )
            else:
                logger.log(
                    f"[REMOVE-DISK] All REPLICATION>=1 vaults drained disk{d_spec.slot}; "
                    "finalizing removal."
                )
                if not simulate:
                    updated_pool = _finalize_removing_disk(
                        updated_pool, d_spec, pool_vaults, snapshot, backend, logger
                    )
                else:
                    logger.log(
                        f"Would detach {mount_dir}/* from all vaults in pool "
                        f"'{updated_pool.name}', remove mount unit, and remove slot "
                        f"'{d_spec.slot}' from pool config."
                    )
    return updated_pool


def _run_equalizer_waves(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    scheduler: SpindleScheduler,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    once: bool,
    preempt_cb: Callable[[], bool] | None,
    yield_cb: Callable[[str], None] | None,
    modified_units: set[str] | None = None,
) -> bool:
    role = resolve_vault_role(vault, pool_vaults)
    if role.effective_scope == "yield":
        logger.log_passive(
            "YIELD",
            f"[YIELD] Skipping equalization for '{vault.name}' "
            f"({role.conflict_reason or 'yielded'}).",
            key=f"YIELD:{role.conflict_reason or 'yielded'}",
        )
        return True

    rw = active_rw_branches(vault, snapshot)
    if (
        vault.storage.balance_strategy == BalanceStrategy.PACK
        or role.effective_scope in ("yield", "disabled", "pack")
        or len(rw) < 2
        or vault.storage.replication >= len(rw)
    ):
        return True

    moves_done = 0
    skipped_units: set[tuple[str, str]] = set()
    non_posix_disks = {
        br.disk_root for br in rw if backend.is_non_posix(br.path)
    }
    all_branch_paths = [
        b.path for b in snapshot.vault_branches.get(vault.name, ()) if not b.is_staging
    ]
    conflict_recorder = _make_conflict_recorder(
        vault,
        snapshot,
        backend,
        db,
        logger,
        simulate=simulate,
    )
    copied_files_out: dict[str, tuple[tuple[str, int, int, str], ...]] = {}

    def _eq_exec_fn(
        job: TransferJob,
        cancel_ev: threading.Event,
        prog_cb: Callable[[int, int], None] | None,
    ) -> TransferResult:
        return _execute_never_clobber_job(
            job,
            backend=backend,
            cancel_event=cancel_ev,
            progress_cb=prog_cb,
            conflict_recorder=conflict_recorder,
            branch_subdir=vault.branch_subdir,
            copied_files_out=copied_files_out,
        )

    while True:
        if moves_done > 0 and yield_cb is not None:
            yield_cb("equalizer")

        rw = active_rw_branches(vault, snapshot)
        if len(rw) < 2:
            break

        jobs: list[TransferJob] = []
        while True:
            cand_jobs = plan_equalizer_moves(
                vault,
                snapshot,
                role=role,
                pool_vaults=pool_vaults,
                max_moves=1 if once else None,
                excluded_units=skipped_units,
                non_posix_disks=non_posix_disks,
                backend=backend,
            )
            if not cand_jobs:
                jobs = []
                break
            rejected = False
            for j in cand_jobs:
                if unit_has_excluded_on_any_branch(
                    all_branch_paths, j.rel_path, vault.colocate, backend=backend
                ):
                    skipped_units.add((j.src_branch, j.rel_path))
                    rejected = True
            if not rejected:
                jobs = [replace(j, atomic_swap=False) for j in cand_jobs]
                break
        if not jobs:
            break

        plan_before = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
        if moves_done == 0:
            logger.log("==================================================================")
            logger.log(
                f"Imbalance detected in '{vault.name}': spread={format_bytes(plan_before.spread_bytes)} "
                f"(> {format_bytes(plan_before.threshold_bytes)}). Starting rebalance."
            )

        for idx, job in enumerate(jobs):
            src_dname = branch_disk_name(job.src_branch, vault.branch_subdir)
            dst_dname = branch_disk_name(job.dst_branch, vault.branch_subdir)
            logger.log(
                f"[MOVE {moves_done + idx + 1}] Copying {job.unit_type} "
                f"{src_dname}:{job.rel_path} ({format_bytes(job.size_bytes)}) -> {dst_dname}"
            )

        results = _run_scheduled_jobs(
            scheduler,
            jobs,
            db,
            simulate=simulate,
            preempt_cb=preempt_cb,
            exec_fn=_eq_exec_fn,
        )

        wave_moved = 0
        wave_cancelled = False
        last_src_dname = ""
        last_dst_dname = ""
        last_rel = ""
        last_size = 0
        last_elapsed = 1.0

        for res in results:
            job = res.job
            if res.success:
                unit = snapshot.branch_units.get((vault.name, job.src_branch), {}).get(job.rel_path)
                if unit is None:
                    unit = UnitInfo(
                        unit_type=job.unit_type,
                        rel_path=job.rel_path,
                        size_bytes=job.size_bytes,
                    )
                src_removed = not backend.path_exists(job.src_path)
                if src_removed:
                    snapshot.apply_move(
                        vault.name,
                        job.src_branch,
                        job.dst_branch,
                        unit,
                        job.src_disk,
                        job.dst_disk,
                    )
                else:
                    snapshot.apply_copy(vault.name, job.dst_branch, unit, job.dst_disk)
                src_dname = branch_disk_name(job.src_branch, vault.branch_subdir)
                dst_dname = branch_disk_name(job.dst_branch, vault.branch_subdir)
                if vault.integrity_active and db is not None and not simulate:
                    _record_unit_transfer_manifest(
                        db,
                        unit_rel=job.rel_path,
                        copied_files=copied_files_out.get(job.job_id, ()),
                        src_disk_name=src_dname,
                        dst_disk_name=dst_dname,
                        src_removed=src_removed,
                        now_ts=float(backend.now()),
                    )
                if modified_units is not None:
                    modified_units.add(job.rel_path)
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += res.bytes_copied
                    if src_removed:
                        counters.delete_count += 1
                        counters.delete_bytes += job.size_bytes
                moves_done += 1
                wave_moved += 1
                last_src_dname = src_dname
                last_dst_dname = dst_dname
                last_rel = job.rel_path
                last_size = job.size_bytes
                last_elapsed = max(1.0, res.elapsed_seconds)
            elif res.cancelled:
                wave_cancelled = True
                skipped_units.add((job.src_branch, job.rel_path))
            elif "modified" in res.error.lower() or "changed" in res.error.lower():
                logger.log(
                    f"[SKIP] Source unit '{job.rel_path}' modified during transfer; skipping."
                )
                skipped_units.add((job.src_branch, job.rel_path))
            else:
                logger.log(f"[ERROR] Failed copying '{job.rel_path}': {res.error}")
                return False

        if wave_moved > 0:
            if not simulate:
                _sync_spanning_dirs(vault, snapshot, simulate=False)
            plan_after = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
            if wave_moved == 1:
                mbps = int((last_size / (1024 * 1024)) / last_elapsed)
                logger.log(
                    f"[DONE {moves_done}] {last_src_dname} -> {last_dst_dname} ({last_rel}) "
                    f"in {int(last_elapsed)}s (~{mbps} MiB/s) | "
                    f"remaining spread={format_bytes(plan_after.spread_bytes)}"
                )
            else:
                logger.log(
                    f"[DONE WAVE] Completed {wave_moved} parallel move(s) | "
                    f"remaining spread={format_bytes(plan_after.spread_bytes)}"
                )

        if wave_cancelled:
            if yield_cb is not None:
                scheduler.reset_cancel()
                yield_cb("equalizer")
                continue
            break
        if once or wave_moved == 0:
            break

    if moves_done > 0:
        final_plan = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
        logger.log(
            f"Rebalance pass finished ({moves_done} unit(s) redistributed; "
            f"current spread={format_bytes(final_plan.spread_bytes)})."
        )
        logger.log("==================================================================")
    return True


def _run_stage_backfill(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    scheduler: SpindleScheduler,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None,
) -> None:
    """Stage 4 opt-in mtime recency backfill (STAGING_WARM_MAX_AGE) with RENAME_NOREPLACE."""
    if (
        vault.storage.replication < 1
        or not vault.warm_retention_active
        or not vault.resolved_staging
    ):
        return
    rw = active_rw_branches(vault, snapshot)
    if not rw:
        return
    if preempt_cb is not None and preempt_cb():
        return

    now_epoch = backend.now_epoch()
    max_file_b = vault.staging.backfill_max_file_size_bytes
    per_pass_b = vault.staging.backfill_per_pass_bytes
    pass_bytes_copied = 0
    sim_backend = _sim_overlay(backend)
    all_stage_dirs = [sp.path.rstrip("/") for sp in vault.resolved_staging]

    ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    eff_r = min(vault.storage.replication, len(rw) + len(ro)) if vault.storage.replication > 1 else 1

    for spec in vault.resolved_staging:
        s_dir = spec.path.rstrip("/")
        s_root = (spec.root_path or s_dir).rstrip("/")
        s_ttl = spec.ttl_seconds
        eff_bf_sec = (
            spec.backfill_age_seconds
            if spec.backfill_age_seconds is not None
            else vault.staging.warm_max_age_seconds
        )
        eff_bf_pct = (
            spec.backfill_max_pct
            if spec.backfill_max_pct is not None
            else vault.staging.backfill_max_pct
        )
        eff_hw_pct = (
            spec.high_water_pct
            if spec.high_water_pct is not None
            else vault.staging.high_water_pct
        )
        eff_mf_b = (
            spec.min_free_bytes
            if spec.min_free_bytes is not None
            else vault.effective_min_free_bytes
        )

        if s_ttl <= 0 or eff_bf_sec <= 0 or eff_bf_pct <= 0:
            continue
        eff_cap_pct = min(eff_bf_pct, eff_hw_pct)
        if per_pass_b > 0 and pass_bytes_copied >= per_pass_b:
            break

        s_total, s_avail, s_used_pct = _stage_df_metrics(s_dir, s_root, backend)
        if s_total <= 0 or s_used_pct >= eff_cap_pct or s_avail <= eff_mf_b:
            continue

        if not simulate:
            try:
                Path(s_dir).mkdir(parents=True, exist_ok=True)
            except OSError:
                continue

        seen_rels: set[str] = set()
        cands: list[tuple[FileInfo, BranchInfo]] = []
        for br in rw:
            if not Path(br.path).is_dir():
                continue
            for fi in scan_files_in_root(br.path, colocate=vault.colocate):
                if fi.rel_path in seen_rels:
                    continue
                seen_rels.add(fi.rel_path)
                if max_file_b > 0 and fi.size_bytes > max_file_b:
                    continue
                idle_sec = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
                if not (idle_sec < eff_bf_sec and idle_sec < s_ttl):
                    continue
                already_staged = any(
                    backend.is_file(os.path.join(sd, fi.rel_path)) for sd in all_stage_dirs
                )
                if already_staged:
                    continue
                cands.append((fi, br))

        if not cands:
            continue
        cands.sort(key=lambda item: (-item[0].mtime_ns, fs_key(item[0].rel_path)))

        selected_jobs: list[TransferJob] = []
        job_info: dict[str, tuple[FileInfo, BranchInfo, int]] = {}
        for fi, br in cands:
            if per_pass_b > 0 and pass_bytes_copied >= per_pass_b:
                break
            if s_used_pct >= eff_cap_pct or s_avail <= eff_mf_b:
                break
            post_avail = s_avail - fi.size_bytes
            if post_avail < 0:
                continue
            post_used_pct = (s_total - post_avail) * 100 // s_total
            if post_used_pct > eff_cap_pct or post_avail < eff_mf_b:
                continue
            if per_pass_b > 0 and pass_bytes_copied + fi.size_bytes > per_pass_b:
                continue

            idle_sec = max(0, now_epoch - (fi.mtime_ns // _NS_PER_SEC))
            if simulate:
                logger.log(
                    f"[STAGE-BACKFILL] Would promote (age={idle_sec}s < {eff_bf_sec}s) "
                    f"{br.disk_name}:{fi.rel_path} -> {s_dir}:{fi.rel_path} "
                    f"({format_bytes(fi.size_bytes)})"
                )
                if sim_backend is not None:
                    sim_backend.simulate_copy(
                        os.path.join(br.path, fi.rel_path),
                        os.path.join(s_dir, fi.rel_path),
                        fi.size_bytes,
                    )
                    _adjust_sim_stage_avail(sim_backend, s_dir, s_root, -fi.size_bytes)
                counters.stage_backfill_count += 1
                counters.stage_backfill_bytes += fi.size_bytes
                pass_bytes_copied += fi.size_bytes
                s_avail = post_avail
                s_used_pct = post_used_pct
                continue

            jid = f"bf-{vault.name}-{uuid.uuid4().hex[:8]}"
            selected_jobs.append(
                TransferJob(
                    job_id=jid,
                    kind=TransferKind.STAGE_BACKFILL,
                    vault=vault.name,
                    src_path=os.path.join(br.path, fi.rel_path),
                    dst_path=os.path.join(s_dir, fi.rel_path),
                    rel_path=fi.rel_path,
                    unit_type="file",
                    size_bytes=fi.size_bytes,
                    src_disk=br.disk_root,
                    dst_disk="",
                    src_branch=br.path,
                    dst_branch=s_dir,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=backend.is_non_posix(br.path) or backend.is_non_posix(s_dir),
                    noreplace=True,
                )
            )
            job_info[jid] = (fi, br, idle_sec)
            pass_bytes_copied += fi.size_bytes
            s_avail = post_avail
            s_used_pct = post_used_pct

        if selected_jobs:
            results = _run_scheduled_jobs(
                scheduler, selected_jobs, db, simulate=False, preempt_cb=preempt_cb
            )
            for res in results:
                fi, br, idle_sec = job_info[res.job.job_id]
                if not res.success:
                    continue
                live_hdd = _file_hdd_replicas(
                    vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                )
                if len(live_hdd) < eff_r:
                    live_hdd = [br]
                if db is not None:
                    db.record_verified_replicas(
                        s_dir,
                        fi.rel_path,
                        fi.size_bytes,
                        fi.mtime_ns,
                        [b.disk_name for b in live_hdd],
                        ctime_ns=fi.ctime_ns,
                        ino=fi.ino,
                        synced_at=float(backend.now()),
                        origin="backfill",
                    )
                logger.log(
                    f"[STAGE-BACKFILL] Promoted (age={idle_sec}s < {eff_bf_sec}s) "
                    f"{br.disk_name}:{fi.rel_path} -> {s_dir}:{fi.rel_path} "
                    f"({format_bytes(fi.size_bytes)})"
                )


# ---------------------------------------------------------------------------
# Stage 7: Decoupled Outbound Mirrors
# ---------------------------------------------------------------------------


def _read_mirror_sentinel_id(root_dir: str) -> str:
    sf = Path(root_dir) / ".pelago-mirror-id"
    if not sf.is_file():
        return ""
    try:
        for line in sf.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("id="):
                return line[3:].strip()
    except OSError:
        return ""
    return ""


def _verify_mirror_target(mirror: MirrorSpec, backend: SystemBackend) -> str:
    root_dir = mirror.root_path or mirror.path
    if not backend.is_dir(root_dir):
        return "OFFLINE"
    if mirror.require_mount:
        mnt_tgt = backend.mirror_mount_target(root_dir)
        if not mnt_tgt or mnt_tgt == "/":
            return "OFFLINE"
    if mirror.mirror_id:
        sf = Path(root_dir) / ".pelago-mirror-id"
        if not sf.is_file():
            return "OFFLINE"
        if _read_mirror_sentinel_id(root_dir) != mirror.mirror_id:
            return "WRONG-TARGET"
    if root_dir.rstrip("/") == mirror.path.rstrip("/") and not backend.is_dir(mirror.path):
        return "OFFLINE"
    return "ONLINE"


def _check_vault_degraded(
    vault: VaultConfig, snapshot: PoolSnapshot, backend: SystemBackend
) -> tuple[bool, str]:
    if vault.disks:
        present = {
            b.path.rstrip("/")
            for b in snapshot.vault_branches.get(vault.name, ())
            if not b.is_staging and not b.is_seed
        }
        mount_base = (
            vault.pool_config.disk_mount_base if vault.pool_config else vault.disk_mount_base
        ).rstrip("/")
        for d in vault.disks:
            if d.state == DiskState.REMOVING:
                continue
            mdir = resolve_disk_mount_path(d, mount_base)
            bpath = f"{mdir}/{vault.branch_subdir}"
            if backend.is_test_mode:
                if bpath not in present:
                    return True, f"disk{d.slot} offline"
            elif not backend.is_mounted(mdir):
                return True, f"disk{d.slot} offline"

    for seed in vault.mirrors.seeds:
        if not backend.is_dir(seed.path):
            return True, "seed path missing"
    for spec in vault.resolved_staging:
        if not backend.is_dir(spec.path):
            return True, "staging path missing"
    return False, ""


def _relpath_matches_prefixes(rel_path: str, prefixes: tuple[str, ...]) -> bool:
    if not prefixes:
        return True
    for pref in prefixes:
        clean = pref.strip("/")
        if not clean:
            continue
        if rel_path == clean or rel_path.startswith(clean + "/"):
            return True
    return False


def _dir_needs_incremental_sync(
    src_dir: Path,
    dst_dir: Path,
    *,
    non_posix: bool,
    check_prunes: bool,
    sim_backend: SimulateOverlayBackend | None,
) -> bool:
    """Fast check returning True iff sync_dir_incremental will copy, replace, or prune anything."""
    src_rels: set[str] = set()
    stack: list[tuple[Path, str]] = [(src_dir, "")]
    while stack:
        cur_s, cur_rel = stack.pop()
        try:
            with os.scandir(cur_s) as it:
                entries = list(it)
        except OSError:
            return True
        for entry in entries:
            if entry.name in DEFAULT_SYNC_EXCLUDES:
                continue
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
            d_entry = dst_dir / rel
            try:
                s_st = entry.stat(follow_symlinks=False)
            except OSError:
                return True
            if stat.S_ISDIR(s_st.st_mode):
                if not (
                    (sim_backend is not None and sim_backend.is_dir(d_entry))
                    or d_entry.is_dir()
                ):
                    return True
                stack.append((Path(entry.path), rel))
            elif stat.S_ISREG(s_st.st_mode):
                src_rels.add(rel)
                if sim_backend is not None:
                    norm_d = sim_backend._norm(d_entry)
                    if sim_backend._is_under_deleted(norm_d):
                        return True
                    if norm_d in sim_backend.virtual_files:
                        if sim_backend.virtual_files[norm_d] != s_st.st_size:
                            return True
                        continue
                if not d_entry.is_file() or d_entry.is_symlink():
                    return True
                try:
                    d_st = os.lstat(d_entry)
                except OSError:
                    return True
                if s_st.st_size != d_st.st_size:
                    return True
                if non_posix:
                    if abs(s_st.st_mtime_ns - d_st.st_mtime_ns) > NON_POSIX_MTIME_TOLERANCE_NS:
                        return True
                elif s_st.st_mtime_ns != d_st.st_mtime_ns:
                    return True
            elif stat.S_ISLNK(s_st.st_mode) and not non_posix:
                src_rels.add(rel)
                if not d_entry.is_symlink():
                    return True
                with suppress(OSError):
                    if os.readlink(entry.path) != os.readlink(d_entry):
                        return True

    if check_prunes and dst_dir.is_dir():
        d_stack: list[tuple[Path, str]] = [(dst_dir, "")]
        while d_stack:
            cur_d, cur_rel = d_stack.pop()
            try:
                with os.scandir(cur_d) as it:
                    entries = list(it)
            except OSError:
                continue
            for entry in entries:
                if entry.name in DEFAULT_SYNC_EXCLUDES:
                    continue
                if sim_backend is not None and sim_backend._is_under_deleted(
                    sim_backend._norm(entry.path)
                ):
                    continue
                rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISDIR(st.st_mode):
                    d_stack.append((Path(entry.path), rel))
                elif rel not in src_rels:
                    return True
    return False


def _dir_size_bytes(path: Path) -> int:
    total = 0
    stack: list[Path] = [path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.name in DEFAULT_SYNC_EXCLUDES:
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode):
                        stack.append(Path(entry.path))
                    elif stat.S_ISREG(st.st_mode):
                        total += st.st_size
        except OSError:
            continue
    return total


def _sync_mirrors(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    force_prune: bool,
) -> bool:
    if not vault.resolved_mirrors:
        return True

    mir_lock: FileLock | None = None
    if not simulate:
        mir_lock = FileLock(
            mirror_lock_path(f"vault:{vault.name}"), blocking=False
        )
        try:
            mir_lock.acquire()
        except (BlockingIOError, OSError) as exc:
            if isinstance(exc, BlockingIOError) or exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                logger.log_passive(
                    "WARN",
                    f"[DEFER] Outbound mirror sync for '{vault.name}' is already running.",
                    key=f"MIRROR-LOCK:{vault.name}",
                )
                return True
            raise

    try:
        degraded, deg_reason = _check_vault_degraded(vault, snapshot, backend)
        nonwarm_set = _nonwarm_staging_set(vault)

        # Build authoritative unit map across all vault source branches
        m_units: dict[str, tuple[BranchInfo, UnitInfo]] = {}
        for br in snapshot.vault_branches.get(vault.name, ()):
            if br.is_staging and br.path.rstrip("/") not in nonwarm_set:
                continue
            for rel, u in snapshot.branch_units.get((vault.name, br.path), {}).items():
                if u.has_excluded:
                    continue
                prev = m_units.get(rel)
                if prev is None or (
                    u.max_mtime_ns > prev[1].max_mtime_ns
                    or (u.max_mtime_ns == prev[1].max_mtime_ns and u.size_bytes > prev[1].size_bytes)
                ):
                    m_units[rel] = (br, u)

        sorted_rels = sorted(m_units.keys(), key=fs_key)
        sim_backend = _sim_overlay(backend)

        for mirror in vault.resolved_mirrors:
            now_ep = float(backend.now())
            prev_rec = db.get_mirror_state(mirror.path) if db is not None else None
            prev_ok = prev_rec.last_ok if prev_rec is not None else 0.0
            v_state = _verify_mirror_target(mirror, backend)

            if v_state == "WRONG-TARGET":
                logger.log_passive(
                    "WARN",
                    f"[WARN] [MIRROR-ID] Target '{mirror.root_path or mirror.path}' sentinel mismatch "
                    f"(wrong device mounted?); refusing sync to '{mirror.path}'.",
                    key=f"MIRROR-WRONG:{mirror.path}",
                )
                if db is not None and not simulate:
                    db.set_mirror_state(
                        MirrorStateRecord(
                            dest_path=mirror.path,
                            status="WRONG-TARGET",
                            last_ok=prev_ok,
                            last_attempt=now_ep,
                            last_err="sentinel mismatch",
                            updated_at=now_ep,
                        )
                    )
                continue

            if v_state == "OFFLINE":
                if db is not None and not simulate:
                    db.set_mirror_state(
                        MirrorStateRecord(
                            dest_path=mirror.path,
                            status="OFFLINE",
                            last_ok=prev_ok,
                            last_attempt=now_ep,
                            updated_at=now_ep,
                        )
                    )
                if mirror.transient:
                    if mirror.stale_after_seconds > 0 and prev_ok > 0:
                        off_age = max(0, int(now_ep - prev_ok))
                        if off_age >= mirror.stale_after_seconds:
                            logger.log_passive(
                                "WARN",
                                f"[WARN] [MIRROR-STALE] Transient mirror '{mirror.path}' offline "
                                f"and overdue (last sync {format_duration(off_age)} ago >= "
                                f"{format_duration(mirror.stale_after_seconds)}).",
                                key=f"MIRROR-STALE:{mirror.path}",
                            )
                else:
                    logger.log_passive(
                        "WARN",
                        f"[WARN] Mirror path '{mirror.path}' is missing/unmounted; "
                        "skipping mirror sync.",
                        key=f"MIRROR-MISSING:{mirror.path}",
                    )
                continue

            tgt_lock: FileLock | None = None
            if not simulate:
                tgt_lock = FileLock(mirror_lock_path(mirror.path), blocking=False)
                try:
                    tgt_lock.acquire()
                except (BlockingIOError, OSError) as exc:
                    if isinstance(exc, BlockingIOError) or exc.errno in (
                        errno.EAGAIN,
                        errno.EWOULDBLOCK,
                    ):
                        logger.log_passive(
                            "WARN",
                            f"[DEFER] Mirror target '{mirror.path}' is currently busy "
                            "with another sync.",
                            key=f"MIRROR-BUSY:{mirror.path}",
                        )
                        continue
                    raise

            try:
                _sync_one_mirror_online(
                    vault,
                    mirror,
                    m_units,
                    sorted_rels,
                    degraded=degraded,
                    deg_reason=deg_reason,
                    prev_ok=prev_ok,
                    now_ep=now_ep,
                    backend=backend,
                    sim_backend=sim_backend,
                    db=db,
                    logger=logger,
                    counters=counters,
                    simulate=simulate,
                    force_prune=force_prune,
                )
            finally:
                if tgt_lock is not None:
                    tgt_lock.release()
    finally:
        if mir_lock is not None:
            mir_lock.release()
    return True


def _sync_one_mirror_online(
    vault: VaultConfig,
    mirror: MirrorSpec,
    m_units: dict[str, tuple[BranchInfo, UnitInfo]],
    sorted_rels: Sequence[str],
    *,
    degraded: bool,
    deg_reason: str,
    prev_ok: float,
    now_ep: float,
    backend: SystemBackend,
    sim_backend: SimulateOverlayBackend | None,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    simulate: bool,
    force_prune: bool,
) -> None:
    mpath = mirror.path.rstrip("/")
    mroot = (mirror.root_path or mpath).rstrip("/")
    if mirror.scope == "pool" and not backend.is_dir(mpath) and not simulate:
        try:
            Path(mpath).mkdir(parents=True, exist_ok=True)
        except OSError:
            logger.log_passive(
                "WARN",
                f"[WARN] [MIRROR-ERR] Cannot create pool mirror directory '{mpath}' "
                f"(check permissions on '{mroot}').",
                key=f"MIRROR-MKDIR:{mpath}",
            )
            if db is not None:
                db.set_mirror_state(
                    MirrorStateRecord(
                        dest_path=mpath,
                        status="ERROR",
                        last_ok=prev_ok,
                        last_attempt=now_ep,
                        last_err="mkdir failed",
                        updated_at=now_ep,
                    )
                )
            return

    if db is not None and not simulate:
        db.set_mirror_state(
            MirrorStateRecord(
                dest_path=mpath,
                status="SYNCING",
                last_ok=prev_ok,
                last_attempt=now_ep,
                updated_at=now_ep,
            )
        )

    if not simulate and Path(mpath).is_dir():
        with suppress(OSError), os.scandir(mpath) as it:
            for entry in it:
                if entry.name.startswith(".rebalance."):
                    logger.log(
                        f"[RECOVERY] Removing interrupted mirror staging path: {entry.path}"
                    )
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(entry.path, ignore_errors=True)
                    else:
                        with suppress(OSError):
                            os.unlink(entry.path)

    non_posix = backend.is_non_posix(mpath if backend.is_dir(mpath) else mroot)
    m_avail = backend.statvfs_info(mpath if backend.is_dir(mpath) else mroot, fallback_root=mroot).avail_bytes
    arch_ts = datetime.fromtimestamp(now_ep).strftime("%Y%m%d-%H%M%S")
    archive_root = Path(mpath) / ".pelago-archive" / arch_ts if mirror.mode == MirrorMode.ARCHIVE else None

    copied_u = 0
    copied_b = 0
    deleted_u = 0
    pending_u = 0
    pending_b = 0
    changes = 0
    target_aborted = False
    target_partial_err = False
    degraded_held = False
    last_err = ""

    # Pass A: Add missing and update stale units (incremental file-level for dir units!)
    for rel in sorted_rels:
        if not _relpath_matches_prefixes(rel, mirror.include):
            continue
        auth_br, unit = m_units[rel]
        src_entry = Path(auth_br.path) / rel
        dst_entry = Path(mpath) / rel
        needs_copy = False
        had_existing = False
        cur_m_sz = 0

        if unit.unit_type == "file":
            if not backend.is_file(dst_entry):
                needs_copy = True
            else:
                had_existing = True
                try:
                    s_st = os.lstat(src_entry)
                    d_st = os.lstat(dst_entry)
                    if s_st.st_size != d_st.st_size:
                        needs_copy = True
                    elif non_posix:
                        if abs(s_st.st_mtime_ns - d_st.st_mtime_ns) > NON_POSIX_MTIME_TOLERANCE_NS:
                            needs_copy = True
                    elif s_st.st_mtime_ns != d_st.st_mtime_ns:
                        needs_copy = True
                    if needs_copy:
                        cur_m_sz = d_st.st_size
                except OSError:
                    needs_copy = True
        else:
            if not backend.is_dir(dst_entry):
                needs_copy = True
            else:
                had_existing = True
                check_prunes = mirror.mode != MirrorMode.ADDITIVE and not degraded and mirror.max_delete_pct == 0
                if _dir_needs_incremental_sync(
                    src_entry,
                    dst_entry,
                    non_posix=non_posix,
                    check_prunes=check_prunes,
                    sim_backend=sim_backend,
                ):
                    needs_copy = True
                    cur_m_sz = _dir_size_bytes(dst_entry)

        if not needs_copy:
            continue

        needed_sz = unit.size_bytes if archive_root is not None else max(0, unit.size_bytes - cur_m_sz)
        if m_avail < needed_sz + mirror.min_free_bytes:
            logger.log_passive(
                "WARN",
                f"[WARN] Mirror '{mpath}' lacks free space for '{rel}' "
                f"({format_bytes(needed_sz)} needed, floor {format_bytes(mirror.min_free_bytes)}); "
                "skipping.",
                key=f"MIRROR-NOSPC:{mpath}:{rel}",
            )
            pending_u += 1
            pending_b += unit.size_bytes
            continue

        if not simulate and _verify_mirror_target(mirror, backend) != "ONLINE":
            logger.log(
                f"[WARN] [MIRROR-ERR] Target '{mpath}' disconnected; aborting remaining sync for this target."
            )
            target_aborted = True
            last_err = "disconnected"
            break

        logger.log(
            f"[MIRROR-SYNC] Copying {unit.unit_type} {auth_br.disk_name}:{rel} "
            f"({format_bytes(unit.size_bytes)}) -> {mpath}"
        )

        # For ARCHIVE/MIRROR dir sync when max_delete_pct > 0 or degraded: defer intra-dir deletes
        # unless force_prune or max_delete_pct == 0 so max_delete_pct fuse is honored safely.
        dir_sync_mode = (
            MirrorMode.ADDITIVE
            if (degraded or (mirror.max_delete_pct > 0 and not force_prune))
            else mirror.mode
        )
        transfer_id = f"mir-{vault.name}-{uuid.uuid4().hex[:8]}"
        if db is not None and not simulate:
            with suppress(OSError, Exception):
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id=transfer_id,
                        kind=TransferKind.MIRROR,
                        vault=vault.name,
                        src_label=auth_br.disk_name,
                        dst_label=f"mirror:{os.path.basename(mpath)}",
                        unit_type=unit.unit_type,
                        rel_path=rel,
                        total_bytes=unit.size_bytes,
                        bytes_done=0,
                        started_at=time.time(),
                        updated_at=time.time(),
                        pid=os.getpid(),
                    )
                )

        try:
            if unit.unit_type == "dir":
                unit_arch_root = (archive_root / rel) if archive_root is not None else None
                res = sync_dir_incremental(
                    src_entry,
                    dst_entry,
                    mode=dir_sync_mode,
                    archive_deleted=(dir_sync_mode == MirrorMode.ARCHIVE),
                    archive_root=unit_arch_root,
                    archive_timestamp=arch_ts,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=non_posix,
                )
                if not res.success:
                    raise OSError(res.error or "incremental sync failed")
            else:
                if archive_root is not None and had_existing and not simulate and dst_entry.is_file():
                    arch_dst = archive_root / rel
                    arch_dst.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(dst_entry, arch_dst)
                job = TransferJob(
                    job_id=transfer_id,
                    kind=TransferKind.MIRROR,
                    vault=vault.name,
                    src_path=os.fspath(src_entry),
                    dst_path=os.fspath(dst_entry),
                    rel_path=rel,
                    unit_type="file",
                    size_bytes=unit.size_bytes,
                    src_disk=auth_br.disk_root,
                    dst_disk="",
                    src_branch=auth_br.path,
                    dst_branch=mpath,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=non_posix,
                )
                res = execute_transfer_job(job, backend=backend)
                if not res.success:
                    raise OSError(res.error or "mirror file copy failed")
        except OSError as exc:
            if not simulate and (
                _verify_mirror_target(mirror, backend) != "ONLINE" or not os.access(mpath, os.W_OK)
            ):
                logger.log(
                    f"[WARN] [MIRROR-ERR] Target '{mpath}' disconnected or unwritable; "
                    "aborting remaining sync for this target."
                )
                target_aborted = True
                last_err = "disconnected"
                break
            if "modified" in str(exc).lower() or "changed" in str(exc).lower():
                logger.log(f"[SKIP] Source '{rel}' changed/moved during mirror sync; deferring.")
            else:
                logger.log(f"[WARN] [MIRROR-ERR] Failed to sync '{rel}' to '{mpath}': {exc}")
                target_partial_err = True
                last_err = f"copy failed ({rel})"
            pending_u += 1
            pending_b += unit.size_bytes
            continue
        finally:
            if db is not None and not simulate:
                with suppress(OSError, Exception):
                    db.delete_active_transfer(transfer_id)

        copied_u += 1
        copied_b += unit.size_bytes
        changes += 1
        if simulate:
            counters.mirror_copy_count += 1
            counters.mirror_copy_bytes += unit.size_bytes
            if archive_root is not None and had_existing:
                counters.mirror_archive_count += 1
                counters.mirror_archive_bytes += cur_m_sz
            if sim_backend is not None:
                sim_backend.adjust_avail_delta(mpath, -needed_sz)
                if mroot != mpath:
                    sim_backend.adjust_avail_delta(mroot, -needed_sz)
            m_avail = max(0, m_avail - needed_sz)
        else:
            m_avail = backend.statvfs_info(mpath, fallback_root=mroot).avail_bytes

    # Pass B: Prune or archive units removed from vault
    if not target_aborted and mirror.mode != MirrorMode.ADDITIVE and backend.is_dir(mpath):
        from pelago.scanner import scan_branch_units

        target_units = scan_branch_units(mpath, vault.colocate, include_excluded=False)
        filtered_targets = [
            u for u in target_units if _relpath_matches_prefixes(u.rel_path, mirror.include)
        ]
        prune_list = [u for u in filtered_targets if u.rel_path not in m_units]
        target_cnt = len(filtered_targets)

        if prune_list:
            if degraded:
                logger.log_passive(
                    "WARN",
                    f"[WARN] [MIRROR-PRUNE-GUARD] Vault '{vault.name}' degraded ({deg_reason}); "
                    f"refusing to prune {len(prune_list)} unit(s) on '{mpath}'.",
                    key=f"MIRROR-DEGRADED:{mpath}",
                )
                degraded_held = True
                last_err = f"{deg_reason}; prune held"
            elif (
                mirror.max_delete_pct > 0
                and not force_prune
                and target_cnt > 0
                and len(prune_list) * 100 > target_cnt * mirror.max_delete_pct
            ):
                del_pct = len(prune_list) * 100 // target_cnt
                logger.log_passive(
                    "WARN",
                    f"[WARN] [MIRROR-PRUNE-GUARD] Refusing to prune {len(prune_list)} of "
                    f"{target_cnt} unit(s) ({del_pct}% > maxdel={mirror.max_delete_pct}%) on '{mpath}' "
                    "(pass --force-prune to override).",
                    key=f"MIRROR-MAXDEL:{mpath}",
                )
                degraded_held = True
                last_err = f"maxdel guard ({del_pct}% > {mirror.max_delete_pct}%)"
            else:
                for u in prune_list:
                    if not simulate and (
                        _verify_mirror_target(mirror, backend) != "ONLINE"
                        or not os.access(mpath, os.W_OK)
                    ):
                        logger.log(
                            f"[WARN] [MIRROR-ERR] Target '{mpath}' disconnected during cleanup; stopping."
                        )
                        target_aborted = True
                        last_err = "disconnected"
                        break
                    target_item = Path(mpath) / u.rel_path
                    if mirror.mode == MirrorMode.ARCHIVE and archive_root is not None:
                        arch_item = archive_root / u.rel_path
                        logger.log(
                            f"[MIRROR-ARCHIVE] Archiving deleted {u.unit_type} "
                            f"{mpath}:{u.rel_path} -> {arch_item}"
                        )
                        if simulate:
                            if sim_backend is not None:
                                sim_backend.simulate_move(target_item, arch_item, u.size_bytes)
                            counters.mirror_archive_count += 1
                            counters.mirror_archive_bytes += u.size_bytes
                        else:
                            try:
                                arch_item.parent.mkdir(parents=True, exist_ok=True)
                                if os.path.lexists(arch_item):
                                    if arch_item.is_dir() and not arch_item.is_symlink():
                                        shutil.rmtree(arch_item)
                                    else:
                                        os.unlink(arch_item)
                                os.replace(target_item, arch_item)
                            except OSError:
                                target_aborted = True
                                last_err = "archive move failed"
                                break
                    else:
                        logger.log(
                            f"[MIRROR-PRUNE] Removing deleted {u.unit_type} {mpath}:{u.rel_path}"
                        )
                        if simulate:
                            if sim_backend is not None:
                                sim_backend.simulate_delete(target_item, u.size_bytes, root=mpath)
                                if mroot != mpath:
                                    sim_backend.adjust_avail_delta(mroot, u.size_bytes)
                            counters.mirror_delete_count += 1
                            counters.mirror_delete_bytes += u.size_bytes
                        else:
                            if u.unit_type == "dir":
                                shutil.rmtree(target_item, ignore_errors=True)
                            else:
                                with suppress(OSError):
                                    os.unlink(target_item)
                    deleted_u += 1
                    changes += 1

    if changes > 0 and not simulate and Path(mpath).is_dir():
        with suppress(OSError), os.scandir(mpath) as it:
            for entry in it:
                if (
                    entry.is_dir(follow_symlinks=False)
                    and not entry.name.startswith(".pelago-")
                    and not _dir_has_files_or_symlinks(Path(entry.path))
                ):
                    _remove_empty_dir_tree(Path(entry.path))

    final_status = "SYNCED"
    final_ok = now_ep
    if target_aborted:
        final_status = "ERROR"
        final_ok = prev_ok
    elif degraded_held:
        final_status = "DEGRADED-HOLD"
        final_ok = prev_ok
    elif pending_u > 0 or target_partial_err:
        final_status = "PARTIAL"
        final_ok = prev_ok

    if db is not None and not simulate:
        db.set_mirror_state(
            MirrorStateRecord(
                dest_path=mpath,
                status=final_status,
                last_ok=final_ok,
                last_attempt=now_ep,
                copied_units=copied_u,
                copied_bytes=copied_b,
                deleted_units=deleted_u,
                pending_units=pending_u,
                pending_bytes=pending_b,
                last_err=last_err,
                updated_at=now_ep,
            )
        )


# ---------------------------------------------------------------------------
# Stage 8: Autonomous Background Integrity Pass
# ---------------------------------------------------------------------------


def _run_integrity_pass(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    db: VaultStateDB | None,
    logger: _VaultLogger,
) -> None:
    """Run decoupled, budget-capped BLAKE2b baselining and deadline-paced verification."""
    if not vault.integrity_active or db is None:
        return

    set_io_priority_idle()

    branches = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if not b.is_staging and not b.is_drained and not b.is_removing
    ]
    if not branches:
        return
    br_by_disk: dict[str, BranchInfo] = {b.disk_name: b for b in branches}
    healthy_rw_paths = {b.path for b in active_rw_branches(vault, snapshot)}
    healthy_paths = healthy_rw_paths | {
        b.path for b in branches if b.mode == "RO" and not b.is_seed
    }

    budget_s = max(0, int(vault.integrity.budget_seconds))
    budget_b = max(0, int(vault.integrity.budget_bytes))
    if budget_s <= 0:
        return

    start_mono = time.monotonic()
    deadline_mono = start_mono + float(budget_s)
    now_ts = float(backend.now())
    pass_bytes = 0
    pass_verified_bytes = 0
    yield_cb_cache: dict[str, Callable[[], None]] = {}

    open_conf_keys = {
        (c.unit_rel, c.file_rel, c.loser_disk, c.reason)
        for c in db.list_replica_conflicts(status="open")
    }

    def _budget_exhausted() -> bool:
        if time.monotonic() >= deadline_mono:
            return True
        return bool(budget_b > 0 and pass_bytes >= budget_b)

    def _yield_cb_for(br: BranchInfo) -> Callable[[], None]:
        cb = yield_cb_cache.get(br.path)
        if cb is None:
            cb = make_disk_busy_yield_cb(
                br.path,
                enabled=vault.integrity.io_yield_busy,
                deadline_mono=deadline_mono,
            )
            yield_cb_cache[br.path] = cb
        return cb

    def _record_integrity_conflict(conf: ReplicaConflict) -> None:
        ckey = (conf.unit_rel, conf.file_rel, conf.loser_disk, conf.reason)
        if ckey in open_conf_keys:
            return
        db.record_replica_conflict(conf)
        open_conf_keys.add(ckey)

    def _collect_online_paths(
        entry: ReplicaManifestEntry,
    ) -> tuple[str, list[tuple[BranchInfo, Path, os.stat_result]], bool]:
        full_rel = (
            f"{entry.unit_rel}/{entry.file_rel}" if entry.file_rel != "." else entry.unit_rel
        )
        found: list[tuple[BranchInfo, Path, os.stat_result]] = []
        for dname in entry.disks:
            br = br_by_disk.get(dname)
            if br is None:
                continue
            abs_p = Path(br.path) / full_rel
            if has_open_writer(
                abs_p, staging_root=br.path, vault_mount=vault.mount, backend=backend
            ):
                return full_rel, [], True
            try:
                st = os.lstat(abs_p)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                continue
            found.append((br, abs_p, st))
        return full_rel, found, False

    # ------------------------------------------------------------------
    # Phase 1: Incremental auto-baselining (blake2b == "")
    # ------------------------------------------------------------------
    p1_upserts: list[ReplicaManifestEntry] = []
    skipped_p1: set[tuple[str, str]] = set()
    p1_budget_stopped = False

    while not p1_budget_stopped:
        if _budget_exhausted():
            if db.fetch_unbaselined_files(1):
                p1_budget_stopped = True
            break
        batch = db.fetch_unbaselined_files(min(5000, 500 + len(skipped_p1)))
        candidates = [e for e in batch if (e.unit_rel, e.file_rel) not in skipped_p1]
        if not candidates:
            break

        for entry in candidates:
            key = (entry.unit_rel, entry.file_rel)
            if _budget_exhausted():
                p1_budget_stopped = True
                break
            full_rel, online, has_writer = _collect_online_paths(entry)
            if has_writer or not online:
                skipped_p1.add(key)
                continue

            if vault.storage.replication <= 1:
                br, abs_p, st = online[0]
                try:
                    digest = compute_file_blake2b(abs_p, io_yield_cb=_yield_cb_for(br))
                except OSError:
                    skipped_p1.add(key)
                    continue
                pass_bytes += max(st.st_size, entry.size_bytes)
                p1_upserts.append(
                    replace(
                        entry,
                        size_bytes=st.st_size,
                        mtime_ns=st.st_mtime_ns,
                        blake2b=digest,
                        verified_at=now_ts,
                    )
                )
            else:
                meta_ok = all(
                    _meta_matches(
                        st.st_size,
                        st.st_mtime_ns,
                        entry.size_bytes,
                        entry.mtime_ns,
                        non_posix=backend.is_non_posix(br.path),
                    )
                    for br, _p, st in online
                )
                if not meta_ok:
                    skipped_p1.add(key)
                    continue

                hashed: list[tuple[BranchInfo, os.stat_result, str]] = []
                hash_failed = False
                for br, abs_p, st in online:
                    try:
                        d_hex = compute_file_blake2b(abs_p, io_yield_cb=_yield_cb_for(br))
                    except OSError:
                        hash_failed = True
                        break
                    hashed.append((br, st, d_hex))
                if hash_failed or not hashed:
                    skipped_p1.add(key)
                    continue

                pass_bytes += entry.size_bytes
                counts: dict[str, int] = {}
                for _b, _s, d_hex in hashed:
                    counts[d_hex] = counts.get(d_hex, 0) + 1

                if len(counts) == 1:
                    p1_upserts.append(
                        replace(entry, blake2b=hashed[0][2], verified_at=now_ts)
                    )
                else:
                    sorted_counts = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
                    top_digest, top_cnt = sorted_counts[0]
                    is_strict_majority = top_cnt > (len(hashed) / 2.0) and (
                        len(sorted_counts) == 1 or sorted_counts[1][1] < top_cnt
                    )
                    if is_strict_majority:
                        maj_br, maj_st, _ = min(
                            (item for item in hashed if item[2] == top_digest),
                            key=lambda it: (0 if it[0].path in healthy_paths else 1, it[0].disk_name),
                        )
                        p1_upserts.append(
                            replace(entry, blake2b=top_digest, verified_at=now_ts)
                        )
                        for bad_br, bad_st, bad_hex in hashed:
                            if bad_hex == top_digest:
                                continue
                            _record_integrity_conflict(
                                ReplicaConflict(
                                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                                    unit_rel=entry.unit_rel,
                                    file_rel=entry.file_rel,
                                    reason="scrub-mismatch",
                                    winner_disk=maj_br.disk_name,
                                    winner_size=maj_st.st_size,
                                    winner_mtime_ns=maj_st.st_mtime_ns,
                                    winner_blake2b=top_digest,
                                    loser_disk=bad_br.disk_name,
                                    loser_size=bad_st.st_size,
                                    loser_mtime_ns=bad_st.st_mtime_ns,
                                    loser_blake2b=bad_hex,
                                    archive_rel="",
                                    archive_disks_csv="",
                                    detected_at=now_ts,
                                    status="open",
                                    note="unbaselined replica mismatch; majority baseline selected",
                                )
                            )
                            logger.log(
                                f"[SCRUB-MISMATCH] Initial baseline mismatch on "
                                f"{bad_br.disk_name}:{safe_display(full_rel)}; majority={maj_br.disk_name}"
                            )
                    else:
                        # Ambiguous (no strict majority) -> keep unbaselined and alert once
                        win_br, win_st, win_hex = hashed[0]
                        for bad_br, bad_st, bad_hex in hashed[1:]:
                            if bad_hex == win_hex:
                                continue
                            _record_integrity_conflict(
                                ReplicaConflict(
                                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                                    unit_rel=entry.unit_rel,
                                    file_rel=entry.file_rel,
                                    reason="scrub-mismatch",
                                    winner_disk=win_br.disk_name,
                                    winner_size=win_st.st_size,
                                    winner_mtime_ns=win_st.st_mtime_ns,
                                    winner_blake2b=win_hex,
                                    loser_disk=bad_br.disk_name,
                                    loser_size=bad_st.st_size,
                                    loser_mtime_ns=bad_st.st_mtime_ns,
                                    loser_blake2b=bad_hex,
                                    archive_rel="",
                                    archive_disks_csv="",
                                    detected_at=now_ts,
                                    status="open",
                                    note="unbaselined replica mismatch without majority",
                                )
                            )
                            logger.log(
                                f"[SCRUB-MISMATCH] Initial baseline tie on "
                                f"{safe_display(full_rel)} ({win_br.disk_name} vs {bad_br.disk_name})"
                            )
                        skipped_p1.add(key)

            if len(p1_upserts) >= 500:
                db.upsert_replica_manifest_batch(p1_upserts, chunk_size=2000)
                p1_upserts.clear()

        if p1_upserts:
            db.upsert_replica_manifest_batch(p1_upserts, chunk_size=2000)
            p1_upserts.clear()

    # ------------------------------------------------------------------
    # Phase 2: Deadline-paced rolling verification
    # ------------------------------------------------------------------
    verify_deadline = int(vault.integrity.verify_deadline_seconds)
    pacing = db.get_integrity_pacing_state()
    if verify_deadline <= 0:
        db.set_integrity_pacing_state(
            {
                "last_ts": str(now_ts),
                "last_pass_at": str(now_ts),
                "credit_bytes": "0",
                "budget_deficit": "0",
                "budget_deficit_streak": "0",
                "required_bytes_per_pass": "0",
                "achieved_bytes_per_pass": "0",
                "required_bps": "0.00",
                "achieved_bps": "0.00",
            }
        )
        return

    def _parse_f(key: str, default: float = 0.0) -> float:
        raw = pacing.get(key, "")
        if not raw:
            return default
        try:
            val = float(raw)
        except ValueError:
            return default
        return val if math.isfinite(val) else default

    last_ts = _parse_f("last_ts", 0.0) or _parse_f("last_pass_at", 0.0)
    prev_credit = _parse_f("credit_bytes", 0.0)
    prev_streak = max(0, int(_parse_f("budget_deficit_streak", 0.0)))

    metrics_before = db.get_integrity_metrics(
        now_ts=now_ts, verify_deadline_seconds=verify_deadline
    )
    total_baselined_bytes = max(0, metrics_before.baselined_bytes)
    elapsed = (
        max(0.0, min(float(verify_deadline), now_ts - last_ts)) if last_ts > 0.0 else 0.0
    )
    delta_credit = (
        float(total_baselined_bytes) * elapsed / float(verify_deadline) * 1.15
        if total_baselined_bytes > 0
        else 0.0
    )
    min_credit = float(-4 * max(total_baselined_bytes // 10, 4 * (1024**3)))
    max_credit = float(total_baselined_bytes)
    credit_bytes = max(min_credit, min(max_credit, prev_credit + delta_credit))

    min_recheck = min(3600.0, float(verify_deadline) * 0.25)
    max_eligible_verified_at = now_ts - min_recheck
    overdue_urgent_s = float(verify_deadline) * 0.8

    p2_upserts: list[ReplicaManifestEntry] = []
    skipped_p2: set[tuple[str, str]] = set()
    p2_budget_stopped = False

    while True:
        batch = db.fetch_oldest_verified_files(
            min(5000, 500 + len(skipped_p2)),
            max_verified_at=max_eligible_verified_at,
        )
        candidates = [e for e in batch if (e.unit_rel, e.file_rel) not in skipped_p2]
        if not candidates:
            break

        progressed = False
        for entry in candidates:
            key = (entry.unit_rel, entry.file_rel)
            age_s = (
                max(0.0, now_ts - entry.verified_at)
                if entry.verified_at > 0.0
                else float(verify_deadline)
            )
            eligible_credit = (credit_bytes >= float(entry.size_bytes)) or (
                age_s >= overdue_urgent_s
            )
            if not eligible_credit:
                break
            if _budget_exhausted():
                p2_budget_stopped = True
                break

            full_rel, online, has_writer = _collect_online_paths(entry)
            if has_writer or not online:
                skipped_p2.add(key)
                continue

            progressed = True
            if vault.storage.replication <= 1:
                br, abs_p, st = online[0]
                meta_same = _meta_matches(
                    st.st_size,
                    st.st_mtime_ns,
                    entry.size_bytes,
                    entry.mtime_ns,
                    non_posix=backend.is_non_posix(br.path),
                )
                try:
                    actual_b2 = compute_file_blake2b(abs_p, io_yield_cb=_yield_cb_for(br))
                except OSError:
                    skipped_p2.add(key)
                    continue
                if not meta_same:
                    # Legitimate single-copy edit -> silent re-baseline
                    p2_upserts.append(
                        replace(
                            entry,
                            size_bytes=st.st_size,
                            mtime_ns=st.st_mtime_ns,
                            blake2b=actual_b2,
                            synced_at=now_ts,
                            verified_at=now_ts,
                        )
                    )
                elif actual_b2 == entry.blake2b:
                    p2_upserts.append(replace(entry, verified_at=now_ts))
                else:
                    # Silent single-copy bit-rot -> preserve file untouched and record alert
                    _record_integrity_conflict(
                        ReplicaConflict(
                            conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                            unit_rel=entry.unit_rel,
                            file_rel=entry.file_rel,
                            reason="scrub-corrupt",
                            winner_disk=br.disk_name,
                            winner_size=entry.size_bytes,
                            winner_mtime_ns=entry.mtime_ns,
                            winner_blake2b=entry.blake2b,
                            loser_disk=br.disk_name,
                            loser_size=st.st_size,
                            loser_mtime_ns=st.st_mtime_ns,
                            loser_blake2b=actual_b2,
                            archive_rel="",
                            archive_disks_csv="",
                            detected_at=now_ts,
                            status="open",
                            note="unrepaired single-copy bit-rot",
                        )
                    )
                    logger.log(
                        f"[SCRUB-CORRUPT] Single-copy bit-rot detected on "
                        f"{br.disk_name}:{safe_display(full_rel)} (unrepaired)"
                    )
                    skipped_p2.add(key)
            else:
                clean_copies: list[tuple[BranchInfo, Path, os.stat_result, str]] = []
                corrupt_copies: list[tuple[BranchInfo, Path, os.stat_result, str]] = []
                hash_failed = False
                for br, abs_p, st in online:
                    try:
                        actual_b2 = compute_file_blake2b(abs_p, io_yield_cb=_yield_cb_for(br))
                    except OSError:
                        hash_failed = True
                        break
                    if actual_b2 == entry.blake2b and st.st_size == entry.size_bytes:
                        clean_copies.append((br, abs_p, st, actual_b2))
                    else:
                        corrupt_copies.append((br, abs_p, st, actual_b2))

                if hash_failed:
                    skipped_p2.add(key)
                    continue

                if not corrupt_copies and clean_copies:
                    p2_upserts.append(replace(entry, verified_at=now_ts))
                elif corrupt_copies and clean_copies:
                    clean_br, clean_p, clean_st, _cb2 = min(
                        clean_copies,
                        key=lambda it: (0 if it[0].path in healthy_paths else 1, it[0].disk_name),
                    )
                    all_healed = True
                    for bad_br, bad_p, bad_st, bad_b2 in corrupt_copies:
                        if vault.integrity.auto_repair and bad_br.path in healthy_rw_paths:
                            try:
                                copy_file_verified(
                                    clean_p,
                                    bad_p,
                                    backend=backend,
                                    verify_checksum=True,
                                    expected_blake2b=entry.blake2b,
                                    non_posix=backend.is_non_posix(clean_br.path)
                                    or backend.is_non_posix(bad_br.path),
                                    noreplace=False,
                                    atomic=True,
                                )
                            except OSError as exc:
                                all_healed = False
                                logger.log(
                                    f"[ERROR] Failed auto-healing {bad_br.disk_name}:"
                                    f"{safe_display(full_rel)} from {clean_br.disk_name}: {exc}"
                                )
                                continue
                            _record_integrity_conflict(
                                ReplicaConflict(
                                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                                    unit_rel=entry.unit_rel,
                                    file_rel=entry.file_rel,
                                    reason="scrub-corrupt",
                                    winner_disk=clean_br.disk_name,
                                    winner_size=clean_st.st_size,
                                    winner_mtime_ns=clean_st.st_mtime_ns,
                                    winner_blake2b=entry.blake2b,
                                    loser_disk=bad_br.disk_name,
                                    loser_size=bad_st.st_size,
                                    loser_mtime_ns=bad_st.st_mtime_ns,
                                    loser_blake2b=bad_b2,
                                    archive_rel="",
                                    archive_disks_csv="",
                                    detected_at=now_ts,
                                    status="open",
                                    note=f"auto-healed from {clean_br.disk_name}; corrupt copy discarded",
                                )
                            )
                            logger.log(
                                f"[SCRUB-HEALED] Auto-healed {bad_br.disk_name}:"
                                f"{safe_display(full_rel)} from {clean_br.disk_name}; "
                                "corrupt copy discarded"
                            )
                        else:
                            all_healed = False
                            _record_integrity_conflict(
                                ReplicaConflict(
                                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                                    unit_rel=entry.unit_rel,
                                    file_rel=entry.file_rel,
                                    reason="scrub-corrupt",
                                    winner_disk=clean_br.disk_name,
                                    winner_size=clean_st.st_size,
                                    winner_mtime_ns=clean_st.st_mtime_ns,
                                    winner_blake2b=entry.blake2b,
                                    loser_disk=bad_br.disk_name,
                                    loser_size=bad_st.st_size,
                                    loser_mtime_ns=bad_st.st_mtime_ns,
                                    loser_blake2b=bad_b2,
                                    archive_rel="",
                                    archive_disks_csv="",
                                    detected_at=now_ts,
                                    status="open",
                                    note="unrepaired replica corruption",
                                )
                            )
                            logger.log(
                                f"[SCRUB-CORRUPT] Bit-rot on {bad_br.disk_name}:"
                                f"{safe_display(full_rel)} (unrepaired)"
                            )
                    if all_healed:
                        p2_upserts.append(replace(entry, verified_at=now_ts))
                    else:
                        skipped_p2.add(key)
                else:
                    # All copies corrupt / no verified clean peer
                    skipped_p2.add(key)
                    for bad_br, _bad_p, bad_st, bad_b2 in corrupt_copies:
                        _record_integrity_conflict(
                            ReplicaConflict(
                                conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                                unit_rel=entry.unit_rel,
                                file_rel=entry.file_rel,
                                reason="scrub-corrupt",
                                winner_disk=entry.disks[0] if entry.disks else bad_br.disk_name,
                                winner_size=entry.size_bytes,
                                winner_mtime_ns=entry.mtime_ns,
                                winner_blake2b=entry.blake2b,
                                loser_disk=bad_br.disk_name,
                                loser_size=bad_st.st_size,
                                loser_mtime_ns=bad_st.st_mtime_ns,
                                loser_blake2b=bad_b2,
                                archive_rel="",
                                archive_disks_csv="",
                                detected_at=now_ts,
                                status="open",
                                note="all replicas corrupt; no verified clean peer",
                            )
                        )
                        logger.log(
                            f"[SCRUB-CORRUPT] Corrupt replica on {bad_br.disk_name}:"
                            f"{safe_display(full_rel)} (no clean peer)"
                        )

            credit_bytes = max(min_credit, credit_bytes - float(entry.size_bytes))
            pass_bytes += entry.size_bytes
            pass_verified_bytes += entry.size_bytes

            if len(p2_upserts) >= 500:
                db.upsert_replica_manifest_batch(p2_upserts, chunk_size=2000)
                p2_upserts.clear()

        if p2_upserts:
            db.upsert_replica_manifest_batch(p2_upserts, chunk_size=2000)
            p2_upserts.clear()

        if p2_budget_stopped or not progressed:
            break

    # If Phase 1 stopped due to budget before Phase 2 ran, check whether eligible/credited/overdue
    # Phase 2 work was left behind because budget ran out.
    if p1_budget_stopped and not p2_budget_stopped:
        rem_p2 = [
            e
            for e in db.fetch_oldest_verified_files(1, max_verified_at=max_eligible_verified_at)
            if (e.unit_rel, e.file_rel) not in skipped_p2
        ]
        if rem_p2:
            nxt = rem_p2[0]
            age_n = (
                max(0.0, now_ts - nxt.verified_at)
                if nxt.verified_at > 0.0
                else float(verify_deadline)
            )
            if credit_bytes >= float(nxt.size_bytes) or age_n >= overdue_urgent_s:
                p2_budget_stopped = True

    if p2_budget_stopped:
        streak = prev_streak + 1
        deficit_flag = streak >= 3
    else:
        streak = 0
        deficit_flag = False

    req_bps = float(total_baselined_bytes) / float(verify_deadline) if verify_deadline > 0 else 0.0
    wall_elapsed = max(0.001, time.monotonic() - start_mono)
    ach_bps = float(pass_verified_bytes) / (elapsed if elapsed > 0.0 else wall_elapsed)

    db.set_integrity_pacing_state(
        {
            "last_ts": str(now_ts),
            "last_pass_at": str(now_ts),
            "credit_bytes": str(round(credit_bytes)),
            "budget_deficit": "1" if deficit_flag else "0",
            "budget_deficit_streak": str(streak),
            "required_bytes_per_pass": str(round(delta_credit)),
            "achieved_bytes_per_pass": str(pass_verified_bytes),
            "required_bps": f"{req_bps:.2f}",
            "achieved_bps": f"{ach_bps:.2f}",
        }
    )

    if deficit_flag:
        logger.log_passive(
            "WARN",
            f"[INTEGRITY-BUDGET] Vault '{vault.name}' integrity verification hit budget deficit for "
            f"{streak} consecutive passes "
            f"(achieved={format_bytes(pass_verified_bytes)}, required={format_bytes(round(delta_credit))}).",
            key="INTEGRITY-BUDGET",
        )

    final_metrics = db.get_integrity_metrics(
        now_ts=now_ts, verify_deadline_seconds=verify_deadline
    )
    if final_metrics.overdue_files > 0:
        logger.log_passive(
            "WARN",
            f"[INTEGRITY-OVERDUE] Vault '{vault.name}' has {final_metrics.overdue_files} file(s) "
            f"overdue past {verify_deadline}s verification deadline.",
            key="INTEGRITY-OVERDUE",
        )


# ---------------------------------------------------------------------------
# Plan & Simulation Printing
# ---------------------------------------------------------------------------


def _vault_open_conflict_count(vault_name: str) -> int:
    """Return count of unresolved replica conflicts for vault_name without creating DB files."""
    db_path = get_state_dir() / "vaults" / f"{vault_name}.db"
    if not db_path.is_file():
        return 0
    try:
        with VaultStateDB(vault_name, readonly=True) as db:
            return db.count_open_conflicts()
    except (OSError, sqlite3.Error, ValueError):
        return 0


def _db_health_to_dict(health: DbHealthStatus) -> dict[str, object]:
    return {
        "status": health.status,
        "db_path": health.db_path,
        "size_bytes": health.size_bytes,
        "schema_version": health.schema_version,
        "journal_mode": health.journal_mode,
        "sync_mode": health.sync_mode,
        "manifest_rows": health.manifest_rows,
        "dir_cache_rows": health.dir_cache_rows,
        "conflict_rows": health.conflict_rows,
        "detail": health.detail,
    }


def _integrity_summary_to_dict(
    vault: VaultConfig,
    summary: IntegrityHealthSummary | None,
) -> dict[str, object]:
    out: dict[str, object] = {
        "active": vault.integrity_active,
        "enabled": vault.integrity.enabled.value,
        "verify_deadline_seconds": vault.integrity.verify_deadline_seconds,
        "auto_repair": vault.integrity.auto_repair,
    }
    if summary is None:
        return out
    out.update(
        {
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
    )
    return out


def _vault_plan_health(
    vault: VaultConfig,
    now_ts: float,
) -> tuple[DbHealthStatus, int, IntegrityHealthSummary | None, list[str]]:
    """Inspect DB health, open conflicts, and integrity pacing warnings for plan/status output."""
    health = VaultStateDB.inspect_db_health(vault.name, state_dir=get_state_dir())
    open_conflicts = 0
    integrity: IntegrityHealthSummary | None = None
    warnings: list[str] = []

    if health.status == "corrupt":
        warnings.append(
            f"[DB-ERROR] Vault '{vault.name}' SQLite database is corrupt ({health.detail}). "
            f"Run: pelago db repair {vault.name}"
        )
    elif health.status == "ok":
        try:
            with VaultStateDB(vault.name, readonly=True) as db:
                open_conflicts = db.count_open_conflicts()
                if vault.integrity_active:
                    integrity = db.get_integrity_metrics(
                        now_ts=now_ts,
                        verify_deadline_seconds=int(vault.integrity.verify_deadline_seconds),
                    )
        except sqlite3.DatabaseError as exc:
            health = replace(health, status="corrupt", detail=str(exc))
            warnings.append(
                f"[DB-ERROR] Vault '{vault.name}' SQLite database is corrupt ({exc}). "
                f"Run: pelago db repair {vault.name}"
            )
        except (OSError, ValueError):
            pass

    if integrity is not None:
        if integrity.overdue_files > 0:
            warnings.append(
                f"[INTEGRITY-OVERDUE] Vault '{vault.name}' has {integrity.overdue_files} file(s) "
                f"overdue past {vault.integrity.verify_deadline_seconds}s verification deadline."
            )
        if integrity.budget_deficit:
            warnings.append(
                f"[INTEGRITY-BUDGET] Vault '{vault.name}' integrity verification hit budget deficit "
                f"for {integrity.budget_deficit_streak} consecutive pass(es)."
            )
    return health, open_conflicts, integrity, warnings


def _format_integrity_summary_line(
    vault: VaultConfig,
    summary: IntegrityHealthSummary | None,
) -> str:
    if not vault.integrity_active:
        return f"Integrity            : disabled (enabled={vault.integrity.enabled.value})"
    if summary is None:
        return (
            f"Integrity            : active (deadline={vault.integrity.verify_deadline_seconds}s, "
            "no state DB metrics yet)"
        )
    if summary.tracked_files > 0:
        base_pct = (summary.baselined_files * 100.0) / summary.tracked_files
        ver_pct = (summary.verified_within_deadline * 100.0) / summary.tracked_files
    else:
        base_pct = 100.0
        ver_pct = 100.0
    age_s = int(summary.oldest_unverified_age_seconds)
    return (
        f"Integrity            : active (baselined={summary.baselined_files}/{summary.tracked_files} "
        f"[{base_pct:.1f}%], verified_in_deadline={summary.verified_within_deadline}/{summary.tracked_files} "
        f"[{ver_pct:.1f}%], overdue={summary.overdue_files}, oldest_age={age_s}s)"
    )


def _format_human_plan(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
) -> str:
    health, open_conflicts, integrity_sum, health_warnings = _vault_plan_health(
        vault, float(backend.now())
    )
    rw = active_rw_branches(vault, snapshot)
    if len(rw) < 2:
        early_lines = [f"Fewer than 2 active RW branches in {vault.mount}; nothing to balance."]
        early_lines.append(_format_integrity_summary_line(vault, integrity_sum))
        if health.status == "corrupt":
            early_lines.append(
                f"State DB             : [DB-ERROR] corrupt ({health.detail}; "
                f"run 'pelago db repair {vault.name}')"
            )
        if open_conflicts > 0:
            early_lines.append(
                f"[CONFLICTS] {open_conflicts} open conflict(s) in .pelago-conflicts/ "
                f"(run 'pelago conflicts list {vault.name}')"
            )
        early_lines.extend(health_warnings)
        return safe_display("\n".join(early_lines))

    role = resolve_vault_role(vault, pool_vaults)
    plan = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
    splits = find_split_units(vault, snapshot)
    rep_sum = analyze_replicas(vault, snapshot) if vault.storage.replication > 1 else None

    ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    nc = [b for b in snapshot.vault_branches.get(vault.name, ()) if b.is_cordoned]
    drained = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if (b.is_drained or b.is_removing) and not b.is_staging and not b.is_seed
    ]
    seed_missing = any(not backend.is_dir(s.path) for s in vault.mirrors.seeds)
    rules_desc = (
        " ".join(f"{p}:{d}" for p, d in vault.colocate.rules) if vault.colocate.rules else "none"
    )
    policy = derive_create_policy(vault)

    lines: list[str] = [
        f"=== Pelago Balance Plan: {vault.name} ({vault.mount}) ===",
        (
            f"Balance strategy     : {vault.storage.balance_strategy.value} "
            f"(cache: {vault.storage.cache_mode.value}, policy: {policy})"
        ),
        (
            f"Priority / Scope     : priority={vault.rebalance.priority}, "
            f"scope={vault.rebalance.scope.value} -> {role.effective_scope} "
            f"(pool primary: {role.primary_vault} [{role.primary_strategy.value}])"
        ),
        f"Split-level policy   : depth={vault.colocate.depth} (rules: {rules_desc})",
    ]
    if vault.storage.replication > 1:
        assert rep_sum is not None
        lines.append(
            f"Replication          : {vault.storage.replication} "
            f"(effective: {rep_sum.target_replicas} across {len(rw)} RW + {len(ro)} RO branch(es))"
        )
    elif vault.storage.replication == 0:
        lines.append("Replication          : 0 (ephemeral; drain skipped)")
    elif vault.storage.replication < 0:
        lines.append(
            f"Replication          : {vault.storage.replication} "
            "(ephemeral & reapable for REPLICATION>=1 vaults)"
        )
    else:
        lines.append("Replication          : 1 (disabled)")

    lines.append(_format_integrity_summary_line(vault, integrity_sum))
    if health.status == "corrupt":
        lines.append(
            f"State DB             : [DB-ERROR] corrupt ({health.detail}; "
            f"run 'pelago db repair {vault.name}')"
        )
    for w_msg in health_warnings:
        if not w_msg.startswith("[DB-ERROR]"):
            lines.append(f"WARNING              : {w_msg}")

    if nc:
        lines.append(
            f"Cordoned (=NC)       : {' '.join(b.path for b in nc)} "
            "(no new writes; excluded from replica count)"
        )
    if drained:
        lines.append(
            f"Draining (=RO)       : {' '.join(b.path for b in drained)} "
            "(evacuating units to healthy RW branches)"
        )
    if ro:
        lines.append(
            f"RO members           : {' '.join(b.path for b in ro)} "
            "(read-only; protected from writes/deletes)"
        )
        if vault.storage.replication == 1:
            lines.append(
                "RO replication note  : REPLICATION=1; RO member units stay on RO only "
                "unless REPLICATION > 1"
            )
    if seed_missing:
        lines.append(
            "WARNING              : One or more configured SEED_PATHS paths are missing/unmounted!"
        )
    if open_conflicts > 0:
        lines.append(
            f"Conflicts            : [CONFLICTS] {open_conflicts} open conflict(s) in "
            f".pelago-conflicts/ (run 'pelago conflicts list {vault.name}')"
        )
    for m in vault.resolved_mirrors:
        st = _verify_mirror_target(m, backend)
        tags = [m.scope, f"mode={m.mode.value}"]
        if m.transient:
            tags.append("transient")
        if m.include:
            tags.append(f"include={'|'.join(m.include)}")
        lines.append(f"Mirror path          : {m.path} [{st}; {', '.join(tags)}]")
    if vault.resolved_staging:
        st_paths = " ".join(s.path for s in vault.resolved_staging)
        lines.append(
            f"Staging tier         : {st_paths} "
            f"(high-water={vault.staging.high_water_pct}%, create={policy})"
        )

    lines.append(f"Configured threshold : {format_bytes(plan.threshold_bytes)}")
    if vault.storage.balance_strategy == BalanceStrategy.PACK:
        lines.append("Current spread       : n/a (fill-first pack mode)")
    else:
        lines.append(f"Current spread       : {format_bytes(plan.spread_bytes)}")
    lines.append("")

    for t in plan.targets:
        used_pct = (
            f"{((t.total_bytes - t.avail_bytes) * 100.0) / t.total_bytes:.1f}%"
            if t.total_bytes > 0
            else "0.0%"
        )
        if t.action == "pack":
            act_str = "pack (fill-first)"
        elif t.action == "shed":
            act_str = f"shed +{format_bytes(t.delta_bytes)}"
        elif t.action == "receive":
            act_str = f"receive -{format_bytes(-t.delta_bytes)}"
        else:
            act_str = "at equilibrium"
        lines.append(
            f"  {t.disk_name:<8} | {format_human_bytes(t.vault_file_bytes):>10} "
            f"({t.vault_file_count:5d} files) | {format_bytes(t.avail_bytes):>12} free / "
            f"{format_bytes(t.total_bytes):>12} total ({used_pct:>5} used) | {act_str}"
        )

    if splits:
        lines.append("")
        lines.append(f"Split co-located units needing consolidation ({len(splits)}):")
        for su in splits:
            lines.append(f"  - {su}")

    if rep_sum is not None and rep_sum.needs_sync:
        lines.append("")
        lines.append(
            f"Replication status (target={rep_sum.target_replicas}): "
            f"under={len(rep_sum.under_replicated)}, over={len(rep_sum.over_replicated)}, "
            f"stale={len(rep_sum.stale_units)}"
        )

    lines.append("")
    if rep_sum is not None and rep_sum.needs_sync:
        lines.append(
            f"State: REPLICATION SYNC NEEDED — {len(rep_sum.under_replicated)} under-replicated, "
            f"{len(rep_sum.over_replicated)} over-replicated, {len(rep_sum.stale_units)} stale unit(s)."
        )
    elif vault.storage.balance_strategy == BalanceStrategy.PACK:
        if splits:
            lines.append(
                f"State: CONSOLIDATION NEEDED — {len(splits)} split unit(s) can be unified onto single drives."
            )
        else:
            lines.append("State: PACKING — fill-first strategy active (equalization disabled).")
    elif plan.spread_bytes > plan.threshold_bytes:
        lines.append(
            f"State: IMBALANCED — spread={format_bytes(plan.spread_bytes)} "
            f"(> {format_bytes(plan.threshold_bytes)}) to reach "
            f"{vault.storage.balance_strategy.value} equilibrium."
        )
    elif splits:
        lines.append(
            f"State: CONSOLIDATION NEEDED — {len(splits)} split unit(s) can be unified onto single drives."
        )
    else:
        lines.append(
            f"State: BALANCED — incoming writes to {vault.mount} follow "
            f"{vault.storage.balance_strategy.value} distribution."
        )

    return safe_display("\n".join(lines))


def _print_sim_summary(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    counters: _SimCounters,
    *,
    incoming_size: int,
) -> None:
    role = resolve_vault_role(vault, pool_vaults)
    reason_suffix = f" ({role.conflict_reason})" if role.conflict_reason else ""
    print()
    print(f"=== Simulation Summary ({vault.name}) ===")
    print(f"  Effective scope        : {role.effective_scope}{reason_suffix}")
    print(
        f"  Projected copies/moves : {counters.copy_count} unit(s) "
        f"({format_bytes(counters.copy_bytes)})"
    )
    print(
        f"  Projected removals     : {counters.delete_count} unit(s) "
        f"({format_bytes(counters.delete_bytes)})"
    )
    if counters.reap_count > 0 or incoming_size > 0:
        print(
            f"  Projected reaps (-1)   : {counters.reap_count} unit(s) "
            f"({format_bytes(counters.reap_bytes)})"
        )
    if (
        vault.resolved_mirrors
        or counters.mirror_copy_count > 0
        or counters.mirror_delete_count > 0
        or counters.mirror_archive_count > 0
    ):
        print(
            f"  Projected mirror syncs : {counters.mirror_copy_count} unit(s) "
            f"({format_bytes(counters.mirror_copy_bytes)})"
        )
        print(
            f"  Projected mirror prunes: {counters.mirror_delete_count} unit(s) "
            f"({format_bytes(counters.mirror_delete_bytes)})"
        )
        if counters.mirror_archive_count > 0:
            print(
                f"  Projected archives     : {counters.mirror_archive_count} unit(s) "
                f"({format_bytes(counters.mirror_archive_bytes)})"
            )
    if (
        vault.resolved_staging
        or counters.stage_flush_count > 0
        or counters.stage_sync_count > 0
        or counters.stage_evict_count > 0
        or counters.stage_backfill_count > 0
    ):
        print(
            f"  Projected stage flushes: {counters.stage_flush_count} unit(s) "
            f"({format_bytes(counters.stage_flush_bytes)})"
        )
        if counters.stage_sync_count > 0 or vault.warm_retention_active:
            print(
                f"  Projected stage syncs  : {counters.stage_sync_count} file(s) "
                f"({format_bytes(counters.stage_sync_bytes)})"
            )
            print(
                f"  Projected stage evicts : {counters.stage_evict_count} file(s) "
                f"({format_bytes(counters.stage_evict_bytes)})"
            )
        if counters.stage_backfill_count > 0 or vault.staging.warm_max_age_seconds > 0:
            print(
                f"  Projected stage bf     : {counters.stage_backfill_count} file(s) "
                f"({format_bytes(counters.stage_backfill_bytes)})"
            )

    rw = active_rw_branches(vault, snapshot)
    if rw:
        print("  Projected RW drive free space:")
        for br in rw:
            pct = (
                ((br.total_bytes - br.avail_bytes) * 100) // br.total_bytes
                if br.total_bytes > 0
                else 0
            )
            print(
                f"    {br.disk_name:<10} {format_bytes(br.avail_bytes)} free of "
                f"{format_bytes(br.total_bytes)} ({pct}% used)"
            )


# ---------------------------------------------------------------------------
# Shared Vault Stage Pipeline + Pool/Vault Entrypoints
# ---------------------------------------------------------------------------


def _run_vault_core_stages(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    priv_mgr: PrivilegeManager,
    db: VaultStateDB | None,
    logger: _VaultLogger,
    counters: _SimCounters,
    *,
    simulate: bool,
    sync_dirs_only: bool,
    force_prune: bool,
    incoming_size: int,
    once: bool,
    is_pool_pass: bool,
    preempt_deferred: set[str] | None = None,
    yield_cb: Callable[[str], None] | None = None,
    full_scan: bool = False,
) -> tuple[int, PoolConfig | None]:
    """Execute stages 2..6 for one vault against shared PoolSnapshot."""
    _run_crash_recovery(vault, snapshot, backend, db, logger, counters, simulate=simulate)

    _sync_spanning_dirs(vault, snapshot, simulate=simulate)
    if sync_dirs_only:
        if simulate:
            rw_cnt = len(active_rw_branches(vault, snapshot))
            logger.log(f"Would mirror spanning parent directories across {rw_cnt} active RW branch(es).")
        return 0, vault.pool_config

    core_modified_units: set[str] = set()
    v_branches = snapshot.vault_branches.get(vault.name, ())
    rw_cnt = sum(1 for b in v_branches if b.mode == "RW" and not b.is_staging and not b.is_seed and not b.is_cordoned and not b.is_drained and not b.is_removing)
    ro_cnt = sum(1 for b in v_branches if b.mode == "RO" and not b.is_staging and not b.is_drained and not b.is_removing)
    nc_cnt = sum(1 for b in v_branches if b.is_cordoned)
    dr_cnt = sum(1 for b in v_branches if (b.is_drained or b.is_removing) and not b.is_staging)
    total_targets = (
        rw_cnt + ro_cnt + nc_cnt + dr_cnt + len(vault.resolved_mirrors) + len(vault.resolved_staging)
    )
    if total_targets < 2 and incoming_size <= 0 and not (
        vault.pool_config and any(d.state == DiskState.REMOVING for d in vault.pool_config.disks)
    ):
        if vault.storage.replication in (0, 1) and vault.integrity_active and not simulate and db is not None:
            _sync_single_copy_manifest(
                vault,
                snapshot,
                backend,
                db,
                full_scan=full_scan,
                modified_units=core_modified_units,
            )
        return 0, vault.pool_config

    if not _consolidate_split_units(
        vault,
        pool_vaults,
        snapshot,
        backend,
        priv_mgr,
        db,
        logger,
        counters,
        simulate=simulate,
        modified_units=core_modified_units,
    ):
        return 1, vault.pool_config

    _enforce_min_free_headroom(
        vault, pool_vaults, snapshot, backend, priv_mgr, logger, counters, simulate=simulate
    )
    if simulate and incoming_size > 0:
        _sim_incoming_write(
            vault, pool_vaults, snapshot, incoming_size, backend, priv_mgr, logger, counters
        )

    scheduler = SpindleScheduler(
        max_workers=_effective_parallel_limit(vault),
        priv_mgr=priv_mgr,
        backend=backend,
        install_signal_handlers=not simulate,
    )

    def _preempt_cb() -> bool:
        if not _can_preempt(vault, backend, simulate=simulate):
            return False
        eligible_sibs = [
            s for s in pool_vaults if preempt_deferred is None or s.name not in preempt_deferred
        ]
        cur_prio = effective_priority(vault)
        higher_sibs = [
            s
            for s in eligible_sibs
            if s.name != vault.name
            and s.pool == vault.pool
            and s.rebalance.enabled
            and effective_priority(s) > cur_prio
        ]
        unbacked = _find_unbacked_warm_vaults(higher_sibs, snapshot, backend, priv_mgr=None)
        dec = check_preemption(
            vault,
            eligible_sibs,
            snapshot,
            now_epoch=backend.now(),
            unbacked_warm_vaults=unbacked,
        )
        return dec.preempt

    if vault.storage.replication > 1 and not _sync_replicas(
        vault,
        pool_vaults,
        snapshot,
        backend,
        priv_mgr,
        scheduler,
        db,
        logger,
        counters,
        simulate=simulate,
        preempt_cb=_preempt_cb if _can_preempt(vault, backend, simulate=simulate) else None,
        full_scan=full_scan,
    ):
        return 1, vault.pool_config

    if not _drain_branches(
        vault,
        pool_vaults,
        snapshot,
        backend,
        priv_mgr,
        scheduler,
        db,
        logger,
        counters,
        simulate=simulate,
        preempt_cb=_preempt_cb if _can_preempt(vault, backend, simulate=simulate) else None,
        modified_units=core_modified_units,
    ):
        return 1, vault.pool_config

    if not _run_unified_staging(
        vault,
        pool_vaults,
        snapshot,
        backend,
        priv_mgr,
        scheduler,
        db,
        logger,
        counters,
        simulate=simulate,
        preempt_cb=_preempt_cb if _can_preempt(vault, backend, simulate=simulate) else None,
        modified_units=core_modified_units,
    ):
        return 1, vault.pool_config

    updated_pool = _evaluate_removing_disks(
        vault,
        vault.pool_config,
        pool_vaults,
        snapshot,
        backend,
        priv_mgr,
        logger,
        simulate=simulate,
        is_pool_pass=is_pool_pass,
    )

    if not _run_equalizer_waves(
        vault,
        pool_vaults,
        snapshot,
        backend,
        scheduler,
        db,
        logger,
        counters,
        simulate=simulate,
        once=once,
        preempt_cb=_preempt_cb if _can_preempt(vault, backend, simulate=simulate) else None,
        yield_cb=yield_cb,
        modified_units=core_modified_units,
    ):
        return 1, updated_pool

    _run_stage_backfill(
        vault,
        pool_vaults,
        snapshot,
        backend,
        scheduler,
        db,
        logger,
        counters,
        simulate=simulate,
        preempt_cb=_preempt_cb if _can_preempt(vault, backend, simulate=simulate) else None,
    )

    if vault.storage.replication in (0, 1) and vault.integrity_active and not simulate and db is not None:
        _sync_single_copy_manifest(
            vault,
            snapshot,
            backend,
            db,
            full_scan=full_scan,
            modified_units=core_modified_units,
        )

    return 0, updated_pool


def _pool_sort_key(vault: VaultConfig) -> tuple[int, int, str]:
    repl = vault.storage.replication
    if repl > 1:
        tier = 0
    elif repl == 1:
        tier = 1
    elif repl == 0:
        tier = 2
    else:
        tier = 3
    return (tier, -vault.rebalance.priority, vault.name)


def reconcile_pool(
    pool_name: str,
    *,
    backend: SystemBackend | None = None,
    simulate: bool = False,
    plan_only: bool = False,
    json_output: bool = False,
    force_prune: bool = False,
    full_scan: bool = False,
) -> int:
    """Reconcile all vaults in pool_name using one pool lock and shared PoolSnapshot."""
    active_backend = _resolve_backend(backend, simulate)
    eff_sim = simulate or active_backend.is_simulate

    try:
        pool_cfg = load_pool_config(pool_name)
    except (ConfigError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    pools_map = {pool_cfg.name: pool_cfg}
    member_names = vaults_in_pool(pool_cfg.name)
    pool_vaults: list[VaultConfig] = []
    for vname in member_names:
        try:
            pool_vaults.append(load_vault_config(vname, pools=pools_map))
        except (ConfigError, OSError) as exc:
            print(f"ERROR loading vault '{vname}': {exc}", file=sys.stderr)
            return 1

    ordered_vaults = sorted(pool_vaults, key=_pool_sort_key)

    if plan_only:
        plan_cache_dbs = _open_dir_cache_dbs(
            ordered_vaults, readonly=True, strict_vaults=set()
        )
        try:
            snapshot = scan_pool_snapshot(
                pool_cfg,
                backend=active_backend,
                vaults=ordered_vaults,
                dir_cache_dbs=plan_cache_dbs,
                full_scan=full_scan,
            )
        finally:
            _close_dir_cache_dbs(plan_cache_dbs)
        if json_output:
            now_plan = float(active_backend.now())
            vault_dicts: list[dict[str, object]] = []
            for v in ordered_vaults:
                v_health, v_conf, v_int, v_warns = _vault_plan_health(v, now_plan)
                vault_dicts.append(
                    {
                        **build_plan_dict(v, snapshot, pool_vaults=ordered_vaults),
                        "open_conflicts": v_conf,
                        "db_health": _db_health_to_dict(v_health),
                        "integrity": _integrity_summary_to_dict(v, v_int),
                        "warnings": v_warns,
                    }
                )
            payload = {
                "pool": pool_cfg.name,
                "vaults": vault_dicts,
            }
            print(json.dumps(_sanitize_json(payload), indent=2))
        else:
            print(f"=== Pelago Pool Balance Plan: {pool_cfg.name} ({len(ordered_vaults)} vault(s)) ===")
            for v in ordered_vaults:
                print()
                print(_format_human_plan(v, ordered_vaults, snapshot, active_backend))
        return 0

    priv_mgr = PrivilegeManager(test_mode=active_backend.is_test_mode)
    pool_lock: FileLock | None = None
    if not eff_sim:
        pool_lock = FileLock(pool_lock_path(pool_cfg.name), blocking=False)
        try:
            pool_lock.acquire()
        except (BlockingIOError, OSError) as exc:
            if isinstance(exc, BlockingIOError) or exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                print(
                    f"[DEFER] Pool '{pool_cfg.name}' is currently being reconciled by another process.",
                    flush=True,
                )
                return 0
            raise

    mirror_queue: list[tuple[VaultConfig, _VaultLogger, _SimCounters]] = []
    rc = 0
    corrupt_vaults: dict[str, str] = {}
    corrupt_logged: set[str] = set()
    checked_ok: set[str] = set()

    try:
        active_mounted = [
            v
            for v in ordered_vaults
            if v.rebalance.enabled and _is_vault_mounted(v, active_backend)
        ]
        if not eff_sim:
            for v in active_mounted:
                try:
                    _prepare_user_paths(v, active_backend)
                except sqlite3.DatabaseError as exc:
                    corrupt_vaults[v.name] = str(exc)
                    _emit_db_corruption_error(
                        v.name, exc, backend=active_backend, logged_set=corrupt_logged
                    )

        strict_names = {v.name for v in active_mounted}
        scan_candidates = [v for v in ordered_vaults if v.name not in corrupt_vaults]
        dir_cache_dbs = _open_dir_cache_dbs(
            scan_candidates,
            readonly=eff_sim,
            priv_mgr=None if eff_sim else priv_mgr,
            checked_ok=checked_ok,
            corrupt_vaults=corrupt_vaults,
            strict_vaults=strict_names,
        )
        try:
            snapshot = scan_pool_snapshot(
                pool_cfg,
                backend=active_backend,
                vaults=ordered_vaults,
                dir_cache_dbs=dir_cache_dbs,
                full_scan=full_scan,
            )
        finally:
            _close_dir_cache_dbs(dir_cache_dbs)

        preempt_seen: set[str] = set()
        vault_contexts: list[tuple[VaultConfig, _VaultLogger, _SimCounters]] = []

        for v in ordered_vaults:
            if not v.rebalance.enabled:
                continue
            if not _is_vault_mounted(v, active_backend):
                continue
            if v.name in corrupt_vaults:
                _emit_db_corruption_error(
                    v.name,
                    corrupt_vaults[v.name],
                    backend=active_backend,
                    logged_set=corrupt_logged,
                )
                rc = 1
                continue

            with priv_mgr.as_user(v.user, v.group):
                v_lock: FileLock | None = None
                if not eff_sim:
                    v_lock = FileLock(vault_lock_path(v.name), blocking=True)
                    v_lock.acquire()
                try:
                    db: VaultStateDB | None = None
                    try:
                        db = _open_checked_vault_db(
                            v,
                            readonly=eff_sim,
                            run_quick_check=(v.name not in checked_ok),
                        )
                        checked_ok.add(v.name)
                        logger = _VaultLogger(v, active_backend, db, simulate=eff_sim)
                        counters = _SimCounters()

                        def _on_yield(
                            phase: str,
                            _v: VaultConfig = v,
                            _l: _VaultLogger = logger,
                            _ordered: Sequence[VaultConfig] = ordered_vaults,
                            _pool_name: str = pool_cfg.name,
                        ) -> None:
                            elig = [s for s in _ordered if s.name not in preempt_seen]
                            unbacked = _find_unbacked_warm_vaults(
                                elig, snapshot, active_backend, priv_mgr=priv_mgr
                            )
                            dec = check_preemption(
                                _v,
                                elig,
                                snapshot,
                                now_epoch=active_backend.now(),
                                unbacked_warm_vaults=unbacked,
                            )
                            if dec.preempt and dec.target_vault:
                                preempt_seen.add(dec.target_vault)
                                _l.log(
                                    f"[PREEMPT] Yielding pool '{_pool_name}' ({phase}) "
                                    f"to higher-priority vault '{dec.target_vault}' ({dec.reason})."
                                )

                        v_rc, updated_pool = _run_vault_core_stages(
                            v,
                            ordered_vaults,
                            snapshot,
                            active_backend,
                            priv_mgr,
                            db,
                            logger,
                            counters,
                            simulate=eff_sim,
                            sync_dirs_only=False,
                            force_prune=force_prune,
                            incoming_size=0,
                            once=False,
                            is_pool_pass=True,
                            preempt_deferred=preempt_seen,
                            yield_cb=_on_yield,
                            full_scan=full_scan,
                        )
                        if updated_pool is not None and updated_pool != pool_cfg:
                            pool_cfg = updated_pool
                            ordered_vaults = [
                                replace(ov, pool_config=pool_cfg, disks=pool_cfg.disks)
                                for ov in ordered_vaults
                            ]
                        if v_rc != 0:
                            rc = 1
                        vault_contexts.append((v, logger, counters))
                        mirror_queue.append((v, logger, counters))
                    except sqlite3.DatabaseError as exc:
                        _emit_db_corruption_error(
                            v.name,
                            exc,
                            backend=active_backend,
                            logged_set=corrupt_logged,
                        )
                        rc = 1
                    finally:
                        if db is not None:
                            with suppress(sqlite3.Error, OSError):
                                db.close()
                finally:
                    if v_lock is not None:
                        v_lock.release()

        # Finalize any REMOVING_DISKS strictly single-threaded as root before releasing pool lock
        if any(d.state == DiskState.REMOVING for d in pool_cfg.disks):
            with priv_mgr.as_root():
                rep_v = ordered_vaults[0] if ordered_vaults else None
                if rep_v is not None:
                    rep_logger = (
                        vault_contexts[0][1]
                        if vault_contexts
                        else _VaultLogger(rep_v, active_backend, None, simulate=eff_sim)
                    )
                    updated = _evaluate_removing_disks(
                        rep_v,
                        pool_cfg,
                        ordered_vaults,
                        snapshot,
                        active_backend,
                        priv_mgr,
                        rep_logger,
                        simulate=eff_sim,
                        is_pool_pass=True,
                    )
                    if updated is not None:
                        pool_cfg = updated
    finally:
        if pool_lock is not None:
            pool_lock.release()

    # Decoupled outbound mirrors and background integrity passes execute AFTER releasing pool_lock
    for v, logger, counters in mirror_queue:
        with priv_mgr.as_user(v.user, v.group):
            v_lock2: FileLock | None = None
            if not eff_sim:
                v_lock2 = FileLock(vault_lock_path(v.name), blocking=True)
                v_lock2.acquire()
            try:
                db2: VaultStateDB | None = None
                try:
                    db2 = _open_checked_vault_db(v, readonly=eff_sim, run_quick_check=False)
                    logger.db = db2
                    _sync_mirrors(
                        v,
                        snapshot,
                        active_backend,
                        db2,
                        logger,
                        counters,
                        simulate=eff_sim,
                        force_prune=force_prune,
                    )
                    if v.integrity_active and not eff_sim:
                        _run_integrity_pass(v, snapshot, active_backend, db2, logger)
                    if eff_sim:
                        _print_sim_summary(v, ordered_vaults, snapshot, counters, incoming_size=0)
                    else:
                        logger.finalize()
                except sqlite3.DatabaseError as exc:
                    _emit_db_corruption_error(
                        v.name,
                        exc,
                        backend=active_backend,
                        logged_set=corrupt_logged,
                    )
                    rc = 1
                finally:
                    logger.db = None
                    if db2 is not None:
                        with suppress(sqlite3.Error, OSError):
                            db2.close()
            finally:
                if v_lock2 is not None:
                    v_lock2.release()

    return rc


def _print_vault_status(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
    *,
    json_output: bool,
) -> int:
    plan_dict = build_plan_dict(vault, snapshot, pool_vaults=pool_vaults)
    health, open_conflicts, integrity_sum, health_warnings = _vault_plan_health(
        vault, float(backend.now())
    )
    transfers: list[ActiveTransfer] = []
    mirrors: list[MirrorStateRecord] = []
    if health.status == "ok":
        try:
            with VaultStateDB(vault.name, readonly=True) as db:
                transfers = db.get_active_transfers(include_stale=False)
                mirrors = db.get_mirror_states()
        except (sqlite3.DatabaseError, OSError, ValueError):
            pass

    if json_output:
        payload = {
            "plan": {**plan_dict, "open_conflicts": open_conflicts},
            "open_conflicts": open_conflicts,
            "db_health": _db_health_to_dict(health),
            "integrity": _integrity_summary_to_dict(vault, integrity_sum),
            "warnings": health_warnings,
            "active_transfers": [
                {
                    "transfer_id": t.transfer_id,
                    "kind": t.kind.value,
                    "src": t.src_label,
                    "dst": t.dst_label,
                    "rel_path": t.rel_path,
                    "total_bytes": t.total_bytes,
                    "bytes_done": t.bytes_done,
                }
                for t in transfers
            ],
            "mirror_states": [
                {"dest": m.dest_path, "status": m.status, "last_ok": m.last_ok}
                for m in mirrors
            ],
        }
        print(json.dumps(_sanitize_json(payload), indent=2))
        return 0

    print(_format_human_plan(vault, pool_vaults, snapshot, backend))
    print()
    print(f"=== Systemd Automation Status ({vault.name}) ===")
    if vault.pool:
        unit_timer = f"pelago-pool-reconcile@{vault.pool}.timer"
        unit_svc = f"pelago-pool-reconcile@{vault.pool}.service"
    else:
        unit_timer = f"pelago-reconcile@{vault.name}.timer"
        unit_svc = f"pelago-reconcile@{vault.name}.service"
    t_en = backend.systemctl(["is-enabled", unit_timer]).stdout.strip() or "unknown"
    t_ac = backend.systemctl(["is-active", unit_timer]).stdout.strip() or "inactive"
    s_ac = backend.systemctl(["is-active", unit_svc]).stdout.strip() or "inactive"
    print(f"  {unit_timer}   : {t_ac} ({t_en})")
    print(f"  {unit_svc} : {s_ac}")
    if transfers:
        print("  Active transfers:")
        for t in transfers:
            pct = (t.bytes_done * 100 // t.total_bytes) if t.total_bytes > 0 else 0
            print(
                f"    [{t.kind.value}] {t.src_label} -> {t.dst_label}: "
                f"{safe_display(t.rel_path)} ({pct}%)"
            )
    log_path = get_log_dir() / f"{vault.name}.log"
    if log_path.is_file():
        print()
        print(f"=== Recent Reconcile Log ({log_path}) ===")
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
        for ln in lines[-12:]:
            print(ln)
    return 0


def reconcile_vault(
    vault_name: str,
    *,
    backend: SystemBackend | None = None,
    simulate: bool = False,
    plan_only: bool = False,
    sync_dirs_only: bool = False,
    mirrors_only: bool = False,
    force_prune: bool = False,
    incoming_size: int = 0,
    json_output: bool = False,
    once: bool = False,
    status_only: bool = False,
    verbose: bool = False,
    full_scan: bool = False,
) -> int:
    """Execute the 8-stage reconciliation pipeline for a single vault."""
    active_backend = _resolve_backend(backend, simulate)
    eff_sim = simulate or active_backend.is_simulate

    try:
        vault = load_vault_config(vault_name or None)
    except (ConfigError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    pool_vaults = _load_pool_vault_list(vault)
    role = resolve_vault_role(vault, pool_vaults)
    if (
        vault.rebalance.scope.value == "pool"
        and role.effective_scope not in ("pool", "pack", "disabled")
    ):
        print(
            f"[WARN] Vault '{vault.name}' requested scope=pool "
            f"({vault.storage.balance_strategy.value}), but was demoted to "
            f"'{role.effective_scope}': {role.conflict_reason}.",
            file=sys.stderr,
        )

    if plan_only or status_only:
        if (
            not active_backend.is_test_mode
            and os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") != "1"
            and not _is_vault_mounted(vault, active_backend)
        ):
            print(f"ERROR: {vault.mount} is not mounted as fuse.mergerfs.", file=sys.stderr)
            return 1
        plan_cache_dbs = _open_dir_cache_dbs(
            pool_vaults if vault.pool else [vault],
            readonly=True,
            strict_vaults=set(),
        )
        try:
            snapshot = _build_snapshot_for_vault(
                vault,
                pool_vaults,
                active_backend,
                dir_cache_dbs=plan_cache_dbs,
                full_scan=full_scan,
            )
        finally:
            _close_dir_cache_dbs(plan_cache_dbs)
        if status_only:
            return _print_vault_status(
                vault, pool_vaults, snapshot, active_backend, json_output=json_output
            )
        if json_output:
            v_health, v_conf, v_int, v_warns = _vault_plan_health(
                vault, float(active_backend.now())
            )
            plan_dict = {
                **build_plan_dict(vault, snapshot, pool_vaults=pool_vaults),
                "open_conflicts": v_conf,
                "db_health": _db_health_to_dict(v_health),
                "integrity": _integrity_summary_to_dict(vault, v_int),
                "warnings": v_warns,
            }
            print(json.dumps(_sanitize_json(plan_dict), indent=2))
        else:
            print(_format_human_plan(vault, pool_vaults, snapshot, active_backend))
        return 0

    if (
        not once
        and not sync_dirs_only
        and not mirrors_only
        and not eff_sim
        and not vault.rebalance.enabled
    ):
        return 0

    if not mirrors_only and not _is_vault_mounted(vault, active_backend):
        return 0

    priv_mgr = PrivilegeManager(test_mode=active_backend.is_test_mode)
    hold_pool_lock = os.environ.get("PELAGO_HOLD_POOL_LOCK") == "1"
    pool_lock: FileLock | None = None
    vault_lock: FileLock | None = None
    db: VaultStateDB | None = None
    corrupt_vaults: dict[str, str] = {}
    corrupt_logged: set[str] = set()
    checked_ok: set[str] = set()

    try:
        if not eff_sim:
            try:
                _prepare_user_paths(vault, active_backend)
            except sqlite3.DatabaseError as exc:
                _emit_db_corruption_error(
                    vault.name,
                    exc,
                    backend=active_backend,
                    logged_set=corrupt_logged,
                )
                return 1

        priv_mgr.drop_to(vault.user, vault.group)

        if not eff_sim and not mirrors_only:
            vault_lock = FileLock(vault_lock_path(vault.name), blocking=hold_pool_lock)
            try:
                vault_lock.acquire()
            except (BlockingIOError, OSError) as exc:
                if isinstance(exc, BlockingIOError) or exc.errno in (
                    errno.EAGAIN,
                    errno.EWOULDBLOCK,
                ):
                    _log_lock_busy(
                        vault,
                        active_backend,
                        f"pelago rebalance ({vault.name}) is already running.",
                    )
                    return 0
                raise

            try:
                with _open_checked_vault_db(vault, readonly=False, run_quick_check=True) as bdb:
                    checked_ok.add(vault.name)
                    bdb.clear_log_silence("busy")
            except sqlite3.DatabaseError as exc:
                _emit_db_corruption_error(
                    vault.name, exc, backend=active_backend, logged_set=corrupt_logged
                )
                return 1

            if vault.pool and not sync_dirs_only and not hold_pool_lock:
                with priv_mgr.as_root():
                    pool_lock = FileLock(pool_lock_path(vault.pool), blocking=False)
                    try:
                        pool_lock.acquire()
                    except (BlockingIOError, OSError) as exc:
                        if isinstance(exc, BlockingIOError) or exc.errno in (
                            errno.EAGAIN,
                            errno.EWOULDBLOCK,
                        ):
                            pool_lock = None
                            try:
                                with _open_checked_vault_db(
                                    vault,
                                    readonly=False,
                                    run_quick_check=(vault.name not in checked_ok),
                                ) as ddb:
                                    dlog = _VaultLogger(
                                        vault,
                                        active_backend,
                                        ddb,
                                        simulate=False,
                                        verbose=verbose,
                                    )
                                    dlog.log_passive(
                                        "DEFER",
                                        f"[DEFER] Pool '{vault.pool}' is currently being rebalanced "
                                        f"by another vault; deferring '{vault.name}' to next pass.",
                                        key=f"DEFER:{vault.pool}",
                                    )
                                    dlog.finalize()
                            except sqlite3.DatabaseError as db_exc:
                                _emit_db_corruption_error(
                                    vault.name,
                                    db_exc,
                                    backend=active_backend,
                                    logged_set=corrupt_logged,
                                )
                                return 1
                            return 0
                        raise

        snap_vaults = pool_vaults if vault.pool else [vault]
        dir_cache_dbs = _open_dir_cache_dbs(
            snap_vaults,
            readonly=eff_sim,
            checked_ok=checked_ok,
            corrupt_vaults=corrupt_vaults,
            strict_vaults={vault.name},
        )
        try:
            if vault.name in corrupt_vaults:
                _emit_db_corruption_error(
                    vault.name,
                    corrupt_vaults[vault.name],
                    backend=active_backend,
                    logged_set=corrupt_logged,
                )
                return 1
            snapshot = _build_snapshot_for_vault(
                vault,
                pool_vaults,
                active_backend,
                dir_cache_dbs=dir_cache_dbs,
                full_scan=full_scan,
            )
        finally:
            _close_dir_cache_dbs(dir_cache_dbs)

        try:
            db = _open_checked_vault_db(
                vault,
                readonly=eff_sim,
                run_quick_check=(vault.name not in checked_ok),
            )
            checked_ok.add(vault.name)
            logger = _VaultLogger(vault, active_backend, db, simulate=eff_sim, verbose=verbose)
            counters = _SimCounters()

            preempt_deferred: set[str] = set()

            def _yield_to_higher_priority(phase: str) -> None:
                if not _can_preempt(vault, active_backend, simulate=eff_sim) or once:
                    return
                while True:
                    eligible = [
                        s
                        for s in pool_vaults
                        if s.name != vault.name and s.name not in preempt_deferred
                    ]
                    unbacked = _find_unbacked_warm_vaults(
                        eligible, snapshot, active_backend, priv_mgr=priv_mgr
                    )
                    dec = check_preemption(
                        vault,
                        eligible,
                        snapshot,
                        now_epoch=active_backend.now(),
                        unbacked_warm_vaults=unbacked,
                    )
                    if not dec.preempt or not dec.target_vault:
                        break
                    sib = next((s for s in pool_vaults if s.name == dec.target_vault), None)
                    if sib is None:
                        break
                    logger.log(
                        f"[PREEMPT] Yielding pool '{vault.pool}' ({phase}) "
                        f"to higher-priority vault '{sib.name}' ({dec.reason})."
                    )
                    try:
                        with priv_mgr.as_root():
                            if not eff_sim:
                                _prepare_user_paths(sib, active_backend)
                            with (
                                priv_mgr.as_user(sib.user, sib.group),
                                FileLock(vault_lock_path(sib.name), blocking=True),
                                _open_checked_vault_db(
                                    sib, readonly=False, run_quick_check=True
                                ) as sdb,
                            ):
                                s_logger = _VaultLogger(sib, active_backend, sdb, simulate=False)
                                s_counters = _SimCounters()
                                _run_vault_core_stages(
                                    sib,
                                    pool_vaults,
                                    snapshot,
                                    active_backend,
                                    priv_mgr,
                                    sdb,
                                    s_logger,
                                    s_counters,
                                    simulate=False,
                                    sync_dirs_only=False,
                                    force_prune=force_prune,
                                    incoming_size=0,
                                    once=False,
                                    is_pool_pass=False,
                                )
                                s_logger.finalize()
                    except sqlite3.DatabaseError as sib_exc:
                        _emit_db_corruption_error(
                            sib.name,
                            sib_exc,
                            backend=active_backend,
                            logged_set=corrupt_logged,
                        )
                        preempt_deferred.add(sib.name)
                        continue
                    sib_unbacked = _find_unbacked_warm_vaults(
                        [sib], snapshot, active_backend, priv_mgr=priv_mgr
                    )
                    rem_dec = check_preemption(
                        vault,
                        [sib],
                        snapshot,
                        now_epoch=active_backend.now(),
                        unbacked_warm_vaults=sib_unbacked,
                    )
                    if rem_dec.preempt:
                        preempt_deferred.add(sib.name)

            if not mirrors_only:
                if not eff_sim and not once and not sync_dirs_only:
                    _yield_to_higher_priority("preflight")

                rc, _ = _run_vault_core_stages(
                    vault,
                    pool_vaults,
                    snapshot,
                    active_backend,
                    priv_mgr,
                    db,
                    logger,
                    counters,
                    simulate=eff_sim,
                    sync_dirs_only=sync_dirs_only,
                    force_prune=force_prune,
                    incoming_size=incoming_size,
                    once=once,
                    is_pool_pass=False,
                    preempt_deferred=preempt_deferred,
                    yield_cb=_yield_to_higher_priority,
                    full_scan=full_scan,
                )
                if rc != 0:
                    return rc
                if sync_dirs_only:
                    if eff_sim:
                        _print_sim_summary(
                            vault, pool_vaults, snapshot, counters, incoming_size=incoming_size
                        )
                    else:
                        logger.finalize()
                    return 0

            # Release pool_lock before running decoupled outbound mirrors & integrity pass
            if pool_lock is not None:
                pool_lock.release()
                pool_lock = None

            if mirrors_only or not hold_pool_lock:
                _sync_mirrors(
                    vault,
                    snapshot,
                    active_backend,
                    db,
                    logger,
                    counters,
                    simulate=eff_sim,
                    force_prune=force_prune,
                )

            if (
                vault.integrity_active
                and not eff_sim
                and not sync_dirs_only
                and not mirrors_only
                and not hold_pool_lock
            ):
                _run_integrity_pass(vault, snapshot, active_backend, db, logger)

            if eff_sim:
                _print_sim_summary(
                    vault, pool_vaults, snapshot, counters, incoming_size=incoming_size
                )
            elif mirrors_only:
                logger.flush_raw_passive()
            else:
                logger.finalize()

            # Post-pass sibling chaining for pools when invoked via single-vault rebalance
            if (
                not mirrors_only
                and not eff_sim
                and not once
                and not hold_pool_lock
                and os.environ.get("PELAGO_CHAINED_PASS") != "1"
                and vault.pool
                and (
                    not active_backend.is_test_mode
                    or os.environ.get("PELAGO_TEST_PREEMPT") == "1"
                )
            ):
                sentinel_vault = replace(
                    vault,
                    storage=replace(vault.storage, replication=-1),
                    rebalance=replace(vault.rebalance, priority=-1),
                )
                siblings_desc = sorted(
                    (s for s in pool_vaults if s.name != vault.name and s.rebalance.enabled),
                    key=lambda s: (-effective_priority(s), s.name),
                )
                sib_unbacked_all = _find_unbacked_warm_vaults(
                    siblings_desc, snapshot, active_backend, priv_mgr=priv_mgr
                )
                for sib in siblings_desc:
                    dec = check_preemption(
                        sentinel_vault,
                        [sib],
                        snapshot,
                        now_epoch=active_backend.now(),
                        check_rebalance=False,
                        unbacked_warm_vaults=sib_unbacked_all,
                    )
                    if dec.preempt and dec.target_vault == sib.name:
                        try:
                            with priv_mgr.as_root():
                                if not eff_sim:
                                    _prepare_user_paths(sib, active_backend)
                                chain_pool_lock: FileLock | None = None
                                try:
                                    chain_pool_lock = FileLock(
                                        pool_lock_path(vault.pool), blocking=False
                                    )
                                    chain_pool_lock.acquire()
                                except (BlockingIOError, OSError) as exc:
                                    if isinstance(exc, BlockingIOError) or exc.errno in (
                                        errno.EAGAIN,
                                        errno.EWOULDBLOCK,
                                    ):
                                        chain_pool_lock = None
                                        break
                                    raise
                                try:
                                    with (
                                        priv_mgr.as_user(sib.user, sib.group),
                                        FileLock(vault_lock_path(sib.name), blocking=True),
                                        _open_checked_vault_db(
                                            sib, readonly=False, run_quick_check=True
                                        ) as sdb,
                                    ):
                                        s_logger = _VaultLogger(
                                            sib, active_backend, sdb, simulate=False
                                        )
                                        _run_vault_core_stages(
                                            sib,
                                            pool_vaults,
                                            snapshot,
                                            active_backend,
                                            priv_mgr,
                                            sdb,
                                            s_logger,
                                            _SimCounters(),
                                            simulate=False,
                                            sync_dirs_only=False,
                                            force_prune=force_prune,
                                            incoming_size=0,
                                            once=False,
                                            is_pool_pass=False,
                                        )
                                        s_logger.finalize()
                                finally:
                                    if chain_pool_lock is not None:
                                        chain_pool_lock.release()
                        except sqlite3.DatabaseError as sib_exc:
                            _emit_db_corruption_error(
                                sib.name,
                                sib_exc,
                                backend=active_backend,
                                logged_set=corrupt_logged,
                            )
            return 0
        except sqlite3.DatabaseError as exc:
            _emit_db_corruption_error(
                vault.name, exc, backend=active_backend, logged_set=corrupt_logged
            )
            return 1
    finally:
        if db is not None:
            with suppress(sqlite3.Error, OSError):
                db.close()
        if pool_lock is not None:
            pool_lock.release()
        if vault_lock is not None:
            vault_lock.release()
        priv_mgr.restore_root()


def _rebalance_usage() -> str:
    return (
        "Usage: pelago rebalance [<vault> | --pool <pool>] "
        "[--plan | --status | --once | --sync-dirs | --mirrors-only [--force-prune] "
        "| --full-scan | --simulate | --json | --incoming-size <size> | --verbose | --help]"
    )


def run_rebalance_cli(
    argv: list[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
) -> int:
    """CLI entrypoint for `pelago rebalance` and `pelago reconcile`."""
    vault_arg = vault_name or ""
    pool_arg = ""
    plan_only = False
    status_only = False
    once = False
    sync_dirs_only = False
    mirrors_only = False
    force_prune = False
    verbose = False
    full_scan = False
    incoming_size = 0
    eff_sim = simulate
    eff_json = json_output

    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-h", "--help"):
            print(_rebalance_usage())
            return 0
        if arg == "--plan":
            plan_only = True
        elif arg == "--status":
            status_only = True
        elif arg == "--once":
            once = True
        elif arg in ("--sync-dirs", "--sync-dirs-only"):
            sync_dirs_only = True
        elif arg == "--mirrors-only":
            mirrors_only = True
        elif arg == "--force-prune":
            force_prune = True
        elif arg == "--full-scan":
            full_scan = True
        elif arg in ("--simulate", "--dry-run"):
            eff_sim = True
        elif arg == "--json":
            eff_json = True
        elif arg == "--verbose":
            verbose = True
        elif arg in ("-v", "--vault"):
            if i + 1 >= len(argv) or not argv[i + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            i += 1
            vault_arg = argv[i]
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
        elif arg in ("--pool", "-p"):
            if i + 1 >= len(argv) or not argv[i + 1]:
                print(f"ERROR: Option '{arg}' requires a pool name.", file=sys.stderr)
                return 1
            i += 1
            pool_arg = argv[i]
        elif arg.startswith("--pool="):
            pool_arg = arg.split("=", 1)[1]
            if not pool_arg:
                print("ERROR: Option '--pool=' requires a pool name.", file=sys.stderr)
                return 1
        elif arg == "--incoming-size":
            if i + 1 >= len(argv) or not argv[i + 1]:
                print("ERROR: Option '--incoming-size' requires a size.", file=sys.stderr)
                return 1
            i += 1
            try:
                incoming_size = parse_size(argv[i])
            except (TypeError, ValueError):
                print(
                    f"ERROR: Invalid --incoming-size '{argv[i]}' (expected e.g. 500G, 2T).",
                    file=sys.stderr,
                )
                return 1
        elif arg.startswith("--incoming-size="):
            raw_sz = arg.split("=", 1)[1]
            try:
                incoming_size = parse_size(raw_sz)
            except (TypeError, ValueError):
                print(
                    f"ERROR: Invalid --incoming-size '{raw_sz}' (expected e.g. 500G, 2T).",
                    file=sys.stderr,
                )
                return 1
        elif arg.startswith("-"):
            print(f"Unknown option for rebalance: {arg}", file=sys.stderr)
            print(_rebalance_usage(), file=sys.stderr)
            return 1
        else:
            if not vault_arg:
                vault_arg = arg
            else:
                print(f"Unexpected argument: {arg}", file=sys.stderr)
                print(_rebalance_usage(), file=sys.stderr)
                return 1
        i += 1

    if pool_arg and vault_arg:
        print("ERROR: Cannot combine --pool with a vault target.", file=sys.stderr)
        return 1

    if pool_arg:
        return reconcile_pool(
            pool_arg,
            simulate=eff_sim,
            plan_only=plan_only,
            json_output=eff_json,
            force_prune=force_prune,
            full_scan=full_scan,
        )

    return reconcile_vault(
        vault_arg,
        simulate=eff_sim,
        plan_only=plan_only,
        sync_dirs_only=sync_dirs_only,
        mirrors_only=mirrors_only,
        force_prune=force_prune,
        incoming_size=incoming_size,
        json_output=eff_json,
        once=once,
        status_only=status_only,
        verbose=verbose,
        full_scan=full_scan,
    )


# ---------------------------------------------------------------------------
# BLAKE2b Bit-Rot Scrubbing & Self-Healing
# ---------------------------------------------------------------------------


def _scrub_report_to_dict(report: ScrubReport) -> dict[str, object]:
    return {
        "vault": report.vault,
        "files_checked": report.files_checked,
        "bytes_hashed": report.bytes_hashed,
        "seeded_count": report.seeded_count,
        "corrupt_count": report.corrupt_count,
        "repaired_count": report.repaired_count,
        "mismatch_count": report.mismatch_count,
        "skipped_count": report.skipped_count,
        "elapsed_seconds": round(report.elapsed_seconds, 6),
        "issues": [
            {
                "unit_rel": i.unit_rel,
                "file_rel": i.file_rel,
                "disk_name": i.disk_name,
                "branch_path": i.branch_path,
                "issue_type": i.issue_type,
                "expected_blake2b": i.expected_blake2b,
                "actual_blake2b": i.actual_blake2b,
                "repaired": i.repaired,
                "detail": i.detail,
            }
            for i in report.issues
        ],
    }


def _scrub_report_has_unrepaired(report: ScrubReport) -> bool:
    if report.mismatch_count > 0:
        return True
    if any(
        i.issue_type in ("corrupt", "mismatch", "missing") and not i.repaired
        for i in report.issues
    ):
        return True
    return report.corrupt_count > report.repaired_count


def _scrub_vault_impl(
    vault_name: str,
    *,
    backend: SystemBackend | None = None,
    repair: bool = False,
    seed_missing: bool = False,
    simulate: bool = False,
    quiet_stdout: bool = False,
) -> ScrubReport:
    t0 = time.monotonic()
    set_io_priority_idle()
    active_backend = _resolve_backend(backend, simulate)
    eff_sim = simulate or active_backend.is_simulate

    vault = load_vault_config(vault_name or None)
    if (
        not eff_sim
        and not active_backend.is_test_mode
        and os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") != "1"
        and not _is_vault_mounted(vault, active_backend)
    ):
        raise OSError(errno.ENOTCONN, f"{vault.mount} is not mounted as fuse.mergerfs.")

    pool_vaults = _load_pool_vault_list(vault)
    priv_mgr = PrivilegeManager(test_mode=active_backend.is_test_mode)
    hold_pool_lock = os.environ.get("PELAGO_HOLD_POOL_LOCK") == "1"
    vault_lock: FileLock | None = None
    pool_lock: FileLock | None = None
    db: VaultStateDB | None = None
    corrupt_logged: set[str] = set()

    try:
        if not eff_sim:
            _prepare_user_paths(vault, active_backend)

        priv_mgr.drop_to(vault.user, vault.group)

        if not eff_sim:
            vault_lock = FileLock(vault_lock_path(vault.name), exclusive=True, blocking=False)
            vault_lock.acquire()
            if vault.pool and not hold_pool_lock:
                with priv_mgr.as_root():
                    pool_lock = FileLock(
                        pool_lock_path(vault.pool), exclusive=True, blocking=False
                    )
                    pool_lock.acquire()

        need_rw_db = (not eff_sim) and (repair or seed_missing)
        try:
            db = _open_checked_vault_db(
                vault,
                readonly=not need_rw_db,
                run_quick_check=True,
            )
        except sqlite3.DatabaseError as exc:
            _emit_db_corruption_error(
                vault.name, exc, backend=active_backend, logged_set=corrupt_logged
            )
            raise

        logger = _VaultLogger(
            vault,
            active_backend,
            db if need_rw_db else None,
            simulate=eff_sim,
            quiet_stdout=quiet_stdout,
        )
        scrub_cache_dbs = _open_dir_cache_dbs(
            pool_vaults if vault.pool else [vault],
            readonly=True,
            strict_vaults=set(),
        )
        try:
            snapshot = _build_snapshot_for_vault(
                vault,
                pool_vaults,
                active_backend,
                dir_cache_dbs=scrub_cache_dbs,
            )
        finally:
            _close_dir_cache_dbs(scrub_cache_dbs)
        sim_backend = _sim_overlay(active_backend)

        healthy_rw = active_rw_branches(vault, snapshot)
        healthy_ro = [
            b
            for b in snapshot.vault_branches.get(vault.name, ())
            if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
        ]
        healthy_branches = [*healthy_rw, *healthy_ro]
        healthy_rw_paths = {b.path for b in healthy_rw}
        healthy_by_disk = {b.disk_name: b for b in healthy_branches}
        target_replicas = (
            min(vault.storage.replication, len(healthy_branches))
            if vault.storage.replication > 1
            else 1
        )
        role = resolve_vault_role(vault, pool_vaults)

        manifest_rels = set(db.list_manifest_unit_rels())
        if seed_missing:
            disk_rels = set(
                _discover_vault_unit_rels(
                    vault,
                    healthy_branches,
                    snapshot,
                    db,
                    active_backend,
                    full_scan=True,
                )
            )
            unit_rels = sorted(manifest_rels | disk_rels, key=fs_key)
        else:
            unit_rels = sorted(manifest_rels, key=fs_key)

        files_checked = 0
        bytes_hashed = 0
        seeded_count = 0
        corrupt_count = 0
        repaired_count = 0
        mismatch_count = 0
        skipped_count = 0
        issues: list[ScrubIssue] = []
        manifest_upserts: list[ReplicaManifestEntry] = []
        yield_cb_cache: dict[str, Callable[[], None]] = {}

        def _flush_scrub_upserts(*, force: bool = False) -> None:
            if not need_rw_db or eff_sim:
                return
            if len(manifest_upserts) >= 1000 or (force and manifest_upserts):
                db.upsert_replica_manifest_batch(manifest_upserts, chunk_size=1000)
                manifest_upserts.clear()

        def _yield_cb_for_scrub(br: BranchInfo) -> Callable[[], None]:
            cb = yield_cb_cache.get(br.path)
            if cb is None:
                cb = make_disk_busy_yield_cb(
                    br.path, enabled=vault.integrity.io_yield_busy
                )
                yield_cb_cache[br.path] = cb
            return cb

        def _heal_from_clean(
            *,
            unit_rel: str,
            file_rel: str,
            full_rel: str,
            clean_br: BranchInfo,
            clean_st: os.stat_result,
            expected_b2: str,
            target_br: BranchInfo,
            is_corrupt: bool,
            bad_st: os.stat_result | None = None,
            bad_b2: str = "",
        ) -> bool:
            nonlocal repaired_count
            if eff_sim or not repair or target_br.path not in healthy_rw_paths:
                return False
            src_p = Path(clean_br.path) / full_rel
            dst_p = Path(target_br.path) / full_rel
            try:
                copy_file_verified(
                    src_p,
                    dst_p,
                    backend=active_backend,
                    verify_checksum=True,
                    expected_blake2b=expected_b2,
                    non_posix=active_backend.is_non_posix(clean_br.path)
                    or active_backend.is_non_posix(target_br.path),
                    noreplace=not is_corrupt,
                    atomic=True,
                )
            except OSError as exc:
                logger.log(
                    f"[ERROR] Failed healing {target_br.disk_name}:{safe_display(full_rel)}: {exc}"
                )
                return False

            if is_corrupt and bad_st is not None:
                db.record_replica_conflict(
                    ReplicaConflict(
                        conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                        unit_rel=unit_rel,
                        file_rel=file_rel,
                        reason="scrub-corrupt",
                        winner_disk=clean_br.disk_name,
                        winner_size=clean_st.st_size,
                        winner_mtime_ns=clean_st.st_mtime_ns,
                        winner_blake2b=expected_b2,
                        loser_disk=target_br.disk_name,
                        loser_size=bad_st.st_size,
                        loser_mtime_ns=bad_st.st_mtime_ns,
                        loser_blake2b=bad_b2,
                        archive_rel="",
                        archive_disks_csv="",
                        detected_at=float(active_backend.now()),
                        status="open",
                        note=f"auto-healed from {clean_br.disk_name}; corrupt copy discarded",
                    )
                )

            repaired_count += 1
            if is_corrupt:
                logger.log(
                    f"[SCRUB-HEAL] Restored corrupt {target_br.disk_name}:{safe_display(full_rel)} "
                    f"from {clean_br.disk_name}; corrupt copy discarded"
                )
            else:
                logger.log(
                    f"[SCRUB-HEAL] Restored missing {target_br.disk_name}:{safe_display(full_rel)} "
                    f"from {clean_br.disk_name}"
                )
            return True

        for unit_rel in unit_rels:
            unit_manifest = db.get_replica_manifest_for_unit(unit_rel)
            unit_files: dict[str, ReplicaManifestEntry | None] = {
                f_rel: m for f_rel, m in unit_manifest.items() if m.entry_type == "file"
            }
            if seed_missing:
                for br in healthy_branches:
                    if not branch_unit_exists(br.path, unit_rel, backend=active_backend):
                        continue
                    br_entries = scan_unit_entries(
                        os.path.join(br.path, unit_rel),
                        vault.colocate,
                        unit_rel=unit_rel,
                        branch_path=br.path,
                        backend=active_backend,
                    )
                    for f_rel, ent in br_entries.items():
                        if ent.entry_type == "file" and not _entry_is_excluded(
                            f_rel, ent, br_entries
                        ):
                            unit_files.setdefault(f_rel, None)

            for file_rel in sorted(unit_files.keys(), key=fs_key):
                m_row = unit_files[file_rel]
                full_rel = f"{unit_rel}/{file_rel}" if file_rel != "." else unit_rel
                expected_b2 = m_row.blake2b if m_row is not None else ""

                checked: list[tuple[BranchInfo, os.stat_result, str]] = []
                present_paths: set[str] = set()
                had_skip = False
                type_mismatches: list[tuple[BranchInfo, str]] = []

                for br in healthy_branches:
                    abs_p = Path(br.path) / full_rel
                    if sim_backend is not None:
                        norm_p = sim_backend._norm(abs_p)
                        if norm_p in sim_backend.virtual_files:
                            present_paths.add(br.path)
                            skipped_count += 1
                            had_skip = True
                            continue
                        if sim_backend._is_under_deleted(norm_p):
                            continue

                    if not os.path.lexists(abs_p):
                        continue
                    try:
                        st = os.lstat(abs_p)
                    except OSError:
                        continue

                    if not stat.S_ISREG(st.st_mode):
                        present_paths.add(br.path)
                        type_mismatches.append((br, "non-regular"))
                        continue

                    if has_open_writer(
                        abs_p,
                        staging_root=br.path,
                        vault_mount=vault.mount,
                        backend=active_backend,
                    ):
                        present_paths.add(br.path)
                        skipped_count += 1
                        had_skip = True
                        break

                    try:
                        actual_b2 = compute_file_blake2b(
                            abs_p, io_yield_cb=_yield_cb_for_scrub(br)
                        )
                    except OSError:
                        skipped_count += 1
                        had_skip = True
                        continue

                    present_paths.add(br.path)
                    files_checked += 1
                    bytes_hashed += st.st_size
                    checked.append((br, st, actual_b2))

                if had_skip:
                    continue

                for t_br, t_kind in type_mismatches:
                    mismatch_count += 1
                    issues.append(
                        ScrubIssue(
                            unit_rel=unit_rel,
                            file_rel=file_rel,
                            disk_name=t_br.disk_name,
                            branch_path=t_br.path,
                            issue_type="mismatch",
                            expected_blake2b=expected_b2,
                            repaired=False,
                            detail=f"unexpected {t_kind} entry on disk",
                        )
                    )

                expected_present = (
                    [healthy_by_disk[d] for d in m_row.disks if d in healthy_by_disk]
                    if m_row is not None and m_row.disks
                    else []
                )
                missing_expected = [b for b in expected_present if b.path not in present_paths]

                if expected_b2:
                    clean = [item for item in checked if item[2] == expected_b2]
                    corrupt = [item for item in checked if item[2] != expected_b2]
                    corrupt_count += len(corrupt)
                    healed_corrupt_all = bool(corrupt)

                    if corrupt and not clean:
                        healed_corrupt_all = False
                        mismatch_count += 1
                        logger.log(
                            f"[ERROR] [CONFLICT] Bit-rot detected on ALL checked replicas of "
                            f"{safe_display(full_rel)}; no verified clean copy exists!"
                        )
                        for bad_br, _bad_st, bad_b2 in corrupt:
                            issues.append(
                                ScrubIssue(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    disk_name=bad_br.disk_name,
                                    branch_path=bad_br.path,
                                    issue_type="corrupt",
                                    expected_blake2b=expected_b2,
                                    actual_blake2b=bad_b2,
                                    repaired=False,
                                    detail="no verified clean replica",
                                )
                            )
                    elif corrupt and clean:
                        clean_br, clean_st, _ = clean[0]
                        for bad_br, bad_st, bad_b2 in corrupt:
                            healed = _heal_from_clean(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                full_rel=full_rel,
                                clean_br=clean_br,
                                clean_st=clean_st,
                                expected_b2=expected_b2,
                                target_br=bad_br,
                                is_corrupt=True,
                                bad_st=bad_st,
                                bad_b2=bad_b2,
                            )
                            if healed:
                                clean.append((bad_br, clean_st, expected_b2))
                            else:
                                healed_corrupt_all = False
                            issues.append(
                                ScrubIssue(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    disk_name=bad_br.disk_name,
                                    branch_path=bad_br.path,
                                    issue_type="corrupt",
                                    expected_blake2b=expected_b2,
                                    actual_blake2b=bad_b2,
                                    repaired=healed,
                                    detail=(
                                        f"restored from {clean_br.disk_name}"
                                        if healed
                                        else "blake2b mismatch"
                                    ),
                                )
                            )

                    # Handle missing expected copies (and under-replication on REPLICATION > 1)
                    healed_missing_paths: set[str] = set()
                    for m_br in missing_expected:
                        healed = False
                        if clean:
                            clean_br, clean_st, _ = clean[0]
                            healed = _heal_from_clean(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                full_rel=full_rel,
                                clean_br=clean_br,
                                clean_st=clean_st,
                                expected_b2=expected_b2,
                                target_br=m_br,
                                is_corrupt=False,
                            )
                            if healed:
                                healed_missing_paths.add(m_br.path)
                                present_paths.add(m_br.path)
                                clean.append((m_br, clean_st, expected_b2))
                        issues.append(
                            ScrubIssue(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                disk_name=m_br.disk_name,
                                branch_path=m_br.path,
                                issue_type="missing",
                                expected_blake2b=expected_b2,
                                repaired=healed,
                                detail=(
                                    "restored missing replica" if healed else "missing on branch"
                                ),
                            )
                        )

                    if vault.storage.replication > 1 and len(present_paths) < target_replicas:
                        need_extra = target_replicas - len(present_paths)
                        if repair and not eff_sim and clean:
                            clean_br, clean_st, _ = clean[0]
                            for _ in range(need_extra):
                                dst_br = pick_destination_branch_for_size(
                                    vault,
                                    snapshot,
                                    clean_st.st_size,
                                    rel_path=unit_rel,
                                    excluded_branches=present_paths,
                                    role=role,
                                    pool_vaults=pool_vaults,
                                    backend=active_backend,
                                )
                                if dst_br is None:
                                    dst_br = pick_destination_branch_for_size(
                                        vault,
                                        snapshot,
                                        clean_st.st_size,
                                        rel_path="",
                                        excluded_branches=present_paths,
                                        role=role,
                                        pool_vaults=pool_vaults,
                                        backend=active_backend,
                                    )
                                if dst_br is None:
                                    break
                                healed = _heal_from_clean(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    full_rel=full_rel,
                                    clean_br=clean_br,
                                    clean_st=clean_st,
                                    expected_b2=expected_b2,
                                    target_br=dst_br,
                                    is_corrupt=False,
                                )
                                if healed:
                                    present_paths.add(dst_br.path)
                                    healed_missing_paths.add(dst_br.path)
                                    clean.append((dst_br, clean_st, expected_b2))
                                issues.append(
                                    ScrubIssue(
                                        unit_rel=unit_rel,
                                        file_rel=file_rel,
                                        disk_name=dst_br.disk_name,
                                        branch_path=dst_br.path,
                                        issue_type="missing",
                                        expected_blake2b=expected_b2,
                                        repaired=healed,
                                        detail="replicated missing copy" if healed else "copy failed",
                                    )
                                )
                        unhealed_expected = sum(
                            1 for m in missing_expected if m.path not in present_paths
                        )
                        if len(present_paths) + unhealed_expected < target_replicas:
                            issues.append(
                                ScrubIssue(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    disk_name="",
                                    branch_path="",
                                    issue_type="missing",
                                    expected_blake2b=expected_b2,
                                    repaired=False,
                                    detail=f"replicas={len(present_paths)} < target={target_replicas}",
                                )
                            )
                    if need_rw_db and m_row is not None and (not corrupt or healed_corrupt_all) and clean:
                        new_disks = ",".join(
                            b.disk_name for b in healthy_branches if b.path in present_paths
                        )
                        manifest_upserts.append(
                            replace(
                                m_row,
                                disks_csv=new_disks or m_row.disks_csv,
                                verified_at=float(active_backend.now()),
                            )
                        )
                        _flush_scrub_upserts(force=False)
                    continue

                # expected_b2 == "" (unseeded manifest row OR discovered unmanifested unit)
                if not checked:
                    for m_br in missing_expected:
                        issues.append(
                            ScrubIssue(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                disk_name=m_br.disk_name,
                                branch_path=m_br.path,
                                issue_type="missing",
                                repaired=False,
                                detail="missing on all checked branches",
                            )
                        )
                    continue

                distinct_b2 = {b2 for _, _, b2 in checked}
                if len(distinct_b2) == 1:
                    agreed_b2 = next(iter(distinct_b2))
                    for m_br in missing_expected:
                        healed = False
                        if repair and not eff_sim and len(checked) >= 2:
                            clean_br, clean_st, _ = checked[0]
                            healed = _heal_from_clean(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                full_rel=full_rel,
                                clean_br=clean_br,
                                clean_st=clean_st,
                                expected_b2=agreed_b2,
                                target_br=m_br,
                                is_corrupt=False,
                            )
                            if healed:
                                present_paths.add(m_br.path)
                        issues.append(
                            ScrubIssue(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                disk_name=m_br.disk_name,
                                branch_path=m_br.path,
                                issue_type="missing",
                                expected_blake2b=agreed_b2,
                                repaired=healed,
                                detail="restored from agreeing peers" if healed else "missing on branch",
                            )
                        )

                    can_seed = seed_missing and (
                        m_row is not None or len(checked) >= min(2, target_replicas)
                    )
                    if can_seed:
                        if not eff_sim:
                            now_s = float(active_backend.now())
                            disks_csv = ",".join(
                                b.disk_name for b in healthy_branches if b.path in present_paths
                            )
                            max_mt = max(st.st_mtime_ns for _, st, _ in checked)
                            manifest_upserts.append(
                                ReplicaManifestEntry(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    entry_type="file",
                                    size_bytes=checked[0][1].st_size,
                                    mtime_ns=max_mt,
                                    blake2b=agreed_b2,
                                    symlink_target="",
                                    disks_csv=disks_csv,
                                    synced_at=now_s,
                                    verified_at=now_s,
                                )
                            )
                            _flush_scrub_upserts(force=False)
                            seeded_count += 1
                    elif not seed_missing and m_row is not None:
                        issues.append(
                            ScrubIssue(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                disk_name=checked[0][0].disk_name,
                                branch_path=checked[0][0].path,
                                issue_type="unseeded",
                                actual_blake2b=agreed_b2,
                                repaired=False,
                                detail="baseline blake2b not yet seeded",
                            )
                        )
                else:
                    # Peers disagree with no manifest baseline -> check if >= 2 agreeing peers exist
                    b2_counts: dict[str, int] = {}
                    for _, _, b2 in checked:
                        b2_counts[b2] = b2_counts.get(b2, 0) + 1
                    majority = [b2 for b2, cnt in b2_counts.items() if cnt >= 2]
                    if len(majority) == 1:
                        maj_b2 = majority[0]
                        clean = [item for item in checked if item[2] == maj_b2]
                        corrupt = [item for item in checked if item[2] != maj_b2]
                        corrupt_count += len(corrupt)
                        clean_br, clean_st, _ = clean[0]
                        all_healed = True
                        for bad_br, bad_st, bad_b2 in corrupt:
                            healed = _heal_from_clean(
                                unit_rel=unit_rel,
                                file_rel=file_rel,
                                full_rel=full_rel,
                                clean_br=clean_br,
                                clean_st=clean_st,
                                expected_b2=maj_b2,
                                target_br=bad_br,
                                is_corrupt=True,
                                bad_st=bad_st,
                                bad_b2=bad_b2,
                            )
                            if not healed:
                                all_healed = False
                            issues.append(
                                ScrubIssue(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    disk_name=bad_br.disk_name,
                                    branch_path=bad_br.path,
                                    issue_type="corrupt",
                                    expected_blake2b=maj_b2,
                                    actual_blake2b=bad_b2,
                                    repaired=healed,
                                    detail=(
                                        f"restored from {clean_br.disk_name}"
                                        if healed
                                        else "peer outlier without baseline"
                                    ),
                                )
                            )
                        if seed_missing and all_healed and not eff_sim:
                            now_s = float(active_backend.now())
                            disks_csv = ",".join(
                                b.disk_name for b in healthy_branches if b.path in present_paths
                            )
                            manifest_upserts.append(
                                ReplicaManifestEntry(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    entry_type="file",
                                    size_bytes=clean_st.st_size,
                                    mtime_ns=clean_st.st_mtime_ns,
                                    blake2b=maj_b2,
                                    symlink_target="",
                                    disks_csv=disks_csv,
                                    synced_at=now_s,
                                    verified_at=now_s,
                                )
                            )
                            _flush_scrub_upserts(force=False)
                            seeded_count += 1
                    else:
                        mismatch_count += 1
                        logger.log(
                            f"[ERROR] [CONFLICT] Unseeded peer mismatch on {safe_display(full_rel)}; "
                            "no verified agreeing majority exists."
                        )
                        for br, _st, b2 in checked:
                            issues.append(
                                ScrubIssue(
                                    unit_rel=unit_rel,
                                    file_rel=file_rel,
                                    disk_name=br.disk_name,
                                    branch_path=br.path,
                                    issue_type="mismatch",
                                    expected_blake2b="",
                                    actual_blake2b=b2,
                                    repaired=False,
                                    detail="peer digest mismatch without baseline",
                                )
                            )

        _flush_scrub_upserts(force=True)

        return ScrubReport(
            vault=vault.name,
            files_checked=files_checked,
            bytes_hashed=bytes_hashed,
            seeded_count=seeded_count,
            corrupt_count=corrupt_count,
            repaired_count=repaired_count,
            mismatch_count=mismatch_count,
            skipped_count=skipped_count,
            elapsed_seconds=time.monotonic() - t0,
            issues=tuple(issues),
        )
    finally:
        if db is not None:
            with suppress(sqlite3.Error, OSError):
                db.close()
        if pool_lock is not None:
            pool_lock.release()
        if vault_lock is not None:
            vault_lock.release()
        priv_mgr.restore_root()


def scrub_vault(
    vault_name: str,
    *,
    backend: SystemBackend | None = None,
    repair: bool = False,
    seed_missing: bool = False,
    simulate: bool = False,
) -> ScrubReport:
    """Verify replica BLAKE2b integrity against replica_manifest and peers, optionally healing."""
    return _scrub_vault_impl(
        vault_name,
        backend=backend,
        repair=repair,
        seed_missing=seed_missing,
        simulate=simulate,
        quiet_stdout=False,
    )


def _scrub_usage() -> str:
    return (
        "Usage: pelago scrub [<vault> | --all] [--vault <name>] "
        "[--repair] [--seed-missing] [--simulate|--dry-run] [--json]"
    )


def run_scrub_cli(
    argv: list[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
) -> int:
    """CLI entrypoint for `pelago scrub`."""
    vault_arg = vault_name or ""
    explicit_vault = bool(vault_name)
    scrub_all = False
    repair = False
    seed_missing = False
    eff_sim = simulate
    eff_json = json_output

    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-h", "--help"):
            print(_scrub_usage())
            return 0
        if arg in ("--all", "-a"):
            scrub_all = True
        elif arg == "--repair":
            repair = True
        elif arg == "--seed-missing":
            seed_missing = True
        elif arg in ("--simulate", "--dry-run"):
            eff_sim = True
        elif arg == "--json":
            eff_json = True
        elif arg in ("-v", "--vault"):
            if i + 1 >= len(argv) or not argv[i + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            i += 1
            vault_arg = argv[i]
            explicit_vault = True
        elif arg.startswith("--vault="):
            vault_arg = arg.split("=", 1)[1]
            if not vault_arg:
                print("ERROR: Option '--vault=' requires a vault name.", file=sys.stderr)
                return 1
            explicit_vault = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for scrub.", file=sys.stderr)
            print(_scrub_usage(), file=sys.stderr)
            return 1
        else:
            if not vault_arg or not explicit_vault:
                if vault_arg and vault_arg != arg:
                    print(f"ERROR: Unexpected argument '{arg}' for scrub.", file=sys.stderr)
                    return 1
                vault_arg = arg
                explicit_vault = True
            else:
                print(f"ERROR: Unexpected argument '{arg}' for scrub.", file=sys.stderr)
                return 1
        i += 1

    if scrub_all and explicit_vault:
        print("ERROR: --all cannot be combined with a vault name.", file=sys.stderr)
        return 1

    targets: list[str]
    if scrub_all:
        all_names = list_vaults(get_conf_dir())
        if not all_names:
            if eff_json:
                print(json.dumps({"vaults": []}, indent=2))
            else:
                print(f"No Pelago vaults configured in {get_conf_dir()}.")
            return 0
        targets = []
        for vname in all_names:
            try:
                v_cfg = load_vault_config(vname)
            except (ConfigError, OSError):
                targets.append(vname)
                continue
            if v_cfg.integrity_active:
                targets.append(vname)
        if not targets:
            if eff_json:
                print(json.dumps({"vaults": []}, indent=2))
            else:
                print("No integrity-active Pelago vaults configured.")
            return 0
    else:
        targets = [vault_arg]

    reports: list[ScrubReport] = []
    scrub_errors: list[dict[str, str]] = []
    for target_v in targets:
        try:
            rep = _scrub_vault_impl(
                target_v,
                repair=repair,
                seed_missing=seed_missing,
                simulate=eff_sim,
                quiet_stdout=eff_json,
            )
        except (ConfigError, OSError, BlockingIOError, sqlite3.DatabaseError) as exc:
            err_msg = f"ERROR: Scrub failed for '{target_v or 'default'}': {exc}"
            if scrub_all:
                scrub_errors.append({"vault": target_v, "error": str(exc)})
                if not isinstance(exc, sqlite3.DatabaseError):
                    print(err_msg, file=sys.stderr)
                continue
            if eff_json:
                print(json.dumps(_sanitize_json({"error": str(exc), "vault": target_v}), indent=2))
            elif not isinstance(exc, sqlite3.DatabaseError):
                print(err_msg, file=sys.stderr)
            return 1
        reports.append(rep)

    if eff_json:
        if scrub_all:
            payload: object = {
                "vaults": [_scrub_report_to_dict(r) for r in reports],
                **({"errors": scrub_errors} if scrub_errors else {}),
            }
        else:
            payload = _scrub_report_to_dict(reports[0])
        print(json.dumps(_sanitize_json(payload), indent=2))
    else:
        for idx, rep in enumerate(reports):
            if idx > 0:
                print()
            print(
                f"[{rep.vault}] Scrubbed {rep.files_checked} file copy(s) "
                f"({format_bytes(rep.bytes_hashed)}), seeded={rep.seeded_count}, "
                f"corrupt={rep.corrupt_count}, repaired={rep.repaired_count}, "
                f"mismatch={rep.mismatch_count}, skipped={rep.skipped_count} "
                f"({rep.elapsed_seconds:.2f}s)"
            )
            for issue in rep.issues:
                loc = (
                    f"{issue.unit_rel}/{issue.file_rel}"
                    if issue.file_rel and issue.file_rel != "."
                    else (issue.unit_rel or issue.file_rel)
                )
                status_tag = "REPAIRED" if issue.repaired else issue.issue_type.upper()
                disk_prefix = f"{issue.disk_name}:" if issue.disk_name else ""
                print(
                    f"  [{status_tag}] {disk_prefix}{safe_display(loc)} "
                    f"({issue.detail or issue.issue_type})"
                )

    if scrub_errors:
        return 1
    return 2 if any(_scrub_report_has_unrepaired(r) for r in reports) else 0
