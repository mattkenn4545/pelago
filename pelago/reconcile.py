"""Pool and vault reconciliation engine for Pelago 1.0.0."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import stat
import sys
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path

from pelago import get_log_dir, get_share_dir
from pelago.conf import (
    ConfigError,
    atomic_write_text,
    build_mergerfs_options,
    derive_create_policy,
    load_pool_config,
    load_vault_config,
    save_pool_config,
    vaults_in_pool,
)
from pelago.copier import (
    DEFAULT_SYNC_EXCLUDES,
    NON_POSIX_MTIME_TOLERANCE_NS,
    copy_tree_verified,
    execute_transfer_job,
    safe_remove_copied_file,
    safe_remove_copied_tree,
    sync_dir_incremental,
)
from pelago.models import (
    ActiveTransfer,
    BalanceStrategy,
    BranchInfo,
    DiskSpec,
    DiskState,
    FileInfo,
    MirrorMode,
    MirrorSpec,
    PoolConfig,
    PoolSnapshot,
    ReapEvent,
    SplitClass,
    TransferJob,
    TransferKind,
    TransferResult,
    UnitInfo,
    VaultConfig,
    format_bytes,
    format_duration,
    format_human_bytes,
    parse_size,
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
    classify_path_detail,
    classify_unit_for_relpath,
    compute_tree_digest,
    find_open_writers,
    has_open_writer,
    is_ignored_entry_name,
    scan_branch_units,
    scan_files_in_root,
    scan_pool_snapshot,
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
    mirror_lock_path,
    pool_lock_path,
    safe_display,
    systemd_escape_mount,
    vault_lock_path,
)

__all__ = [
    "reconcile_pool",
    "reconcile_vault",
    "run_rebalance_cli",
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
    ) -> None:
        self.vault = vault
        self.backend = backend
        self.db = db
        self.simulate = simulate
        self.verbose = verbose
        self.quiet_after = vault.rebalance.log_quiet_after_seconds
        self.log_path = get_log_dir() / f"{vault.name}.log"
        self.had_change = False
        self.resume_checked = False
        self.passive_lines: list[tuple[str, str, str]] = []
        self._lock = threading.Lock()

    def _emit_line(self, line: str, *, to_file: bool = True) -> None:
        disp = safe_display(line)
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
                print(safe_display(f"[SIMULATE] {msg}"), flush=True)
                return
            self._mark_active_locked()
            self._emit_line(f"[{_format_ts(self.backend.now())}] {msg}")

    def log_passive(self, tag: str, msg: str, key: str = "") -> None:
        """Buffer a passive/unchanged log line for [NO-CHANGE] silencing."""
        with self._lock:
            if self.simulate:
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
) -> PoolSnapshot:
    """Build PoolSnapshot, isolating PELAGO_TEST_BRANCHES so sibling vaults auto-resolve."""
    if not backend.is_test_mode or len(pool_vaults) <= 1 or not os.environ.get("PELAGO_TEST_BRANCHES"):
        return scan_pool_snapshot(
            pool_vaults if vault.pool else [vault],
            backend=backend,
            pool_name=vault.pool or vault.name,
        )

    primary_snap = scan_pool_snapshot([vault], backend=backend, pool_name=vault.pool or vault.name)
    siblings = [v for v in pool_vaults if v.name != vault.name]
    saved = os.environ.pop("PELAGO_TEST_BRANCHES", None)
    try:
        sib_snap = scan_pool_snapshot(
            siblings,
            backend=backend,
            pool_name=vault.pool or vault.name,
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

    return PoolSnapshot(
        pool_name=primary_snap.pool_name,
        captured_at=primary_snap.captured_at,
        disk_stats=disk_stats,
        vault_branches=vault_branches,
        branch_units=branch_units,
        reapable_by_disk=reapable_by_disk,
        reapable_units_by_disk=reapable_units,
    )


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

    with VaultStateDB(vault.name, vault_user=vault.user) as db:
        for p in (db.db_path, Path(f"{db.db_path}-journal")):
            with suppress(OSError):
                if p.name.endswith("-journal") and not p.exists():
                    fd = os.open(p, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
                    os.close(fd)
                if p.exists():
                    os.chmod(p, 0o644)
                    os.chown(p, uid, gid)

    try:
        if not log_file.exists():
            fd = os.open(log_file, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chmod(log_file, 0o644)
        os.chown(log_file, uid, gid)
    except OSError:
        pass


def _run_scheduled_jobs(
    scheduler: SpindleScheduler,
    jobs: Sequence[TransferJob],
    db: VaultStateDB | None,
    *,
    simulate: bool,
    preempt_cb: Callable[[], bool] | None = None,
    on_complete: OnCompleteFn | None = None,
) -> list[TransferResult]:
    """Run jobs via SpindleScheduler while publishing live active_transfers to VaultStateDB."""
    if not jobs:
        return []
    if simulate:
        return scheduler.run(
            jobs,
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

    # REPLICATION == 1 file unit duplicate deduplication
    if vault.storage.replication == 1 and len(rw) >= 2:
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
                keep_cur = False
                if unit.max_mtime_ns > prev_unit.max_mtime_ns or (
                    unit.max_mtime_ns == prev_unit.max_mtime_ns
                    and prev_unit.size_bytes > 0
                    and prev_unit.size_bytes == unit.size_bytes
                    and br.avail_bytes >= prev_br.avail_bytes
                ):
                    keep_cur = True

                victim_br, victim_u = (prev_br, prev_unit) if keep_cur else (br, unit)
                keep_br = br if keep_cur else prev_br
                logger.log(
                    f"[RECOVERY] Removing duplicate file {victim_br.path}/{victim_u.rel_path} "
                    f"(keeping copy on {keep_br.path})"
                )
                victim_file = Path(victim_br.path) / victim_u.rel_path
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


def _collect_tree_fileinfo_manifest(root_dir: Path) -> dict[str, FileInfo]:
    """Capture regular file and symlink metadata manifest under root_dir."""
    manifest: dict[str, FileInfo] = {}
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
            if entry.name == ".pelago-meta" or entry.name.startswith(".rebalance."):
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
) -> bool:
    if vault.storage.replication != 1:
        return True
    _prune_empty_unit_shadows(vault, snapshot, simulate=simulate)
    splits = find_split_units(vault, snapshot)
    if not splits:
        return True

    sim_backend = _sim_overlay(backend)
    min_free = vault.effective_min_free_bytes

    for rel in splits:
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
                f_br.path: _collect_tree_fileinfo_manifest(Path(f_br.path) / rel)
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

            copied_so_far = 0
            for f_br, f_u in src_frags:
                src_np = backend.is_non_posix(f_br.path)
                copy_tree_verified(
                    Path(f_br.path) / rel,
                    stage_dir,
                    backend=backend,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=src_np or dst_np,
                    update_only=True,
                    atomic_swap=False,
                )
                copied_so_far += f_u.size_bytes
                if db is not None:
                    with suppress(OSError, Exception):
                        db.update_transfer_progress(transfer_id, copied_so_far)

            _atomic_swap_dirs(stage_dir, dst_unit_path, backend)
            dst_manifest = _collect_tree_fileinfo_manifest(dst_unit_path)

            for f_br, f_u in src_frags:
                src_np = backend.is_non_posix(f_br.path)
                frag_manifest = dict(dst_manifest)
                for rpath, pre_fi in frag_pre_manifests.get(f_br.path, {}).items():
                    d_fi = dst_manifest.get(rpath)
                    if d_fi is None:
                        continue
                    if (
                        not pre_fi.is_symlink
                        and not d_fi.is_symlink
                        and d_fi.mtime_ns > pre_fi.mtime_ns
                    ) or (
                        pre_fi.is_symlink
                        and d_fi.is_symlink
                        and d_fi.mtime_ns > pre_fi.mtime_ns
                    ):
                        # update_only intentionally retained a newer file/symlink on dst;
                        # permit removal iff source fragment matches pre-copy metadata.
                        frag_manifest[rpath] = pre_fi

                rem_res = safe_remove_copied_tree(
                    Path(f_br.path) / rel,
                    manifest=frag_manifest,
                    non_posix=src_np or dst_np,
                    backend=backend,
                )
                if rem_res.files_preserved == 0:
                    snapshot.apply_delete(
                        vault.name, f_br.path, rel, f_u.size_bytes, f_br.disk_root
                    )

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
        if unit is None or unit.has_excluded:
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

    rw = active_rw_branches(vault, snapshot)
    ro = [
        b
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.mode == "RO" and not b.is_drained and not b.is_removing and not b.is_staging
    ]
    if vault.storage.replication <= 1 or len(rw) + len(ro) < 2:
        return True

    rep_summary = analyze_replicas(vault, snapshot)
    nonwarm_set = _nonwarm_staging_set(vault)

    all_rels: set[str] = set()
    for br in snapshot.vault_branches.get(vault.name, ()):
        if br.is_staging and br.path.rstrip("/") not in nonwarm_set:
            continue
        for rel, u in snapshot.branch_units.get((vault.name, br.path), {}).items():
            if not u.has_excluded:
                all_rels.add(rel)

    if not rep_summary.needs_sync and not any(
        rel in snapshot.branch_units.get((vault.name, b.path), {})
        for b in snapshot.vault_branches.get(vault.name, ())
        if b.is_cordoned or b.is_drained or b.is_removing or b.path.rstrip("/") in nonwarm_set
        for rel in all_rels
    ):
        return True

    sorted_rels = sorted(all_rels, key=fs_key)
    changes = 0
    sim_backend = _sim_overlay(backend)
    min_free = vault.effective_min_free_bytes
    role = resolve_vault_role(vault, pool_vaults)

    # Phase A: Update stale replicas on healthy RW branches (incremental dir sync!)
    stale_jobs: list[tuple[TransferJob, BranchInfo, UnitInfo]] = []
    for rel in sorted_rels:
        ctx = _collect_unit_replica_ctx(vault, snapshot, rel)
        if ctx is None:
            continue
        auth_unit, healthy_rw, _healthy_ro, auth_br = ctx
        auth_sig = _replica_sig(
            auth_br.path, auth_unit, non_posix=backend.is_non_posix(auth_br.path)
        )
        for rw_br in healthy_rw:
            if rw_br.path == auth_br.path:
                continue
            rw_unit = snapshot.branch_units.get((vault.name, rw_br.path), {}).get(rel)
            if rw_unit is None:
                continue
            rw_np = backend.is_non_posix(rw_br.path)
            rw_sig = _replica_sig(rw_br.path, rw_unit, non_posix=rw_np)
            if rw_sig != auth_sig:
                logger.log(
                    f"[REPLICATE-SYNC] Updating stale {auth_unit.unit_type} replica "
                    f"{rw_br.disk_name}:{rel} from {auth_br.disk_name}"
                )
                job = TransferJob(
                    job_id=f"rep-sync-{vault.name}-{uuid.uuid4().hex[:8]}",
                    kind=TransferKind.REPLICATE,
                    vault=vault.name,
                    src_path=os.path.join(auth_br.path, rel),
                    dst_path=os.path.join(rw_br.path, rel),
                    rel_path=rel,
                    unit_type=auth_unit.unit_type,
                    size_bytes=auth_unit.size_bytes,
                    src_disk="" if auth_br.is_staging else auth_br.disk_root,
                    dst_disk=rw_br.disk_root,
                    src_branch=auth_br.path,
                    dst_branch=rw_br.path,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=backend.is_non_posix(auth_br.path) or rw_np,
                    atomic_swap=False,
                    update_only=False,
                    remove_source=False,
                )
                stale_jobs.append((job, rw_br, auth_unit))

    if stale_jobs:
        results = _run_scheduled_jobs(
            scheduler,
            [item[0] for item in stale_jobs],
            db,
            simulate=simulate,
            preempt_cb=preempt_cb,
        )
        unit_by_id = {item[0].job_id: (item[1], item[2]) for item in stale_jobs}
        for res in results:
            if not res.success:
                if res.cancelled:
                    return True
                logger.log(f"[ERROR] Failed syncing stale replica '{res.job.rel_path}': {res.error}")
                return False
            dst_br, auth_u = unit_by_id[res.job.job_id]
            snapshot.apply_copy(vault.name, dst_br.path, auth_u, dst_br.disk_root)
            if simulate:
                counters.copy_count += 1
                counters.copy_bytes += auth_u.size_bytes
            changes += 1

    # Phase B: Replicate under-replicated units up to target_replicas in parallel
    target_replicas = rep_summary.target_replicas
    if target_replicas >= 1:
        pending_units: dict[str, tuple[UnitInfo, BranchInfo, list[BranchInfo]]] = {}
        for rel in sorted_rels:
            ctx = _collect_unit_replica_ctx(vault, snapshot, rel)
            if ctx is None:
                continue
            auth_unit, healthy_rw, healthy_ro, auth_br = ctx
            if len(healthy_rw) + len(healthy_ro) < target_replicas:
                pending_units[rel] = (auth_unit, auth_br, healthy_rw)

        inflight_dsts: set[tuple[str, str]] = set()
        nospc_warned: set[str] = set()

        def _pick_next_repl_jobs(busy: set[str]) -> list[TransferJob]:
            picked: list[TransferJob] = []
            sim_busy = set(busy)
            for rel in sorted_rels:
                entry = pending_units.get(rel)
                if entry is None:
                    continue
                auth_unit, auth_br, _cur_rw = entry
                ctx_now = _collect_unit_replica_ctx(vault, snapshot, rel)
                if ctx_now is None:
                    pending_units.pop(rel, None)
                    continue
                auth_unit, healthy_rw_now, healthy_ro_now, auth_br = ctx_now
                have_cnt = len(healthy_rw_now) + len(healthy_ro_now)
                inflight_cnt = sum(1 for u, _b in inflight_dsts if u == rel)
                if have_cnt + inflight_cnt >= target_replicas:
                    if have_cnt >= target_replicas:
                        pending_units.pop(rel, None)
                    continue

                src_disk = "" if auth_br.is_staging else auth_br.disk_root
                if src_disk and src_disk in sim_busy:
                    continue

                excluded_brs = {b.path for b in healthy_rw_now} | {
                    b for u, b in inflight_dsts if u == rel
                }
                dst_br = pick_destination_branch_for_size(
                    vault,
                    snapshot,
                    auth_unit.size_bytes,
                    excluded_branches=excluded_brs,
                    busy_disks=sim_busy,
                    role=role,
                    pool_vaults=pool_vaults,
                )
                if dst_br is None and vault.pool:
                    avail_cands = [
                        b
                        for b in active_rw_branches(vault, snapshot)
                        if b.path not in excluded_brs and b.disk_root not in sim_busy
                    ]
                    cand_br = max(avail_cands, key=lambda b: b.avail_bytes, default=None)
                    if cand_br is not None and priv_mgr.active_worker_threads == 0:
                        slot = cand_br.slot or cand_br.disk_name.removeprefix("disk")
                        if _reap_space_on_disk(
                            vault,
                            pool_vaults,
                            snapshot,
                            cand_br.disk_root,
                            slot,
                            auth_unit.size_bytes + min_free,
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
                                    and b.avail_bytes >= auth_unit.size_bytes + min_free
                                ),
                                None,
                            )

                if dst_br is None:
                    if rel not in nospc_warned and not inflight_dsts:
                        nospc_warned.add(rel)
                        logger.log_passive(
                            "WARN",
                            f"[WARN] Insufficient free space to replicate '{rel}' "
                            f"to {target_replicas} copies.",
                            key=f"REPL-NOSPC:{rel}",
                        )
                    continue

                logger.log(
                    f"[REPLICATE] Copying {auth_unit.unit_type} "
                    f"{auth_br.disk_name}:{rel} ({format_bytes(auth_unit.size_bytes)}) "
                    f"-> {dst_br.disk_name}"
                )
                if src_disk:
                    sim_busy.add(src_disk)
                sim_busy.add(dst_br.disk_root)
                inflight_dsts.add((rel, dst_br.path))
                snapshot.apply_copy(vault.name, dst_br.path, auth_unit, dst_br.disk_root)
                picked.append(
                    TransferJob(
                        job_id=f"rep-{vault.name}-{uuid.uuid4().hex[:8]}",
                        kind=TransferKind.REPLICATE,
                        vault=vault.name,
                        src_path=os.path.join(auth_br.path, rel),
                        dst_path=os.path.join(dst_br.path, rel),
                        rel_path=rel,
                        unit_type=auth_unit.unit_type,
                        size_bytes=auth_unit.size_bytes,
                        src_disk=src_disk,
                        dst_disk=dst_br.disk_root,
                        src_branch=auth_br.path,
                        dst_branch=dst_br.path,
                        verify_checksum=vault.rebalance.verify_checksum,
                        non_posix=backend.is_non_posix(auth_br.path)
                        or backend.is_non_posix(dst_br.path),
                        atomic_swap=True,
                        update_only=False,
                        remove_source=False,
                    )
                )
            return picked

        # Run waves (picking/reaping cleanly on coordinator between waves)
        while pending_units:
            initial_jobs = _pick_next_repl_jobs(set())
            if not initial_jobs:
                break

            def _on_repl_complete(res: TransferResult) -> Sequence[TransferJob] | None:
                nonlocal changes
                inflight_dsts.discard((res.job.rel_path, res.job.dst_branch))
                if not res.success:
                    snapshot.apply_delete(
                        vault.name,
                        res.job.dst_branch,
                        res.job.rel_path,
                        res.job.size_bytes,
                        res.job.dst_disk,
                    )
                    return None
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += res.job.size_bytes
                changes += 1
                # Refill for units that don't require root reap
                if not vault.pool:
                    return _pick_next_repl_jobs(scheduler.busy_disks)
                return None

            wave_results = _run_scheduled_jobs(
                scheduler,
                initial_jobs,
                db,
                simulate=simulate,
                preempt_cb=preempt_cb,
                on_complete=_on_repl_complete,
            )
            for res in wave_results:
                if not res.success:
                    if res.cancelled:
                        return True
                    logger.log(f"[ERROR] Replication failed for '{res.job.rel_path}': {res.error}")
                    return False

    # Phase C: Prune excess RW replicas only (never delete RO/seed or auth_br)
    plan = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
    surplus_map = {t.branch_path: t.free_surplus_bytes for t in plan.targets}

    for rel in sorted_rels:
        ctx = _collect_unit_replica_ctx(vault, snapshot, rel)
        if ctx is None:
            continue
        auth_unit, healthy_rw, healthy_ro, auth_br = ctx
        while len(healthy_rw) + len(healthy_ro) > target_replicas and healthy_rw:
            candidates_rw = [b for b in healthy_rw if b.path != auth_br.path]
            if not candidates_rw:
                break
            victim = min(candidates_rw, key=lambda b: (surplus_map.get(b.path, 0), b.path))
            logger.log(
                f"[REPLICATE-PRUNE] Removing excess {auth_unit.unit_type} replica "
                f"{victim.disk_name}:{rel} (target={target_replicas})"
            )
            victim_path = Path(victim.path) / rel
            if simulate:
                if sim_backend is not None:
                    sim_backend.simulate_delete(
                        victim_path, auth_unit.size_bytes, root=victim.disk_root
                    )
                counters.delete_count += 1
                counters.delete_bytes += auth_unit.size_bytes
            else:
                if auth_unit.unit_type == "dir":
                    safe_remove_copied_tree(
                        victim_path,
                        Path(auth_br.path) / rel,
                        non_posix=backend.is_non_posix(victim.path),
                        backend=backend,
                    )
                else:
                    safe_remove_copied_file(
                        victim_path,
                        Path(auth_br.path) / rel,
                        non_posix=backend.is_non_posix(victim.path),
                        backend=backend,
                    )
            snapshot.apply_delete(
                vault.name, victim.path, rel, auth_unit.size_bytes, victim.disk_root
            )
            healthy_rw.remove(victim)
            changes += 1

    if changes > 0 and not simulate:
        _prune_empty_unit_shadows(vault, snapshot, simulate=False)
        _sync_spanning_dirs(vault, snapshot, simulate=False)
    return True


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
                    excluded_branches=used_paths,
                    role=role,  # type: ignore[arg-type]
                    pool_vaults=pool_vaults,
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
                                excluded_branches=used_p,
                                role=role,
                                pool_vaults=pool_vaults,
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
                                atomic_swap=True,
                            )
                            res = execute_transfer_job(job, backend=backend)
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
                        drain_changes += 1
                    else:
                        logger.log_passive(
                            "WARN",
                            f"[WARN] Deferring drain removal of {dbr.disk_name}:{unit.rel_path} "
                            f"(healthy={len(existing_h)} < target={tgt_r}).",
                            key=f"DRAIN-DEFER:{unit.rel_path}",
                        )
                    continue

                ctx = _collect_unit_replica_ctx(vault, snapshot, unit.rel_path)
                healthy_cnt = len(ctx[1]) + len(ctx[2]) if ctx is not None else 0
                if healthy_cnt >= tgt_r >= 1:
                    assert ctx is not None
                    auth_br = ctx[3]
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
                if not unit.has_excluded:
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
                    busy_disks=busy,
                    role=role,
                    pool_vaults=pool_vaults,
                )
                if dst_br is None and vault.pool:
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
                    atomic_swap=True,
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
                snapshot.apply_move(
                    vault.name, src_b.path, dst_b.path, u, src_b.disk_root, dst_b.disk_root
                )
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += u.size_bytes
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
                            synced_at=float(backend.now()),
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
                if live_hdd and retain_after_sync and db is not None and not simulate:
                    db.record_verified_replicas(
                        s_dir,
                        fi.rel_path,
                        fi.size_bytes,
                        fi.mtime_ns,
                        [b.disk_name for b in live_hdd],
                        ctime_ns=fi.ctime_ns,
                        ino=fi.ino,
                        synced_at=float(backend.now()),
                        origin="write",
                    )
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
                scheduler, jobs, db, simulate=simulate, preempt_cb=preempt_cb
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
                    return False

                live_hdd = _file_hdd_replicas(
                    vault, snapshot, fi.rel_path, fi.size_bytes, fi.mtime_ns, backend
                )
                all_clean_disks = list(
                    dict.fromkeys([*(b.disk_name for b in live_hdd), *dst_disks])
                )

                if retain_after_sync:
                    if len(live_hdd) >= eff_r and db is not None and not simulate:
                        db.record_verified_replicas(
                            s_dir,
                            fi.rel_path,
                            fi.size_bytes,
                            fi.mtime_ns,
                            all_clean_disks,
                            ctime_ns=fi.ctime_ns,
                            ino=fi.ino,
                            synced_at=float(backend.now()),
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
    disk_units = [systemd_escape_mount(f"{mount_base}/disk{d.slot}") for d in pool_cfg.disks]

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
        parts.append(f"{mount_base}/disk{d.slot}/{vault.branch_subdir}={mode}")
    for seed in vault.mirrors.seeds:
        parts.append(f"{seed.path.rstrip('/')}=RO")
        req_mounts.append(seed.path.rstrip("/"))

    extra_req = f"RequiresMountsFor={' '.join(req_mounts)}" if req_mounts else ""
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
    mount_dir = f"{mount_base}/disk{disk_spec.slot}"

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

    if not backend.is_test_mode:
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
            mount_dir = f"{updated_pool.disk_mount_base.rstrip('/')}/disk{d_spec.slot}"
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

    while True:
        if moves_done > 0 and yield_cb is not None:
            yield_cb("equalizer")

        rw = active_rw_branches(vault, snapshot)
        if len(rw) < 2:
            break

        jobs = plan_equalizer_moves(
            vault,
            snapshot,
            role=role,
            pool_vaults=pool_vaults,
            max_moves=1 if once else None,
            excluded_units=skipped_units,
            non_posix_disks=non_posix_disks,
        )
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
            scheduler, jobs, db, simulate=simulate, preempt_cb=preempt_cb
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
                snapshot.apply_move(
                    vault.name,
                    job.src_branch,
                    job.dst_branch,
                    unit,
                    job.src_disk,
                    job.dst_disk,
                )
                if simulate:
                    counters.copy_count += 1
                    counters.copy_bytes += job.size_bytes
                    counters.delete_count += 1
                    counters.delete_bytes += job.size_bytes
                moves_done += 1
                wave_moved += 1
                last_src_dname = branch_disk_name(job.src_branch, vault.branch_subdir)
                last_dst_dname = branch_disk_name(job.dst_branch, vault.branch_subdir)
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
            mdir = f"{mount_base}/disk{d.slot}"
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
# Plan & Simulation Printing
# ---------------------------------------------------------------------------


def _format_human_plan(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    backend: SystemBackend,
) -> str:
    rw = active_rw_branches(vault, snapshot)
    if len(rw) < 2:
        return f"Fewer than 2 active RW branches in {vault.mount}; nothing to balance."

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
) -> tuple[int, PoolConfig | None]:
    """Execute stages 2..6 for one vault against shared PoolSnapshot."""
    _run_crash_recovery(vault, snapshot, backend, db, logger, counters, simulate=simulate)

    _sync_spanning_dirs(vault, snapshot, simulate=simulate)
    if sync_dirs_only:
        if simulate:
            rw_cnt = len(active_rw_branches(vault, snapshot))
            logger.log(f"Would mirror spanning parent directories across {rw_cnt} active RW branch(es).")
        return 0, vault.pool_config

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
        snapshot = scan_pool_snapshot(pool_cfg, backend=active_backend, vaults=ordered_vaults)
        if json_output:
            payload = {
                "pool": pool_cfg.name,
                "vaults": [
                    build_plan_dict(v, snapshot, pool_vaults=ordered_vaults)
                    for v in ordered_vaults
                ],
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
    try:
        snapshot = scan_pool_snapshot(pool_cfg, backend=active_backend, vaults=ordered_vaults)
        preempt_seen: set[str] = set()
        vault_contexts: list[tuple[VaultConfig, _VaultLogger, _SimCounters]] = []

        for v in ordered_vaults:
            if not v.rebalance.enabled:
                continue
            if not _is_vault_mounted(v, active_backend):
                continue

            if not eff_sim:
                _prepare_user_paths(v, active_backend)

            with priv_mgr.as_user(v.user, v.group):
                v_lock: FileLock | None = None
                if not eff_sim:
                    v_lock = FileLock(vault_lock_path(v.name), blocking=True)
                    v_lock.acquire()
                try:
                    db = VaultStateDB(v.name, readonly=eff_sim, vault_user=v.user)
                    try:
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
                    finally:
                        if db is not None:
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

    # Decoupled outbound mirrors execute AFTER releasing pool_lock
    for v, logger, counters in mirror_queue:
        with priv_mgr.as_user(v.user, v.group):
            db = VaultStateDB(v.name, readonly=eff_sim, vault_user=v.user)
            try:
                logger.db = db
                _sync_mirrors(
                    v,
                    snapshot,
                    active_backend,
                    db,
                    logger,
                    counters,
                    simulate=eff_sim,
                    force_prune=force_prune,
                )
                if eff_sim:
                    _print_sim_summary(v, ordered_vaults, snapshot, counters, incoming_size=0)
                else:
                    logger.finalize()
            finally:
                logger.db = None
                if db is not None:
                    db.close()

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
    with VaultStateDB(vault.name, readonly=True) as db:
        transfers = db.get_active_transfers(include_stale=False)
        mirrors = db.get_mirror_states()
    if json_output:
        payload = {
            "plan": plan_dict,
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
) -> int:
    """Execute the 7-stage reconciliation pipeline for a single vault."""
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
        snapshot = _build_snapshot_for_vault(vault, pool_vaults, active_backend)
        if status_only:
            return _print_vault_status(
                vault, pool_vaults, snapshot, active_backend, json_output=json_output
            )
        if json_output:
            plan_dict = build_plan_dict(vault, snapshot, pool_vaults=pool_vaults)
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

    try:
        if not eff_sim:
            _prepare_user_paths(vault, active_backend)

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

            with VaultStateDB(vault.name, vault_user=vault.user) as bdb:
                bdb.clear_log_silence("busy")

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
                            with VaultStateDB(vault.name, vault_user=vault.user) as ddb:
                                dlog = _VaultLogger(
                                    vault, active_backend, ddb, simulate=False, verbose=verbose
                                )
                                dlog.log_passive(
                                    "DEFER",
                                    f"[DEFER] Pool '{vault.pool}' is currently being rebalanced "
                                    f"by another vault; deferring '{vault.name}' to next pass.",
                                    key=f"DEFER:{vault.pool}",
                                )
                                dlog.finalize()
                            return 0
                        raise

        db = VaultStateDB(vault.name, readonly=eff_sim, vault_user=vault.user)
        logger = _VaultLogger(vault, active_backend, db, simulate=eff_sim, verbose=verbose)
        counters = _SimCounters()
        snapshot = _build_snapshot_for_vault(vault, pool_vaults, active_backend)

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
                with priv_mgr.as_root():
                    if not eff_sim:
                        _prepare_user_paths(sib, active_backend)
                    with (
                        priv_mgr.as_user(sib.user, sib.group),
                        FileLock(vault_lock_path(sib.name), blocking=True),
                        VaultStateDB(sib.name, vault_user=sib.user) as sdb,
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

        # Release pool_lock before running decoupled outbound mirrors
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

        if eff_sim:
            _print_sim_summary(vault, pool_vaults, snapshot, counters, incoming_size=incoming_size)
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
                                VaultStateDB(sib.name, vault_user=sib.user) as sdb,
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
        return 0
    finally:
        if db is not None:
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
        "| --simulate | --json | --incoming-size <size> | --verbose | --help]"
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
        elif arg == "--sync-dirs":
            sync_dirs_only = True
        elif arg == "--mirrors-only":
            mirrors_only = True
        elif arg == "--force-prune":
            force_prune = True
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
        elif arg == "--pool":
            if i + 1 >= len(argv) or not argv[i + 1]:
                print("ERROR: Option '--pool' requires a pool name.", file=sys.stderr)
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
    )
