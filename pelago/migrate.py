"""Zero-downtime parallel legacy migration engine for Pelago vaults."""

from __future__ import annotations

import grp
import json
import os
import pwd
import shlex
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

from pelago import (
    get_conf_dir,
    get_lock_dir,
    get_log_dir,
    get_pool_dir,
    get_share_dir,
    get_state_dir,
)
from pelago.conf import (
    ConfigError,
    atomic_write_text,
    load_vault_config,
    vaults_in_pool,
)
from pelago.models import (
    ActiveTransfer,
    BranchInfo,
    MigrationSource,
    PoolSnapshot,
    TransferJob,
    TransferKind,
    TransferResult,
    UnitInfo,
    VaultConfig,
    format_bytes,
)
from pelago.planner import (
    PoolRoleResolution,
    active_rw_branches,
    pick_destination_branch_for_size,
    resolve_pool_roles,
    resolve_vault_role,
)
from pelago.reconcile import (
    _emit_db_corruption_error,
    _execute_never_clobber_job,
    _make_conflict_recorder,
    _open_checked_vault_db,
    _record_unit_transfer_manifest,
)
from pelago.scanner import (
    branch_disk_name,
    branch_unit_exists,
    scan_branch_units,
    scan_pool_snapshot,
)
from pelago.scheduler import SpindleScheduler
from pelago.state_db import VaultStateDB
from pelago.sys_ops import (
    FileLock,
    PrivilegeManager,
    SimulateOverlayBackend,
    SystemBackend,
    get_backend,
    pool_lock_path,
    safe_display,
    vault_lock_path,
)


@dataclass(slots=True)
class _MigrateOptions:
    """Parsed CLI options for pelago migrate."""

    vault_name: str = ""
    mode: str = "foreground"  # "foreground" | "background" | "status"
    simulate: bool = False
    skip_hooks: bool = False
    json_output: bool = False
    streams_override: int | None = None
    explicit_sources: list[tuple[str, int, bool]] = field(default_factory=list)
    help_requested: bool = False


@dataclass(slots=True)
class _SourceQueueState:
    """Mutable per-source queue and concurrency tracking for rolling scheduling."""

    index: int
    source: MigrationSource
    pending_units: list[UnitInfo]
    active_slots: set[int] = field(default_factory=set)
    copied_units: int = 0
    copied_bytes: int = 0
    failed_units: int = 0
    deferred_units: int = 0
    total_units: int = 0
    total_bytes: int = 0

    def next_free_slot(self) -> int | None:
        """Return an unused virtual stream slot index if under stream limit."""
        for slot in range(max(1, self.source.streams)):
            if slot not in self.active_slots:
                return slot
        return None


class _MigrateLogger:
    """Thread-safe logger mirroring lines to stdout/stderr buffer and log file."""

    def __init__(
        self,
        vault_name: str,
        *,
        log_path: Path,
        simulate: bool,
        json_output: bool,
    ) -> None:
        self.vault_name = vault_name
        self.log_path = log_path
        self.simulate = simulate
        self.json_output = json_output
        self.lines: list[str] = []
        self._lock = threading.Lock()
        self._dir_ready = False

    def log(self, message: str, *, error: bool = False) -> None:
        """Record a timestamped message to stdout/stderr and the vault migrate log."""
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{ts}] [{self.vault_name}] {message}"
        with self._lock:
            self.lines.append(line)
            if not self.json_output:
                stream = sys.stderr if error else sys.stdout
                print(line, file=stream, flush=True)
            if not self.simulate:
                try:
                    if not self._dir_ready:
                        self.log_path.parent.mkdir(parents=True, exist_ok=True)
                        self._dir_ready = True
                    with self.log_path.open("a", encoding="utf-8", errors="surrogateescape") as fh:
                        fh.write(line + "\n")
                except OSError:
                    pass


def _migrate_lock_path(vault_name: str) -> Path:
    """Return lockfile path for vault migration."""
    return get_lock_dir() / f"pelago-migrate-{vault_name}.lock"


def _migrate_state_path(vault_name: str) -> Path:
    """Return metadata JSON file path for vault migration status tracking."""
    return get_state_dir() / "vaults" / f"{vault_name}.migrate.json"


def _migrate_log_path(vault_name: str) -> Path:
    """Return persistent log file path for vault migration."""
    return get_log_dir() / f"{vault_name}-migrate.log"


def _systemd_unit_name(vault_name: str) -> str:
    """Return systemd transient unit name used for background migrations."""
    return f"pelago-migrate-{vault_name}"


def _systemd_available(backend: SystemBackend) -> bool:
    """Return True if systemd transient units should be used in this runtime."""
    return (
        not backend.is_test_mode
        and os.path.isdir("/run/systemd/system")
        and shutil.which("systemd-run") is not None
    )


def _print_help() -> None:
    """Print CLI usage information for pelago migrate."""
    print(
        "Usage: pelago migrate [OPTIONS] [<vault>] [<source[:streams]> ...]\n"
        "\n"
        "Options:\n"
        "  -v, --vault <name>     Target vault name\n"
        "      --source, --src    Override migration source (<path> or <path:streams>)\n"
        "      --streams <N>      Concurrent write streams per source\n"
        "      --foreground, --run Run migration in the foreground (default)\n"
        "      --start-background Launch migration in the background (systemd-run/daemon)\n"
        "      --status           Show background/live migration status\n"
        "      --simulate, --dry-run Preview migration without copying or deleting files\n"
        "      --skip-hooks       Skip post-drain.d hooks after completion\n"
        "      --json             Emit structured JSON output\n"
        "  -h, --help             Show this help text"
    )


def _parse_source_spec(raw: str, default_streams: int) -> tuple[str, int, bool]:
    """Parse `<path>` or `<path>:<streams>` into (normalized_path, streams, has_explicit)."""
    spec = raw.strip()
    if ":" in spec:
        head, tail = spec.rsplit(":", 1)
        if head and tail.isdigit():
            streams = int(tail)
            if streams < 1:
                raise ValueError(f"Invalid stream count in source spec: {raw!r}")
            if os.path.exists(head) or not os.path.exists(spec):
                return os.path.normpath(head), streams, True
    norm = os.path.normpath(spec) if spec else ""
    return norm, default_streams, False


def _parse_migrate_args(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
) -> _MigrateOptions:
    """Parse CLI arguments for pelago migrate."""
    opts = _MigrateOptions(
        vault_name=vault_name or "",
        simulate=simulate,
        json_output=json_output,
    )
    explicit_vault_flag = False
    raw_sources: list[str] = []
    positionals: list[str] = []

    i = 0
    args = list(argv)
    while i < len(args):
        tok = args[i]
        if tok in ("-h", "--help"):
            opts.help_requested = True
            return opts
        if tok in ("--simulate", "--dry-run"):
            opts.simulate = True
        elif tok == "--skip-hooks":
            opts.skip_hooks = True
        elif tok == "--json":
            opts.json_output = True
        elif tok == "--start-background":
            opts.mode = "background"
        elif tok == "--status":
            opts.mode = "status"
        elif tok in ("--foreground", "--run"):
            opts.mode = "foreground"
        elif tok in ("-v", "--vault"):
            if i + 1 >= len(args):
                raise ValueError(f"Option {tok} requires an argument")
            i += 1
            opts.vault_name = args[i]
            explicit_vault_flag = True
        elif tok.startswith("--vault="):
            opts.vault_name = tok.split("=", 1)[1]
            explicit_vault_flag = True
        elif tok in ("--source", "--src"):
            if i + 1 >= len(args):
                raise ValueError(f"Option {tok} requires an argument")
            i += 1
            raw_sources.append(args[i])
        elif tok.startswith(("--source=", "--src=")):
            raw_sources.append(tok.split("=", 1)[1])
        elif tok == "--streams":
            if i + 1 >= len(args):
                raise ValueError("Option --streams requires an integer >= 1")
            i += 1
            val = int(args[i])
            if val < 1:
                raise ValueError("--streams must be >= 1")
            opts.streams_override = val
        elif tok.startswith("--streams="):
            val = int(tok.split("=", 1)[1])
            if val < 1:
                raise ValueError("--streams must be >= 1")
            opts.streams_override = val
        elif tok.startswith("-"):
            raise ValueError(f"Unknown option: {tok}")
        else:
            positionals.append(tok)
        i += 1

    if not opts.vault_name and positionals:
        opts.vault_name = positionals.pop(0)
    elif (
        opts.vault_name
        and not explicit_vault_flag
        and positionals
        and positionals[0] == opts.vault_name
        and "/" not in positionals[0]
        and ":" not in positionals[0]
        and not os.path.exists(positionals[0])
    ):
        positionals.pop(0)

    raw_sources.extend(positionals)
    default_streams = opts.streams_override if opts.streams_override is not None else 1
    for raw in raw_sources:
        opts.explicit_sources.append(_parse_source_spec(raw, default_streams))

    return opts


def _resolve_sources(
    vault: VaultConfig,
    opts: _MigrateOptions,
) -> tuple[list[MigrationSource], bool]:
    """Return resolved MigrationSource list and True if sources came from CLI overrides."""
    if opts.explicit_sources:
        resolved: list[MigrationSource] = []
        for path, streams, has_explicit in opts.explicit_sources:
            eff_streams = (
                opts.streams_override
                if (opts.streams_override is not None and not has_explicit)
                else streams
            )
            resolved.append(MigrationSource(path=path, streams=max(1, eff_streams)))
        return resolved, True

    resolved = []
    for src in vault.migration_sources:
        eff_streams = (
            opts.streams_override if opts.streams_override is not None else max(1, src.streams)
        )
        resolved.append(MigrationSource(path=os.path.normpath(src.path), streams=eff_streams))
    return resolved, False


def _read_migrate_state(vault_name: str) -> dict[str, object]:
    """Read saved migration metadata JSON if present."""
    path = _migrate_state_path(vault_name)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8", errors="surrogateescape"))
    except (OSError, json.JSONDecodeError):
        return {}
    return raw if isinstance(raw, dict) else {}


def _write_migrate_state(
    vault_name: str,
    payload: dict[str, object],
    *,
    simulate: bool,
) -> None:
    """Atomically write migration status JSON into state_dir/vaults/."""
    if simulate:
        return
    path = _migrate_state_path(vault_name)
    atomic_write_text(path, json.dumps(payload, indent=2, sort_keys=True) + "\n", mode=0o644)


def _is_pid_alive(pid: int) -> bool:
    """Return True if process pid currently exists."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _as_int(val: object, default: int = 0) -> int:
    """Safely convert a JSON object value to int."""
    if isinstance(val, bool):
        return default
    if isinstance(val, int):
        return val
    if isinstance(val, (float, str)):
        try:
            return int(val)
        except ValueError:
            return default
    return default


def _tail_log_lines(log_path: Path, max_lines: int = 20) -> list[str]:
    """Return up to the last max_lines from log_path if it exists."""
    if not log_path.is_file():
        return []
    try:
        lines = log_path.read_text(encoding="utf-8", errors="surrogateescape").splitlines()
    except OSError:
        return []
    return lines[-max_lines:]


def _build_snapshot_for_migrate(
    vault: VaultConfig,
    backend: SystemBackend,
) -> tuple[PoolSnapshot, list[VaultConfig], PoolRoleResolution]:
    """Scan pool/vault snapshot cleanly for destination selection without cross-vault test leak."""
    pool_vaults: list[VaultConfig] = []
    if vault.pool:
        try:
            for v_name in vaults_in_pool(vault.pool):
                if v_name == vault.name:
                    pool_vaults.append(vault)
                else:
                    pool_vaults.append(load_vault_config(v_name))
        except ConfigError:
            pool_vaults = [vault]
    if not any(v.name == vault.name for v in pool_vaults):
        pool_vaults.append(vault)

    has_test_branches = bool(os.environ.get("PELAGO_TEST_BRANCHES"))
    if has_test_branches and len(pool_vaults) > 1:
        primary_snap = scan_pool_snapshot(
            vault, backend=backend, pool_name=vault.pool or vault.name
        )
        saved = os.environ.pop("PELAGO_TEST_BRANCHES", None)
        try:
            siblings = [v for v in pool_vaults if v.name != vault.name]
            sib_snap = scan_pool_snapshot(
                siblings, backend=backend, pool_name=vault.pool or vault.name
            )
        finally:
            if saved is not None:
                os.environ["PELAGO_TEST_BRANCHES"] = saved
        merged_stats = dict(sib_snap.disk_stats)
        merged_stats.update(primary_snap.disk_stats)
        merged_branches = dict(sib_snap.vault_branches)
        merged_branches.update(primary_snap.vault_branches)
        merged_units = dict(sib_snap.branch_units)
        merged_units.update(primary_snap.branch_units)
        merged_reap = dict(sib_snap.reapable_by_disk)
        merged_reap.update(primary_snap.reapable_by_disk)
        merged_reap_units = dict(sib_snap.reapable_units_by_disk)
        merged_reap_units.update(primary_snap.reapable_units_by_disk)
        snap = PoolSnapshot(
            pool_name=primary_snap.pool_name,
            captured_at=primary_snap.captured_at,
            disk_stats=merged_stats,
            vault_branches=merged_branches,
            branch_units=merged_units,
            reapable_by_disk=merged_reap,
            reapable_units_by_disk=merged_reap_units,
        )
    else:
        snap = scan_pool_snapshot(
            pool_vaults if len(pool_vaults) > 1 else vault,
            backend=backend,
            pool_name=vault.pool or vault.name,
        )

    roles = resolve_pool_roles(pool_vaults)
    role = roles.get(vault.name) or resolve_vault_role(vault, pool_vaults)
    return snap, pool_vaults, role


def _resolve_uid_gid(user: str, group: str | None) -> tuple[int, int]:
    """Resolve user and group names to numeric UID/GID, falling back to current process IDs."""
    try:
        pw = pwd.getpwnam(user)
        uid = pw.pw_uid
        gid = grp.getgrnam(group).gr_gid if group else pw.pw_gid
        return uid, gid
    except KeyError:
        return os.geteuid(), os.getegid()


def _sources_accessible_as_user(
    priv_mgr: PrivilegeManager,
    vault: VaultConfig,
    source_paths: Sequence[str],
) -> bool:
    """Return True if all existing source directories can be traversed as vault.user."""
    if not priv_mgr.is_root or (vault.user == "root" and vault.group == "root"):
        return True
    try:
        with priv_mgr.as_user(vault.user, vault.group):
            for sp in source_paths:
                if os.path.isdir(sp) and not os.access(sp, os.R_OK | os.X_OK):
                    return False
    except (KeyError, PermissionError, OSError):
        return False
    return True


def _chown_tree_to_vault(path: str, uid: int, gid: int) -> None:
    """Recursively ensure copied path matches vault uid/gid when copied un-dropped."""
    try:
        os.lchown(path, uid, gid)
    except OSError:
        return
    if os.path.isdir(path) and not os.path.islink(path):
        for root, dirs, files in os.walk(path):
            for d in dirs:
                try:
                    os.lchown(os.path.join(root, d), uid, gid)
                except OSError:
                    pass
            for f in files:
                try:
                    os.lchown(os.path.join(root, f), uid, gid)
                except OSError:
                    pass


def _discover_post_drain_hooks() -> list[Path]:
    """Collect executable post-drain.d hooks from share_dir and conf_dir."""
    by_name: dict[str, Path] = {}
    search_dirs = [
        get_share_dir() / "hooks" / "post-drain.d",
        get_conf_dir() / "hooks" / "post-drain.d",
    ]
    for hdir in search_dirs:
        if not hdir.is_dir():
            continue
        try:
            entries = sorted(hdir.iterdir(), key=lambda p: p.name)
        except OSError:
            continue
        for entry in entries:
            if entry.is_file() and os.access(entry, os.X_OK):
                by_name[entry.name] = entry
    return [by_name[name] for name in sorted(by_name.keys())]


def _build_hook_env(vault: VaultConfig, src_path: str, log_path: Path) -> dict[str, str]:
    """Build sanitized PELAGO_* environment variables for post-drain hooks."""
    env = dict(os.environ)
    include_str = " ".join(vault.colocate.include_glob)
    exclude_str = " ".join(vault.colocate.exclude_glob)
    env.update(
        {
            "PELAGO_VAULT_NAME": vault.name,
            "PELAGO_VAULT": vault.name,
            "PELAGO_VAULT_CONF": vault.conf_path,
            "PELAGO_CONF_FILE": vault.conf_path,
            "PELAGO_VAULT_MOUNT": vault.mount,
            "PELAGO_VAULT_USER": vault.user,
            "PELAGO_VAULT_GROUP": vault.group,
            "PELAGO_MIGRATE_SRC": src_path,
            "PELAGO_SOURCE_DIR": src_path,
            "PELAGO_EXT_CHIA_BIN": vault.chia_bin,
            "PELAGO_INCLUDE_GLOB": include_str,
            "PELAGO_EXCLUDE_GLOB": exclude_str,
            "PELAGO_LOG_FILE": str(log_path),
            "PELAGO_STATE_DIR": str(get_state_dir()),
            "PELAGO_CONF_DIR": str(get_conf_dir()),
            "PELAGO_POOL_DIR": str(get_pool_dir()),
            "PELAGO_SHARE_DIR": str(get_share_dir()),
        }
    )
    return env


def _run_post_drain_hooks(
    vault: VaultConfig,
    drained_sources: Sequence[str],
    log_path: Path,
    logger: _MigrateLogger,
    *,
    simulate: bool,
) -> list[dict[str, object]]:
    """Run executable post-drain.d hooks safely via shell=False for drained sources."""
    hooks = _discover_post_drain_hooks()
    results: list[dict[str, object]] = []
    if not hooks or not drained_sources:
        return results

    for src in drained_sources:
        env = _build_hook_env(vault, src, log_path)
        for hook in hooks:
            if simulate:
                logger.log(
                    f"[MIGRATE] [SIMULATE] Would execute post-drain hook "
                    f"{hook.name} for {safe_display(src)}"
                )
                results.append(
                    {"hook": str(hook), "source": src, "returncode": 0, "simulated": True}
                )
                continue
            logger.log(f"[MIGRATE] Running post-drain hook {hook.name} for {safe_display(src)}")
            try:
                proc = subprocess.run(
                    [str(hook), src],
                    env=env,
                    shell=False,
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=300,
                )
                rc = proc.returncode
                if proc.stdout:
                    for line in proc.stdout.splitlines():
                        logger.log(f"[HOOK:{hook.name}] {line}")
                if proc.stderr:
                    for line in proc.stderr.splitlines():
                        logger.log(f"[HOOK:{hook.name}] {line}", error=(rc != 0))
                if rc != 0:
                    logger.log(
                        f"[MIGRATE] Warning: hook {hook.name} exited with status {rc}",
                        error=True,
                    )
            except (OSError, subprocess.SubprocessError) as exc:
                rc = 1
                logger.log(
                    f"[MIGRATE] Warning: hook {hook.name} failed to execute: {exc}",
                    error=True,
                )
            results.append(
                {"hook": str(hook), "source": src, "returncode": rc, "simulated": False}
            )
    return results


def _prune_empty_source_subdirs(src_root: str, backend: SystemBackend) -> int:
    """Remove empty subdirectories beneath src_root while preserving src_root itself."""
    if backend.is_simulate or not backend.is_dir(src_root):
        return 0
    removed = 0
    norm_root = os.path.normpath(src_root)
    for root, _dirs, _files in os.walk(norm_root, topdown=False):
        if os.path.normpath(root) == norm_root:
            continue
        try:
            with os.scandir(root) as it:
                if any(True for _ in it):
                    continue
            os.rmdir(root)
            removed += 1
        except OSError:
            pass
    return removed


def _pick_existing_dir_branch(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    unit: UnitInfo,
    *,
    backend: SystemBackend | None = None,
) -> BranchInfo | None:
    """Prefer existing RW branch for co-located dir units to avoid split directories."""
    if unit.unit_type != "dir":
        return None
    min_free = vault.effective_min_free_bytes
    for br in active_rw_branches(vault, snapshot):
        units_map = snapshot.branch_units.get((vault.name, br.path), {})
        existing = units_map.get(unit.rel_path)
        if existing is None:
            cand_dst = os.path.join(br.path, unit.rel_path)
            if not (
                branch_unit_exists(br.path, unit.rel_path, backend=backend)
                and (backend.is_dir(cand_dst) if backend is not None else os.path.isdir(cand_dst))
            ):
                continue
        delta_needed = (
            max(0, unit.size_bytes - existing.size_bytes)
            if existing is not None
            else unit.size_bytes
        )
        stats = snapshot.disk_stats.get(br.disk_root)
        avail = stats.avail_bytes if stats is not None else br.avail_bytes
        if avail >= delta_needed + min_free:
            return br
    return None


def _select_migrate_destination(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    unit: UnitInfo,
    *,
    busy_dst_disks: set[str],
    role: PoolRoleResolution,
    pool_vaults: Sequence[VaultConfig],
    backend: SystemBackend | None = None,
) -> BranchInfo | None:
    """Pick optimal RW destination branch using PoolSnapshot without FUSE probes."""
    existing_br = _pick_existing_dir_branch(vault, snapshot, unit, backend=backend)
    if existing_br is not None:
        return existing_br

    for cand_rel in (unit.rel_path, ""):
        cand = pick_destination_branch_for_size(
            vault,
            snapshot,
            unit.size_bytes,
            busy_disks=busy_dst_disks,
            role=role,
            pool_vaults=pool_vaults,
            rel_path=cand_rel,
            backend=backend,
        )
        if cand is not None:
            return cand
        cand_busy = pick_destination_branch_for_size(
            vault,
            snapshot,
            unit.size_bytes,
            busy_disks=(),
            role=role,
            pool_vaults=pool_vaults,
            rel_path=cand_rel,
            backend=backend,
        )
        if cand_busy is not None:
            return cand_busy
    return None


def _resolve_migrate_backend(
    backend: SystemBackend | None,
    simulate: bool,
) -> SystemBackend:
    """Wrap caller-supplied backends in SimulateOverlayBackend when simulate=True."""
    if backend is None:
        return get_backend(simulate=simulate)
    if simulate and not backend.is_simulate:
        return SimulateOverlayBackend(backend)
    return backend


def _prepare_migrate_user_paths(
    vault: VaultConfig,
    backend: SystemBackend,
    log_path: Path,
) -> None:
    """Ensure migrate log, lock, and state DB paths exist with vault_user ownership before priv-drop."""
    if backend.is_test_mode or os.geteuid() != 0 or vault.user == "root":
        return
    uid, gid = _resolve_uid_gid(vault.user, vault.group)
    if uid == 0 and gid == 0:
        return

    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        if not log_path.exists():
            fd = os.open(log_path, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chown(log_path, uid, gid)
    except OSError:
        pass

    vlock = vault_lock_path(vault.name)
    try:
        vlock.parent.mkdir(parents=True, exist_ok=True)
        if not vlock.exists():
            fd = os.open(vlock, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o644)
            os.close(fd)
        os.chown(vlock, uid, gid)
    except OSError:
        pass

    try:
        with _open_checked_vault_db(vault, readonly=False, run_quick_check=True) as db:
            for suffix in ("", "-journal"):
                p = Path(f"{db.db_path}{suffix}")
                if p.exists():
                    with suppress(OSError):
                        os.chown(p, uid, gid)
    except sqlite3.DatabaseError as exc:
        _emit_db_corruption_error(vault.name, exc, backend=backend)


def migrate_vault(
    vault: VaultConfig,
    *,
    sources: Sequence[MigrationSource] | None = None,
    cli_sources_explicit: bool = False,
    backend: SystemBackend | None = None,
    simulate: bool = False,
    skip_hooks: bool = False,
    json_output: bool = False,
) -> tuple[int, dict[str, object]]:
    """Execute zero-downtime parallel migration from legacy source dirs into vault branches."""
    eff_backend = _resolve_migrate_backend(backend, simulate)
    eff_sim = simulate or eff_backend.is_simulate
    log_path = _migrate_log_path(vault.name)
    logger = _MigrateLogger(
        vault.name,
        log_path=log_path,
        simulate=eff_sim,
        json_output=json_output,
    )

    resolved_sources = list(sources) if sources is not None else list(vault.migration_sources)
    if not resolved_sources:
        msg = "No migration sources configured or supplied"
        logger.log(f"[MIGRATE] {msg}", error=True)
        return 1, {"vault": vault.name, "status": "error", "error": msg}

    migrate_lock: FileLock | None = None
    pool_lock: FileLock | None = None
    vault_lock: FileLock | None = None
    if not eff_sim:
        migrate_lock = FileLock(_migrate_lock_path(vault.name), exclusive=True, blocking=False)
        try:
            migrate_lock.acquire()
        except BlockingIOError:
            msg = f"Migration already running for vault {vault.name}"
            logger.log(f"[MIGRATE] {msg}", error=True)
            return 1, {"vault": vault.name, "status": "busy", "error": msg}

    priv_mgr = PrivilegeManager(test_mode=eff_backend.is_test_mode)
    try:
        if not eff_sim:
            _prepare_migrate_user_paths(vault, eff_backend, log_path)
            if vault.pool:
                pool_lock = FileLock(pool_lock_path(vault.pool), exclusive=True, blocking=True)
                pool_lock.acquire()
            vault_lock = FileLock(vault_lock_path(vault.name), exclusive=True, blocking=True)
            vault_lock.acquire()

        existing_sources: list[MigrationSource] = []
        missing_sources: list[str] = []
        for src in resolved_sources:
            if not eff_backend.is_dir(src.path):
                missing_sources.append(src.path)
                if cli_sources_explicit:
                    msg = f"Migration source directory does not exist: {safe_display(src.path)}"
                    logger.log(f"[MIGRATE] {msg}", error=True)
                    return 1, {"vault": vault.name, "status": "error", "error": msg}
                logger.log(
                    f"[MIGRATE] Skipping missing migration source: {safe_display(src.path)}"
                )
                continue
            existing_sources.append(src)

        if not existing_sources:
            summary: dict[str, object] = {
                "vault": vault.name,
                "status": "completed",
                "simulate": eff_sim,
                "copied_units": 0,
                "copied_bytes": 0,
                "failed_units": 0,
                "deferred_units": 0,
                "missing_sources": missing_sources,
                "sources": [],
                "hooks": [],
            }
            _write_migrate_state(
                vault.name,
                {
                    "vault": vault.name,
                    "status": "completed",
                    "pid": os.getpid(),
                    "finished_at": time.time(),
                    "copied_units": 0,
                    "copied_bytes": 0,
                    "log_file": str(log_path),
                },
                simulate=eff_sim,
            )
            return 0, summary

        snapshot, pool_vaults, role = _build_snapshot_for_migrate(vault, eff_backend)
        rw_branches = active_rw_branches(vault, snapshot)
        if not rw_branches:
            msg = f"No writable (RW) destination branches available for vault {vault.name}"
            logger.log(f"[MIGRATE] {msg}", error=True)
            return 1, {"vault": vault.name, "status": "error", "error": msg}

        source_queues: list[_SourceQueueState] = []
        for idx, src in enumerate(existing_sources):
            units = scan_branch_units(src.path, vault.colocate, disk_name="migrate-src")
            total_b = sum(u.size_bytes for u in units)
            source_queues.append(
                _SourceQueueState(
                    index=idx,
                    source=src,
                    pending_units=list(units),
                    total_units=len(units),
                    total_bytes=total_b,
                )
            )
            logger.log(
                f"[MIGRATE] Queued {len(units)} unit(s) ({format_bytes(total_b)}) "
                f"from {safe_display(src.path)} (streams={src.streams})"
            )

        if all(not q.pending_units for q in source_queues):
            logger.log("[MIGRATE] All migration sources are already empty.")
            drained_paths = [q.source.path for q in source_queues]
            hook_results: list[dict[str, object]] = []
            if not skip_hooks:
                with priv_mgr.as_root():
                    hook_results = _run_post_drain_hooks(
                        vault, drained_paths, log_path, logger, simulate=eff_sim
                    )
            done_payload: dict[str, object] = {
                "vault": vault.name,
                "status": "completed",
                "pid": os.getpid(),
                "finished_at": time.time(),
                "copied_units": 0,
                "copied_bytes": 0,
                "failed_units": 0,
                "deferred_units": 0,
                "log_file": str(log_path),
            }
            _write_migrate_state(vault.name, done_payload, simulate=eff_sim)
            return 0, {
                **done_payload,
                "simulate": eff_sim,
                "sources": [
                    {
                        "path": q.source.path,
                        "streams": q.source.streams,
                        "total_units": 0,
                        "copied_units": 0,
                        "copied_bytes": 0,
                        "failed_units": 0,
                        "deferred_units": 0,
                    }
                    for q in source_queues
                ],
                "hooks": hook_results,
            }

        sim_snapshot = snapshot.clone()
        db: VaultStateDB | None = None
        if not eff_sim:
            try:
                db = _open_checked_vault_db(vault, readonly=False, run_quick_check=True)
            except sqlite3.DatabaseError as exc:
                _emit_db_corruption_error(vault.name, exc, backend=eff_backend)
                logger.log(f"[MIGRATE] Database integrity error: {exc}", error=True)
                return 1, {"vault": vault.name, "status": "error", "error": str(exc)}

        total_streams = sum(max(1, q.source.streams) for q in source_queues)
        max_workers = max(1, min(total_streams, max(len(rw_branches), total_streams), 32))
        started_at = time.time()

        _write_migrate_state(
            vault.name,
            {
                "vault": vault.name,
                "mode": "foreground",
                "status": "running",
                "pid": os.getpid(),
                "started_at": started_at,
                "log_file": str(log_path),
                "sources": [
                    {"path": q.source.path, "streams": q.source.streams, "units": q.total_units}
                    for q in source_queues
                ],
            },
            simulate=eff_sim,
        )

        drop_uid, drop_gid = _resolve_uid_gid(vault.user, vault.group)
        can_drop = _sources_accessible_as_user(
            priv_mgr, vault, [q.source.path for q in source_queues]
        )
        need_chown = (not eff_sim) and priv_mgr.is_root and (not can_drop) and (
            drop_uid != 0 or drop_gid != 0
        )

        job_meta: dict[str, tuple[_SourceQueueState, int, UnitInfo, BranchInfo]] = {}
        copied_files_out: dict[str, tuple[tuple[str, int, int, str], ...]] = {}
        active_ids: set[str] = set()
        progress_lock = threading.Lock()
        last_progress_ts: dict[str, float] = {}
        next_job_seq = 0

        def _busy_dst_disks() -> set[str]:
            return {br.disk_root for _, _, _, br in job_meta.values()}

        def _register_active_transfer(
            job: TransferJob,
            src_label: str,
            dst_label: str,
            unit: UnitInfo,
        ) -> None:
            if eff_sim or db is None:
                return
            db.upsert_active_transfer(
                ActiveTransfer(
                    transfer_id=job.job_id,
                    kind=TransferKind.MIGRATE,
                    vault=vault.name,
                    src_label=src_label,
                    dst_label=dst_label,
                    unit_type=unit.unit_type,
                    rel_path=unit.rel_path,
                    total_bytes=unit.size_bytes,
                    bytes_done=0,
                    started_at=time.time(),
                    updated_at=time.time(),
                    pid=os.getpid(),
                )
            )
            active_ids.add(job.job_id)

        def _schedule_next_for_source(q: _SourceQueueState) -> TransferJob | None:
            nonlocal next_job_seq
            while q.pending_units:
                slot = q.next_free_slot()
                if slot is None:
                    return None
                unit = q.pending_units[0]
                dst_br = _select_migrate_destination(
                    vault,
                    sim_snapshot,
                    unit,
                    busy_dst_disks=_busy_dst_disks(),
                    role=role,
                    pool_vaults=pool_vaults,
                    backend=eff_backend,
                )
                if dst_br is None:
                    q.pending_units.pop(0)
                    q.deferred_units += 1
                    logger.log(
                        f"[MIGRATE] Capacity floor reached; skipping {safe_display(unit.rel_path)} "
                        f"({format_bytes(unit.size_bytes)})",
                        error=True,
                    )
                    continue

                q.pending_units.pop(0)
                q.active_slots.add(slot)
                next_job_seq += 1
                job_id = f"migrate-{vault.name}-{next_job_seq}-{dst_br.disk_name}"
                src_path = os.path.join(q.source.path, unit.rel_path)
                dst_path = os.path.join(dst_br.path, unit.rel_path)

                sim_snapshot.apply_copy(vault.name, dst_br.path, unit, dst_br.disk_root)
                job = TransferJob(
                    job_id=job_id,
                    kind=TransferKind.MIGRATE,
                    vault=vault.name,
                    src_path=src_path,
                    dst_path=dst_path,
                    rel_path=unit.rel_path,
                    unit_type=unit.unit_type,
                    size_bytes=unit.size_bytes,
                    src_disk=f"migrate-src:{q.index}:{slot}",
                    dst_disk=dst_br.disk_root,
                    src_branch=q.source.path,
                    dst_branch=dst_br.path,
                    verify_checksum=vault.rebalance.verify_checksum,
                    non_posix=eff_backend.is_non_posix(src_path)
                    or eff_backend.is_non_posix(dst_br.path),
                    atomic_swap=False,
                    update_only=(unit.unit_type == "dir"),
                    remove_source=True,
                )
                job_meta[job_id] = (q, slot, unit, dst_br)
                _register_active_transfer(
                    job,
                    branch_disk_name(q.source.path) or q.source.path,
                    dst_br.disk_name,
                    unit,
                )
                logger.log(
                    f"[MIGRATE] Scheduling {safe_display(unit.rel_path)} "
                    f"({format_bytes(unit.size_bytes)}) -> {dst_br.disk_name}"
                )
                return job
            return None

        def _on_progress(job: TransferJob, done: int, _total: int) -> None:
            if eff_sim or db is None:
                return
            now_mono = time.monotonic()
            with progress_lock:
                prev = last_progress_ts.get(job.job_id, 0.0)
                if now_mono - prev < 0.4:
                    return
                last_progress_ts[job.job_id] = now_mono
            try:
                db.update_transfer_progress(job.job_id, done)
            except OSError:
                pass

        def _on_complete(res: TransferResult) -> list[TransferJob]:
            meta = job_meta.pop(res.job.job_id, None)
            copied_files = copied_files_out.pop(res.job.job_id, ())
            if meta is None:
                return []
            q, slot, unit, dst_br = meta
            q.active_slots.discard(slot)

            if not eff_sim and db is not None:
                active_ids.discard(res.job.job_id)
                db.delete_active_transfer(res.job.job_id)

            if res.success:
                if need_chown:
                    _chown_tree_to_vault(res.job.dst_path, drop_uid, drop_gid)
                if vault.integrity_active and not eff_sim and db is not None and copied_files:
                    _record_unit_transfer_manifest(
                        db,
                        unit_rel=unit.rel_path,
                        copied_files=copied_files,
                        src_disk_name="",
                        dst_disk_name=dst_br.disk_name,
                        src_removed=False,
                        now_ts=float(eff_backend.now()),
                    )
                q.copied_units += 1
                q.copied_bytes += res.bytes_copied
                logger.log(
                    f"[MIGRATE] Migrated {safe_display(unit.rel_path)} "
                    f"({format_bytes(unit.size_bytes)}) -> {dst_br.disk_name}"
                )
            elif res.cancelled:
                q.deferred_units += 1
                sim_snapshot.apply_delete(
                    vault.name, dst_br.path, unit.rel_path, unit.size_bytes, dst_br.disk_root
                )
            else:
                q.failed_units += 1
                sim_snapshot.apply_delete(
                    vault.name, dst_br.path, unit.rel_path, unit.size_bytes, dst_br.disk_root
                )
                logger.log(
                    f"[MIGRATE] Failed {safe_display(unit.rel_path)}: {res.error}",
                    error=True,
                )

            if res.cancelled:
                return []
            nxt = _schedule_next_for_source(q)
            return [nxt] if nxt is not None else []

        conflict_recorder = _make_conflict_recorder(
            vault,
            snapshot,
            eff_backend,
            db,
            logger,
            simulate=eff_sim,
        )

        def _migrate_worker(job: TransferJob, cancel_ev: threading.Event) -> TransferResult:
            return _execute_never_clobber_job(
                job,
                backend=eff_backend,
                cancel_event=cancel_ev,
                progress_cb=lambda done, total: _on_progress(job, done, total),
                conflict_recorder=conflict_recorder,
                branch_subdir=vault.branch_subdir,
                copied_files_out=copied_files_out,
            )

        initial_jobs: list[TransferJob] = []
        for q in source_queues:
            while True:
                job = _schedule_next_for_source(q)
                if job is None:
                    break
                initial_jobs.append(job)

        scheduler = SpindleScheduler(
            max_workers=max_workers,
            priv_mgr=priv_mgr,
            backend=eff_backend,
        )

        cancelled = False
        try:
            if initial_jobs:
                if can_drop and priv_mgr.is_root:
                    with priv_mgr.as_user(vault.user, vault.group):
                        scheduler.run(
                            initial_jobs,
                            worker_fn=_migrate_worker,
                            progress_cb=_on_progress,
                            on_complete=_on_complete,
                        )
                else:
                    scheduler.run(
                        initial_jobs,
                        worker_fn=_migrate_worker,
                        progress_cb=_on_progress,
                        on_complete=_on_complete,
                    )
            cancelled = scheduler.cancel_event.is_set()
        finally:
            if not eff_sim and db is not None:
                for tid in list(active_ids):
                    try:
                        db.delete_active_transfer(tid)
                    except OSError:
                        pass
                active_ids.clear()
                db.close()

        drained_sources: list[str] = []
        if not cancelled:
            for q in source_queues:
                if q.failed_units == 0 and q.deferred_units == 0:
                    if not eff_sim:
                        _prune_empty_source_subdirs(q.source.path, eff_backend)
                    drained_sources.append(q.source.path)

        hook_results = []
        if not skip_hooks and not cancelled and drained_sources:
            with priv_mgr.as_root():
                hook_results = _run_post_drain_hooks(
                    vault, drained_sources, log_path, logger, simulate=eff_sim
                )

        total_copied_units = sum(q.copied_units for q in source_queues)
        total_copied_bytes = sum(q.copied_bytes for q in source_queues)
        total_failed = sum(q.failed_units for q in source_queues)
        total_deferred = sum(q.deferred_units for q in source_queues)

        status_str = (
            "cancelled"
            if cancelled
            else ("failed" if total_failed > 0 else ("capacity_floor" if total_deferred > 0 else "completed"))
        )
        exit_code = 0 if status_str == "completed" else (2 if status_str == "capacity_floor" else 1)

        final_summary: dict[str, object] = {
            "vault": vault.name,
            "status": status_str,
            "simulate": eff_sim,
            "started_at": started_at,
            "finished_at": time.time(),
            "copied_units": total_copied_units,
            "copied_bytes": total_copied_bytes,
            "failed_units": total_failed,
            "deferred_units": total_deferred,
            "missing_sources": missing_sources,
            "drained_sources": drained_sources,
            "log_file": str(log_path),
            "sources": [
                {
                    "path": q.source.path,
                    "streams": q.source.streams,
                    "total_units": q.total_units,
                    "total_bytes": q.total_bytes,
                    "copied_units": q.copied_units,
                    "copied_bytes": q.copied_bytes,
                    "failed_units": q.failed_units,
                    "deferred_units": q.deferred_units,
                }
                for q in source_queues
            ],
            "hooks": hook_results,
        }
        _write_migrate_state(
            vault.name,
            {
                "vault": vault.name,
                "mode": "foreground",
                "status": status_str,
                "pid": os.getpid(),
                "started_at": started_at,
                "finished_at": final_summary["finished_at"],
                "copied_units": total_copied_units,
                "copied_bytes": total_copied_bytes,
                "failed_units": total_failed,
                "deferred_units": total_deferred,
                "log_file": str(log_path),
            },
            simulate=eff_sim,
        )
        return exit_code, final_summary
    finally:
        if vault_lock is not None:
            vault_lock.release()
        if pool_lock is not None:
            pool_lock.release()
        if migrate_lock is not None:
            migrate_lock.release()


def _start_background_migration(
    vault: VaultConfig,
    opts: _MigrateOptions,
    sources: Sequence[MigrationSource],
    backend: SystemBackend,
) -> tuple[int, dict[str, object]]:
    """Launch migration asynchronously via systemd-run or detached subprocess fallback."""
    lock_path = _migrate_lock_path(vault.name)
    if FileLock.is_path_locked(lock_path):
        msg = f"Migration already running for vault {vault.name}"
        return 1, {"vault": vault.name, "status": "busy", "error": msg}

    fg_cmd: list[str] = [
        sys.executable,
        "-m",
        "pelago.migrate",
        "--foreground",
        "--vault",
        vault.name,
    ]
    if opts.simulate:
        fg_cmd.append("--simulate")
    if opts.skip_hooks:
        fg_cmd.append("--skip-hooks")
    if opts.streams_override is not None:
        fg_cmd.extend(["--streams", str(opts.streams_override)])
    for src in sources:
        fg_cmd.extend(["--source", f"{src.path}:{src.streams}"])

    log_path = _migrate_log_path(vault.name)
    if opts.simulate:
        payload: dict[str, object] = {
            "vault": vault.name,
            "mode": "systemd" if _systemd_available(backend) else "subprocess",
            "status": "simulated",
            "simulate": True,
            "command": fg_cmd,
            "log_file": str(log_path),
        }
        return 0, payload

    pkg_root = str(Path(__file__).resolve().parent.parent)
    existing_pp = os.environ.get("PYTHONPATH", "")
    pp_parts = [p for p in existing_pp.split(os.pathsep) if p and p != pkg_root]
    eff_pythonpath = os.pathsep.join([pkg_root, *pp_parts])

    if _systemd_available(backend):
        unit_name = _systemd_unit_name(vault.name)
        env_args: list[str] = [f"--setenv=PYTHONPATH={eff_pythonpath}"]
        for key in sorted(os.environ):
            if key.startswith("PELAGO_"):
                env_args.append(f"--setenv={key}={os.environ[key]}")
        cmd = [
            "systemd-run",
            f"--unit={unit_name}",
            "--collect",
            "--property=Nice=19",
            "--property=IOSchedulingClass=idle",
            *env_args,
            "--",
            *fg_cmd,
        ]
        res = backend.run_command(cmd, check=False)
        if res.returncode != 0:
            err = (res.stderr or res.stdout or "systemd-run failed").strip()
            return 1, {
                "vault": vault.name,
                "mode": "systemd",
                "status": "error",
                "unit": f"{unit_name}.service",
                "error": err,
            }
        state_payload: dict[str, object] = {
            "vault": vault.name,
            "mode": "systemd",
            "unit": f"{unit_name}.service",
            "pid": 0,
            "status": "running",
            "started_at": time.time(),
            "log_file": str(log_path),
            "command": shlex.join(cmd),
        }
        _write_migrate_state(vault.name, state_payload, simulate=False)
        return 0, state_payload

    bg_env = dict(os.environ)
    bg_env["PYTHONPATH"] = eff_pythonpath
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8", errors="surrogateescape") as log_fh:
        proc = subprocess.Popen(
            fg_cmd,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
            env=bg_env,
        )

    state_payload = {
        "vault": vault.name,
        "mode": "subprocess",
        "unit": "",
        "pid": proc.pid,
        "status": "running",
        "started_at": time.time(),
        "log_file": str(log_path),
        "command": shlex.join(fg_cmd),
    }
    _write_migrate_state(vault.name, state_payload, simulate=False)
    return 0, state_payload


def _status_migration(
    vault: VaultConfig,
    backend: SystemBackend,
) -> tuple[int, dict[str, object]]:
    """Inspect current or last-known migration status from lock, state, systemd, and DB."""
    state = _read_migrate_state(vault.name)
    lock_held = FileLock.is_path_locked(_migrate_lock_path(vault.name))

    unit_name = str(state.get("unit") or f"{_systemd_unit_name(vault.name)}.service")
    systemd_active = ""
    if _systemd_available(backend):
        proc = backend.systemctl(["is-active", unit_name], check=False)
        systemd_active = proc.stdout.strip()

    raw_pid = state.get("pid")
    pid = int(raw_pid) if isinstance(raw_pid, int) and not isinstance(raw_pid, bool) else 0
    pid_alive = _is_pid_alive(pid) if pid > 0 else False

    running = lock_held or (systemd_active == "active") or pid_alive
    status_str = "running" if running else str(state.get("status") or "idle")

    active_transfers: list[dict[str, object]] = []
    try:
        with VaultStateDB(
            vault.name,
            state_dir=get_state_dir(),
            readonly=True,
            vault_user=vault.user,
        ) as db:
            for tr in db.get_active_transfers(include_stale=False):
                if tr.kind == TransferKind.MIGRATE:
                    active_transfers.append(
                        {
                            "transfer_id": tr.transfer_id,
                            "rel_path": tr.rel_path,
                            "src_label": tr.src_label,
                            "dst_label": tr.dst_label,
                            "unit_type": tr.unit_type,
                            "total_bytes": tr.total_bytes,
                            "bytes_done": tr.bytes_done,
                            "pid": tr.pid,
                        }
                    )
    except OSError:
        pass

    log_path = _migrate_log_path(vault.name)
    tail = _tail_log_lines(log_path, max_lines=20)
    payload: dict[str, object] = {
        "vault": vault.name,
        "status": status_str,
        "running": running,
        "lock_held": lock_held,
        "mode": state.get("mode", ""),
        "unit": unit_name if state.get("mode") == "systemd" or systemd_active else "",
        "systemd_state": systemd_active,
        "pid": pid,
        "pid_alive": pid_alive,
        "started_at": state.get("started_at"),
        "finished_at": state.get("finished_at"),
        "copied_units": state.get("copied_units", 0),
        "copied_bytes": state.get("copied_bytes", 0),
        "failed_units": state.get("failed_units", 0),
        "deferred_units": state.get("deferred_units", 0),
        "active_transfers": active_transfers,
        "log_file": str(log_path),
        "log_tail": tail,
    }
    return 0, payload


def _emit_result(
    payload: dict[str, object],
    *,
    json_output: bool,
    mode: str,
    exit_code: int,
) -> None:
    """Print human-readable or JSON CLI output."""
    if json_output:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return

    vault = str(payload.get("vault", ""))
    if payload.get("error"):
        print(f"Error [{vault}]: {payload['error']}", file=sys.stderr)
        return

    if mode == "status":
        print(
            f"Migration status [{vault}]: {payload['status']} "
            f"(running={payload['running']}, pid={payload['pid']}, "
            f"copied={payload['copied_units']} units / "
            f"{format_bytes(_as_int(payload.get('copied_bytes')))})"
        )
        transfers = payload.get("active_transfers")
        if isinstance(transfers, list) and transfers:
            for tr in transfers:
                if isinstance(tr, dict):
                    total_b = _as_int(tr.get("total_bytes"))
                    done_b = _as_int(tr.get("bytes_done"))
                    pct = (done_b * 100.0 / total_b) if total_b > 0 else 100.0
                    print(
                        f"  active: {tr.get('rel_path')} ({tr.get('src_label')} -> "
                        f"{tr.get('dst_label')}) {format_bytes(done_b)}/{format_bytes(total_b)} "
                        f"({pct:.1f}%)"
                    )
        tail = payload.get("log_tail")
        if isinstance(tail, list) and tail:
            print("Recent log lines:")
            for line in tail[-10:]:
                print(f"  {line}")
        return

    if mode == "background":
        if payload.get("simulate"):
            print(
                f"[SIMULATE] Would start background migration for {vault} via "
                f"{payload.get('mode')}: {payload.get('command')}"
            )
        elif payload.get("mode") == "systemd":
            print(
                f"Started background migration for {vault} as systemd unit "
                f"{payload.get('unit')} (log: {payload.get('log_file')})"
            )
        else:
            print(
                f"Started background migration for {vault} "
                f"(pid={payload.get('pid')}, log={payload.get('log_file')})"
            )
        return

    if exit_code == 0:
        print(
            f"[{vault}] Migration {payload.get('status')}: "
            f"{payload.get('copied_units', 0)} unit(s), "
            f"{format_bytes(_as_int(payload.get('copied_bytes')))}"
        )


def run_migrate_cli(
    argv: list[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    json_output: bool = False,
) -> int:
    """CLI entrypoint for `pelago migrate`."""
    try:
        opts = _parse_migrate_args(
            argv,
            vault_name=vault_name,
            simulate=simulate,
            json_output=json_output,
        )
    except ValueError as exc:
        if json_output or ("--json" in argv):
            print(json.dumps({"status": "error", "error": str(exc)}, indent=2))
        else:
            print(f"Error: {exc}", file=sys.stderr)
        return 1

    if opts.help_requested:
        _print_help()
        return 0

    if not opts.vault_name:
        msg = "Vault name is required"
        if opts.json_output:
            print(json.dumps({"status": "error", "error": msg}, indent=2))
        else:
            print(f"Error: {msg}", file=sys.stderr)
            _print_help()
        return 1

    try:
        vault = load_vault_config(opts.vault_name)
    except ConfigError as exc:
        if opts.json_output:
            print(
                json.dumps(
                    {"vault": opts.vault_name, "status": "error", "error": str(exc)},
                    indent=2,
                )
            )
        else:
            print(f"Error: {exc}", file=sys.stderr)
        return 1

    backend = get_backend(simulate=opts.simulate)
    sources, cli_explicit = _resolve_sources(vault, opts)

    if opts.mode == "status":
        rc, payload = _status_migration(vault, backend)
        _emit_result(payload, json_output=opts.json_output, mode="status", exit_code=rc)
        return rc

    if opts.mode == "background":
        if not sources:
            payload = {
                "vault": vault.name,
                "status": "error",
                "error": "No migration sources configured or supplied",
            }
            _emit_result(payload, json_output=opts.json_output, mode="background", exit_code=1)
            return 1
        if cli_explicit:
            for src in sources:
                if not backend.is_dir(src.path):
                    payload = {
                        "vault": vault.name,
                        "status": "error",
                        "error": f"Migration source directory does not exist: {safe_display(src.path)}",
                    }
                    _emit_result(
                        payload, json_output=opts.json_output, mode="background", exit_code=1
                    )
                    return 1
        rc, payload = _start_background_migration(vault, opts, sources, backend)
        _emit_result(payload, json_output=opts.json_output, mode="background", exit_code=rc)
        return rc

    rc, payload = migrate_vault(
        vault,
        sources=sources,
        cli_sources_explicit=cli_explicit,
        backend=backend,
        simulate=opts.simulate,
        skip_hooks=opts.skip_hooks,
        json_output=opts.json_output,
    )
    if opts.json_output or rc != 0 or payload.get("status") == "completed":
        if not opts.json_output and rc == 0 and payload.get("copied_units", 0) == 0:
            pass
        else:
            _emit_result(payload, json_output=opts.json_output, mode="foreground", exit_code=rc)
    return rc


def main(argv: list[str] | None = None) -> int:
    """Module entrypoint for `python3 -m pelago.migrate`."""
    return run_migrate_cli(sys.argv[1:] if argv is None else argv)


__all__ = [
    "main",
    "migrate_vault",
    "run_migrate_cli",
]

if __name__ == "__main__":
    raise SystemExit(main())
