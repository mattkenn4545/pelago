"""Provisioning, mountpoint locking, systemd units, and live mergerfs sync for Pelago."""

from __future__ import annotations

import grp
import os
import pwd
import shutil
import stat
import sys
from collections.abc import Sequence
from pathlib import Path

from pelago import get_conf_dir, get_pool_dir, get_share_dir
from pelago.conf import (
    ConfigError,
    atomic_write_text,
    build_mergerfs_options,
    derive_create_policy,
    list_pools,
    list_vaults,
    load_pool_config,
    load_vault_config,
    vaults_in_pool,
)
from pelago.models import (
    DiskFilesystem,
    DiskSpec,
    DiskState,
    PoolConfig,
    SplitClass,
    VaultConfig,
    resolve_disk_filesystem,
    resolve_disk_mkfs_args,
    resolve_disk_mount_path,
)
from pelago.planner import resolve_vault_role
from pelago.scanner import (
    classify_path_detail,
    is_ignored_entry_name,
    resolve_vault_branch_specs,
)
from pelago.sys_ops import (
    PrivilegeManager,
    SystemBackend,
    get_backend,
    safe_display,
    systemd_escape_mount,
)

__all__ = [
    "check_device_collisions",
    "ensure_timer_enabled",
    "render_disk_mount_unit",
    "render_vault_mount_unit",
    "resolve_part1_path",
    "run_pool_setup_cli",
    "run_setup_cli",
    "setup_pool",
    "setup_vault",
    "sync_pool_live_options",
    "sync_spanning_dirs",
    "sync_vault_live_options",
    "systemd_unit_dir",
]


def systemd_unit_dir() -> Path:
    """Return the directory where systemd .mount units are written."""
    override = os.environ.get("PELAGO_SYSTEMD_UNIT_DIR", "").strip()
    return Path(override) if override else Path("/etc/systemd/system")


def resolve_part1_path(disk_path: str) -> str:
    """Resolve the first GPT partition device path matching 0.5.5 rules."""
    if disk_path.startswith("/dev/disk/"):
        return f"{disk_path}-part1"
    if disk_path and disk_path[-1].isdigit():
        return f"{disk_path}p1"
    return f"{disk_path}1"


def _resolve_template_dir(template_dir: Path | None) -> Path:
    return template_dir if template_dir is not None else get_share_dir() / "systemd"


def render_disk_mount_unit(
    owner_label: str,
    slot: str,
    disk_id: str,
    label: str,
    mount_path: str,
    *,
    filesystem: str | DiskFilesystem = DiskFilesystem.EXT4,
    mount_what: str = "",
    mount_options: str = "",
    template_dir: Path | None = None,
    unit_dir: Path | None = None,
) -> Path:
    """Render and atomically write a systemd .mount unit for a physical disk."""
    tpl_dir = _resolve_template_dir(template_dir)
    tpl_path = tpl_dir / "disk.mount.in"
    if not tpl_path.is_file():
        raise FileNotFoundError(f"Systemd disk template not found: {tpl_path}")

    eff_fs = DiskFilesystem(filesystem)
    if eff_fs == DiskFilesystem.XFS:
        eff_what = mount_what or f"/dev/disk/by-partlabel/{label}"
        eff_opts = mount_options or "noatime,nofail,x-systemd.device-timeout=12s"
    else:
        eff_what = mount_what or f"/dev/disk/by-label/{label}"
        eff_opts = mount_options or "noatime,nodiratime,nofail,x-systemd.device-timeout=12s"

    unit_name = systemd_escape_mount(mount_path)
    content = tpl_path.read_text(encoding="utf-8")
    rendered = (
        content.replace("@VAULT_NAME@", owner_label)
        .replace("@SLOT@", slot)
        .replace("@DISK_ID@", disk_id)
        .replace("@LABEL@", label)
        .replace("@MOUNT_WHAT@", eff_what)
        .replace("@FS_TYPE@", eff_fs.value)
        .replace("@MOUNT_OPTIONS@", eff_opts)
        .replace("@MOUNT_PATH@", mount_path)
    )
    if not rendered.endswith("\n"):
        rendered += "\n"
    target = (unit_dir if unit_dir is not None else systemd_unit_dir()) / unit_name
    return atomic_write_text(target, rendered, mode=0o644)


def render_vault_mount_unit(
    vault_cfg: VaultConfig,
    *,
    template_dir: Path | None = None,
    unit_dir: Path | None = None,
    staging_write_gate_mode: str = "RW",
) -> Path:
    """Render and atomically write a systemd mergerfs .mount unit for vault_cfg."""
    tpl_dir = _resolve_template_dir(template_dir)
    tpl_path = tpl_dir / "vault.mount.in"
    if not tpl_path.is_file():
        raise FileNotFoundError(f"Systemd vault template not found: {tpl_path}")

    disks = vault_cfg.pool_config.disks if vault_cfg.pool_config is not None else vault_cfg.disks
    disk_base = (
        vault_cfg.pool_config.disk_mount_base
        if vault_cfg.pool_config is not None and vault_cfg.pool_config.disk_mount_base
        else vault_cfg.disk_mount_base
    ).rstrip("/")
    has_state_overrides = any(d.state != DiskState.NORMAL for d in disks)
    has_explicit_mounts = any(d.mount_path for d in disks)

    if (has_state_overrides or has_explicit_mounts) and disks:
        parts: list[str] = []
        for d in disks:
            if d.state in (DiskState.DRAINED, DiskState.REMOVING):
                mode = "RO"
            elif d.state == DiskState.CORDONED:
                mode = "NC"
            else:
                mode = "RW"
            mdir = resolve_disk_mount_path(d, disk_base)
            parts.append(f"{mdir}/{vault_cfg.branch_subdir}={mode}")
        what_spec = ":".join(parts)
    else:
        what_spec = f"{disk_base}/disk*/{vault_cfg.branch_subdir}"

    req_mounts: list[str] = []
    stage_mode = "NC" if staging_write_gate_mode.strip().upper() == "NC" else "RW"
    stage_prefixes = ""
    for st_spec in vault_cfg.resolved_staging:
        sp = st_spec.path.rstrip("/")
        stage_prefixes += f"{sp}={stage_mode}:"
        req_mounts.append(sp)
    if stage_prefixes:
        what_spec = f"{stage_prefixes}{what_spec}"

    for seed in vault_cfg.mirrors.seeds:
        sd = seed.path.rstrip("/")
        what_spec = f"{what_spec}:{sd}=RO"
        req_mounts.append(sd)

    managed_units = [
        systemd_escape_mount(resolve_disk_mount_path(d, disk_base))
        for d in disks
        if d.managed
    ]
    unmanaged_units = [
        systemd_escape_mount(resolve_disk_mount_path(d, disk_base))
        for d in disks
        if not d.managed
    ]
    extra_lines: list[str] = []
    if unmanaged_units:
        extra_lines.append(f"After=local-fs.target {' '.join(unmanaged_units)}")
    if req_mounts:
        extra_lines.append(f"RequiresMountsFor={' '.join(req_mounts)}")
    extra_req_line = "\n".join(extra_lines)

    mergerfs_opts = build_mergerfs_options(
        vault_cfg, staging_write_gate_mode=staging_write_gate_mode
    )

    unit_name = systemd_escape_mount(vault_cfg.mount)
    content = tpl_path.read_text(encoding="utf-8")
    rendered = (
        content.replace("@VAULT_NAME@", vault_cfg.name)
        .replace("@DISK_UNITS@", " ".join(managed_units))
        .replace("@EXTRA_REQUIRES_MOUNTS@", extra_req_line)
        .replace("@MERGERFS_WHAT@", what_spec)
        .replace("@VAULT_MOUNT@", vault_cfg.mount)
        .replace("@MERGERFS_OPTIONS@", mergerfs_opts)
    )
    if not rendered.endswith("\n"):
        rendered += "\n"
    target = (unit_dir if unit_dir is not None else systemd_unit_dir()) / unit_name
    return atomic_write_text(target, rendered, mode=0o644)


def _is_mergerfs_mounted(vault_cfg: VaultConfig, backend: SystemBackend) -> bool:
    if not vault_cfg.mount:
        return False
    if backend.is_test_mode:
        return backend.is_mounted(vault_cfg.mount)
    entry = backend.find_mount_for_path(vault_cfg.mount)
    if entry is None:
        return False
    return (
        entry.mount_point.rstrip("/") == vault_cfg.mount.rstrip("/")
        and entry.fstype == "fuse.mergerfs"
    )


def sync_vault_live_options(
    vault_cfg: VaultConfig,
    *,
    backend: SystemBackend | None = None,
    staging_write_gate_mode: str = "RW",
) -> list[str]:
    """Push live mergerfs runtime options via native os.setxattr onto .mergerfs."""
    active_backend = backend if backend is not None else get_backend()
    if not _is_mergerfs_mounted(vault_cfg, active_backend):
        return []

    ctrl = os.path.join(vault_cfg.mount, ".mergerfs")
    create_policy = derive_create_policy(
        vault_cfg, staging_write_gate_mode=staging_write_gate_mode
    )
    drop_cache = "true" if vault_cfg.storage.drop_cache_on_close else "false"
    updates: list[tuple[str, str]] = [
        ("user.mergerfs.category.create", create_policy),
        ("user.mergerfs.minfreespace", f"{vault_cfg.storage.min_free_gib}G"),
        ("user.mergerfs.cache.files", vault_cfg.storage.cache_mode.value),
        ("user.mergerfs.dropcacheonclose", drop_cache),
    ]
    if vault_cfg.resolved_staging:
        updates.append(("user.mergerfs.parallel-direct-writes", "true"))

    applied: list[str] = []
    for attr, val in updates:
        try:
            active_backend.setxattr(ctrl, attr, val)
            applied.append(attr)
        except OSError:
            continue
    return applied


def sync_pool_live_options(
    pool_name: str,
    *,
    backend: SystemBackend | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
) -> dict[str, list[str]]:
    """Sync live mergerfs runtime options across all vaults belonging to pool_name."""
    active_backend = backend if backend is not None else get_backend()
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    results: dict[str, list[str]] = {}
    for vname in vaults_in_pool(pool_name, conf_dir=cdir):
        try:
            vcfg = load_vault_config(vname, conf_dir=cdir, pool_dir=pdir)
        except (ConfigError, FileNotFoundError):
            continue
        results[vname] = sync_vault_live_options(vcfg, backend=active_backend)
    return results


def ensure_timer_enabled(
    vault_cfg: VaultConfig,
    *,
    backend: SystemBackend | None = None,
    start_initial_reconcile: bool = False,
) -> str:
    """Enable pelago-pool-reconcile@<pool>.timer (pooled) or pelago-reconcile@<vault>.timer."""
    if not vault_cfg.rebalance.enabled:
        return ""
    active_backend = backend if backend is not None else get_backend()
    if vault_cfg.pool:
        timer_unit = f"pelago-pool-reconcile@{vault_cfg.pool}.timer"
        svc_unit = f"pelago-pool-reconcile@{vault_cfg.pool}.service"
    else:
        timer_unit = f"pelago-reconcile@{vault_cfg.name}.timer"
        svc_unit = f"pelago-reconcile@{vault_cfg.name}.service"

    active_backend.systemctl(["enable", "--now", timer_unit])
    if start_initial_reconcile and vault_cfg.storage.replication > 1:
        active_backend.systemctl(["start", "--no-block", svc_unit])
    return timer_unit


def _resolve_uid_gid(user: str, group: str) -> tuple[int, int] | None:
    try:
        uid = pwd.getpwnam(user).pw_uid
        gid = grp.getgrnam(group).gr_gid
        return uid, gid
    except KeyError:
        return None


def _mirror_rel_dir_across_branches(
    rel_dir: str,
    rw_branches: Sequence[str],
    vault_cfg: VaultConfig,
    backend: SystemBackend,
) -> None:
    if not rel_dir or backend.is_simulate:
        return
    ref_mode = 0o775
    ref_uid_gid: tuple[int, int] | None = None
    for br in rw_branches:
        cand = os.path.join(br, rel_dir)
        if os.path.isdir(cand):
            try:
                st = os.stat(cand)
                ref_mode = stat.S_IMODE(st.st_mode)
                ref_uid_gid = (st.st_uid, st.st_gid)
            except OSError:
                pass
            break

    is_root = os.geteuid() == 0
    if ref_uid_gid is None and is_root:
        ref_uid_gid = _resolve_uid_gid(vault_cfg.user, vault_cfg.group)

    for br in rw_branches:
        target = os.path.join(br, rel_dir)
        if not os.path.isdir(target):
            backend.mkdir(target, mode=ref_mode, parents=True, exist_ok=True)
            try:
                os.chmod(target, ref_mode)
            except OSError:
                pass
            if is_root and ref_uid_gid is not None:
                try:
                    os.chown(target, ref_uid_gid[0], ref_uid_gid[1])
                except OSError:
                    pass


def sync_spanning_dirs(
    vault_cfg: VaultConfig,
    *,
    backend: SystemBackend | None = None,
) -> int:
    """Ensure spanning directories (depth < co-locate depth) exist across all active RW branches."""
    active_backend = backend if backend is not None else get_backend()
    if active_backend.is_simulate:
        return 0

    specs = resolve_vault_branch_specs(vault_cfg, active_backend)
    stage_set = {st.path.rstrip("/") for st in vault_cfg.resolved_staging}
    rw_branches: list[str] = []
    for bpath, mode in specs:
        if mode != "RW" or bpath.rstrip("/") in stage_set:
            continue
        if active_backend.is_dir(bpath):
            rw_branches.append(bpath)

    if not rw_branches:
        return 0

    mirrored = 0
    for rp, rd in vault_cfg.colocate.rules:
        pdepth = rp.count("/") + 1 if rp else 0
        if rd == 0 or rd > pdepth:
            cur = ""
            for part in rp.split("/"):
                if not part:
                    continue
                cur = f"{cur}/{part}" if cur else part
                _mirror_rel_dir_across_branches(cur, rw_branches, vault_cfg, active_backend)
                mirrored += 1

    if vault_cfg.colocate.depth == 0 and not vault_cfg.colocate.rules:
        return mirrored

    visited: set[str] = set()
    queue: list[str] = [""]
    q_idx = 0
    while q_idx < len(queue):
        rel_parent = queue[q_idx]
        q_idx += 1
        for br in rw_branches:
            scan_dir = os.path.join(br, rel_parent) if rel_parent else br
            if not os.path.isdir(scan_dir):
                continue
            try:
                with os.scandir(scan_dir) as it:
                    entries = sorted(it, key=lambda e: e.name)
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
                cls, _, is_rule_root_zero = classify_path_detail(child_rel, vault_cfg.colocate)
                if cls == SplitClass.SPAN:
                    visited.add(child_rel)
                    _mirror_rel_dir_across_branches(
                        child_rel, rw_branches, vault_cfg, active_backend
                    )
                    mirrored += 1
                    queue.append(child_rel)
                elif is_rule_root_zero:
                    visited.add(child_rel)
                    _mirror_rel_dir_across_branches(
                        child_rel, rw_branches, vault_cfg, active_backend
                    )
                    mirrored += 1
    return mirrored


def check_device_collisions(
    vault_cfg: VaultConfig,
    *,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
) -> None:
    """Verify standalone vault devices do not collide with any other pool or standalone vault."""
    if vault_cfg.pool or not vault_cfg.disks:
        return
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    my_devs = {d.device for d in vault_cfg.disks if d.device}
    my_mounts = {resolve_disk_mount_path(d, vault_cfg.disk_mount_base) for d in vault_cfg.disks if d.mount_path}

    for pname in list_pools(pdir):
        try:
            pcfg = load_pool_config(pname, pool_dir=pdir)
        except (ConfigError, FileNotFoundError):
            continue
        for d in pcfg.disks:
            if d.device and d.device in my_devs:
                raise ConfigError(
                    f"Physical device {d.device!r} in vault {vault_cfg.name!r} is already "
                    f"claimed by pool {pname!r} ({pcfg.conf_path})."
                )
            pm = resolve_disk_mount_path(d, pcfg.disk_mount_base)
            if pm in my_mounts:
                raise ConfigError(
                    f"Mount path {pm!r} in vault {vault_cfg.name!r} is already "
                    f"claimed by pool {pname!r} ({pcfg.conf_path})."
                )

    for vname in list_vaults(cdir):
        if vname == vault_cfg.name:
            continue
        try:
            other = load_vault_config(vname, conf_dir=cdir, pool_dir=pdir, check_siblings=False)
        except (ConfigError, FileNotFoundError):
            continue
        if other.pool:
            continue
        for d in other.disks:
            if d.device and d.device in my_devs:
                raise ConfigError(
                    f"Physical device {d.device!r} in vault {vault_cfg.name!r} is already "
                    f"claimed by vault {vname!r} ({other.conf_path})."
                )
            om = resolve_disk_mount_path(d, other.disk_mount_base)
            if om in my_mounts:
                raise ConfigError(
                    f"Mount path {om!r} in vault {vault_cfg.name!r} is already "
                    f"claimed by vault {vname!r} ({other.conf_path})."
                )


def _prepare_physical_disks(
    disks: Sequence[DiskSpec],
    *,
    disk_label_prefix: str,
    ext4_mkfs_args: Sequence[str],
    backend: SystemBackend,
    disk_mount_base: str = "",
    filesystem: DiskFilesystem = DiskFilesystem.EXT4,
    mkfs_args: Sequence[str] = (),
) -> list[str]:
    """Validate, partition (GPT), and format uninitialized managed drives (ext4/xfs)."""
    slots: list[str] = []
    for d in disks:
        slots.append(d.slot)
        if not d.managed:
            mdir = resolve_disk_mount_path(d, disk_mount_base)
            print(f"--- Checking unmanaged disk{d.slot}: {mdir} ---")
            if not backend.is_dir(mdir):
                raise ConfigError(
                    f"Unmanaged disk{d.slot} mount directory does not exist: {mdir}"
                )
            if not backend.is_test_mode and not backend.is_mounted(mdir):
                raise ConfigError(
                    f"Unmanaged disk{d.slot} path {mdir} is not mounted. "
                    "Mount the filesystem first before running Pelago setup."
                )
            if backend.is_non_posix(mdir):
                fstype = backend.get_fstype(mdir) or "unknown"
                raise ConfigError(
                    f"Unmanaged disk{d.slot} path {mdir} uses non-POSIX filesystem {fstype!r}; "
                    "backing disks require a POSIX filesystem (e.g. ext4, xfs, btrfs, zfs)."
                )
            print(f"Verified pre-mounted unmanaged POSIX disk{d.slot} at {mdir}.")
            continue

        if not os.path.exists(d.device):
            raise FileNotFoundError(f"Expected block device not found: {d.device}")
        try:
            st = os.stat(d.device)
        except OSError as exc:
            raise OSError(f"Failed to stat device {d.device}: {exc}") from exc
        if not stat.S_ISBLK(st.st_mode):
            raise ConfigError(f"Expected block device for disk{d.slot}: {d.device}")

        eff_fs = resolve_disk_filesystem(d, filesystem)
        eff_args = resolve_disk_mkfs_args(
            eff_fs, mkfs_args=mkfs_args, ext4_mkfs_args=ext4_mkfs_args
        )
        label = f"{disk_label_prefix}{d.slot}"
        real_dev = os.path.realpath(d.device)
        print(f"--- Checking disk{d.slot} ({eff_fs.value}): {d.device} ({real_dev}) ---")

        lsblk_fs = backend.run_command(["lsblk", "-no", "FSTYPE", real_dev])
        fstypes = [line.strip() for line in lsblk_fs.stdout.splitlines() if line.strip()]
        if "zfs_member" in fstypes:
            raise ConfigError(
                f"{real_dev} contains a zfs_member signature! Aborting for safety."
            )

        smart = backend.run_command(["smartctl", "-H", real_dev])
        for line in smart.stdout.splitlines():
            if "SMART overall-health" in line or "SMART Health Status" in line:
                print(line)

        part_path = resolve_part1_path(d.device)
        blkid = backend.run_command(["blkid", "-s", "LABEL", "-o", "value", part_path])
        existing_label = blkid.stdout.strip()
        if eff_fs == DiskFilesystem.EXT4 and existing_label == label:
            print(f"Partition {part_path} already formatted with LABEL={label}; skipping mkfs.")
            continue
        if eff_fs == DiskFilesystem.XFS:
            partlabel_res = backend.run_command(
                ["blkid", "-s", "PARTLABEL", "-o", "value", part_path]
            )
            existing_partlabel = partlabel_res.stdout.strip()
            if existing_partlabel == label or (
                "xfs" in fstypes and existing_label == label[:12]
            ):
                print(
                    f"Partition {part_path} already formatted as XFS "
                    f"(PARTLABEL/LABEL matched); skipping mkfs."
                )
                continue

        if fstypes:
            raise ConfigError(
                f"{real_dev} has unexpected existing filesystem '{' '.join(fstypes)}' "
                f"(expected empty or {label}). Aborting."
            )

        lsblk_types = backend.run_command(["lsblk", "-rno", "TYPE", real_dev])
        part_types = [
            line.strip()
            for line in lsblk_types.stdout.splitlines()
            if line.strip() and line.strip() != "disk"
        ]
        if part_types:
            raise ConfigError(
                f"{real_dev} already contains partition/volume entries ({', '.join(part_types)}) "
                f"without matching {label}. Aborting."
            )

        mkfs_bin = f"mkfs.{eff_fs.value}"
        if not backend.is_test_mode and shutil.which(mkfs_bin) is None:
            pkg_hint = "xfsprogs" if eff_fs == DiskFilesystem.XFS else "e2fsprogs"
            raise ConfigError(
                f"Required formatter '{mkfs_bin}' not found in PATH; install {pkg_hint} first."
            )

        print(f"Creating aligned GPT partition on {d.device}...")
        if eff_fs == DiskFilesystem.XFS:
            parted_cmd = [
                "parted",
                "-s",
                d.device,
                "mklabel",
                "gpt",
                "mkpart",
                "primary",
                "xfs",
                "1MiB",
                "100%",
                "name",
                "1",
                label,
            ]
        else:
            parted_cmd = [
                "parted",
                "-s",
                d.device,
                "mklabel",
                "gpt",
                "mkpart",
                "primary",
                "ext4",
                "1MiB",
                "100%",
            ]
        backend.run_command(parted_cmd, check=True)
        backend.run_command(["udevadm", "settle", "--timeout=10"], check=True)
        if not os.path.exists(part_path):
            backend.run_command(["partprobe", real_dev])
            backend.run_command(["udevadm", "settle", "--timeout=10"], check=True)

        args_disp = " ".join(eff_args)
        if eff_fs == DiskFilesystem.XFS:
            xfs_label = label[:12]
            print(
                f"Formatting {part_path} with xfs ({args_disp} -L {xfs_label}, "
                f"PARTLABEL={label})..."
            )
            backend.run_command(
                ["mkfs.xfs", "-f", *eff_args, "-L", xfs_label, part_path],
                check=True,
            )
        else:
            print(f"Formatting {part_path} with ext4 ({args_disp} -L {label})...")
            backend.run_command(
                ["mkfs.ext4", "-F", *eff_args, "-L", label, part_path],
                check=True,
            )
        backend.run_command(["udevadm", "settle", "--timeout=10"], check=True)

    return slots


def _lock_unmounted_dir(mount_path: str, backend: SystemBackend) -> None:
    """Ensure an unmounted disk mountpoint is empty and locked (chattr +i, fallback 0555)."""
    backend.mkdir(mount_path, mode=0o755, parents=True, exist_ok=True)
    if backend.is_mounted(mount_path):
        return
    backend.run_command(["chattr", "-i", mount_path])
    if any(os.scandir(mount_path)):
        raise ConfigError(f"Unmounted mountpoint {mount_path} is not empty! Aborting.")
    res = backend.run_command(["chattr", "+i", mount_path])
    if res.returncode == 0:
        print(f"Locked unmounted mountpoint {mount_path} (chattr +i).")
    else:
        os.chmod(mount_path, 0o555)
        print(
            f"Protected unmounted mountpoint {mount_path} (chmod 0555; chattr +i unsupported on parent FS)."
        )


def _verify_vault_write_as_user(
    vault_cfg: VaultConfig,
    priv_mgr: PrivilegeManager,
) -> str:
    """Verify write + atomic rename inside vault mount under vault_cfg.user:vault_cfg.group."""
    tmp_path = os.path.join(vault_cfg.mount, ".pelago-verify.tmp")
    ok_path = os.path.join(vault_cfg.mount, ".pelago-verify.ok")
    payload = b"\x00" * (4 * 1024 * 1024)

    with priv_mgr.as_user(vault_cfg.user, vault_cfg.group):
        with open(tmp_path, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, ok_path)

    placed: list[str] = []
    seen_cands: set[str] = set()
    disks = vault_cfg.pool_config.disks if vault_cfg.pool_config is not None else vault_cfg.disks
    for d in disks:
        mdir = resolve_disk_mount_path(d, vault_cfg.disk_mount_base)
        cand = Path(mdir) / vault_cfg.branch_subdir / ".pelago-verify.ok"
        c_str = str(cand)
        if c_str not in seen_cands and cand.exists():
            seen_cands.add(c_str)
            placed.append(c_str)
    disk_base = Path(vault_cfg.disk_mount_base)
    if disk_base.is_dir():
        for entry in sorted(disk_base.iterdir()):
            if entry.is_dir() and entry.name.startswith("disk"):
                cand = entry / vault_cfg.branch_subdir / ".pelago-verify.ok"
                c_str = str(cand)
                if c_str not in seen_cands and cand.exists():
                    seen_cands.add(c_str)
                    placed.append(c_str)

    try:
        with priv_mgr.as_user(vault_cfg.user, vault_cfg.group):
            os.unlink(ok_path)
    except OSError:
        pass
    return " ".join(placed) if placed else ok_path


def setup_vault(
    vault_name_or_path: str | Path | None = None,
    *,
    skip_fail_test: bool = False,
    simulate: bool = False,
    backend: SystemBackend | None = None,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    template_dir: Path | None = None,
    unit_dir: Path | None = None,
) -> int:
    """Initialize, format, mount, and verify all configured drives for a Pelago vault."""
    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = active_backend.is_simulate or simulate

    if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
        target_hint = f" {vault_name_or_path}" if vault_name_or_path else ""
        print("ERROR: Please run setup as root:", file=sys.stderr)
        print(f"  sudo pelago setup{target_hint}", file=sys.stderr)
        return 1

    try:
        vcfg = load_vault_config(
            vault_name_or_path, conf_dir=conf_dir, pool_dir=pool_dir
        )
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if vcfg.pool:
        cdir = conf_dir if conf_dir is not None else get_conf_dir()
        pdir = pool_dir if pool_dir is not None else get_pool_dir()
        sibs = []
        for sname in vaults_in_pool(vcfg.pool, conf_dir=cdir):
            try:
                sibs.append(load_vault_config(sname, conf_dir=cdir, pool_dir=pdir, check_siblings=False))
            except (ConfigError, FileNotFoundError):
                continue
        role = resolve_vault_role(vcfg, sibs)
        if (
            vcfg.rebalance.scope.value == "pool"
            and role.effective_scope not in ("pool", "pack", "disabled")
        ):
            print(
                f"[WARN] Vault '{vcfg.name}' requested rebalance.scope=pool "
                f"({vcfg.storage.balance_strategy.value}), but was demoted to "
                f"'{role.effective_scope}': {role.conflict_reason}.",
                file=sys.stderr,
            )
    else:
        try:
            check_device_collisions(vcfg, conf_dir=conf_dir, pool_dir=pool_dir)
        except ConfigError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1

    if not vcfg.disks:
        owner_file = vcfg.pool_config.conf_path if vcfg.pool_config is not None else vcfg.conf_path
        print(f"ERROR: disks list is empty in {owner_file}.", file=sys.stderr)
        print(
            f"Guidance: Add one or more [[disks]] entries to {owner_file} first.",
            file=sys.stderr,
        )
        return 1

    if is_sim:
        pool_desc = vcfg.pool or "dedicated"
        print(
            f"[SIMULATE] Vault '{vcfg.name}' setup simulation "
            f"({len(vcfg.disks)} disk(s), pool={pool_desc}):"
        )
        for d in vcfg.disks:
            mdir = resolve_disk_mount_path(d, vcfg.disk_mount_base)
            if not d.managed:
                print(
                    f"[SIMULATE]   Would verify pre-mounted unmanaged POSIX disk{d.slot} at "
                    f"{mdir} and ensure {mdir}/{vcfg.branch_subdir}"
                )
            elif vcfg.pool:
                print(
                    f"[SIMULATE]   Would ensure pool disk{d.slot} ({d.device}) is mounted at "
                    f"{mdir} and create {mdir}/{vcfg.branch_subdir}"
                )
            else:
                d_fs = resolve_disk_filesystem(d, vcfg.filesystem).value
                lbl_tag = "PARTLABEL" if d_fs == "xfs" else "LABEL"
                print(
                    f"[SIMULATE]   Would partition/format ({d_fs}, if unlabeled) {d.device} -> "
                    f"{lbl_tag}={vcfg.disk_label_prefix}{d.slot} and mount at {mdir}"
                )
        print(
            f"[SIMULATE]   Would render and enable mergerfs mount unit for {vcfg.mount} "
            f"(replication={vcfg.storage.replication}, strategy={vcfg.storage.balance_strategy.value})"
        )
        timer_name = (
            f"pelago-pool-reconcile@{vcfg.pool}.timer"
            if vcfg.pool
            else f"pelago-reconcile@{vcfg.name}.timer"
        )
        if vcfg.rebalance.enabled:
            print(f"[SIMULATE]   Would enable and start {timer_name}")
        return 0

    tpl_dir = _resolve_template_dir(template_dir)
    if not tpl_dir.is_dir():
        print(f"ERROR: Systemd template directory not found: {tpl_dir}", file=sys.stderr)
        return 1

    print(f"=== Phase 1 [{vcfg.name}]: Pre-flight Checks, Partitioning & Formatting ===")
    try:
        disk_slots = _prepare_physical_disks(
            vcfg.disks,
            disk_label_prefix=vcfg.disk_label_prefix,
            ext4_mkfs_args=vcfg.ext4_mkfs_args,
            backend=active_backend,
            disk_mount_base=vcfg.disk_mount_base,
            filesystem=vcfg.filesystem,
            mkfs_args=vcfg.mkfs_args,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print()
    print(f"=== Phase 2 [{vcfg.name}]: Protected Mountpoints & Systemd Mount Units ===")
    active_backend.mkdir(vcfg.disk_mount_base, mode=0o755, parents=True, exist_ok=True)

    vault_unit = systemd_escape_mount(vcfg.mount)
    vault_already_mounted = _is_mergerfs_mounted(vcfg, active_backend)
    owner_label = f"pool:{vcfg.pool}" if vcfg.pool else vcfg.name
    disk_map = {d.slot: d for d in vcfg.disks}

    try:
        for d in vcfg.disks:
            if not d.managed:
                continue
            mount_path = resolve_disk_mount_path(d, vcfg.disk_mount_base)
            _lock_unmounted_dir(mount_path, active_backend)
            render_disk_mount_unit(
                owner_label,
                d.slot,
                os.path.basename(d.device),
                f"{vcfg.disk_label_prefix}{d.slot}",
                mount_path,
                filesystem=resolve_disk_filesystem(d, vcfg.filesystem),
                template_dir=tpl_dir,
                unit_dir=unit_dir,
            )

        active_backend.mkdir(vcfg.mount, mode=0o755, parents=True, exist_ok=True)
        if not active_backend.is_mounted(vcfg.mount):
            active_backend.run_command(["chattr", "-i", vcfg.mount])
            if any(os.scandir(vcfg.mount)):
                raise ConfigError(
                    f"Unmounted mountpoint {vcfg.mount} is not empty! Aborting."
                )
            if os.geteuid() == 0:
                os.chown(vcfg.mount, 0, 0)
            os.chmod(vcfg.mount, 0o555)
            print(f"Protected unmounted FUSE mountpoint {vcfg.mount} (root:root 0555).")

        render_vault_mount_unit(vcfg, template_dir=tpl_dir, unit_dir=unit_dir)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    active_backend.systemctl(["daemon-reload"], check=True)

    uid_gid = _resolve_uid_gid(vcfg.user, vcfg.group)
    for slot in disk_slots:
        d_spec = disk_map[slot]
        mount_path = resolve_disk_mount_path(d_spec, vcfg.disk_mount_base)
        if d_spec.managed:
            unit_name = systemd_escape_mount(mount_path)
            active_backend.systemctl(["enable", "--now", unit_name], check=True)
        if not active_backend.is_test_mode and not active_backend.is_mounted(mount_path):
            print(f"ERROR: Failed to mount {mount_path}", file=sys.stderr)
            return 1
        branch_path = os.path.join(mount_path, vcfg.branch_subdir)
        active_backend.mkdir(branch_path, mode=0o775, parents=True, exist_ok=True)
        if os.geteuid() == 0:
            if d_spec.managed:
                if vcfg.pool:
                    os.chown(mount_path, 0, 0)
                    os.chmod(mount_path, 0o755)
                elif uid_gid is not None:
                    os.chown(mount_path, uid_gid[0], uid_gid[1])
            if uid_gid is not None:
                os.chown(branch_path, uid_gid[0], uid_gid[1])
        os.chmod(branch_path, 0o775)

    if vault_already_mounted:
        active_backend.systemctl(["enable", vault_unit], check=True)
        sync_vault_live_options(vcfg, backend=active_backend)
        ctrl = os.path.join(vcfg.mount, ".mergerfs")
        cur_raw = ""
        for attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
            try:
                cur_raw = os.fsdecode(active_backend.getxattr(ctrl, attr))
                if cur_raw:
                    break
            except OSError:
                continue
        cur_set = {item.split("=", 1)[0].rstrip("/") for item in cur_raw.split(":") if item}
        for slot in disk_slots:
            branch = os.path.join(
                resolve_disk_mount_path(disk_map[slot], vcfg.disk_mount_base),
                vcfg.branch_subdir,
            )
            if branch.rstrip("/") not in cur_set:
                print(f"Hot-attaching new branch {branch} live into {vcfg.mount}...")
                active_backend.setxattr(ctrl, "user.mergerfs.branches", f"+>{branch}")
        for seed in vcfg.mirrors.seeds:
            sp = seed.path.rstrip("/")
            if sp not in cur_set:
                print(f"Hot-attaching read-only member {sp}=RO live into {vcfg.mount}...")
                active_backend.setxattr(ctrl, "user.mergerfs.branches", f"+>{sp}=RO")
    else:
        active_backend.systemctl(["enable", "--now", vault_unit], check=True)

    mirrored = sync_spanning_dirs(vcfg, backend=active_backend)
    if mirrored >= 0:
        specs = resolve_vault_branch_specs(vcfg, active_backend)
        rw_cnt = sum(1 for _, m in specs if m == "RW")
        if rw_cnt > 0:
            print(f"Synchronized spanning directories across {rw_cnt} active RW branch(es).")

    print()
    print(f"=== Phase 3 [{vcfg.name}]: Verification ===")
    if not _is_mergerfs_mounted(vcfg, active_backend):
        fstype = active_backend.get_fstype(vcfg.mount)
        print(
            f"ERROR: {vcfg.mount} is not mounted as fuse.mergerfs (got {fstype!r}).",
            file=sys.stderr,
        )
        return 1

    priv_mgr = PrivilegeManager(test_mode=active_backend.is_test_mode)
    try:
        placed = _verify_vault_write_as_user(vcfg, priv_mgr)
    except OSError as exc:
        print(f"ERROR: Verification write failed as {vcfg.user}: {exc}", file=sys.stderr)
        return 1
    print(f"Verified write + atomic rename as {vcfg.user}: placed on {safe_display(placed)}")

    managed_slots = [d.slot for d in vcfg.disks if d.managed]
    if not skip_fail_test and not vault_already_mounted and len(disk_slots) >= 2 and managed_slots:
        test_slot = managed_slots[-1]
        test_unit = systemd_escape_mount(
            resolve_disk_mount_path(disk_map[test_slot], vcfg.disk_mount_base)
        )
        print(f"Simulating single-drive loss (stopping disk{test_slot} and restarting {vault_unit})...")
        active_backend.systemctl(["stop", vault_unit], check=True)
        active_backend.systemctl(["stop", test_unit], check=True)
        active_backend.systemctl(["start", vault_unit], check=True)

        ctrl = os.path.join(vcfg.mount, ".mergerfs")
        try:
            degraded = os.fsdecode(active_backend.getxattr(ctrl, "user.mergerfs.srcmounts"))
        except OSError:
            degraded = ""
        print(f"Active branches with disk{test_slot} offline: {degraded}")
        deg_verify = os.path.join(vcfg.mount, ".degraded-verify")
        with priv_mgr.as_user(vcfg.user, vcfg.group):
            with open(deg_verify, "wb") as fh:
                fh.write(b"")
            os.unlink(deg_verify)
        print(f"Verified {vcfg.mount} remains readable/writable while disk{test_slot} is offline.")

        print(f"Restoring disk{test_slot} online...")
        active_backend.systemctl(["start", test_unit], check=True)
        active_backend.systemctl(["restart", vault_unit], check=True)
        try:
            full_branches = os.fsdecode(active_backend.getxattr(ctrl, "user.mergerfs.srcmounts"))
        except OSError:
            full_branches = ""
        print(f"Active branches with all drives online: {full_branches}")
    elif not skip_fail_test and len(disk_slots) >= 2 and not managed_slots:
        print("All configured disks are unmanaged; skipped Pelago-managed disk unit unmount fail-test.")
    elif vault_already_mounted and not skip_fail_test:
        print(f"Vault {vcfg.mount} was already mounted live; skipped disruptive unmount fail-test.")

    timer_unit = ensure_timer_enabled(
        vcfg, backend=active_backend, start_initial_reconcile=True
    )
    if timer_unit:
        print(f"Enabled automatic reconciler timer: {timer_unit}")
        if vcfg.storage.replication > 1:
            svc_unit = timer_unit.removesuffix(".timer") + ".service"
            print(f"Triggered initial replication reconciliation: {svc_unit}")

    print()
    print(f"=== Pelago Vault '{vcfg.name}' Ready ===")
    return 0


def setup_pool(
    pool_name_or_path: str | Path | None = None,
    *,
    simulate: bool = False,
    backend: SystemBackend | None = None,
    pool_dir: Path | None = None,
    template_dir: Path | None = None,
    unit_dir: Path | None = None,
) -> int:
    """Initialize, format, and mount all physical drives for a shared Pelago pool."""
    active_backend = backend if backend is not None else get_backend(simulate=simulate)
    is_sim = active_backend.is_simulate or simulate

    if os.geteuid() != 0 and not is_sim and not active_backend.is_test_mode:
        target_hint = f" {pool_name_or_path}" if pool_name_or_path else ""
        print("ERROR: Please run pool setup as root:", file=sys.stderr)
        print(f"  sudo pelago pool setup{target_hint}", file=sys.stderr)
        return 1

    try:
        pcfg: PoolConfig = load_pool_config(pool_name_or_path, pool_dir=pool_dir)
    except (ConfigError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if not pcfg.disks:
        print(f"ERROR: disks list is empty in {pcfg.conf_path}.", file=sys.stderr)
        print(
            f"Guidance: Add [[disks]] entries to {pcfg.conf_path} first.",
            file=sys.stderr,
        )
        return 1

    if is_sim:
        print(
            f"[SIMULATE] Pool '{pcfg.name}' setup simulation "
            f"({len(pcfg.disks)} disk(s), base={pcfg.disk_mount_base}, fs={pcfg.filesystem.value}):"
        )
        for d in pcfg.disks:
            mdir = resolve_disk_mount_path(d, pcfg.disk_mount_base)
            if not d.managed:
                print(
                    f"[SIMULATE]   Would verify pre-mounted unmanaged POSIX disk{d.slot} at {mdir}"
                )
            else:
                d_fs = resolve_disk_filesystem(d, pcfg.filesystem).value
                label = f"{pcfg.disk_label_prefix}{d.slot}"
                lbl_tag = "PARTLABEL" if d_fs == "xfs" else "LABEL"
                print(
                    f"[SIMULATE]   Would partition/format ({d_fs}, if unlabeled) {d.device} -> "
                    f"{lbl_tag}={label}, write systemd mount unit, and mount at {mdir}"
                )
        return 0

    tpl_dir = _resolve_template_dir(template_dir)
    if not tpl_dir.is_dir():
        print(f"ERROR: Systemd template directory not found: {tpl_dir}", file=sys.stderr)
        return 1

    print(f"=== Pool '{pcfg.name}': Pre-flight Checks, Partitioning, Formatting & Mounting ===")
    try:
        disk_slots = _prepare_physical_disks(
            pcfg.disks,
            disk_label_prefix=pcfg.disk_label_prefix,
            ext4_mkfs_args=pcfg.ext4_mkfs_args,
            backend=active_backend,
            disk_mount_base=pcfg.disk_mount_base,
            filesystem=pcfg.filesystem,
            mkfs_args=pcfg.mkfs_args,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    active_backend.mkdir(pcfg.disk_mount_base, mode=0o755, parents=True, exist_ok=True)
    disk_map = {d.slot: d for d in pcfg.disks}
    try:
        for d in pcfg.disks:
            if not d.managed:
                continue
            mount_path = resolve_disk_mount_path(d, pcfg.disk_mount_base)
            _lock_unmounted_dir(mount_path, active_backend)
            render_disk_mount_unit(
                f"pool:{pcfg.name}",
                d.slot,
                os.path.basename(d.device),
                f"{pcfg.disk_label_prefix}{d.slot}",
                mount_path,
                filesystem=resolve_disk_filesystem(d, pcfg.filesystem),
                template_dir=tpl_dir,
                unit_dir=unit_dir,
            )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    active_backend.systemctl(["daemon-reload"], check=True)
    for slot in disk_slots:
        d_spec = disk_map[slot]
        mount_path = resolve_disk_mount_path(d_spec, pcfg.disk_mount_base)
        if d_spec.managed:
            unit_name = systemd_escape_mount(mount_path)
            active_backend.systemctl(["enable", "--now", unit_name], check=True)
        if not active_backend.is_test_mode and not active_backend.is_mounted(mount_path):
            print(f"ERROR: Failed to mount {mount_path}", file=sys.stderr)
            return 1
        if d_spec.managed:
            if os.geteuid() == 0:
                os.chown(mount_path, 0, 0)
            os.chmod(mount_path, 0o755)

    print(
        f"Pool '{pcfg.name}' physical drives ready "
        f"({len(disk_slots)} disk(s) mounted at {pcfg.disk_mount_base})."
    )
    return 0


def _print_setup_usage() -> None:
    print(
        """Usage: sudo pelago setup [<vault>] [--skip-fail-test | --help]

Initializes and mounts all configured target drives for <vault>:
  1. Verifies hardware IDs/SMART health (managed) or pre-mounted POSIX paths (unmanaged)
  2. Partitions & formats uninitialized managed drives (ext4 or xfs)
  3. Protects unmounted managed directories on root filesystem (chattr +i, fallback 0555)
  4. Renders & enables resilient systemd .mount units (nofail, Wants=/After=)
  5. Mirrors spanning directories across all branches & enables reconcile timer
  6. Verifies write routing, atomic rename, and single-drive loss isolation"""
    )


def run_setup_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago setup`."""
    vault_arg = vault_name or ""
    skip_fail_test = False
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help"):
            _print_setup_usage()
            return 0
        if arg == "--skip-fail-test":
            skip_fail_test = True
        elif arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: Option '{arg}' requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            vault_arg = argv[idx]
        elif arg.startswith("-"):
            print(f"Unknown option for setup: {arg}", file=sys.stderr)
            _print_setup_usage()
            return 1
        elif not vault_arg:
            vault_arg = arg
        else:
            print(f"Unexpected argument: {arg}", file=sys.stderr)
            _print_setup_usage()
            return 1
        idx += 1

    return setup_vault(
        vault_arg or None,
        skip_fail_test=skip_fail_test,
        simulate=simulate,
        backend=backend,
    )


def run_pool_setup_cli(
    argv: Sequence[str],
    *,
    simulate: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago pool setup`."""
    pool_arg: str | None = None
    for arg in argv:
        if arg in ("-h", "--help"):
            print("Usage: sudo pelago pool setup [<pool>]")
            return 0
        if arg.startswith("-"):
            print(f"Unknown option for pool setup: {arg}", file=sys.stderr)
            return 1
        if pool_arg is None:
            pool_arg = arg
        else:
            print(f"Unexpected argument: {arg}", file=sys.stderr)
            return 1
    return setup_pool(pool_arg, simulate=simulate, backend=backend)
