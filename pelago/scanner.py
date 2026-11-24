"""Single-pass os.scandir vault/pool scanners, split rules, and open-writer detection."""

from __future__ import annotations

import errno
import fnmatch
import hashlib
import os
import stat
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from pelago.models import (
    BranchInfo,
    ColocateConfig,
    DiskSpec,
    DiskState,
    FileInfo,
    FsStats,
    PoolConfig,
    PoolSnapshot,
    SplitClass,
    UnitEntryInfo,
    UnitInfo,
    VaultConfig,
)
from pelago.sys_ops import (
    RealLinuxBackend,
    SimulateOverlayBackend,
    SystemBackend,
    fs_key,
)

CONFLICT_DIR_NAME = ".pelago-conflicts"

_IGNORED_PREFIXES: tuple[str, ...] = (
    ".rebalance.",
    ".pelago-",
    ".vault-verify",
    ".degraded-verify",
)
_IGNORED_EXACT: frozenset[str] = frozenset(
    {
        ".mergerfs",
        ".scratch",
        ".temp",
        "lost+found",
    }
)


def normalize_relpath(rel_path: str) -> str:
    """Normalize a relative path matching 0.5.5 pelago_normalize_relpath (surrogate-safe)."""
    p = rel_path
    while p.startswith("./"):
        p = p[2:]
    p = p.lstrip("/").rstrip("/")
    while "//" in p:
        p = p.replace("//", "/")
    return p


def path_depth(rel_path: str) -> int:
    """Return component depth of a relative path (0 for empty root)."""
    norm = normalize_relpath(rel_path)
    if not norm:
        return 0
    return norm.count("/") + 1


def is_ignored_entry_name(name: str) -> bool:
    """Return True if entry basename is Pelago/mergerfs/filesystem internal metadata."""
    if name in _IGNORED_EXACT:
        return True
    return name.startswith(_IGNORED_PREFIXES)


def name_matches_globs(name: str, globs: Sequence[str]) -> bool:
    """Return True if basename matches any shell glob pattern in globs (case-sensitive)."""
    for pat in globs:
        if pat and fnmatch.fnmatchcase(name, pat):
            return True
    return False


def file_matches_filters(basename: str, colocate: ColocateConfig) -> bool:
    """Apply 0.5.5 include/exclude glob and hidden-dotfile filtering to a file basename."""
    if is_ignored_entry_name(basename):
        return False
    inc = colocate.include_glob
    exc = colocate.exclude_glob
    if basename.startswith(".") and (not inc or inc == ("*",) or not name_matches_globs(basename, inc)):
        return False
    if exc and name_matches_globs(basename, exc):
        return False
    return not (inc and inc != ("*",) and not name_matches_globs(basename, inc))


def classify_path_detail(
    rel_path: str, colocate: ColocateConfig
) -> tuple[SplitClass, int, bool]:
    """Classify relative path into (SplitClass, effective_depth, is_rule_root_zero)."""
    norm = normalize_relpath(rel_path)
    if not norm:
        if colocate.depth == 0 and not colocate.rules:
            return SplitClass.FILE_LEVEL, 0, False
        return SplitClass.SPAN, colocate.depth, False

    depth = path_depth(norm)
    best_len = -1
    best_depth = colocate.depth
    has_child_rule = False
    is_rule_root_zero = False
    prefix_slash = norm + "/"

    for raw_rule_prefix, rule_depth in colocate.rules:
        rp = normalize_relpath(raw_rule_prefix)
        if not rp:
            continue
        if rp.startswith(prefix_slash):
            has_child_rule = True
        if (norm == rp or norm.startswith(rp + "/")) and len(rp) > best_len:
            best_len = len(rp)
            best_depth = rule_depth
            is_rule_root_zero = norm == rp and rule_depth == 0

    if has_child_rule:
        return SplitClass.SPAN, best_depth, is_rule_root_zero
    if best_depth == 0:
        return SplitClass.FILE_LEVEL, best_depth, is_rule_root_zero
    if depth < best_depth:
        return SplitClass.SPAN, best_depth, is_rule_root_zero
    return SplitClass.UNIT, best_depth, is_rule_root_zero


def classify_path(rel_path: str, colocate: ColocateConfig) -> SplitClass:
    """Classify a normalized relative path into SPAN, UNIT, or FILE_LEVEL."""
    cls, _, _ = classify_path_detail(rel_path, colocate)
    return cls


def classify_unit_for_relpath(
    rel_path: str, colocate: ColocateConfig
) -> tuple[Literal["file", "dir"], str]:
    """Return (unit_type, unit_rel_path) for a file relative path under colocate."""
    norm = normalize_relpath(rel_path)
    if not norm or "/" not in norm or (colocate.depth == 0 and not colocate.rules):
        return "file", norm

    rel_dir = norm.rsplit("/", 1)[0]
    cur = ""
    for part in rel_dir.split("/"):
        if not part:
            continue
        cur = f"{cur}/{part}" if cur else part
        cls = classify_path(cur, colocate)
        if cls == SplitClass.UNIT:
            return "dir", cur
        if cls == SplitClass.FILE_LEVEL:
            return "file", norm
    return "file", norm


def unit_root_for_relpath(rel_path: str, colocate: ColocateConfig) -> str:
    """Return the co-located unit root relative path for a file relative path."""
    _, unit_rel = classify_unit_for_relpath(rel_path, colocate)
    return unit_rel


def _scan_dir_unit_stats(
    unit_abs: Path,
    unit_st: os.stat_result,
    colocate: ColocateConfig,
) -> tuple[int, int, int, bool, bool, bool]:
    """Single-pass iterative os.scandir summary for a UNIT directory."""
    total_size = 0
    file_count = 0
    max_mtime_ns = 0
    has_excluded = False
    has_included = not colocate.include_glob or colocate.include_glob == ("*",)
    is_non_empty = False

    stack: list[Path] = [unit_abs]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            if is_ignored_entry_name(name):
                continue
            if colocate.exclude_glob and name_matches_globs(name, colocate.exclude_glob):
                has_excluded = True
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            is_non_empty = True
            if stat.S_ISDIR(st.st_mode):
                stack.append(Path(entry.path))
            elif stat.S_ISREG(st.st_mode):
                if name == ".pelago-meta":
                    continue
                if not has_included and name_matches_globs(name, colocate.include_glob):
                    has_included = True
                total_size += st.st_size
                file_count += 1
                max_mtime_ns = max(max_mtime_ns, st.st_mtime_ns)
    if file_count == 0 or max_mtime_ns <= 0:
        max_mtime_ns = unit_st.st_mtime_ns
    return total_size, file_count, max_mtime_ns, has_excluded, has_included, is_non_empty


def _scan_file_level_subtree(
    root_abs: Path,
    root_rel: str,
    branch_disp: str,
    disk_name: str,
    colocate: ColocateConfig,
    *,
    include_zero_size: bool,
) -> list[UnitInfo]:
    units: list[UnitInfo] = []
    stack: list[tuple[Path, str]] = [(root_abs, root_rel)]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            if is_ignored_entry_name(name):
                continue
            child_rel = f"{cur_rel}/{name}" if cur_rel else name
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                stack.append((Path(entry.path), child_rel))
            elif stat.S_ISREG(st.st_mode):
                if not file_matches_filters(name, colocate):
                    continue
                if st.st_size <= 0 and not include_zero_size:
                    continue
                units.append(
                    UnitInfo(
                        unit_type="file",
                        rel_path=child_rel,
                        size_bytes=st.st_size,
                        file_count=1,
                        max_mtime_ns=st.st_mtime_ns,
                        has_excluded=False,
                        branch_path=branch_disp,
                        disk_name=disk_name,
                    )
                )
    return units


def scan_branch_units(
    branch_path: str | Path,
    colocate: ColocateConfig | None = None,
    *,
    disk_name: str = "",
    include_excluded: bool = False,
    include_excluded_dir_units: bool = False,
    include_zero_size: bool = False,
) -> list[UnitInfo]:
    """Scan movable co-located units inside branch_path in a single os.scandir pass."""
    root = Path(branch_path)
    if not os.path.isdir(root):
        return []

    cfg = colocate if colocate is not None else ColocateConfig()
    branch_disp = os.fspath(root)
    eff_disk_name = disk_name or branch_disk_name(branch_disp)
    units: list[UnitInfo] = []

    if cfg.depth == 0 and not cfg.rules:
        units = _scan_file_level_subtree(
            root,
            "",
            branch_disp,
            eff_disk_name,
            cfg,
            include_zero_size=include_zero_size,
        )
        units.sort(key=lambda u: fs_key(u.rel_path))
        return units

    span_stack: list[tuple[Path, str]] = [(root, "")]
    while span_stack:
        cur_abs, cur_rel = span_stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            if is_ignored_entry_name(name):
                continue
            child_rel = f"{cur_rel}/{name}" if cur_rel else name
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue

            if stat.S_ISREG(st.st_mode):
                if not file_matches_filters(name, cfg):
                    continue
                if st.st_size <= 0 and not include_zero_size:
                    continue
                units.append(
                    UnitInfo(
                        unit_type="file",
                        rel_path=child_rel,
                        size_bytes=st.st_size,
                        file_count=1,
                        max_mtime_ns=st.st_mtime_ns,
                        has_excluded=False,
                        branch_path=branch_disp,
                        disk_name=eff_disk_name,
                    )
                )
            elif stat.S_ISDIR(st.st_mode):
                cls = classify_path(child_rel, cfg)
                child_abs = Path(entry.path)
                if cls == SplitClass.SPAN:
                    span_stack.append((child_abs, child_rel))
                elif cls == SplitClass.FILE_LEVEL:
                    units.extend(
                        _scan_file_level_subtree(
                            child_abs,
                            child_rel,
                            branch_disp,
                            eff_disk_name,
                            cfg,
                            include_zero_size=include_zero_size,
                        )
                    )
                else:
                    total_size, file_count, max_mt, has_exc, has_inc, is_non_empty = (
                        _scan_dir_unit_stats(child_abs, st, cfg)
                    )
                    if include_excluded_dir_units:
                        if not is_non_empty:
                            continue
                        if not has_inc and file_count > 0:
                            has_exc = True
                    else:
                        if file_count <= 0 or (total_size <= 0 and not include_zero_size):
                            continue
                        if not has_inc:
                            continue
                        if has_exc and not include_excluded:
                            continue
                    units.append(
                        UnitInfo(
                            unit_type="dir",
                            rel_path=child_rel,
                            size_bytes=total_size,
                            file_count=file_count,
                            max_mtime_ns=max_mt,
                            has_excluded=has_exc,
                            branch_path=branch_disp,
                            disk_name=eff_disk_name,
                        )
                    )

    units.sort(key=lambda u: fs_key(u.rel_path))
    return units


def scan_files_in_root(
    root_path: str | Path,
    *,
    colocate: ColocateConfig | None = None,
    include_symlinks: bool = False,
    include_zero_size: bool = False,
) -> list[FileInfo]:
    """Scan individual files under root_path in a single os.scandir pass."""
    root = Path(root_path)
    if not os.path.isdir(root):
        return []

    files: list[FileInfo] = []
    stack: list[tuple[Path, str]] = [(root, "")]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            name = entry.name
            if is_ignored_entry_name(name):
                continue
            child_rel = f"{cur_rel}/{name}" if cur_rel else name
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue

            if stat.S_ISDIR(st.st_mode):
                stack.append((Path(entry.path), child_rel))
            elif stat.S_ISLNK(st.st_mode):
                if not include_symlinks:
                    continue
                if colocate is not None and not file_matches_filters(name, colocate):
                    continue
                try:
                    target = os.readlink(entry.path)
                except OSError:
                    continue
                files.append(
                    FileInfo(
                        rel_path=child_rel,
                        size_bytes=st.st_size,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        ino=st.st_ino,
                        dev=st.st_dev,
                        is_symlink=True,
                        symlink_target=target,
                    )
                )
            elif stat.S_ISREG(st.st_mode):
                if colocate is not None and not file_matches_filters(name, colocate):
                    continue
                if st.st_size <= 0 and not include_zero_size:
                    continue
                files.append(
                    FileInfo(
                        rel_path=child_rel,
                        size_bytes=st.st_size,
                        mtime_ns=st.st_mtime_ns,
                        ctime_ns=st.st_ctime_ns,
                        ino=st.st_ino,
                        dev=st.st_dev,
                        is_symlink=False,
                        symlink_target="",
                    )
                )

    files.sort(key=lambda f: fs_key(f.rel_path))
    return files


def branch_file_stats(branch_path: str | Path) -> tuple[int, int]:
    """Return (file_count, total_bytes) for regular vault files under branch_path."""
    root = Path(branch_path)
    if not os.path.isdir(root):
        return 0, 0
    file_count = 0
    total_bytes = 0
    stack: list[Path] = [root]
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
            elif stat.S_ISREG(st.st_mode):
                file_count += 1
                total_bytes += st.st_size
    return file_count, total_bytes


def compute_tree_digest(
    path: str | Path,
    *,
    include_mtime_ns: bool = True,
    ignore_symlinks: bool = False,
) -> str:
    """Compute a deterministic SHA-256 digest of a file or directory subtree (surrogate-safe)."""
    root = Path(path)
    try:
        root_st = os.lstat(root)
    except OSError:
        return "missing"

    records: list[tuple[bytes, bytes]] = []
    if stat.S_ISREG(root_st.st_mode):
        mt_part = f"\t{root_st.st_mtime_ns}" if include_mtime_ns else ""
        rec = f"f\t{root_st.st_size}{mt_part}\t".encode("ascii") + fs_key(root.name)
        return hashlib.sha256(rec).hexdigest()
    if stat.S_ISLNK(root_st.st_mode):
        if ignore_symlinks:
            return "missing"
        try:
            lnk = os.readlink(root)
        except OSError:
            return "missing"
        mt_part = f"\t{root_st.st_mtime_ns}" if include_mtime_ns else ""
        rec = (
            b"l\t"
            + fs_key(lnk)
            + mt_part.encode("ascii")
            + b"\t"
            + fs_key(root.name)
        )
        return hashlib.sha256(rec).hexdigest()
    if not stat.S_ISDIR(root_st.st_mode):
        return "missing"

    stack: list[tuple[Path, str]] = [(root, "")]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            if entry.name == ".pelago-meta":
                continue
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
            rel_b = fs_key(rel)
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode):
                mt_part = f"\t{st.st_mtime_ns}" if include_mtime_ns else ""
                rec = f"f\t{st.st_size}{mt_part}\t".encode("ascii") + rel_b
                records.append((rel_b, rec))
            elif stat.S_ISLNK(st.st_mode):
                if ignore_symlinks:
                    continue
                try:
                    target = os.readlink(entry.path)
                except OSError:
                    continue
                mt_part = f"\t{st.st_mtime_ns}" if include_mtime_ns else ""
                rec = b"l\t" + fs_key(target) + mt_part.encode("ascii") + b"\t" + rel_b
                records.append((rel_b, rec))
            elif stat.S_ISDIR(st.st_mode):
                rec = b"d\t" + rel_b
                records.append((rel_b, rec))
                stack.append((Path(entry.path), rel))

    records.sort(key=lambda item: (item[0], item[1]))
    h = hashlib.sha256()
    for _, rec in records:
        h.update(rec)
        h.update(b"\x00")
    return h.hexdigest()


def compute_source_state_digest(
    path: str | Path,
    *,
    include_ctime_ns: bool = True,
) -> str:
    """Compute a mutation-sensitive digest (size, mtime_ns, optional ctime_ns, symlink target)."""
    root = Path(path)
    try:
        root_st = os.lstat(root)
    except OSError:
        return "missing"

    if stat.S_ISREG(root_st.st_mode):
        ct = f"\t{root_st.st_ctime_ns}" if include_ctime_ns else ""
        rec = f"f\t{root_st.st_size}\t{root_st.st_mtime_ns}{ct}\t".encode("ascii") + fs_key(
            root.name
        )
        return hashlib.sha256(rec).hexdigest()
    if stat.S_ISLNK(root_st.st_mode):
        try:
            lnk = os.readlink(root)
        except OSError:
            return "missing"
        ct = f"\t{root_st.st_ctime_ns}" if include_ctime_ns else ""
        rec = (
            b"l\t"
            + fs_key(lnk)
            + f"\t{root_st.st_mtime_ns}{ct}\t".encode("ascii")
            + fs_key(root.name)
        )
        return hashlib.sha256(rec).hexdigest()
    if not stat.S_ISDIR(root_st.st_mode):
        return "missing"

    records: list[tuple[bytes, bytes]] = []
    stack: list[tuple[Path, str]] = [(root, "")]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                entries = list(it)
        except OSError:
            continue
        for entry in entries:
            if entry.name == ".pelago-meta":
                continue
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
            rel_b = fs_key(rel)
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            ct = f"\t{st.st_ctime_ns}" if include_ctime_ns else ""
            if stat.S_ISREG(st.st_mode):
                rec = f"f\t{st.st_size}\t{st.st_mtime_ns}{ct}\t".encode("ascii") + rel_b
                records.append((rel_b, rec))
            elif stat.S_ISLNK(st.st_mode):
                try:
                    target = os.readlink(entry.path)
                except OSError:
                    continue
                rec = (
                    b"l\t"
                    + fs_key(target)
                    + f"\t{st.st_mtime_ns}{ct}\t".encode("ascii")
                    + rel_b
                )
                records.append((rel_b, rec))
            elif stat.S_ISDIR(st.st_mode):
                rec = f"d\t{st.st_mtime_ns}{ct}\t".encode("ascii") + rel_b
                records.append((rel_b, rec))
                stack.append((Path(entry.path), rel))

    records.sort(key=lambda item: (item[0], item[1]))
    h = hashlib.sha256()
    for _, rec in records:
        h.update(rec)
        h.update(b"\x00")
    return h.hexdigest()


def _fd_is_writable(proc_root_path: Path, pid: str, fd_name: str) -> bool:
    fdinfo_path = proc_root_path / pid / "fdinfo" / fd_name
    try:
        with open(fdinfo_path, encoding="utf-8", errors="surrogateescape") as fh:
            for line in fh:
                if line.startswith("flags:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        flags = int(parts[1], 8)
                        return (flags & 3) != 0
                    return False
    except (OSError, ValueError):
        return False
    return False


def _translate_staging_to_vault_paths(
    abs_path: str,
    staging_root: str,
    vault_mount: str,
) -> list[str]:
    if not staging_root or not vault_mount:
        return []
    abs_stage = os.path.abspath(staging_root)
    real_stage = os.path.realpath(abs_stage)
    abs_mount = os.path.abspath(vault_mount)
    real_mount = os.path.realpath(abs_mount)

    rel: str | None = None
    for base in (abs_stage, real_stage):
        try:
            cand = os.path.relpath(abs_path, base)
        except ValueError:
            continue
        if cand != "." and cand != ".." and not cand.startswith(".." + os.sep):
            rel = cand
            break
    if rel is None:
        return []

    out: list[str] = [os.path.join(abs_mount, rel)]
    if real_mount != abs_mount:
        out.append(os.path.join(real_mount, rel))
    return out


def find_open_writers(
    paths: Sequence[str | Path],
    *,
    staging_root: str | Path = "",
    vault_mount: str | Path = "",
    backend: SystemBackend | None = None,
    proc_root: str | Path = "/proc",
) -> set[str]:
    """Return subset of input paths currently open for writing (F_SETLEASE + /proc fallback)."""
    if not paths:
        return set()

    active_backend = backend if backend is not None else RealLinuxBackend()
    stage_str = os.fspath(staging_root) if staging_root else ""
    mount_str = os.fspath(vault_mount) if vault_mount else ""
    proc_path = Path(proc_root)

    open_writers: set[str] = set()
    path_lookup: dict[bytes, set[str]] = {}
    inode_lookup: dict[tuple[int, int], set[str]] = {}

    for raw_p in paths:
        orig_str = os.fspath(raw_p)
        fd: int | None = None
        st: os.stat_result | None = None
        needs_fallback = False

        try:
            fd = os.open(orig_str, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                continue
            lease_res = active_backend.probe_rdlock_lease(fd)
            if lease_res is True:
                open_writers.add(orig_str)
                continue
            if lease_res is False:
                continue
            needs_fallback = True
        except OSError as exc:
            if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.EISDIR):
                continue
            if exc.errno in (errno.EACCES, errno.EPERM):
                needs_fallback = True
                try:
                    st = os.lstat(orig_str)
                except OSError:
                    st = None
            else:
                needs_fallback = True
        finally:
            if fd is not None:
                os.close(fd)

        if not needs_fallback:
            continue

        abs_p = os.path.abspath(orig_str)
        candidates = [orig_str, abs_p, os.path.realpath(abs_p)]
        candidates.extend(_translate_staging_to_vault_paths(abs_p, stage_str, mount_str))
        if stage_str and mount_str:
            real_p = os.path.realpath(abs_p)
            if real_p != abs_p:
                candidates.extend(_translate_staging_to_vault_paths(real_p, stage_str, mount_str))

        for cand in candidates:
            path_lookup.setdefault(fs_key(cand), set()).add(orig_str)
        if st is not None and stat.S_ISREG(st.st_mode):
            inode_lookup.setdefault((st.st_dev, st.st_ino), set()).add(orig_str)

    if not path_lookup and not inode_lookup:
        return open_writers

    if not os.path.isdir(proc_path):
        return open_writers

    try:
        with os.scandir(proc_path) as proc_it:
            pid_names = [e.name for e in proc_it if e.name.isdigit()]
    except OSError:
        return open_writers

    for pid in pid_names:
        fd_dir = proc_path / pid / "fd"
        try:
            with os.scandir(fd_dir) as fd_it:
                fd_entries = list(fd_it)
        except OSError:
            continue

        for fd_entry in fd_entries:
            fd_name = fd_entry.name
            try:
                link_target = os.readlink(fd_entry.path)
            except OSError:
                continue
            if not link_target.startswith("/"):
                continue

            matched = path_lookup.get(fs_key(link_target))
            if matched is not None:
                if _fd_is_writable(proc_path, pid, fd_name):
                    open_writers.update(matched)
                continue

            if inode_lookup and _fd_is_writable(proc_path, pid, fd_name):
                try:
                    fd_st = os.stat(fd_entry.path)
                except OSError:
                    continue
                ino_matched = inode_lookup.get((fd_st.st_dev, fd_st.st_ino))
                if ino_matched is not None:
                    open_writers.update(ino_matched)

    return open_writers


def has_open_writer(
    path: str | Path,
    *,
    staging_root: str | Path = "",
    vault_mount: str | Path = "",
    backend: SystemBackend | None = None,
    proc_root: str | Path = "/proc",
) -> bool:
    """Return True if path currently has an active open write file descriptor."""
    orig = os.fspath(path)
    active_backend = backend if backend is not None else RealLinuxBackend()
    fd: int | None = None
    try:
        fd = os.open(orig, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return False
        lease_res = active_backend.probe_rdlock_lease(fd)
        if lease_res is True:
            return True
        if lease_res is False:
            return False
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.EISDIR):
            return False
    finally:
        if fd is not None:
            os.close(fd)

    return bool(
        find_open_writers(
            [orig],
            staging_root=staging_root,
            vault_mount=vault_mount,
            backend=active_backend,
            proc_root=proc_root,
        )
    )


def branch_disk_root(branch_path: str, branch_subdir: str = "") -> str:
    """Resolve the physical disk mount root covering branch_path."""
    clean = branch_path.rstrip("/") or "/"
    sub = normalize_relpath(branch_subdir)
    if sub and clean.endswith("/" + sub):
        return clean[: -(len(sub) + 1)] or "/"
    return os.path.dirname(clean) or "/"


def branch_disk_name(branch_path: str, branch_subdir: str = "") -> str:
    """Return the disk directory basename (e.g. disk01) for branch_path."""
    return os.path.basename(branch_disk_root(branch_path, branch_subdir))


def _parse_branch_spec(spec: str) -> tuple[str, str]:
    if "=" in spec:
        path, mode = spec.rsplit("=", 1)
        return path.rstrip("/") or "/", mode.strip().upper()
    return spec.rstrip("/") or "/", "RW"


def _disk_spec_for_branch(
    disk_root: str,
    disk_name: str,
    disk_mount_base: str,
    disks: Sequence[DiskSpec],
) -> DiskSpec | None:
    for d in disks:
        expected_root = (
            os.path.join(disk_mount_base.rstrip("/"), f"disk{d.slot}")
            if disk_mount_base
            else ""
        )
        if disk_name == f"disk{d.slot}" or (expected_root and disk_root == expected_root):
            return d
    return None


def resolve_vault_branch_specs(
    vault: VaultConfig,
    backend: SystemBackend | None = None,
) -> list[tuple[str, str]]:
    """Resolve configured or mergerfs xattr branch (path, mode) specs for a vault."""
    active_backend = backend if backend is not None else RealLinuxBackend()
    raw = ""

    if active_backend.is_test_mode:
        env_branches = os.environ.get("PELAGO_TEST_BRANCHES", "")
        if env_branches:
            raw = env_branches

    if not raw and vault.mount:
        mergerfs_ctrl = os.path.join(vault.mount, ".mergerfs")
        for attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
            try:
                raw = os.fsdecode(active_backend.getxattr(mergerfs_ctrl, attr))
            except OSError:
                continue
            if raw:
                break

    if raw:
        return [_parse_branch_spec(item) for item in raw.split(":") if item]

    disks = vault.pool_config.disks if vault.pool_config is not None else vault.disks
    disk_base = (
        vault.pool_config.disk_mount_base
        if vault.pool_config is not None
        else vault.disk_mount_base
    )
    if not disks and not vault.resolved_staging and not vault.mirrors.seeds:
        return []

    allow_auto = (
        active_backend.is_test_mode
        or os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") == "1"
        or active_backend.is_simulate
    )
    if not allow_auto:
        return []

    specs: list[tuple[str, str]] = []
    for st in vault.resolved_staging:
        specs.append((st.path.rstrip("/"), "RW"))
    for d in disks:
        mode = "RO" if d.state == DiskState.DRAINED else ("NC" if d.state == DiskState.CORDONED else "RW")
        bpath = os.path.join(disk_base.rstrip("/"), f"disk{d.slot}", vault.branch_subdir)
        specs.append((bpath, mode))
    for seed in vault.mirrors.seeds:
        specs.append((seed.path.rstrip("/"), "RO"))
    return specs


def _resolve_entry_rel_path(
    entry_key: str,
    unit_abs_str: str,
    branch_rel_prefix: str,
    has_branch_path: bool,
) -> str:
    """Resolve UnitEntryInfo.rel_path relative to branch_path (if given) or unit_path."""
    if has_branch_path:
        if entry_key == ".":
            return branch_rel_prefix or normalize_relpath(
                os.path.basename(unit_abs_str.rstrip("/"))
            )
        return f"{branch_rel_prefix}/{entry_key}" if branch_rel_prefix else entry_key
    if entry_key == ".":
        return ""
    return entry_key


def _scan_unit_dir_disk(
    unit_str: str,
    colocate: ColocateConfig,
    branch_rel_prefix: str,
    has_branch_path: bool,
    sim_backend: SimulateOverlayBackend | None,
) -> dict[str, UnitEntryInfo]:
    """Iteratively scan a directory unit on disk via os.scandir."""
    raw_entries: dict[str, UnitEntryInfo] = {}
    stack: list[tuple[Path, str]] = [(Path(unit_str), "")]
    while stack:
        cur_abs, cur_rel = stack.pop()
        try:
            with os.scandir(cur_abs) as it:
                dir_entries = list(it)
        except OSError:
            continue
        for entry in dir_entries:
            name = entry.name
            if is_ignored_entry_name(name):
                continue
            sub_rel = f"{cur_rel}/{name}" if cur_rel else name
            if sim_backend is not None:
                norm_ep = sim_backend._norm(entry.path)
                if (
                    sim_backend._is_under_deleted(norm_ep)
                    and norm_ep not in sim_backend.virtual_files
                    and norm_ep not in sim_backend.created_dirs
                ):
                    continue
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            entry_rel = _resolve_entry_rel_path(
                sub_rel, unit_str, branch_rel_prefix, has_branch_path
            )
            if stat.S_ISDIR(st.st_mode):
                dir_exc = bool(
                    colocate.exclude_glob and name_matches_globs(name, colocate.exclude_glob)
                )
                raw_entries[sub_rel] = UnitEntryInfo(
                    rel_path=entry_rel,
                    entry_type="dir",
                    size_bytes=0,
                    mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    ino=st.st_ino,
                    dev=st.st_dev,
                    is_excluded=dir_exc,
                )
                stack.append((Path(entry.path), sub_rel))
            elif stat.S_ISLNK(st.st_mode):
                try:
                    target = os.readlink(entry.path)
                except OSError:
                    continue
                raw_entries[sub_rel] = UnitEntryInfo(
                    rel_path=entry_rel,
                    entry_type="symlink",
                    size_bytes=st.st_size,
                    mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    ino=st.st_ino,
                    dev=st.st_dev,
                    symlink_target=target,
                    is_excluded=not file_matches_filters(name, colocate),
                )
            elif stat.S_ISREG(st.st_mode):
                raw_entries[sub_rel] = UnitEntryInfo(
                    rel_path=entry_rel,
                    entry_type="file",
                    size_bytes=st.st_size,
                    mtime_ns=st.st_mtime_ns,
                    ctime_ns=st.st_ctime_ns,
                    ino=st.st_ino,
                    dev=st.st_dev,
                    is_excluded=not file_matches_filters(name, colocate),
                )
    return raw_entries


def _overlay_unit_entries_simulate(
    raw_entries: dict[str, UnitEntryInfo],
    unit_str: str,
    norm_unit: str,
    now_ns: int,
    colocate: ColocateConfig,
    branch_rel_prefix: str,
    has_branch_path: bool,
    sim_backend: SimulateOverlayBackend,
) -> None:
    """Apply SimulateOverlayBackend created_dirs and virtual_files onto raw_entries."""
    unit_prefix = norm_unit.rstrip("/") + "/"

    def _ensure_parent_dirs(sub_path: str) -> None:
        parts = sub_path.split("/")
        cur = ""
        for seg in parts[:-1]:
            cur = f"{cur}/{seg}" if cur else seg
            if cur not in raw_entries:
                dir_exc = bool(
                    colocate.exclude_glob and name_matches_globs(seg, colocate.exclude_glob)
                )
                raw_entries[cur] = UnitEntryInfo(
                    rel_path=_resolve_entry_rel_path(
                        cur, unit_str, branch_rel_prefix, has_branch_path
                    ),
                    entry_type="dir",
                    mtime_ns=now_ns,
                    ctime_ns=now_ns,
                    is_excluded=dir_exc,
                )

    for cdir in sim_backend.created_dirs:
        if not cdir.startswith(unit_prefix):
            continue
        sub_rel = normalize_relpath(cdir[len(unit_prefix) :])
        if not sub_rel:
            continue
        segs = sub_rel.split("/")
        if any(is_ignored_entry_name(s) for s in segs):
            continue
        _ensure_parent_dirs(sub_rel)
        if sub_rel not in raw_entries:
            bn = segs[-1]
            dir_exc = bool(
                colocate.exclude_glob and name_matches_globs(bn, colocate.exclude_glob)
            )
            raw_entries[sub_rel] = UnitEntryInfo(
                rel_path=_resolve_entry_rel_path(
                    sub_rel, unit_str, branch_rel_prefix, has_branch_path
                ),
                entry_type="dir",
                mtime_ns=now_ns,
                ctime_ns=now_ns,
                is_excluded=dir_exc,
            )

    for v_path, v_sz in sim_backend.virtual_files.items():
        if not v_path.startswith(unit_prefix):
            continue
        sub_rel = normalize_relpath(v_path[len(unit_prefix) :])
        if not sub_rel:
            continue
        segs = sub_rel.split("/")
        if any(is_ignored_entry_name(s) for s in segs):
            continue
        _ensure_parent_dirs(sub_rel)
        bn = segs[-1]
        raw_entries[sub_rel] = UnitEntryInfo(
            rel_path=_resolve_entry_rel_path(
                sub_rel, unit_str, branch_rel_prefix, has_branch_path
            ),
            entry_type="file",
            size_bytes=v_sz,
            mtime_ns=now_ns,
            ctime_ns=now_ns,
            is_excluded=not file_matches_filters(bn, colocate),
        )


def scan_unit_entries(
    unit_path: str | Path,
    colocate: ColocateConfig,
    *,
    unit_rel: str = "",
    branch_path: str = "",
    backend: SystemBackend | None = None,
) -> dict[str, UnitEntryInfo]:
    """Scan every file, symlink, and subdir under unit_path in a single os.scandir pass.

    Dict keys are always normalized paths relative to ``unit_path`` (using ``"."``
    when ``unit_path`` itself is a single regular file or symlink, and normalized
    file/subdir relative paths inside directory units).

    ``UnitEntryInfo.rel_path`` is normalized relative to ``branch_path`` when
    ``branch_path`` is non-empty (using ``unit_rel`` if provided, otherwise
    computed relative to ``branch_path``), or relative to ``unit_path`` when
    ``branch_path`` is omitted (using ``""`` for a single-file/symlink unit root).
    Entries failing ``file_matches_filters(name, colocate)`` are included with
    ``is_excluded=True`` rather than omitted, while internal Pelago/mergerfs
    metadata entries (``is_ignored_entry_name``) are always ignored.
    """
    unit_str = os.fspath(unit_path)
    unit_name = os.path.basename(unit_str.rstrip("/"))
    if is_ignored_entry_name(unit_name):
        return {}

    has_branch_path = bool(branch_path)
    branch_rel_prefix = ""
    if has_branch_path:
        if unit_rel:
            branch_rel_prefix = normalize_relpath(unit_rel)
        else:
            try:
                cand = os.path.relpath(os.path.abspath(unit_str), os.path.abspath(branch_path))
            except ValueError:
                cand = ""
            if cand and cand != "." and cand != ".." and not cand.startswith(".." + os.sep):
                branch_rel_prefix = normalize_relpath(cand)

    sim_backend = (
        backend
        if backend is not None
        and backend.is_simulate
        and isinstance(backend, SimulateOverlayBackend)
        else None
    )

    if sim_backend is not None:
        norm_unit = sim_backend._norm(unit_str)
        now_ns = int(sim_backend.now() * 1_000_000_000)
        if norm_unit in sim_backend.virtual_files:
            v_sz = sim_backend.virtual_files[norm_unit]
            rel_p = _resolve_entry_rel_path(".", unit_str, branch_rel_prefix, has_branch_path)
            return {
                ".": UnitEntryInfo(
                    rel_path=rel_p,
                    entry_type="file",
                    size_bytes=v_sz,
                    mtime_ns=now_ns,
                    ctime_ns=now_ns,
                    is_excluded=not file_matches_filters(unit_name, colocate),
                )
            }
        unit_deleted = sim_backend._is_under_deleted(norm_unit)
    else:
        norm_unit = ""
        now_ns = 0
        unit_deleted = False

    root_st: os.stat_result | None = None
    if not unit_deleted:
        try:
            root_st = os.lstat(unit_str)
        except OSError:
            root_st = None

    raw_entries: dict[str, UnitEntryInfo] = {}
    if root_st is not None:
        if stat.S_ISREG(root_st.st_mode):
            rel_p = _resolve_entry_rel_path(".", unit_str, branch_rel_prefix, has_branch_path)
            return {
                ".": UnitEntryInfo(
                    rel_path=rel_p,
                    entry_type="file",
                    size_bytes=root_st.st_size,
                    mtime_ns=root_st.st_mtime_ns,
                    ctime_ns=root_st.st_ctime_ns,
                    ino=root_st.st_ino,
                    dev=root_st.st_dev,
                    is_excluded=not file_matches_filters(unit_name, colocate),
                )
            }
        if stat.S_ISLNK(root_st.st_mode):
            try:
                target = os.readlink(unit_str)
            except OSError:
                target = ""
            rel_p = _resolve_entry_rel_path(".", unit_str, branch_rel_prefix, has_branch_path)
            return {
                ".": UnitEntryInfo(
                    rel_path=rel_p,
                    entry_type="symlink",
                    size_bytes=root_st.st_size,
                    mtime_ns=root_st.st_mtime_ns,
                    ctime_ns=root_st.st_ctime_ns,
                    ino=root_st.st_ino,
                    dev=root_st.st_dev,
                    symlink_target=target,
                    is_excluded=not file_matches_filters(unit_name, colocate),
                )
            }
        if stat.S_ISDIR(root_st.st_mode):
            raw_entries = _scan_unit_dir_disk(
                unit_str, colocate, branch_rel_prefix, has_branch_path, sim_backend
            )

    if sim_backend is not None:
        _overlay_unit_entries_simulate(
            raw_entries,
            unit_str,
            norm_unit,
            now_ns,
            colocate,
            branch_rel_prefix,
            has_branch_path,
            sim_backend,
        )

    return {k: raw_entries[k] for k in sorted(raw_entries, key=fs_key)}


def branch_unit_exists(
    branch_path: str | Path,
    unit_rel: str,
    *,
    backend: SystemBackend | None = None,
) -> bool:
    """Return True if unit_rel physically (or virtually in SimulateOverlayBackend) exists on branch_path."""
    norm_rel = normalize_relpath(unit_rel)
    if not norm_rel:
        return False
    target = os.path.join(os.fspath(branch_path), norm_rel)
    if backend is None:
        return os.path.lexists(target)
    if backend.path_exists(target):
        return True
    if backend.is_simulate and isinstance(backend, SimulateOverlayBackend):
        norm_target = backend._norm(target)
        prefix = norm_target.rstrip("/") + "/"
        if any(vp.startswith(prefix) for vp in backend.virtual_files) or any(
            cd.startswith(prefix) for cd in backend.created_dirs
        ):
            return True
    return False


def unit_has_excluded_on_any_branch(
    branch_paths: Sequence[str | Path],
    unit_rel: str,
    colocate: ColocateConfig,
    *,
    backend: SystemBackend | None = None,
) -> bool:
    """Return True if any branch holds exclude_glob-matching entries inside unit_rel."""
    norm_rel = normalize_relpath(unit_rel)
    if not norm_rel or not colocate.exclude_glob:
        return False

    sim_backend = (
        backend
        if backend is not None
        and backend.is_simulate
        and isinstance(backend, SimulateOverlayBackend)
        else None
    )

    for raw_bp in branch_paths:
        bp_str = os.fspath(raw_bp)
        unit_abs = os.path.join(bp_str, norm_rel)
        if sim_backend is not None:
            norm_unit = sim_backend._norm(unit_abs)
            unit_prefix = norm_unit.rstrip("/") + "/"
            for v_path in sim_backend.virtual_files:
                if v_path == norm_unit:
                    bn = os.path.basename(norm_rel)
                    if not is_ignored_entry_name(bn) and name_matches_globs(
                        bn, colocate.exclude_glob
                    ):
                        return True
                elif v_path.startswith(unit_prefix):
                    sub = normalize_relpath(v_path[len(unit_prefix) :])
                    parts = sub.split("/") if sub else []
                    if (
                        parts
                        and not any(is_ignored_entry_name(p) for p in parts)
                        and any(name_matches_globs(p, colocate.exclude_glob) for p in parts)
                    ):
                        return True
            if sim_backend._is_under_deleted(norm_unit):
                continue

        try:
            root_st = os.lstat(unit_abs)
        except OSError:
            continue

        if stat.S_ISREG(root_st.st_mode) or stat.S_ISLNK(root_st.st_mode):
            bn = os.path.basename(norm_rel)
            if not is_ignored_entry_name(bn) and name_matches_globs(bn, colocate.exclude_glob):
                return True
            continue

        if not stat.S_ISDIR(root_st.st_mode):
            continue

        stack: list[Path] = [Path(unit_abs)]
        while stack:
            cur = stack.pop()
            try:
                with os.scandir(cur) as it:
                    entries = list(it)
            except OSError:
                continue
            for entry in entries:
                name = entry.name
                if is_ignored_entry_name(name):
                    continue
                if sim_backend is not None:
                    norm_ep = sim_backend._norm(entry.path)
                    if (
                        sim_backend._is_under_deleted(norm_ep)
                        and norm_ep not in sim_backend.virtual_files
                    ):
                        continue
                if name_matches_globs(name, colocate.exclude_glob):
                    return True
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISDIR(st.st_mode):
                    stack.append(Path(entry.path))
    return False


def _filter_units_for_simulate(
    units: list[UnitInfo],
    branch_path: str,
    colocate: ColocateConfig,
    sim_backend: SimulateOverlayBackend,
    *,
    disk_name: str,
    is_staging: bool = False,
    include_excluded: bool = False,
    include_excluded_dir_units: bool = False,
) -> list[UnitInfo]:
    norm_br = sim_backend._norm(branch_path)
    unit_map: dict[str, UnitInfo] = {}
    for u in units:
        norm_u = sim_backend._norm(os.path.join(branch_path, u.rel_path))
        if sim_backend._is_under_deleted(norm_u):
            continue
        unit_map[u.rel_path] = u

    prefix = norm_br.rstrip("/") + "/"
    now_ns = int(sim_backend.now() * 1_000_000_000)
    for v_path, v_sz in sim_backend.virtual_files.items():
        if not v_path.startswith(prefix):
            continue
        rel = normalize_relpath(v_path[len(prefix) :])
        if not rel:
            continue
        parts = rel.split("/")
        if any(is_ignored_entry_name(part) for part in parts):
            continue
        bn = parts[-1]
        if is_staging:
            if not file_matches_filters(bn, colocate):
                continue
            utype: Literal["file", "dir"] = "file"
            unit_rel = rel
            matches_exc = False
        else:
            utype, unit_rel = classify_unit_for_relpath(rel, colocate)
            if utype == "file":
                if not file_matches_filters(bn, colocate):
                    continue
                matches_exc = False
            else:
                matches_exc = bool(
                    colocate.exclude_glob
                    and any(name_matches_globs(seg, colocate.exclude_glob) for seg in parts)
                )
        existing = unit_map.get(unit_rel)
        if utype == "dir" and not matches_exc:
            inc = colocate.include_glob
            matches_inc = not inc or inc == ("*",) or name_matches_globs(bn, inc)
            if not include_excluded_dir_units and not file_matches_filters(bn, colocate):
                continue
            if include_excluded_dir_units and not matches_inc and existing is None:
                matches_exc = True
        if utype == "dir" and matches_exc and not include_excluded and not include_excluded_dir_units:
            unit_map.pop(unit_rel, None)
            continue

        if existing is not None and utype == "dir":
            disk_file = os.path.join(branch_path, rel)
            old_sz = 0
            was_on_disk = False
            if os.path.isfile(disk_file) and not sim_backend._is_under_deleted(
                sim_backend._norm(disk_file)
            ):
                try:
                    old_sz = os.lstat(disk_file).st_size
                    was_on_disk = True
                except OSError:
                    old_sz = 0
            unit_map[unit_rel] = UnitInfo(
                unit_type="dir",
                rel_path=unit_rel,
                size_bytes=max(0, existing.size_bytes - old_sz + v_sz),
                file_count=existing.file_count if was_on_disk else existing.file_count + 1,
                max_mtime_ns=max(existing.max_mtime_ns, now_ns),
                has_excluded=existing.has_excluded or matches_exc,
                branch_path=branch_path,
                disk_name=disk_name,
            )
        else:
            unit_map[unit_rel] = UnitInfo(
                unit_type=utype,
                rel_path=unit_rel,
                size_bytes=v_sz,
                file_count=1,
                max_mtime_ns=now_ns,
                has_excluded=matches_exc,
                branch_path=branch_path,
                disk_name=disk_name,
            )

    kept = list(unit_map.values())
    kept.sort(key=lambda u: fs_key(u.rel_path))
    return kept


def scan_pool_snapshot(
    pool_or_vaults: PoolConfig | VaultConfig | Sequence[VaultConfig],
    backend: SystemBackend | None = None,
    *,
    vaults: Sequence[VaultConfig] = (),
    pool_name: str = "",
    scan_units: bool = True,
    include_excluded_dir_units: bool | None = None,
) -> PoolSnapshot:
    """Build a shared in-memory PoolSnapshot for one or more vaults in a single pass."""
    active_backend = backend if backend is not None else RealLinuxBackend()

    pool_cfg: PoolConfig | None = None
    vault_list: list[VaultConfig] = []
    if isinstance(pool_or_vaults, PoolConfig):
        pool_cfg = pool_or_vaults
        vault_list = list(vaults)
    elif isinstance(pool_or_vaults, VaultConfig):
        vault_list = [pool_or_vaults]
        pool_cfg = pool_or_vaults.pool_config
    else:
        vault_list = list(pool_or_vaults)
        pool_cfg = next((v.pool_config for v in vault_list if v.pool_config is not None), None)

    eff_pool_name = pool_name or (
        pool_cfg.name
        if pool_cfg is not None
        else (vault_list[0].pool or vault_list[0].name if vault_list else "")
    )

    disk_stats: dict[str, FsStats] = {}
    vault_branches: dict[str, list[BranchInfo]] = {}
    branch_units: dict[tuple[str, str], dict[str, UnitInfo]] = {}
    reapable_by_disk: dict[str, int] = {}
    reapable_units_by_disk: dict[str, list[UnitInfo]] = {}

    sim_backend = (
        active_backend
        if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend)
        else None
    )
    allow_unmounted = (
        active_backend.is_test_mode
        or os.environ.get("PELAGO_ALLOW_UNMOUNTED_TEST") == "1"
    )

    for vault in vault_list:
        eff_include_exc_dirs = (
            vault.storage.replication > 1
            if include_excluded_dir_units is None
            else include_excluded_dir_units
        )
        staging_set = {s.path.rstrip("/") for s in vault.resolved_staging}
        seed_set = {s.path.rstrip("/") for s in vault.mirrors.seeds}
        disks = (
            vault.pool_config.disks
            if vault.pool_config is not None
            else (pool_cfg.disks if pool_cfg is not None else vault.disks)
        )
        disk_base = (
            vault.pool_config.disk_mount_base
            if vault.pool_config is not None
            else (pool_cfg.disk_mount_base if pool_cfg is not None else vault.disk_mount_base)
        )

        specs = resolve_vault_branch_specs(vault, active_backend)
        v_branches: list[BranchInfo] = []

        for bpath, mode in specs:
            if not active_backend.is_dir(bpath):
                continue

            is_staging = bpath in staging_set
            is_seed = bpath in seed_set
            if is_staging:
                matching_stage = next(
                    (s for s in vault.resolved_staging if s.path.rstrip("/") == bpath),
                    None,
                )
                d_root = (
                    matching_stage.root_path.rstrip("/")
                    if matching_stage is not None and matching_stage.root_path
                    else bpath
                )
                d_name = os.path.basename(d_root) or d_root
            else:
                d_root = branch_disk_root(bpath, vault.branch_subdir)
                d_name = os.path.basename(d_root) or d_root

            if (
                not is_staging
                and not is_seed
                and not allow_unmounted
                and not active_backend.is_mounted(d_root)
            ):
                continue

            disk_spec = _disk_spec_for_branch(d_root, d_name, disk_base, disks)
            slot = disk_spec.slot if disk_spec is not None else ""
            is_cordoned = (
                disk_spec.state == DiskState.CORDONED
                if disk_spec is not None
                else mode == "NC"
            )
            is_drained = (
                disk_spec.state == DiskState.DRAINED if disk_spec is not None else False
            )
            is_removing = (
                disk_spec.state == DiskState.REMOVING if disk_spec is not None else False
            )

            try:
                fs_st = active_backend.statvfs_info(bpath, fallback_root=d_root)
            except OSError:
                fs_st = FsStats(total_bytes=0, free_bytes=0, avail_bytes=0, fstype="")

            if d_root not in disk_stats or fs_st.total_bytes > 0:
                disk_stats[d_root] = fs_st

            v_file_bytes = 0
            v_file_count = 0
            if scan_units and is_staging and active_backend.is_dir(bpath):
                stage_files = scan_files_in_root(bpath, colocate=vault.colocate)
                stage_units = [
                    UnitInfo(
                        unit_type="file",
                        rel_path=fi.rel_path,
                        size_bytes=fi.size_bytes,
                        file_count=1,
                        max_mtime_ns=fi.mtime_ns,
                        has_excluded=False,
                        branch_path=bpath,
                        disk_name=d_name,
                    )
                    for fi in stage_files
                ]
                if sim_backend is not None:
                    stage_units = _filter_units_for_simulate(
                        stage_units,
                        bpath,
                        vault.colocate,
                        sim_backend,
                        disk_name=d_name,
                        is_staging=True,
                    )
                branch_units[(vault.name, bpath)] = {u.rel_path: u for u in stage_units}
                v_file_bytes = sum(u.size_bytes for u in stage_units)
                v_file_count = sum(u.file_count for u in stage_units)
            elif scan_units and not is_staging and active_backend.is_dir(bpath):
                units = scan_branch_units(
                    bpath,
                    vault.colocate,
                    disk_name=d_name,
                    include_excluded_dir_units=eff_include_exc_dirs,
                )
                if sim_backend is not None:
                    units = _filter_units_for_simulate(
                        units,
                        bpath,
                        vault.colocate,
                        sim_backend,
                        disk_name=d_name,
                        is_staging=False,
                        include_excluded_dir_units=eff_include_exc_dirs,
                    )
                branch_units[(vault.name, bpath)] = {u.rel_path: u for u in units}
                v_file_bytes = sum(u.size_bytes for u in units)
                v_file_count = sum(u.file_count for u in units)

                if vault.storage.replication < 0 and mode == "RW" and not is_seed:
                    reapable_by_disk[d_root] = reapable_by_disk.get(d_root, 0) + v_file_bytes
                    reapable_units_by_disk.setdefault(d_root, []).extend(units)
            elif os.path.isdir(bpath):
                v_file_count, v_file_bytes = branch_file_stats(bpath)

            v_branches.append(
                BranchInfo(
                    path=bpath,
                    disk_root=d_root,
                    disk_name=d_name,
                    mode=mode,
                    slot=slot,
                    total_bytes=fs_st.total_bytes,
                    avail_bytes=fs_st.avail_bytes,
                    free_bytes=fs_st.free_bytes,
                    vault_file_bytes=v_file_bytes,
                    vault_file_count=v_file_count,
                    is_staging=is_staging,
                    is_drained=is_drained,
                    is_cordoned=is_cordoned,
                    is_removing=is_removing,
                    is_seed=is_seed,
                )
            )

        vault_branches[vault.name] = v_branches

    if pool_cfg is not None and pool_cfg.disk_mount_base:
        for d in pool_cfg.disks:
            d_root = os.path.join(pool_cfg.disk_mount_base.rstrip("/"), f"disk{d.slot}")
            if (
                d_root not in disk_stats
                and active_backend.is_dir(d_root)
                and (allow_unmounted or active_backend.is_mounted(d_root))
            ):
                try:
                    disk_stats[d_root] = active_backend.statvfs_info(d_root)
                except OSError:
                    pass

    return PoolSnapshot(
        pool_name=eff_pool_name,
        captured_at=active_backend.now(),
        disk_stats=disk_stats,
        vault_branches=vault_branches,
        branch_units=branch_units,
        reapable_by_disk=reapable_by_disk,
        reapable_units_by_disk=reapable_units_by_disk,
    )


__all__ = [
    "CONFLICT_DIR_NAME",
    "branch_disk_name",
    "branch_disk_root",
    "branch_file_stats",
    "branch_unit_exists",
    "classify_path",
    "classify_path_detail",
    "classify_unit_for_relpath",
    "compute_source_state_digest",
    "compute_tree_digest",
    "file_matches_filters",
    "find_open_writers",
    "has_open_writer",
    "is_ignored_entry_name",
    "name_matches_globs",
    "normalize_relpath",
    "path_depth",
    "resolve_vault_branch_specs",
    "scan_branch_units",
    "scan_files_in_root",
    "scan_pool_snapshot",
    "scan_unit_entries",
    "unit_has_excluded_on_any_branch",
    "unit_root_for_relpath",
]
