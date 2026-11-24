"""OS syscall abstractions, mount/xattr helpers, locks, privileges, and system backends."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import grp
import hashlib
import os
import pwd
import re
import subprocess
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Protocol, Self, runtime_checkable

from pelago import get_lock_dir
from pelago.models import FsStats, MountEntry

RENAME_NOREPLACE = 1
RENAME_EXCHANGE = 2
RENAME_WHITEOUT = 4

AT_FDCWD = -100

F_SETLEASE = 1024
F_RDLCK = 0
F_UNLCK = 2

NON_POSIX_FSTYPES: frozenset[str] = frozenset(
    {
        "msdos",
        "vfat",
        "exfat",
        "ntfs",
        "ntfs3",
        "fuseblk",
        "cifs",
        "smbfs",
        "fuse.rclone",
        "fuse.sshfs",
        "rclone",
        "sshfs",
    }
)

_OCTAL_ESCAPE_RE = re.compile(r"\\([0-7]{3})")
_SYSTEMD_SAFE_BYTES: frozenset[int] = frozenset(
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz:_"
)
_PROC_MOUNTINFO_PATH = Path("/proc/self/mountinfo")
_PROC_DISKSTATS_PATH = Path("/proc/diskstats")
_SYS_DEV_BLOCK_DIR = Path("/sys/dev/block")

_IOPRIO_WHO_PROCESS = 1
_IOPRIO_CLASS_IDLE = 3
_IOPRIO_CLASS_SHIFT = 13
_IOPRIO_IDLE_PRIO = _IOPRIO_CLASS_IDLE << _IOPRIO_CLASS_SHIFT

_SYS_IOPRIO_SET_BY_ARCH: dict[str, int] = {
    "x86_64": 251,
    "amd64": 251,
    "aarch64": 30,
    "arm64": 30,
    "riscv64": 30,
}

_LIBC_LOCK = threading.Lock()
_LIBC_RENAMEAT2: Callable[[int, bytes, int, bytes, int], int] | None = None


def _get_libc_renameat2() -> Callable[[int, bytes, int, bytes, int], int]:
    """Lazily load and cache libc renameat2 binding with errno tracking."""
    global _LIBC_RENAMEAT2
    if _LIBC_RENAMEAT2 is not None:
        return _LIBC_RENAMEAT2
    with _LIBC_LOCK:
        if _LIBC_RENAMEAT2 is None:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            fn = libc.renameat2
            fn.argtypes = [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint,
            ]
            fn.restype = ctypes.c_int
            _LIBC_RENAMEAT2 = fn
        assert _LIBC_RENAMEAT2 is not None
        return _LIBC_RENAMEAT2


def fs_key(path: str | bytes) -> bytes:
    """Convert a PEP 383 surrogateescape path string or bytes into deterministic raw bytes."""
    if isinstance(path, bytes):
        return path
    return os.fsencode(path)


def safe_display(text: str) -> str:
    """Convert a string possibly containing PEP 383 surrogates into safe UTF-8 display text."""
    try:
        raw = text.encode("utf-8", errors="surrogateescape")
    except UnicodeEncodeError:
        return text.encode("utf-8", errors="replace").decode("utf-8")
    return raw.decode("utf-8", errors="replace")


def systemd_escape_mount(path: str) -> str:
    """Escape an absolute path identically to `systemd-escape --path --suffix=mount`."""
    if not isinstance(path, str) or not path.startswith("/"):
        raise ValueError(f"Mount path must be an absolute path: {path!r}")
    parts: list[str] = []
    for seg in path.split("/"):
        if not seg or seg == ".":
            continue
        if seg == "..":
            raise ValueError(f"Mount path must be normalized (no '..'): {path!r}")
        parts.append(seg)
    if not parts:
        return "-.mount"

    raw = fs_key("/".join(parts))
    out: list[str] = []
    slash_byte = ord("/")
    dot_byte = ord(".")
    for byte in raw:
        if byte == slash_byte:
            out.append("-")
        elif byte in _SYSTEMD_SAFE_BYTES:
            out.append(chr(byte))
        elif byte == dot_byte and out:
            out.append(".")
        else:
            out.append(f"\\x{byte:02x}")
    return "".join(out) + ".mount"


def is_non_posix_fs(fstype: str) -> bool:
    """Return True if fstype lacks full POSIX semantics (symlinks, ns mtime, perms)."""
    ft = fstype.strip().lower()
    if not ft:
        return False
    return ft in NON_POSIX_FSTYPES or ft.startswith("smb")


def _unescape_mount_field(raw: str) -> str:
    """Unescape kernel seq_escape octal sequences (e.g. \\040) in a single pass."""
    if "\\" not in raw:
        return raw
    return _OCTAL_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 8)), raw)


def parse_mountinfo(content: str) -> list[MountEntry]:
    """Parse Linux /proc/self/mountinfo text into structured MountEntry records."""
    entries: list[MountEntry] = []
    for line in content.splitlines():
        if not line:
            continue
        fields = line.split(" ")
        try:
            sep_idx = fields.index("-")
        except ValueError:
            continue
        if sep_idx < 6 or len(fields) < sep_idx + 4:
            continue
        try:
            mount_id = int(fields[0])
            parent_id = int(fields[1])
        except ValueError:
            continue
        mount_opts = tuple(fields[5].split(",")) if fields[5] else ()
        super_raw = fields[sep_idx + 3]
        super_opts = tuple(super_raw.split(",")) if super_raw else ()
        entries.append(
            MountEntry(
                mount_id=mount_id,
                parent_id=parent_id,
                dev_major_minor=fields[2],
                root=_unescape_mount_field(fields[3]),
                mount_point=_unescape_mount_field(fields[4]),
                mount_options=mount_opts,
                fstype=_unescape_mount_field(fields[sep_idx + 1]),
                source=_unescape_mount_field(fields[sep_idx + 2]),
                super_options=super_opts,
            )
        )
    return entries


def list_mounts(mountinfo_path: Path = _PROC_MOUNTINFO_PATH) -> list[MountEntry]:
    """Read and parse mount entries from /proc/self/mountinfo."""
    text = mountinfo_path.read_text(encoding="utf-8", errors="surrogateescape")
    return parse_mountinfo(text)


def find_mount_for_path(
    path: str | Path,
    mounts: Sequence[MountEntry] | None = None,
) -> MountEntry | None:
    """Return the deepest MountEntry covering path via longest-prefix match."""
    mount_list = list_mounts() if mounts is None else mounts
    raw_str = os.fspath(path)
    target = os.path.realpath(os.path.abspath(raw_str))
    best: MountEntry | None = None
    best_len = -1
    for entry in mount_list:
        mp = entry.mount_point
        if mp == "/":
            matched = True
            mp_len = 1
        else:
            mp_clean = mp.rstrip("/")
            if not mp_clean:
                matched = True
                mp_len = 1
            else:
                matched = target == mp_clean or target.startswith(mp_clean + "/")
                mp_len = len(mp_clean)
        if matched and mp_len >= best_len:
            best = entry
            best_len = mp_len
    return best


def statvfs_info(
    path: str | Path,
    *,
    mounts: Sequence[MountEntry] | None = None,
) -> FsStats:
    """Return capacity and free-space statistics for path via os.statvfs."""
    st = os.statvfs(path)
    block_size = st.f_frsize or st.f_bsize
    total_bytes = st.f_blocks * block_size
    free_bytes = st.f_bfree * block_size
    avail_bytes = st.f_bavail * block_size
    fstype = ""
    try:
        mount = find_mount_for_path(path, mounts=mounts)
        if mount is not None:
            fstype = mount.fstype
    except OSError:
        fstype = ""
    return FsStats(
        total_bytes=total_bytes,
        free_bytes=free_bytes,
        avail_bytes=avail_bytes,
        fstype=fstype,
    )


def getxattr(path: str | Path, attr: str, *, follow_symlinks: bool = True) -> bytes:
    """Read extended attribute bytes via os.getxattr."""
    return os.getxattr(path, attr, follow_symlinks=follow_symlinks)


def setxattr(
    path: str | Path,
    attr: str,
    value: bytes | str,
    flags: int = 0,
    *,
    follow_symlinks: bool = True,
) -> None:
    """Set extended attribute via os.setxattr."""
    payload = value.encode("utf-8", errors="surrogateescape") if isinstance(value, str) else value
    os.setxattr(path, attr, payload, flags, follow_symlinks=follow_symlinks)


def listxattr(path: str | Path, *, follow_symlinks: bool = True) -> list[str]:
    """List extended attribute names via os.listxattr."""
    return os.listxattr(path, follow_symlinks=follow_symlinks)


def removexattr(path: str | Path, attr: str, *, follow_symlinks: bool = True) -> None:
    """Remove extended attribute via os.removexattr."""
    os.removexattr(path, attr, follow_symlinks=follow_symlinks)


def renameat2(
    src_dirfd: int | None,
    src: str | bytes | Path,
    dst_dirfd: int | None,
    dst: str | bytes | Path,
    flags: int = 0,
) -> None:
    """Execute Linux renameat2(2) syscall supporting RENAME_NOREPLACE and RENAME_EXCHANGE."""
    fn = _get_libc_renameat2()
    s_fd = AT_FDCWD if src_dirfd is None else src_dirfd
    d_fd = AT_FDCWD if dst_dirfd is None else dst_dirfd
    s_bytes = src if isinstance(src, bytes) else os.fsencode(src)
    d_bytes = dst if isinstance(dst, bytes) else os.fsencode(dst)

    ctypes.set_errno(0)
    rc = int(fn(s_fd, s_bytes, d_fd, d_bytes, flags))
    if rc != 0:
        err = ctypes.get_errno()
        src_disp = os.fsdecode(s_bytes)
        dst_disp = os.fsdecode(d_bytes)
        raise OSError(err, os.strerror(err), src_disp, None, dst_disp)


def probe_rdlock_lease(fd: int) -> bool | None:
    """Check whether any open writable FD exists on the inode referenced by fd.

    Returns:
        False: read lease acquired and released (guaranteed no open writers).
        True: EAGAIN/EWOULDBLOCK (open writer exists).
        None: EINVAL/EOPNOTSUPP/EACCES/EPERM/ENOSYS (caller should fall back).
    """
    try:
        fcntl.fcntl(fd, F_SETLEASE, F_RDLCK)
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return True
        if exc.errno in (
            errno.EINVAL,
            errno.EOPNOTSUPP,
            errno.ENOTSUP,
            errno.EACCES,
            errno.EPERM,
            errno.ENOSYS,
        ):
            return None
        raise
    try:
        fcntl.fcntl(fd, F_SETLEASE, F_UNLCK)
    except OSError:
        pass
    return False


def set_io_priority_idle() -> bool:
    """Set the calling task I/O scheduling class to IDLE via Linux ioprio_set(2)."""
    try:
        arch = os.uname().machine.lower()
    except OSError:
        return False
    sys_nr = _SYS_IOPRIO_SET_BY_ARCH.get(arch)
    if sys_nr is None:
        return False
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        syscall_fn = libc.syscall
        syscall_fn.argtypes = [
            ctypes.c_long,
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_int,
        ]
        syscall_fn.restype = ctypes.c_long
        ctypes.set_errno(0)
        rc = int(syscall_fn(sys_nr, _IOPRIO_WHO_PROCESS, 0, _IOPRIO_IDLE_PRIO))
    except (OSError, AttributeError, ValueError, TypeError):
        return False
    return rc == 0


def resolve_backing_block_dev(
    path: str | Path,
    *,
    sys_block_dir: Path = _SYS_DEV_BLOCK_DIR,
) -> str:
    """Resolve the base Linux block device name (e.g. 'sds') backing path, or ''."""
    try:
        st = os.stat(path)
    except OSError:
        return ""
    maj = os.major(st.st_dev)
    min_ = os.minor(st.st_dev)
    if maj == 0:
        return ""
    entry = sys_block_dir / f"{maj}:{min_}"
    try:
        if not os.path.lexists(entry):
            return ""
        real_path = Path(os.path.realpath(entry))
    except OSError:
        return ""

    try:
        has_partition = os.path.lexists(entry / "partition") or os.path.lexists(
            real_path / "partition"
        )
    except OSError:
        has_partition = False
    if has_partition and real_path.parent.name and real_path.parent.name != "block":
        return real_path.parent.name

    parts = real_path.parts
    if "block" in parts:
        idx = parts.index("block")
        if len(parts) > idx + 2:
            return parts[idx + 1]
        if len(parts) > idx + 1:
            return parts[idx + 1]
    return real_path.name


def read_disk_in_flight(
    dev_name: str,
    *,
    diskstats_path: Path = _PROC_DISKSTATS_PATH,
) -> int | None:
    """Parse kernel field 12 (ios_in_progress, index 11) from /proc/diskstats for dev_name."""
    target = dev_name.strip()
    if not target:
        return None
    try:
        with open(diskstats_path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if target not in line:
                    continue
                fields = line.split()
                if len(fields) >= 12 and fields[2] == target:
                    try:
                        return int(fields[11])
                    except ValueError:
                        return None
    except OSError:
        return None
    return None


def make_disk_busy_yield_cb(
    path: str | Path,
    *,
    enabled: bool = True,
    min_sleep_s: float = 0.025,
    max_sleep_s: float = 0.1,
    deadline_mono: float | None = None,
    self_in_flight: int = 0,
    diskstats_path: Path = _PROC_DISKSTATS_PATH,
) -> Callable[[], None]:
    """Return a cooperative yield callback backing off briefly when backing disk has I/O in-flight."""
    if not enabled:
        return lambda: None
    dev_name = resolve_backing_block_dev(path)
    if not dev_name:
        return lambda: None

    eff_min = max(0.0, float(min_sleep_s))
    eff_max = max(eff_min, float(max_sleep_s))
    busy_streak = 0

    def _yield_cb() -> None:
        nonlocal busy_streak
        if deadline_mono is not None and time.monotonic() >= deadline_mono:
            return
        in_flight = (
            read_disk_in_flight(dev_name)
            if diskstats_path == _PROC_DISKSTATS_PATH
            else read_disk_in_flight(dev_name, diskstats_path=diskstats_path)
        )
        if in_flight is None or in_flight <= self_in_flight:
            busy_streak = 0
            return
        excess = in_flight - self_in_flight
        ratio = min(1.0, max(0.0, (excess - 1) * 0.25 + min(busy_streak, 4) * 0.25))
        sleep_s = eff_min + (eff_max - eff_min) * ratio
        busy_streak += 1
        if deadline_mono is not None:
            remaining = deadline_mono - time.monotonic()
            if remaining <= 0.0:
                return
            sleep_s = min(sleep_s, remaining)
        if sleep_s > 0.0:
            time.sleep(sleep_s)

    return _yield_cb


def pool_lock_path(pool_name: str) -> Path:
    """Return the lockfile path for a shared pool."""
    return get_lock_dir() / f"pelago-pool-{pool_name}.lock"


def vault_lock_path(vault_name: str) -> Path:
    """Return the lockfile path for a standalone vault."""
    return get_lock_dir() / f"pelago-vault-{vault_name}.lock"


def mirror_lock_path(dest_path: str) -> Path:
    """Return the lockfile path for an outbound mirror destination."""
    digest = hashlib.sha256(fs_key(dest_path)).hexdigest()[:16]
    return get_lock_dir() / f"pelago-mirror-{digest}.lock"


class FileLock:
    """RAII flock(2) context manager using O_CLOEXEC under get_lock_dir()."""

    def __init__(
        self,
        lock_path: str | Path,
        *,
        exclusive: bool = True,
        blocking: bool = True,
        mode: int = 0o644,
    ) -> None:
        self.lock_path = Path(lock_path)
        self.exclusive = exclusive
        self.blocking = blocking
        self.mode = mode
        self._fd: int | None = None

    @property
    def is_held(self) -> bool:
        """Return True if this FileLock currently holds an open flocked descriptor."""
        return self._fd is not None

    def acquire(self) -> Self:
        """Open lock_path with O_CLOEXEC and acquire the requested flock."""
        if self._fd is not None:
            raise RuntimeError(f"FileLock already held: {self.lock_path}")
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_RDWR | os.O_CLOEXEC
        try:
            fd = os.open(self.lock_path, flags, self.mode)
        except PermissionError:
            if self.exclusive:
                raise
            fd = os.open(self.lock_path, os.O_RDONLY | os.O_CLOEXEC)

        flock_op = fcntl.LOCK_EX if self.exclusive else fcntl.LOCK_SH
        if not self.blocking:
            flock_op |= fcntl.LOCK_NB
        try:
            fcntl.flock(fd, flock_op)
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd
        return self

    def release(self) -> None:
        """Unlock and close the lock file descriptor if held."""
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def __enter__(self) -> Self:
        return self.acquire()

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.release()

    def __del__(self) -> None:
        fd = getattr(self, "_fd", None)
        if fd is not None:
            self._fd = None
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass

    @classmethod
    def is_path_locked(cls, lock_path: str | Path) -> bool:
        """Return True if another process holds an exclusive flock on lock_path."""
        path = Path(lock_path)
        if not path.exists():
            return False
        try:
            fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
        except OSError:
            return False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            except OSError as exc:
                return exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            return False
        finally:
            os.close(fd)


class PrivilegeManager:
    """Reversible effective UID/GID manager guarding single-threaded root sections."""

    def __init__(self, *, test_mode: bool | None = None) -> None:
        self._lock = threading.Lock()
        self._active_worker_threads = 0
        self._test_mode = (
            os.environ.get("PELAGO_TEST_MODE") == "1"
            if test_mode is None
            else test_mode
        )
        self._initial_euid = os.geteuid()
        self._initial_egid = os.getegid()
        self._initial_groups: list[int] = list(os.getgroups())
        self._dropped = False
        self._target_user = ""
        self._target_group = ""
        self._target_uid: int | None = None
        self._target_gid: int | None = None

    @property
    def active_worker_threads(self) -> int:
        """Return the number of currently active worker threads."""
        with self._lock:
            return self._active_worker_threads

    @property
    def is_dropped(self) -> bool:
        """Return True if effective privileges are currently dropped from root."""
        with self._lock:
            return self._dropped

    @property
    def is_root(self) -> bool:
        """Return True if current effective UID is 0."""
        return os.geteuid() == 0

    def worker_thread_enter(self) -> None:
        """Register an active worker thread before spawning or entering pool work."""
        with self._lock:
            self._active_worker_threads += 1

    def worker_thread_exit(self) -> None:
        """Unregister an active worker thread after completing pool work."""
        with self._lock:
            if self._active_worker_threads <= 0:
                raise RuntimeError("worker_thread_exit called with active_worker_threads == 0")
            self._active_worker_threads -= 1

    @contextmanager
    def worker_thread(self) -> Iterator[None]:
        """RAII guard registering a worker thread for the duration of a block."""
        self.worker_thread_enter()
        try:
            yield
        finally:
            self.worker_thread_exit()

    def _assert_single_threaded(self) -> None:
        with self._lock:
            active = self._active_worker_threads
        assert active == 0, (
            f"Privilege transition forbidden with {active} active worker thread(s)"
        )

    def _apply_drop(self, user: str, uid: int, gid: int) -> None:
        os.initgroups(user, gid)
        os.setegid(gid)
        os.seteuid(uid)

    def _apply_restore(self) -> None:
        os.seteuid(0)
        os.setegid(self._initial_egid)
        os.setgroups(self._initial_groups)

    def drop_to(self, user: str, group: str | None = None) -> None:
        """Reversibly drop effective privileges to user:group when running as root."""
        self._assert_single_threaded()
        if self._test_mode or os.geteuid() != 0:
            return
        pw = pwd.getpwnam(user)
        target_uid = pw.pw_uid
        target_gid = grp.getgrnam(group).gr_gid if group else pw.pw_gid
        if target_uid == 0 and target_gid == 0:
            return
        self._apply_drop(user, target_uid, target_gid)
        with self._lock:
            self._dropped = True
            self._target_user = user
            self._target_group = group or ""
            self._target_uid = target_uid
            self._target_gid = target_gid

    def restore_root(self) -> None:
        """Restore root effective UID/GID/supplementary groups if currently dropped."""
        self._assert_single_threaded()
        with self._lock:
            was_dropped = self._dropped
        if not was_dropped or self._test_mode or self._initial_euid != 0:
            return
        self._apply_restore()
        with self._lock:
            self._dropped = False

    @contextmanager
    def as_root(self) -> Iterator[None]:
        """Temporarily restore root effective privileges on the coordinator thread."""
        self._assert_single_threaded()
        with self._lock:
            was_dropped = self._dropped
            target_user = self._target_user
            target_uid = self._target_uid
            target_gid = self._target_gid
        if not was_dropped or self._test_mode or self._initial_euid != 0:
            yield
            return
        self._apply_restore()
        with self._lock:
            self._dropped = False
        try:
            yield
        finally:
            self._assert_single_threaded()
            if target_uid is not None and target_gid is not None:
                self._apply_drop(target_user, target_uid, target_gid)
                with self._lock:
                    self._dropped = True

    @contextmanager
    def as_user(self, user: str, group: str | None = None) -> Iterator[None]:
        """Temporarily run a block under user:group privileges and restore afterwards."""
        self._assert_single_threaded()
        with self._lock:
            was_dropped = self._dropped
        if was_dropped or self._test_mode or os.geteuid() != 0:
            yield
            return
        self.drop_to(user, group)
        try:
            yield
        finally:
            self.restore_root()


@runtime_checkable
class SystemBackend(Protocol):
    """Protocol abstracting real Linux syscalls, test mode overrides, and simulation."""

    @property
    def is_test_mode(self) -> bool:
        """Return True if PELAGO_TEST_MODE behavior is active."""
        ...

    @property
    def is_simulate(self) -> bool:
        """Return True if operations are simulated in-memory without disk mutations."""
        ...

    def now(self) -> float:
        """Return current Unix timestamp in seconds."""
        ...

    def now_epoch(self) -> int:
        """Return current integer Unix timestamp in seconds."""
        ...

    def statvfs_info(
        self,
        path: str | Path,
        fallback_root: str | Path | None = None,
    ) -> FsStats:
        """Return filesystem capacity statistics for path."""
        ...

    def list_mounts(self) -> list[MountEntry]:
        """Return active mount entries."""
        ...

    def find_mount_for_path(self, path: str | Path) -> MountEntry | None:
        """Return deepest MountEntry matching path."""
        ...

    def is_mounted(self, path: str | Path) -> bool:
        """Return True if path is currently mounted (or treated as mounted in test mode)."""
        ...

    def mirror_mount_target(self, root_dir: str | Path) -> str | None:
        """Return the mountpoint target covering a mirror root, or None if unmounted."""
        ...

    def get_fstype(self, path: str | Path) -> str:
        """Return filesystem type for path."""
        ...

    def is_non_posix(self, path: str | Path) -> bool:
        """Return True if path resides on a non-POSIX filesystem."""
        ...

    def getxattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> bytes:
        """Read an extended attribute."""
        ...

    def setxattr(
        self,
        path: str | Path,
        attr: str,
        value: bytes | str,
        flags: int = 0,
        *,
        follow_symlinks: bool = True,
    ) -> None:
        """Set an extended attribute."""
        ...

    def listxattr(
        self, path: str | Path, *, follow_symlinks: bool = True
    ) -> list[str]:
        """List extended attribute names."""
        ...

    def removexattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> None:
        """Remove an extended attribute."""
        ...

    def renameat2(
        self,
        src_dirfd: int | None,
        src: str | bytes | Path,
        dst_dirfd: int | None,
        dst: str | bytes | Path,
        flags: int = 0,
    ) -> None:
        """Execute renameat2."""
        ...

    def probe_rdlock_lease(self, fd: int) -> bool | None:
        """Check for open writers via F_SETLEASE."""
        ...

    def path_exists(self, path: str | Path) -> bool:
        """Return True if path exists under this backend view."""
        ...

    def is_dir(self, path: str | Path) -> bool:
        """Return True if path is a directory under this backend view."""
        ...

    def is_file(self, path: str | Path) -> bool:
        """Return True if path is a regular file under this backend view."""
        ...

    def mkdir(
        self,
        path: str | Path,
        mode: int = 0o775,
        parents: bool = True,
        exist_ok: bool = True,
    ) -> None:
        """Create directory path."""
        ...

    def run_command(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
        capture_output: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Execute an external system tool safely with shell=False."""
        ...

    def systemctl(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        """Execute systemctl when root and outside test/simulate modes."""
        ...


class RealLinuxBackend:
    """Production Linux backend executing real syscalls and /proc queries."""

    @property
    def is_test_mode(self) -> bool:
        return False

    @property
    def is_simulate(self) -> bool:
        return False

    def now(self) -> float:
        return time.time()

    def now_epoch(self) -> int:
        return int(time.time())

    def statvfs_info(
        self,
        path: str | Path,
        fallback_root: str | Path | None = None,
    ) -> FsStats:
        target = Path(path)
        if not target.exists() and fallback_root is not None:
            fb = Path(fallback_root)
            if fb.exists():
                target = fb
        return statvfs_info(target)

    def list_mounts(self) -> list[MountEntry]:
        return list_mounts()

    def find_mount_for_path(self, path: str | Path) -> MountEntry | None:
        return find_mount_for_path(path)

    def is_mounted(self, path: str | Path) -> bool:
        target = os.path.realpath(os.path.abspath(os.fspath(path)))
        for entry in self.list_mounts():
            if entry.mount_point.rstrip("/") == target.rstrip("/"):
                return True
        return False

    def mirror_mount_target(self, root_dir: str | Path) -> str | None:
        entry = self.find_mount_for_path(root_dir)
        return entry.mount_point if entry is not None else None

    def get_fstype(self, path: str | Path) -> str:
        entry = self.find_mount_for_path(path)
        return entry.fstype if entry is not None else ""

    def is_non_posix(self, path: str | Path) -> bool:
        return is_non_posix_fs(self.get_fstype(path))

    def getxattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> bytes:
        return getxattr(path, attr, follow_symlinks=follow_symlinks)

    def setxattr(
        self,
        path: str | Path,
        attr: str,
        value: bytes | str,
        flags: int = 0,
        *,
        follow_symlinks: bool = True,
    ) -> None:
        setxattr(path, attr, value, flags, follow_symlinks=follow_symlinks)

    def listxattr(
        self, path: str | Path, *, follow_symlinks: bool = True
    ) -> list[str]:
        return listxattr(path, follow_symlinks=follow_symlinks)

    def removexattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> None:
        removexattr(path, attr, follow_symlinks=follow_symlinks)

    def renameat2(
        self,
        src_dirfd: int | None,
        src: str | bytes | Path,
        dst_dirfd: int | None,
        dst: str | bytes | Path,
        flags: int = 0,
    ) -> None:
        renameat2(src_dirfd, src, dst_dirfd, dst, flags)

    def probe_rdlock_lease(self, fd: int) -> bool | None:
        return probe_rdlock_lease(fd)

    def path_exists(self, path: str | Path) -> bool:
        return os.path.lexists(path)

    def is_dir(self, path: str | Path) -> bool:
        return os.path.isdir(path)

    def is_file(self, path: str | Path) -> bool:
        return os.path.isfile(path)

    def mkdir(
        self,
        path: str | Path,
        mode: int = 0o775,
        parents: bool = True,
        exist_ok: bool = True,
    ) -> None:
        p = Path(path)
        if parents:
            p.mkdir(mode=mode, parents=True, exist_ok=exist_ok)
        else:
            p.mkdir(mode=mode, parents=False, exist_ok=exist_ok)

    def run_command(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
        capture_output: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            list(args),
            shell=False,
            check=check,
            capture_output=capture_output,
            text=True,
            timeout=timeout,
        )

    def systemctl(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        cmd = ["systemctl", *args]
        if os.geteuid() != 0:
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return self.run_command(cmd, check=check)


def _sum_regular_file_bytes(scan_root: Path) -> int:
    """Sum regular file byte sizes under scan_root, excluding test/mirror metadata files."""
    total = 0
    stack: list[Path] = [scan_root]
    excluded = {".pelago-test-df", ".pelago-mirror-id"}
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.name in excluded:
                        continue
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            total += entry.stat(follow_symlinks=False).st_size
                    except OSError:
                        continue
        except OSError:
            continue
    return total


def _locate_test_df(path: Path, fallback_root: Path | None) -> Path | None:
    """Locate .pelago-test-df matching 0.5.5 branch/disk/staging lookup order."""
    direct = path / ".pelago-test-df"
    if direct.is_file():
        return direct
    if fallback_root is not None:
        fb_df = fallback_root / ".pelago-test-df"
        if fb_df.is_file():
            return fb_df
    if path.is_dir():
        try:
            children = sorted(path.iterdir(), key=lambda p: p.name)
        except OSError:
            children = []
        for child in children:
            if child.is_dir():
                cand = child / ".pelago-test-df"
                if cand.is_file():
                    return cand
    return None


class TestBackend(RealLinuxBackend):
    """Test-mode backend supporting PELAGO_TEST_MODE=1, .pelago-test-df, and env hooks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._xattrs: dict[tuple[str, str], bytes] = {}
        self._removed_xattrs: set[tuple[str, str]] = set()

    @property
    def is_test_mode(self) -> bool:
        return True

    def now(self) -> float:
        raw_now = os.environ.get("PELAGO_TEST_NOW", "")
        if raw_now.isdigit():
            return float(int(raw_now))
        return time.time()

    def now_epoch(self) -> int:
        raw_now = os.environ.get("PELAGO_TEST_NOW", "")
        if raw_now.isdigit():
            return int(raw_now)
        return int(time.time())

    def statvfs_info(
        self,
        path: str | Path,
        fallback_root: str | Path | None = None,
    ) -> FsStats:
        p = Path(path)
        fb = Path(fallback_root) if fallback_root is not None else None
        test_df = _locate_test_df(p, fb)
        if test_df is not None:
            content = test_df.read_text(encoding="utf-8").strip()
            parts = content.split()
            if len(parts) >= 2:
                cap_total = int(parts[0])
                cap_base_used = int(parts[1])
                used_actual = _sum_regular_file_bytes(test_df.parent)
                avail_b = max(0, cap_total - cap_base_used - used_actual)
                return FsStats(
                    total_bytes=cap_total,
                    free_bytes=avail_b,
                    avail_bytes=avail_b,
                    fstype="ext4",
                )
        return super().statvfs_info(path, fallback_root=fallback_root)

    def is_mounted(self, path: str | Path) -> bool:
        return os.path.isdir(path)

    def mirror_mount_target(self, root_dir: str | Path) -> str | None:
        if "PELAGO_TEST_MIRROR_MOUNT" in os.environ:
            val = os.environ["PELAGO_TEST_MIRROR_MOUNT"]
            return val if val else None
        return os.fspath(root_dir) if os.path.isdir(root_dir) else None

    def is_non_posix(self, path: str | Path) -> bool:
        override = os.environ.get("PELAGO_TEST_MIRROR_FSTYPE", "")
        if override:
            return is_non_posix_fs(override)
        return super().is_non_posix(path)

    def _norm_key(self, path: str | Path) -> str:
        return os.path.abspath(os.fspath(path))

    def getxattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> bytes:
        key = (self._norm_key(path), attr)
        with self._lock:
            if key in self._removed_xattrs:
                raise OSError(errno.ENODATA, os.strerror(errno.ENODATA), os.fspath(path))
            if key in self._xattrs:
                return self._xattrs[key]
        if attr in ("user.mergerfs.branches", "user.mergerfs.srcmounts"):
            test_branches = os.environ.get("PELAGO_TEST_BRANCHES", "")
            if test_branches:
                return test_branches.encode("utf-8", errors="surrogateescape")
        return super().getxattr(path, attr, follow_symlinks=follow_symlinks)

    def setxattr(
        self,
        path: str | Path,
        attr: str,
        value: bytes | str,
        flags: int = 0,
        *,
        follow_symlinks: bool = True,
    ) -> None:
        payload = value.encode("utf-8", errors="surrogateescape") if isinstance(value, str) else value
        key = (self._norm_key(path), attr)
        with self._lock:
            self._removed_xattrs.discard(key)
            self._xattrs[key] = payload

    def listxattr(
        self, path: str | Path, *, follow_symlinks: bool = True
    ) -> list[str]:
        norm = self._norm_key(path)
        names: set[str] = set()
        if os.path.lexists(path):
            try:
                names.update(super().listxattr(path, follow_symlinks=follow_symlinks))
            except OSError:
                pass
        with self._lock:
            for p_key, a_name in self._xattrs:
                if p_key == norm:
                    names.add(a_name)
            for p_key, a_name in self._removed_xattrs:
                if p_key == norm:
                    names.discard(a_name)
        return sorted(names)

    def removexattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> None:
        key = (self._norm_key(path), attr)
        with self._lock:
            self._xattrs.pop(key, None)
            self._removed_xattrs.add(key)

    def systemctl(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(["systemctl", *args], 0, "", "")


class SimulateOverlayBackend:
    """In-memory overlay backend tracking simulated deltas, xattrs, and fs mutations."""

    def __init__(self, base: SystemBackend | None = None) -> None:
        self._base: SystemBackend = base if base is not None else RealLinuxBackend()
        self._lock = threading.RLock()
        self.avail_deltas: dict[str, int] = {}
        self.xattrs: dict[tuple[str, str], bytes] = {}
        self.removed_xattrs: set[tuple[str, str]] = set()
        self.virtual_files: dict[str, int] = {}
        self.deleted_paths: set[str] = set()
        self.created_dirs: set[str] = set()
        self.recorded_moves: list[tuple[str, str, int]] = []
        self.recorded_copies: list[tuple[str, str, int]] = []
        self.recorded_deletes: list[tuple[str, int]] = []
        self.recorded_commands: list[tuple[str, ...]] = []

    @property
    def is_test_mode(self) -> bool:
        return self._base.is_test_mode

    @property
    def is_simulate(self) -> bool:
        return True

    def _norm(self, path: str | Path) -> str:
        return os.path.normpath(os.path.abspath(os.fspath(path)))

    def now(self) -> float:
        return self._base.now()

    def now_epoch(self) -> int:
        return self._base.now_epoch()

    def adjust_avail_delta(self, root_path: str | Path, delta_bytes: int) -> None:
        """Adjust simulated available byte delta for root_path."""
        if delta_bytes == 0:
            return
        key = self._norm(root_path)
        with self._lock:
            self.avail_deltas[key] = self.avail_deltas.get(key, 0) + delta_bytes

    def _lookup_avail_delta(self, target: str) -> int:
        best_len = -1
        delta = 0
        for root_key, root_delta in self.avail_deltas.items():
            if (
                target == root_key or target.startswith(root_key.rstrip("/") + "/")
            ) and len(root_key) > best_len:
                best_len = len(root_key)
                delta = root_delta
        return delta

    def statvfs_info(
        self,
        path: str | Path,
        fallback_root: str | Path | None = None,
    ) -> FsStats:
        base_stats = self._base.statvfs_info(path, fallback_root=fallback_root)
        target = self._norm(path)
        with self._lock:
            delta = self._lookup_avail_delta(target)
        if delta == 0:
            return base_stats
        new_avail = max(0, min(base_stats.total_bytes, base_stats.avail_bytes + delta))
        new_free = max(0, min(base_stats.total_bytes, base_stats.free_bytes + delta))
        return replace(base_stats, free_bytes=new_free, avail_bytes=new_avail)

    def list_mounts(self) -> list[MountEntry]:
        return self._base.list_mounts()

    def find_mount_for_path(self, path: str | Path) -> MountEntry | None:
        return self._base.find_mount_for_path(path)

    def is_mounted(self, path: str | Path) -> bool:
        return self._base.is_mounted(path)

    def mirror_mount_target(self, root_dir: str | Path) -> str | None:
        return self._base.mirror_mount_target(root_dir)

    def get_fstype(self, path: str | Path) -> str:
        return self._base.get_fstype(path)

    def is_non_posix(self, path: str | Path) -> bool:
        return self._base.is_non_posix(path)

    def getxattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> bytes:
        key = (self._norm(path), attr)
        with self._lock:
            if key in self.removed_xattrs:
                raise OSError(errno.ENODATA, os.strerror(errno.ENODATA), os.fspath(path))
            if key in self.xattrs:
                return self.xattrs[key]
        return self._base.getxattr(path, attr, follow_symlinks=follow_symlinks)

    def setxattr(
        self,
        path: str | Path,
        attr: str,
        value: bytes | str,
        flags: int = 0,
        *,
        follow_symlinks: bool = True,
    ) -> None:
        payload = value.encode("utf-8", errors="surrogateescape") if isinstance(value, str) else value
        key = (self._norm(path), attr)
        with self._lock:
            self.removed_xattrs.discard(key)
            self.xattrs[key] = payload

    def listxattr(
        self, path: str | Path, *, follow_symlinks: bool = True
    ) -> list[str]:
        norm = self._norm(path)
        names: set[str] = set()
        if self._base.path_exists(path):
            try:
                names.update(self._base.listxattr(path, follow_symlinks=follow_symlinks))
            except OSError:
                pass
        with self._lock:
            for p_key, a_name in self.xattrs:
                if p_key == norm:
                    names.add(a_name)
            for p_key, a_name in self.removed_xattrs:
                if p_key == norm:
                    names.discard(a_name)
        return sorted(names)

    def removexattr(
        self, path: str | Path, attr: str, *, follow_symlinks: bool = True
    ) -> None:
        key = (self._norm(path), attr)
        with self._lock:
            self.xattrs.pop(key, None)
            self.removed_xattrs.add(key)

    def renameat2(
        self,
        src_dirfd: int | None,
        src: str | bytes | Path,
        dst_dirfd: int | None,
        dst: str | bytes | Path,
        flags: int = 0,
    ) -> None:
        src_str = os.fsdecode(src) if isinstance(src, bytes) else os.fspath(src)
        dst_str = os.fsdecode(dst) if isinstance(dst, bytes) else os.fspath(dst)
        norm_s = self._norm(src_str)
        norm_d = self._norm(dst_str)
        with self._lock:
            if (flags & RENAME_NOREPLACE) and self.path_exists(norm_d):
                raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), norm_s, None, norm_d)
            if flags & RENAME_EXCHANGE:
                self.recorded_moves.append((norm_s, norm_d, 0))
                return
            size = self.virtual_files.pop(norm_s, 0)
            self.deleted_paths.add(norm_s)
            self.deleted_paths.discard(norm_d)
            if size > 0:
                self.virtual_files[norm_d] = size
            self.recorded_moves.append((norm_s, norm_d, size))

    def probe_rdlock_lease(self, fd: int) -> bool | None:
        return self._base.probe_rdlock_lease(fd)

    def _is_under_deleted(self, norm: str) -> bool:
        if norm in self.deleted_paths:
            return True
        for d in self.deleted_paths:
            if norm.startswith(d.rstrip("/") + "/"):
                return True
        return False

    def path_exists(self, path: str | Path) -> bool:
        norm = self._norm(path)
        with self._lock:
            if norm in self.virtual_files or norm in self.created_dirs:
                return True
            if self._is_under_deleted(norm):
                return False
        return self._base.path_exists(path)

    def is_dir(self, path: str | Path) -> bool:
        norm = self._norm(path)
        with self._lock:
            if norm in self.created_dirs:
                return True
            if norm in self.virtual_files or self._is_under_deleted(norm):
                return False
        return self._base.is_dir(path)

    def is_file(self, path: str | Path) -> bool:
        norm = self._norm(path)
        with self._lock:
            if norm in self.virtual_files:
                return True
            if norm in self.created_dirs or self._is_under_deleted(norm):
                return False
        return self._base.is_file(path)

    def mkdir(
        self,
        path: str | Path,
        mode: int = 0o775,
        parents: bool = True,
        exist_ok: bool = True,
    ) -> None:
        norm = self._norm(path)
        with self._lock:
            if not exist_ok and self.path_exists(norm):
                raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), norm)
            self.deleted_paths.discard(norm)
            self.created_dirs.add(norm)
            if parents:
                cur = Path(norm).parent
                while cur != cur.parent:
                    c_str = str(cur)
                    self.deleted_paths.discard(c_str)
                    self.created_dirs.add(c_str)
                    cur = cur.parent

    def simulate_copy(
        self,
        src: str | Path,
        dst: str | Path,
        size_bytes: int,
        *,
        dst_root: str | Path | None = None,
    ) -> None:
        """Record an in-memory simulated copy without writing to disk."""
        norm_s = self._norm(src)
        norm_d = self._norm(dst)
        with self._lock:
            self.deleted_paths.discard(norm_d)
            self.virtual_files[norm_d] = size_bytes
            self.recorded_copies.append((norm_s, norm_d, size_bytes))
            if dst_root is not None:
                self.adjust_avail_delta(dst_root, -size_bytes)

    def simulate_move(
        self,
        src: str | Path,
        dst: str | Path,
        size_bytes: int,
        *,
        src_root: str | Path | None = None,
        dst_root: str | Path | None = None,
    ) -> None:
        """Record an in-memory simulated move without mutating disk."""
        norm_s = self._norm(src)
        norm_d = self._norm(dst)
        with self._lock:
            self.virtual_files.pop(norm_s, None)
            self.deleted_paths.add(norm_s)
            self.deleted_paths.discard(norm_d)
            self.virtual_files[norm_d] = size_bytes
            self.recorded_moves.append((norm_s, norm_d, size_bytes))
            if src_root is not None:
                self.adjust_avail_delta(src_root, size_bytes)
            if dst_root is not None:
                self.adjust_avail_delta(dst_root, -size_bytes)

    def simulate_delete(
        self,
        path: str | Path,
        size_bytes: int,
        *,
        root: str | Path | None = None,
    ) -> None:
        """Record an in-memory simulated delete without unlinking from disk."""
        norm = self._norm(path)
        with self._lock:
            self.virtual_files.pop(norm, None)
            self.created_dirs.discard(norm)
            self.deleted_paths.add(norm)
            self.recorded_deletes.append((norm, size_bytes))
            if root is not None:
                self.adjust_avail_delta(root, size_bytes)

    def run_command(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
        capture_output: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = tuple(args)
        with self._lock:
            self.recorded_commands.append(cmd)
        return subprocess.CompletedProcess(list(cmd), 0, "", "")

    def systemctl(
        self,
        args: Sequence[str],
        *,
        check: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        return self.run_command(["systemctl", *args], check=check)


def get_backend(
    *,
    simulate: bool | None = None,
    test_mode: bool | None = None,
) -> SystemBackend:
    """Return the appropriate SystemBackend for the current environment/flags."""
    is_test = os.environ.get("PELAGO_TEST_MODE") == "1" if test_mode is None else test_mode
    is_sim = os.environ.get("PELAGO_SIMULATE") == "1" if simulate is None else simulate
    base: SystemBackend = TestBackend() if is_test else RealLinuxBackend()
    if is_sim:
        return SimulateOverlayBackend(base)
    return base
