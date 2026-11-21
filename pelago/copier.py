"""Verified native Python data-plane copier for Pelago."""

from __future__ import annotations

import errno
import hashlib
import os
import shutil
import stat
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pelago.models import (
    MIB,
    FileInfo,
    MirrorMode,
    TransferJob,
    TransferKind,
    TransferResult,
)
from pelago.sys_ops import (
    RENAME_EXCHANGE,
    RENAME_NOREPLACE,
    RealLinuxBackend,
    SimulateOverlayBackend,
    SystemBackend,
)

DEFAULT_CHUNK_SIZE = 4 * MIB
DEFAULT_FADVISE_INTERVAL = 64 * MIB
DEFAULT_PROGRESS_INTERVAL = 0.25
NON_POSIX_MTIME_TOLERANCE_NS = 2_000_000_000

_SEEK_DATA = getattr(os, "SEEK_DATA", 3)
_SEEK_HOLE = getattr(os, "SEEK_HOLE", 4)
_ZERO_CHUNK = b"\x00" * MIB

DEFAULT_SYNC_EXCLUDES: frozenset[str] = frozenset(
    {
        ".mergerfs",
        ".pelago-archive",
        ".pelago-mirror-id",
        ".pelago-test-df",
        ".pelago-meta",
        ".scratch",
        ".temp",
        "lost+found",
    }
)


class TransferCancelledError(Exception):
    """Raised when an active transfer is aborted via cancel_event."""


class CopyError(OSError):
    """Base error raised for verified file or tree copy failures."""


class SpecialFileError(CopyError):
    """Raised when encountering unsupported special files (FIFO, socket, device)."""


class SourceModifiedError(CopyError):
    """Raised when the source file changes concurrently during transfer."""


class ChecksumMismatchError(CopyError):
    """Raised when inline BLAKE2b verification fails after flush."""


@dataclass(frozen=True, slots=True)
class FileCopyResult:
    """Result metadata produced by copy_file_verified and promote_backfill_file."""

    src_path: str
    dst_path: str
    bytes_copied: int
    blake2b: str = ""
    src_size: int = 0
    src_mtime_ns: int = 0
    sparse_hole_bytes: int = 0


@dataclass(frozen=True, slots=True)
class TreeCopyResult:
    """Result metadata produced by copy_tree_verified."""

    src_dir: str
    dst_dir: str
    bytes_copied: int
    files_copied: int
    symlinks_copied: int = 0
    hardlinks_linked: int = 0
    dirs_synced: int = 0


@dataclass(frozen=True, slots=True)
class SafeRemoveResult:
    """Summary returned by safe_remove_copied_tree."""

    target_dir: str
    files_removed: int = 0
    files_preserved: int = 0
    dirs_removed: int = 0
    bytes_removed: int = 0


def _resolve_backend(backend: SystemBackend | None) -> SystemBackend:
    return backend if backend is not None else RealLinuxBackend()


def _check_cancelled(cancel_event: threading.Event | None, context: str = "") -> None:
    if cancel_event is not None and cancel_event.is_set():
        msg = f"Transfer cancelled: {context}" if context else "Transfer cancelled"
        raise TransferCancelledError(msg)


def _is_ignored_sync_name(name: str, exclude_names: frozenset[str]) -> bool:
    if name in exclude_names:
        return True
    return name.startswith(
        (".pelago-tmp.", ".pelago-backfill.", ".pelago-old.", ".rebalance.")
    )


def _safe_fadvise_dontneed(fd: int, offset: int = 0, length: int = 0) -> None:
    posix_fadvise = getattr(os, "posix_fadvise", None)
    fadv_dontneed = getattr(os, "POSIX_FADV_DONTNEED", None)
    if posix_fadvise is None or fadv_dontneed is None:
        return
    try:
        posix_fadvise(fd, offset, length, fadv_dontneed)
    except OSError as exc:
        if exc.errno not in (
            errno.EINVAL,
            errno.ENOTSUP,
            errno.EOPNOTSUPP,
            errno.EBADF,
            errno.ESPIPE,
        ):
            raise


def _safe_fdatasync(fd: int) -> None:
    try:
        os.fdatasync(fd)
    except OSError as exc:
        if exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
            with suppress(OSError):
                os.fsync(fd)
        else:
            raise


def _fsync_dir(dir_path: str | Path) -> None:
    try:
        dfd = os.open(dir_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        return
    try:
        os.fsync(dfd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EROFS):
            raise
    finally:
        os.close(dfd)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while len(view) > 0:
        written = os.write(fd, view)
        if written <= 0:
            raise CopyError(errno.EIO, "Short write writing to destination")
        view = view[written:]


def _feed_zeros(
    hasher: hashlib.blake2b | None,
    length: int,
    *,
    cancel_event: threading.Event | None = None,
    context: str = "",
) -> None:
    remaining = length
    z_len = len(_ZERO_CHUNK)
    while remaining > 0:
        _check_cancelled(cancel_event, context)
        step = min(z_len, remaining)
        if hasher is not None:
            if step == z_len:
                hasher.update(_ZERO_CHUNK)
            else:
                hasher.update(_ZERO_CHUNK[:step])
        remaining -= step


def _validate_regular_lstat(st: os.stat_result, path_disp: str) -> None:
    mode = st.st_mode
    if stat.S_ISFIFO(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy FIFO: {path_disp}")
    if stat.S_ISSOCK(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy socket: {path_disp}")
    if stat.S_ISBLK(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy block device: {path_disp}")
    if stat.S_ISCHR(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy char device: {path_disp}")
    if stat.S_ISLNK(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy symlink as regular file: {path_disp}")
    if not stat.S_ISREG(mode):
        raise SpecialFileError(errno.EINVAL, f"Refusing to copy non-regular file: {path_disp}")


def _hash_fd_blake2b(
    fd: int,
    total_size: int,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    cancel_event: threading.Event | None = None,
    context: str = "",
) -> str:
    hasher = hashlib.blake2b()
    if total_size <= 0:
        return hasher.hexdigest()

    offset = 0
    seek_supported = True
    while offset < total_size and seek_supported:
        _check_cancelled(cancel_event, context)
        try:
            data_start = os.lseek(fd, offset, _SEEK_DATA)
        except OSError as exc:
            if exc.errno == errno.ENXIO:
                _feed_zeros(hasher, total_size - offset, cancel_event=cancel_event, context=context)
                offset = total_size
                break
            if exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
                seek_supported = False
                break
            raise

        data_start = min(data_start, total_size)
        if data_start > offset:
            _feed_zeros(hasher, data_start - offset, cancel_event=cancel_event, context=context)
            offset = data_start
            if offset >= total_size:
                break

        try:
            hole_start = os.lseek(fd, offset, _SEEK_HOLE)
        except OSError as exc:
            if exc.errno == errno.ENXIO:
                hole_start = total_size
            elif exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
                seek_supported = False
                break
            else:
                raise

        hole_start = min(hole_start, total_size)
        if hole_start <= offset:
            seek_supported = False
            break

        os.lseek(fd, offset, os.SEEK_SET)
        while offset < hole_start:
            _check_cancelled(cancel_event, context)
            to_read = min(chunk_size, hole_start - offset)
            buf = os.read(fd, to_read)
            if not buf:
                raise CopyError(errno.EIO, f"Unexpected EOF verifying destination: {context}")
            hasher.update(buf)
            offset += len(buf)

    if not seek_supported and offset < total_size:
        os.lseek(fd, offset, os.SEEK_SET)
        while offset < total_size:
            _check_cancelled(cancel_event, context)
            to_read = min(chunk_size, total_size - offset)
            buf = os.read(fd, to_read)
            if not buf:
                raise CopyError(errno.EIO, f"Unexpected EOF verifying destination: {context}")
            hasher.update(buf)
            offset += len(buf)

    return hasher.hexdigest()


def _apply_fd_metadata(
    dst_fd: int,
    src_st: os.stat_result,
    *,
    preserve_owner: bool,
    non_posix: bool,
) -> None:
    tolerated_errnos = (errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EINVAL)
    if preserve_owner:
        try:
            os.fchown(dst_fd, src_st.st_uid, src_st.st_gid)
        except OSError as exc:
            if not (non_posix or os.geteuid() != 0) or exc.errno not in tolerated_errnos:
                raise

    try:
        os.fchmod(dst_fd, stat.S_IMODE(src_st.st_mode))
    except OSError as exc:
        if not non_posix or exc.errno not in tolerated_errnos:
            raise

    try:
        os.utime(dst_fd, ns=(src_st.st_atime_ns, src_st.st_mtime_ns))
    except OSError as exc:
        if not non_posix or exc.errno not in tolerated_errnos:
            raise


def _apply_path_metadata(
    dst_path: Path,
    src_st: os.stat_result,
    *,
    preserve_owner: bool,
    non_posix: bool,
    follow_symlinks: bool = True,
) -> None:
    tolerated_errnos = (errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EINVAL)
    is_link = stat.S_ISLNK(src_st.st_mode)
    if preserve_owner:
        try:
            if is_link or not follow_symlinks:
                os.lchown(dst_path, src_st.st_uid, src_st.st_gid)
            else:
                os.chown(dst_path, src_st.st_uid, src_st.st_gid)
        except OSError as exc:
            if not (non_posix or os.geteuid() != 0) or exc.errno not in tolerated_errnos:
                raise

    if not is_link:
        try:
            os.chmod(dst_path, stat.S_IMODE(src_st.st_mode))
        except OSError as exc:
            if not non_posix or exc.errno not in tolerated_errnos:
                raise

    try:
        os.utime(
            dst_path,
            ns=(src_st.st_atime_ns, src_st.st_mtime_ns),
            follow_symlinks=not is_link and follow_symlinks,
        )
    except OSError as exc:
        if not (non_posix or is_link) or exc.errno not in tolerated_errnos:
            raise


def sync_parent_dir_mtime(
    src_file: str | Path,
    dst_file: str | Path,
    *,
    non_posix: bool = False,
) -> None:
    """Copy parent directory nanosecond timestamps from src_file.parent to dst_file.parent."""
    src_dir = Path(src_file).parent
    dst_dir = Path(dst_file).parent
    try:
        st = os.stat(src_dir)
        os.utime(dst_dir, ns=(st.st_atime_ns, st.st_mtime_ns))
        _fsync_dir(dst_dir)
    except OSError as exc:
        if not non_posix and exc.errno not in (errno.ENOENT, errno.ENOTSUP, errno.EOPNOTSUPP):
            raise


def _commit_temp_file(
    tmp_path: Path,
    dst_path: Path,
    backend: SystemBackend,
    *,
    noreplace: bool,
) -> None:
    if not noreplace:
        os.replace(tmp_path, dst_path)
        return
    try:
        backend.renameat2(None, tmp_path, None, dst_path, RENAME_NOREPLACE)
    except OSError as exc:
        if exc.errno not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):
            raise
        try:
            os.link(tmp_path, dst_path)
        except OSError as link_exc:
            if link_exc.errno in (errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP):
                if os.path.lexists(dst_path):
                    raise FileExistsError(
                        errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                    ) from link_exc
                os.replace(tmp_path, dst_path)
                return
            raise
        os.unlink(tmp_path)


def copy_file_verified(
    src: str | Path,
    dst: str | Path,
    *,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    expected_blake2b: str | None = None,
    non_posix: bool = False,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    fadvise_interval: int = DEFAULT_FADVISE_INTERVAL,
    progress_interval: float = DEFAULT_PROGRESS_INTERVAL,
    preserve_owner: bool = True,
    atomic: bool = True,
    noreplace: bool = False,
    temp_dir: str | Path | None = None,
) -> FileCopyResult:
    """Copy a regular file with sparse-hole detection, fadvise/fdatasync, and BLAKE2b verification."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src)
    dst_path = Path(dst)
    src_disp = os.fspath(src_path)
    dst_disp = os.fspath(dst_path)

    _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")

    if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
        if os.path.lexists(src_path):
            st = os.lstat(src_path)
            _validate_regular_lstat(st, src_disp)
            size_bytes = st.st_size
            mtime_ns = st.st_mtime_ns
        else:
            norm_src = active_backend._norm(src_path)
            if norm_src not in active_backend.virtual_files:
                raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), src_disp)
            size_bytes = active_backend.virtual_files[norm_src]
            mtime_ns = int(active_backend.now() * 1_000_000_000)

        if noreplace and active_backend.path_exists(dst_path):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dst_disp)
        active_backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
        active_backend.simulate_copy(src_path, dst_path, size_bytes)
        if progress_cb is not None:
            progress_cb(size_bytes, size_bytes)
        return FileCopyResult(
            src_path=src_disp,
            dst_path=dst_disp,
            bytes_copied=size_bytes,
            blake2b="",
            src_size=size_bytes,
            src_mtime_ns=mtime_ns,
            sparse_hole_bytes=0,
        )

    pre_st = os.lstat(src_path)
    _validate_regular_lstat(pre_st, src_disp)

    src_fd = os.open(src_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    dst_fd: int | None = None
    tmp_path: Path | None = None
    committed = False

    try:
        st_before = os.fstat(src_fd)
        _validate_regular_lstat(st_before, src_disp)
        total_size = st_before.st_size

        os.makedirs(dst_path.parent, exist_ok=True)
        stage_parent = Path(temp_dir) if temp_dir is not None else dst_path.parent
        os.makedirs(stage_parent, exist_ok=True)

        if atomic or noreplace:
            token = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:10]}"
            tmp_path = stage_parent / f".pelago-tmp.{token}"
            dst_fd = os.open(
                tmp_path,
                os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC,
                0o600,
            )
        else:
            tmp_path = dst_path
            dst_fd = os.open(
                tmp_path,
                os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC,
                0o600,
            )

        src_hasher = hashlib.blake2b() if verify_checksum else None
        bytes_done = 0
        sparse_holes = 0
        unflushed = 0
        last_report = time.monotonic()

        def _maybe_report(force: bool = False) -> None:
            nonlocal last_report
            if progress_cb is None:
                return
            now = time.monotonic()
            if force or progress_interval <= 0 or (now - last_report) >= progress_interval:
                progress_cb(bytes_done, total_size)
                last_report = now

        def _flush_window() -> None:
            nonlocal unflushed
            assert dst_fd is not None
            _safe_fdatasync(dst_fd)
            _safe_fadvise_dontneed(src_fd, 0, 0)
            _safe_fadvise_dontneed(dst_fd, 0, 0)
            unflushed = 0

        offset = 0
        seek_supported = True
        while offset < total_size and seek_supported:
            _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")
            try:
                data_start = os.lseek(src_fd, offset, _SEEK_DATA)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    hole_len = total_size - offset
                    _feed_zeros(
                        src_hasher,
                        hole_len,
                        cancel_event=cancel_event,
                        context=f"{src_disp} -> {dst_disp}",
                    )
                    sparse_holes += hole_len
                    bytes_done += hole_len
                    offset = total_size
                    _maybe_report()
                    break
                if exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
                    seek_supported = False
                    break
                raise

            data_start = min(data_start, total_size)
            if data_start > offset:
                hole_len = data_start - offset
                _feed_zeros(
                    src_hasher,
                    hole_len,
                    cancel_event=cancel_event,
                    context=f"{src_disp} -> {dst_disp}",
                )
                sparse_holes += hole_len
                bytes_done += hole_len
                offset = data_start
                _maybe_report()
                if offset >= total_size:
                    break

            try:
                hole_start = os.lseek(src_fd, offset, _SEEK_HOLE)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    hole_start = total_size
                elif exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP):
                    seek_supported = False
                    break
                else:
                    raise

            hole_start = min(hole_start, total_size)
            if hole_start <= offset:
                seek_supported = False
                break

            os.lseek(src_fd, offset, os.SEEK_SET)
            os.lseek(dst_fd, offset, os.SEEK_SET)
            while offset < hole_start:
                _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")
                to_read = min(chunk_size, hole_start - offset)
                buf = os.read(src_fd, to_read)
                if not buf:
                    raise SourceModifiedError(
                        errno.EAGAIN,
                        f"Source file truncated during copy: {src_disp}",
                    )
                _write_all(dst_fd, buf)
                if src_hasher is not None:
                    src_hasher.update(buf)
                n = len(buf)
                offset += n
                bytes_done += n
                unflushed += n
                if unflushed >= fadvise_interval:
                    _flush_window()
                _maybe_report()

        if not seek_supported and offset < total_size:
            os.lseek(src_fd, offset, os.SEEK_SET)
            os.lseek(dst_fd, offset, os.SEEK_SET)
            while offset < total_size:
                _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")
                to_read = min(chunk_size, total_size - offset)
                buf = os.read(src_fd, to_read)
                if not buf:
                    raise SourceModifiedError(
                        errno.EAGAIN,
                        f"Source file truncated during copy: {src_disp}",
                    )
                _write_all(dst_fd, buf)
                if src_hasher is not None:
                    src_hasher.update(buf)
                n = len(buf)
                offset += n
                bytes_done += n
                unflushed += n
                if unflushed >= fadvise_interval:
                    _flush_window()
                _maybe_report()

        _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")
        os.ftruncate(dst_fd, total_size)
        _safe_fdatasync(dst_fd)
        _safe_fadvise_dontneed(src_fd, 0, 0)
        _safe_fadvise_dontneed(dst_fd, 0, 0)

        st_after = os.fstat(src_fd)
        if (
            st_after.st_size != st_before.st_size
            or st_after.st_mtime_ns != st_before.st_mtime_ns
            or st_after.st_ctime_ns != st_before.st_ctime_ns
            or st_after.st_ino != st_before.st_ino
            or st_after.st_dev != st_before.st_dev
        ):
            raise SourceModifiedError(
                errno.EAGAIN,
                f"Source file modified concurrently during copy: {src_disp}",
            )

        dst_st = os.fstat(dst_fd)
        if dst_st.st_size != total_size:
            raise CopyError(
                errno.EIO,
                f"Destination size mismatch for {dst_disp}: {dst_st.st_size} != {total_size}",
            )

        src_digest = ""
        if src_hasher is not None:
            src_digest = src_hasher.hexdigest()
            if expected_blake2b is not None and src_digest != expected_blake2b:
                raise ChecksumMismatchError(
                    errno.EIO,
                    f"Source BLAKE2b mismatch for {src_disp}: {src_digest} != {expected_blake2b}",
                )
            dst_digest = _hash_fd_blake2b(
                dst_fd,
                total_size,
                chunk_size=chunk_size,
                cancel_event=cancel_event,
                context=f"{src_disp} -> {dst_disp}",
            )
            _safe_fadvise_dontneed(dst_fd, 0, 0)
            if dst_digest != src_digest:
                raise ChecksumMismatchError(
                    errno.EIO,
                    f"Destination BLAKE2b mismatch on flush for {dst_disp}: "
                    f"{dst_digest} != {src_digest}",
                )

        _apply_fd_metadata(
            dst_fd,
            st_before,
            preserve_owner=preserve_owner,
            non_posix=non_posix,
        )
        _safe_fdatasync(dst_fd)
        os.close(dst_fd)
        dst_fd = None

        if tmp_path != dst_path:
            _commit_temp_file(tmp_path, dst_path, active_backend, noreplace=noreplace)
        _fsync_dir(dst_path.parent)
        committed = True
        _maybe_report(force=True)

        return FileCopyResult(
            src_path=src_disp,
            dst_path=dst_disp,
            bytes_copied=total_size,
            blake2b=src_digest,
            src_size=st_before.st_size,
            src_mtime_ns=st_before.st_mtime_ns,
            sparse_hole_bytes=sparse_holes,
        )
    finally:
        if dst_fd is not None:
            with suppress(OSError):
                os.close(dst_fd)
        if not committed and tmp_path is not None:
            with suppress(OSError):
                os.unlink(tmp_path)
        with suppress(OSError):
            os.close(src_fd)


def _scan_src_tree_bytes(src_root: Path, exclude_names: frozenset[str]) -> int:
    total = 0
    stack: list[Path] = [src_root]
    while stack:
        cur = stack.pop()
        with os.scandir(cur) as it:
            for entry in it:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                st = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(st.st_mode):
                    stack.append(Path(entry.path))
                elif stat.S_ISREG(st.st_mode):
                    total += st.st_size
                elif not stat.S_ISLNK(st.st_mode):
                    _validate_regular_lstat(st, entry.path)
    return total


def _create_temp_symlink(target: str, dst_path: Path, src_st: os.stat_result) -> None:
    os.makedirs(dst_path.parent, exist_ok=True)
    tmp_link = dst_path.parent / f".pelago-tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    try:
        os.symlink(target, tmp_link)
        with suppress(OSError):
            if os.geteuid() == 0:
                os.lchown(tmp_link, src_st.st_uid, src_st.st_gid)
        with suppress(OSError):
            os.utime(
                tmp_link,
                ns=(src_st.st_atime_ns, src_st.st_mtime_ns),
                follow_symlinks=False,
            )
        os.replace(tmp_link, dst_path)
    finally:
        if os.path.lexists(tmp_link):
            with suppress(OSError):
                os.unlink(tmp_link)


def _try_hardlink_or_copy(
    src_file: Path,
    dst_file: Path,
    src_st: os.stat_result,
    inode_map: dict[tuple[int, int], Path],
    *,
    non_posix: bool,
    atomic: bool,
    copy_fn: Callable[[Path, Path], FileCopyResult],
) -> tuple[bool, FileCopyResult | None]:
    ino_key = (src_st.st_dev, src_st.st_ino)
    existing_target = inode_map.get(ino_key)
    if existing_target is not None and not non_posix and src_st.st_nlink > 1:
        os.makedirs(dst_file.parent, exist_ok=True)
        if atomic:
            tmp_link = dst_file.parent / f".pelago-tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
            try:
                os.link(existing_target, tmp_link)
                os.replace(tmp_link, dst_file)
                return True, None
            except OSError as exc:
                with suppress(OSError):
                    os.unlink(tmp_link)
                if exc.errno not in (
                    errno.EPERM,
                    errno.EXDEV,
                    errno.EMLINK,
                    errno.ENOTSUP,
                    errno.EOPNOTSUPP,
                ):
                    raise
        else:
            try:
                os.link(existing_target, dst_file)
                return True, None
            except OSError as exc:
                if exc.errno not in (
                    errno.EPERM,
                    errno.EXDEV,
                    errno.EMLINK,
                    errno.ENOTSUP,
                    errno.EOPNOTSUPP,
                ):
                    raise

    res = copy_fn(src_file, dst_file)
    inode_map[ino_key] = dst_file
    return False, res


def _copy_tree_simulate(
    src_path: Path,
    dst_path: Path,
    backend: SimulateOverlayBackend,
    *,
    update_only: bool,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    exclude_names: frozenset[str],
) -> TreeCopyResult:
    total_bytes = _scan_src_tree_bytes(src_path, exclude_names)
    bytes_done = 0
    files_copied = 0
    symlinks_copied = 0
    dirs_synced = 0
    backend.mkdir(dst_path, parents=True, exist_ok=True)

    stack: list[tuple[Path, Path]] = [(src_path, dst_path)]
    while stack:
        _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
        cur_src, cur_dst = stack.pop()
        dirs_synced += 1
        with os.scandir(cur_src) as it:
            entries = sorted(it, key=lambda e: os.fsencode(e.name))
        for entry in entries:
            if _is_ignored_sync_name(entry.name, exclude_names):
                continue
            st = entry.stat(follow_symlinks=False)
            target_dst = cur_dst / entry.name
            if stat.S_ISDIR(st.st_mode):
                backend.mkdir(target_dst, parents=True, exist_ok=True)
                stack.append((Path(entry.path), target_dst))
            elif stat.S_ISLNK(st.st_mode):
                symlinks_copied += 1
            elif stat.S_ISREG(st.st_mode):
                if update_only and backend.path_exists(target_dst):
                    continue
                backend.simulate_copy(entry.path, target_dst, st.st_size)
                files_copied += 1
                bytes_done += st.st_size
                if progress_cb is not None:
                    progress_cb(bytes_done, total_bytes)
            else:
                _validate_regular_lstat(st, entry.path)

    return TreeCopyResult(
        src_dir=os.fspath(src_path),
        dst_dir=os.fspath(dst_path),
        bytes_copied=bytes_done,
        files_copied=files_copied,
        symlinks_copied=symlinks_copied,
        hardlinks_linked=0,
        dirs_synced=dirs_synced,
    )


def _archive_or_remove_existing_dir(
    dst_path: Path,
    archive_dir: Path | None,
    token: str,
) -> None:
    if archive_dir is not None:
        os.makedirs(archive_dir.parent, exist_ok=True)
        if os.path.lexists(archive_dir):
            shutil.rmtree(archive_dir)
        try:
            os.replace(dst_path, archive_dir)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            shutil.copytree(dst_path, archive_dir, symlinks=True)
            shutil.rmtree(dst_path)
    else:
        old_tmp = dst_path.parent / f".pelago-old.{token}"
        os.replace(dst_path, old_tmp)
        shutil.rmtree(old_tmp, ignore_errors=True)


def _commit_staged_dir(
    stage_dir: Path,
    dst_path: Path,
    backend: SystemBackend,
    *,
    atomic_swap: bool,
    archive_dir: Path | None,
    token: str,
) -> None:
    dst_exists = os.path.lexists(dst_path)
    if not dst_exists:
        os.replace(stage_dir, dst_path)
        _fsync_dir(dst_path.parent)
        return

    if archive_dir is not None:
        _archive_or_remove_existing_dir(dst_path, archive_dir, token)
        os.replace(stage_dir, dst_path)
        _fsync_dir(dst_path.parent)
        return

    if atomic_swap and os.path.isdir(dst_path) and not os.path.islink(dst_path):
        try:
            backend.renameat2(None, stage_dir, None, dst_path, RENAME_EXCHANGE)
        except OSError as exc:
            if exc.errno not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):
                raise
        else:
            shutil.rmtree(stage_dir, ignore_errors=True)
            _fsync_dir(dst_path.parent)
            return

    old_tmp = dst_path.parent / f".pelago-old.{token}"
    if os.path.isdir(dst_path) and not os.path.islink(dst_path):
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
    _fsync_dir(dst_path.parent)


def copy_tree_verified(
    src_dir: str | Path,
    dst_dir: str | Path,
    *,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    non_posix: bool = False,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
    update_only: bool = False,
    atomic_swap: bool = True,
    archive_dir: str | Path | None = None,
    preserve_owner: bool = True,
    exclude_names: frozenset[str] = DEFAULT_SYNC_EXCLUDES,
) -> TreeCopyResult:
    """Recursively copy a directory tree with symlinks, hardlinks, bottom-up mtimes, and atomic swap."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src_dir)
    dst_path = Path(dst_dir)
    _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")

    src_root_st = os.lstat(src_path)
    if not stat.S_ISDIR(src_root_st.st_mode):
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), os.fspath(src_path))

    if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
        return _copy_tree_simulate(
            src_path,
            dst_path,
            active_backend,
            update_only=update_only,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            exclude_names=exclude_names,
        )

    total_bytes = _scan_src_tree_bytes(src_path, exclude_names)
    bytes_done = 0
    files_copied = 0
    symlinks_copied = 0
    hardlinks_linked = 0
    dir_meta_records: list[tuple[Path, os.stat_result]] = []
    inode_map: dict[tuple[int, int], Path] = {}

    def _file_progress(file_base: int) -> Callable[[int, int], None] | None:
        if progress_cb is None:
            return None

        def _cb(done_in_file: int, _file_total: int) -> None:
            progress_cb(min(total_bytes, file_base + done_in_file), total_bytes)

        return _cb

    def _copy_single(src_f: Path, dst_f: Path, *, atomic_file: bool) -> FileCopyResult:
        nonlocal bytes_done, files_copied
        res = copy_file_verified(
            src_f,
            dst_f,
            backend=active_backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            cancel_event=cancel_event,
            progress_cb=_file_progress(bytes_done),
            preserve_owner=preserve_owner,
            atomic=atomic_file,
        )
        bytes_done += res.bytes_copied
        files_copied += 1
        return res

    merge_into_existing = (
        update_only and os.path.isdir(dst_path) and not os.path.islink(dst_path)
    )

    if merge_into_existing:
        stack: list[tuple[Path, Path]] = [(src_path, dst_path)]
        while stack:
            _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
            cur_src, cur_dst = stack.pop()
            cur_src_st = os.lstat(cur_src)
            os.makedirs(cur_dst, exist_ok=True)
            dir_meta_records.append((cur_dst, cur_src_st))

            with os.scandir(cur_src) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
            for entry in entries:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                st = entry.stat(follow_symlinks=False)
                s_entry = Path(entry.path)
                d_entry = cur_dst / entry.name
                if stat.S_ISDIR(st.st_mode):
                    if os.path.lexists(d_entry) and not os.path.isdir(d_entry):
                        os.unlink(d_entry)
                    stack.append((s_entry, d_entry))
                elif stat.S_ISLNK(st.st_mode):
                    if non_posix:
                        continue
                    target = os.readlink(s_entry)
                    should_link = not os.path.lexists(d_entry)
                    if not should_link:
                        d_st = os.lstat(d_entry)
                        if not stat.S_ISLNK(d_st.st_mode) or (
                            st.st_mtime_ns > d_st.st_mtime_ns
                            or os.readlink(d_entry) != target
                        ):
                            should_link = True
                    if should_link:
                        if os.path.isdir(d_entry) and not os.path.islink(d_entry):
                            shutil.rmtree(d_entry)
                        _create_temp_symlink(target, d_entry, st)
                        symlinks_copied += 1
                elif stat.S_ISREG(st.st_mode):
                    skip = False
                    if os.path.lexists(d_entry):
                        d_st = os.lstat(d_entry)
                        if stat.S_ISREG(d_st.st_mode):
                            if d_st.st_mtime_ns > st.st_mtime_ns or (
                                d_st.st_mtime_ns == st.st_mtime_ns
                                and d_st.st_size == st.st_size
                            ):
                                skip = True
                        elif stat.S_ISDIR(d_st.st_mode):
                            shutil.rmtree(d_entry)
                    if skip:
                        bytes_done += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done, total_bytes)
                        continue
                    linked, _ = _try_hardlink_or_copy(
                        s_entry,
                        d_entry,
                        st,
                        inode_map,
                        non_posix=non_posix,
                        atomic=True,
                        copy_fn=lambda sf, df: _copy_single(sf, df, atomic_file=True),
                    )
                    if linked:
                        hardlinks_linked += 1
                        bytes_done += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done, total_bytes)
                else:
                    _validate_regular_lstat(st, entry.path)

        for d_path, d_st in reversed(dir_meta_records):
            _apply_path_metadata(
                d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
            )
            _fsync_dir(d_path)
        _fsync_dir(dst_path.parent)
        if progress_cb is not None:
            progress_cb(total_bytes, total_bytes)
        return TreeCopyResult(
            src_dir=os.fspath(src_path),
            dst_dir=os.fspath(dst_path),
            bytes_copied=bytes_done,
            files_copied=files_copied,
            symlinks_copied=symlinks_copied,
            hardlinks_linked=hardlinks_linked,
            dirs_synced=len(dir_meta_records),
        )

    os.makedirs(dst_path.parent, exist_ok=True)
    token = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:10]}"
    stage_dir = dst_path.parent / f".pelago-tmp.{token}"
    os.mkdir(stage_dir, 0o700)
    committed = False

    try:
        stack = [(src_path, stage_dir)]
        while stack:
            _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
            cur_src, cur_dst = stack.pop()
            cur_src_st = os.lstat(cur_src)
            if cur_dst != stage_dir:
                os.mkdir(cur_dst, 0o700)
            dir_meta_records.append((cur_dst, cur_src_st))

            with os.scandir(cur_src) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
            for entry in entries:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                st = entry.stat(follow_symlinks=False)
                s_entry = Path(entry.path)
                d_entry = cur_dst / entry.name
                if stat.S_ISDIR(st.st_mode):
                    stack.append((s_entry, d_entry))
                elif stat.S_ISLNK(st.st_mode):
                    if non_posix:
                        continue
                    target = os.readlink(s_entry)
                    try:
                        os.symlink(target, d_entry)
                        _apply_path_metadata(
                            d_entry,
                            st,
                            preserve_owner=preserve_owner,
                            non_posix=non_posix,
                            follow_symlinks=False,
                        )
                        symlinks_copied += 1
                    except OSError as exc:
                        if not non_posix or exc.errno not in (
                            errno.EPERM,
                            errno.ENOTSUP,
                            errno.EOPNOTSUPP,
                            errno.EINVAL,
                        ):
                            raise
                elif stat.S_ISREG(st.st_mode):
                    linked, _ = _try_hardlink_or_copy(
                        s_entry,
                        d_entry,
                        st,
                        inode_map,
                        non_posix=non_posix,
                        atomic=False,
                        copy_fn=lambda sf, df: _copy_single(sf, df, atomic_file=False),
                    )
                    if linked:
                        hardlinks_linked += 1
                        bytes_done += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done, total_bytes)
                else:
                    _validate_regular_lstat(st, entry.path)

        for d_path, d_st in reversed(dir_meta_records):
            _apply_path_metadata(
                d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
            )
            _fsync_dir(d_path)

        arch_path = Path(archive_dir) if archive_dir is not None else None
        _commit_staged_dir(
            stage_dir,
            dst_path,
            active_backend,
            atomic_swap=atomic_swap,
            archive_dir=arch_path,
            token=token,
        )
        committed = True
        if progress_cb is not None:
            progress_cb(total_bytes, total_bytes)
        return TreeCopyResult(
            src_dir=os.fspath(src_path),
            dst_dir=os.fspath(dst_path),
            bytes_copied=bytes_done,
            files_copied=files_copied,
            symlinks_copied=symlinks_copied,
            hardlinks_linked=hardlinks_linked,
            dirs_synced=len(dir_meta_records),
        )
    finally:
        if not committed and os.path.lexists(stage_dir):
            shutil.rmtree(stage_dir, ignore_errors=True)


def _archive_existing_entry(src_entry: Path, archive_entry: Path) -> int:
    os.makedirs(archive_entry.parent, exist_ok=True)
    if os.path.lexists(archive_entry):
        if os.path.isdir(archive_entry) and not os.path.islink(archive_entry):
            shutil.rmtree(archive_entry)
        else:
            os.unlink(archive_entry)
    st = os.lstat(src_entry)
    size_bytes = st.st_size if stat.S_ISREG(st.st_mode) else 0
    try:
        os.replace(src_entry, archive_entry)
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
        if stat.S_ISDIR(st.st_mode):
            shutil.copytree(src_entry, archive_entry, symlinks=True)
            shutil.rmtree(src_entry)
        elif stat.S_ISLNK(st.st_mode):
            os.symlink(os.readlink(src_entry), archive_entry)
            os.unlink(src_entry)
        else:
            copy_file_verified(src_entry, archive_entry, verify_checksum=False)
            os.unlink(src_entry)
    return size_bytes


def _files_match_incremental(
    src_st: os.stat_result,
    dst_st: os.stat_result,
    *,
    non_posix: bool,
) -> bool:
    if src_st.st_size != dst_st.st_size:
        return False
    if non_posix:
        return abs(src_st.st_mtime_ns - dst_st.st_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
    return src_st.st_mtime_ns == dst_st.st_mtime_ns


def _make_default_sync_job(
    src_dir: Path,
    dst_dir: Path,
    *,
    verify_checksum: bool,
    non_posix: bool,
    is_archive: bool,
    mode: MirrorMode,
) -> TransferJob:
    return TransferJob(
        job_id=f"sync-{uuid.uuid4().hex[:8]}",
        kind=TransferKind.MIRROR,
        vault="",
        src_path=os.fspath(src_dir),
        dst_path=os.fspath(dst_dir),
        rel_path="",
        unit_type="dir",
        size_bytes=0,
        verify_checksum=verify_checksum,
        non_posix=non_posix,
        archive_deleted=is_archive,
        prune_deleted=(mode == MirrorMode.MIRROR and not is_archive),
    )


def _matches_include_prefixes(rel_path: str, prefixes: tuple[str, ...]) -> bool:
    if not prefixes:
        return True
    for pref in prefixes:
        clean = pref.strip("/")
        if not clean:
            continue
        if rel_path == clean or rel_path.startswith(clean + "/"):
            return True
    return False


def _sync_dir_simulate(
    src_path: Path,
    dst_path: Path,
    backend: SimulateOverlayBackend,
    *,
    effective_job: TransferJob,
    mode: MirrorMode,
    is_archive: bool,
    effective_archive_root: Path | None,
    non_posix: bool,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    exclude_names: frozenset[str],
    include_prefixes: tuple[str, ...],
) -> TransferResult:
    t0 = time.monotonic()
    bytes_copied = 0
    files_copied = 0
    archived_bytes = 0
    deleted_bytes = 0
    src_rels: set[str] = set()
    backend.mkdir(dst_path, parents=True, exist_ok=True)

    stack: list[tuple[Path, str]] = [(src_path, "")]
    while stack:
        _check_cancelled(cancel_event, os.fspath(src_path))
        cur_src, cur_rel = stack.pop()
        with os.scandir(cur_src) as it:
            entries = sorted(it, key=lambda e: os.fsencode(e.name))
        for entry in entries:
            if _is_ignored_sync_name(entry.name, exclude_names):
                continue
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
            st = entry.stat(follow_symlinks=False)
            dst_entry = dst_path / rel
            if stat.S_ISDIR(st.st_mode):
                src_rels.add(rel)
                backend.mkdir(dst_entry, parents=True, exist_ok=True)
                stack.append((Path(entry.path), rel))
            elif stat.S_ISREG(st.st_mode):
                if not _matches_include_prefixes(rel, include_prefixes):
                    continue
                src_rels.add(rel)
                needs_copy = True
                if backend.path_exists(dst_entry) and os.path.isfile(dst_entry):
                    d_st = os.lstat(dst_entry)
                    if _files_match_incremental(st, d_st, non_posix=non_posix):
                        needs_copy = False
                    elif is_archive:
                        archived_bytes += d_st.st_size
                if needs_copy:
                    backend.simulate_copy(entry.path, dst_entry, st.st_size)
                    bytes_copied += st.st_size
                    files_copied += 1
                    if progress_cb is not None:
                        progress_cb(bytes_copied, bytes_copied)
            elif stat.S_ISLNK(st.st_mode):
                src_rels.add(rel)
            else:
                _validate_regular_lstat(st, entry.path)

    if mode != MirrorMode.ADDITIVE and os.path.isdir(dst_path):
        d_stack: list[tuple[Path, str]] = [(dst_path, "")]
        while d_stack:
            _check_cancelled(cancel_event, os.fspath(dst_path))
            cur_dst, cur_rel = d_stack.pop()
            with os.scandir(cur_dst) as it:
                entries = list(it)
            for entry in entries:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                d_entry = Path(entry.path)
                st = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(st.st_mode):
                    d_stack.append((d_entry, rel))
                elif rel not in src_rels and _matches_include_prefixes(rel, include_prefixes):
                    sz = st.st_size if stat.S_ISREG(st.st_mode) else 0
                    if is_archive and effective_archive_root is not None:
                        backend.simulate_move(d_entry, effective_archive_root / rel, sz)
                        archived_bytes += sz
                    else:
                        backend.simulate_delete(d_entry, sz)
                        deleted_bytes += sz

    return TransferResult(
        job=effective_job,
        success=True,
        bytes_copied=bytes_copied,
        files_copied=files_copied,
        elapsed_seconds=time.monotonic() - t0,
        archived_bytes=archived_bytes,
        deleted_bytes=deleted_bytes,
    )


def sync_dir_incremental(
    src_dir: str | Path,
    dst_dir: str | Path,
    *,
    mode: MirrorMode = MirrorMode.MIRROR,
    archive_deleted: bool = False,
    archive_root: str | Path | None = None,
    archive_timestamp: str | None = None,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    non_posix: bool = False,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
    job: TransferJob | None = None,
    preserve_owner: bool = True,
    exclude_names: frozenset[str] = DEFAULT_SYNC_EXCLUDES,
    include_prefixes: tuple[str, ...] = (),
) -> TransferResult:
    """Perform file-level incremental directory sync supporting mirror/additive/archive modes."""
    t0 = time.monotonic()
    active_backend = _resolve_backend(backend)
    src_path = Path(src_dir)
    dst_path = Path(dst_dir)
    is_archive = mode == MirrorMode.ARCHIVE or archive_deleted
    ts = archive_timestamp or datetime.now().strftime("%Y%m%d-%H%M%S")
    effective_archive_root = (
        Path(archive_root)
        if archive_root is not None
        else (dst_path / ".pelago-archive" / ts if is_archive else None)
    )
    effective_job = job or _make_default_sync_job(
        src_path,
        dst_path,
        verify_checksum=verify_checksum,
        non_posix=non_posix,
        is_archive=is_archive,
        mode=mode,
    )

    bytes_copied = 0
    files_copied = 0
    archived_bytes = 0
    deleted_bytes = 0

    try:
        _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
        src_root_st = os.lstat(src_path)
        if not stat.S_ISDIR(src_root_st.st_mode):
            raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), os.fspath(src_path))

        if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
            return _sync_dir_simulate(
                src_path,
                dst_path,
                active_backend,
                effective_job=effective_job,
                mode=mode,
                is_archive=is_archive,
                effective_archive_root=effective_archive_root,
                non_posix=non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                exclude_names=exclude_names,
                include_prefixes=include_prefixes,
            )

        os.makedirs(dst_path, exist_ok=True)
        src_dirs: set[str] = {""}
        src_files_and_links: set[str] = set()
        dir_meta_records: list[tuple[Path, os.stat_result]] = []
        planned_total = 0

        # Pre-pass: gather source tree structure, detect special files, and compute copy total
        # for progress callbacks.
        src_entries: list[tuple[str, Path, os.stat_result]] = []
        scan_stack: list[tuple[Path, str]] = [(src_path, "")]
        while scan_stack:
            _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
            cur_src, cur_rel = scan_stack.pop()
            cur_src_st = os.lstat(cur_src)
            cur_dst = dst_path / cur_rel if cur_rel else dst_path
            dir_meta_records.append((cur_dst, cur_src_st))

            with os.scandir(cur_src) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
            for entry in entries:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                st = entry.stat(follow_symlinks=False)
                s_entry = Path(entry.path)
                if stat.S_ISDIR(st.st_mode):
                    src_dirs.add(rel)
                    scan_stack.append((s_entry, rel))
                elif stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
                    if not _matches_include_prefixes(rel, include_prefixes):
                        continue
                    src_files_and_links.add(rel)
                    src_entries.append((rel, s_entry, st))
                    if stat.S_ISREG(st.st_mode):
                        d_entry = dst_path / rel
                        if os.path.lexists(d_entry):
                            d_st = os.lstat(d_entry)
                            if not stat.S_ISREG(d_st.st_mode) or not _files_match_incremental(
                                st, d_st, non_posix=non_posix
                            ):
                                planned_total += st.st_size
                        else:
                            planned_total += st.st_size
                else:
                    _validate_regular_lstat(st, entry.path)

        # Ensure all destination directories exist first (handling file->dir replacements).
        for d_path, _ in sorted(
            dir_meta_records, key=lambda item: os.fspath(item[0]).count("/")
        ):
            if os.path.lexists(d_path) and (not os.path.isdir(d_path) or os.path.islink(d_path)):
                if is_archive and effective_archive_root is not None and d_path != dst_path:
                    rel_dir = os.path.relpath(d_path, dst_path)
                    archived_bytes += _archive_existing_entry(
                        d_path, effective_archive_root / rel_dir
                    )
                else:
                    os.unlink(d_path)
            os.makedirs(d_path, exist_ok=True)

        # Pass A: Sync added/changed files and symlinks, leaving unchanged files untouched.
        for rel, s_entry, st in src_entries:
            _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
            d_entry = dst_path / rel

            if stat.S_ISLNK(st.st_mode):
                if non_posix:
                    continue
                src_target = os.readlink(s_entry)
                if os.path.lexists(d_entry):
                    d_st = os.lstat(d_entry)
                    if stat.S_ISLNK(d_st.st_mode) and os.readlink(d_entry) == src_target:
                        continue
                    if is_archive and effective_archive_root is not None:
                        archived_bytes += _archive_existing_entry(
                            d_entry, effective_archive_root / rel
                        )
                    elif stat.S_ISDIR(d_st.st_mode):
                        shutil.rmtree(d_entry)
                    else:
                        os.unlink(d_entry)
                _create_temp_symlink(src_target, d_entry, st)
                continue

            # Regular file
            existing_reg = False
            if os.path.lexists(d_entry):
                d_st = os.lstat(d_entry)
                if stat.S_ISREG(d_st.st_mode):
                    if _files_match_incremental(st, d_st, non_posix=non_posix):
                        continue
                    existing_reg = True

            token = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:10]}"
            tmp_dst = d_entry.parent / f".pelago-tmp.{token}"

            def _sync_progress(done_in_file: int, _ftot: int, base: int = bytes_copied) -> None:
                if progress_cb is not None:
                    progress_cb(min(planned_total, base + done_in_file), planned_total)

            res = copy_file_verified(
                s_entry,
                tmp_dst,
                backend=active_backend,
                verify_checksum=verify_checksum,
                non_posix=non_posix,
                cancel_event=cancel_event,
                progress_cb=_sync_progress if progress_cb is not None else None,
                preserve_owner=preserve_owner,
                atomic=False,
            )
            try:
                if os.path.lexists(d_entry):
                    d_st = os.lstat(d_entry)
                    if is_archive and effective_archive_root is not None:
                        archived_bytes += _archive_existing_entry(
                            d_entry, effective_archive_root / rel
                        )
                    elif stat.S_ISDIR(d_st.st_mode) and not existing_reg:
                        shutil.rmtree(d_entry)
                os.replace(tmp_dst, d_entry)
            except BaseException:
                with suppress(OSError):
                    os.unlink(tmp_dst)
                raise

            bytes_copied += res.bytes_copied
            files_copied += 1

        # Pass B: Archive or prune deleted destination entries (except in ADDITIVE mode).
        if mode != MirrorMode.ADDITIVE:
            dst_dirs_postorder: list[tuple[Path, str]] = []
            dst_stack: list[tuple[Path, str]] = [(dst_path, "")]
            while dst_stack:
                _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
                cur_dst, cur_rel = dst_stack.pop()
                if cur_rel:
                    dst_dirs_postorder.append((cur_dst, cur_rel))
                with os.scandir(cur_dst) as it:
                    entries = list(it)
                for entry in entries:
                    if _is_ignored_sync_name(entry.name, exclude_names):
                        continue
                    rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                    d_entry = Path(entry.path)
                    st = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(st.st_mode):
                        dst_stack.append((d_entry, rel))
                    elif rel not in src_files_and_links and _matches_include_prefixes(
                        rel, include_prefixes
                    ):
                        sz = st.st_size if stat.S_ISREG(st.st_mode) else 0
                        if is_archive and effective_archive_root is not None:
                            archived_bytes += _archive_existing_entry(
                                d_entry, effective_archive_root / rel
                            )
                        else:
                            os.unlink(d_entry)
                            deleted_bytes += sz

            for d_entry, rel in sorted(
                dst_dirs_postorder, key=lambda item: item[1].count("/"), reverse=True
            ):
                if rel not in src_dirs and _matches_include_prefixes(rel, include_prefixes):
                    with suppress(OSError):
                        os.rmdir(d_entry)

        # Pass C: Sync directory timestamps bottom-up.
        for d_path, d_st in sorted(
            dir_meta_records,
            key=lambda item: os.fspath(item[0]).count("/"),
            reverse=True,
        ):
            if os.path.isdir(d_path):
                _apply_path_metadata(
                    d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
                )
                _fsync_dir(d_path)

        _fsync_dir(dst_path.parent)
        if progress_cb is not None:
            progress_cb(planned_total, planned_total)

        return TransferResult(
            job=effective_job,
            success=True,
            bytes_copied=bytes_copied,
            files_copied=files_copied,
            elapsed_seconds=time.monotonic() - t0,
            archived_bytes=archived_bytes,
            deleted_bytes=deleted_bytes,
        )
    except TransferCancelledError:
        return TransferResult(
            job=effective_job,
            success=False,
            bytes_copied=bytes_copied,
            files_copied=files_copied,
            elapsed_seconds=time.monotonic() - t0,
            cancelled=True,
            error="cancelled",
            archived_bytes=archived_bytes,
            deleted_bytes=deleted_bytes,
        )
    except OSError as exc:
        return TransferResult(
            job=effective_job,
            success=False,
            bytes_copied=bytes_copied,
            files_copied=files_copied,
            elapsed_seconds=time.monotonic() - t0,
            cancelled=False,
            error=str(exc),
            archived_bytes=archived_bytes,
            deleted_bytes=deleted_bytes,
        )


def promote_backfill_file(
    src_file: str | Path,
    dst_file: str | Path,
    *,
    staging_root: str | Path | None = None,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    non_posix: bool = False,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
    expected_size: int | None = None,
    expected_mtime_ns: int | None = None,
    preserve_owner: bool = True,
) -> FileCopyResult:
    """Promote a cold HDD file to staging via RENAME_NOREPLACE so live writes are never clobbered."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src_file)
    dst_path = Path(dst_file)
    src_disp = os.fspath(src_path)
    dst_disp = os.fspath(dst_path)

    _check_cancelled(cancel_event, f"{src_disp} -> {dst_disp}")

    if active_backend.path_exists(dst_path):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dst_disp)

    pre_st = os.lstat(src_path)
    _validate_regular_lstat(pre_st, src_disp)
    if expected_size is not None and pre_st.st_size != expected_size:
        raise SourceModifiedError(
            errno.EAGAIN,
            f"Backfill source size changed ({pre_st.st_size} != {expected_size}): {src_disp}",
        )
    if expected_mtime_ns is not None and pre_st.st_mtime_ns != expected_mtime_ns:
        raise SourceModifiedError(
            errno.EAGAIN,
            f"Backfill source mtime_ns changed ({pre_st.st_mtime_ns} != {expected_mtime_ns}): "
            f"{src_disp}",
        )

    if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
        active_backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
        active_backend.simulate_copy(src_path, dst_path, pre_st.st_size)
        if progress_cb is not None:
            progress_cb(pre_st.st_size, pre_st.st_size)
        return FileCopyResult(
            src_path=src_disp,
            dst_path=dst_disp,
            bytes_copied=pre_st.st_size,
            blake2b="",
            src_size=pre_st.st_size,
            src_mtime_ns=pre_st.st_mtime_ns,
        )

    stage_base = Path(staging_root) if staging_root is not None else dst_path.parent
    os.makedirs(stage_base, exist_ok=True)
    token = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:10]}"
    bf_dir = stage_base / f".pelago-backfill.{token}"
    os.mkdir(bf_dir, 0o700)
    bf_payload = bf_dir / "payload"

    try:
        res = copy_file_verified(
            src_path,
            bf_payload,
            backend=active_backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            preserve_owner=preserve_owner,
            atomic=False,
        )
        post_st = os.lstat(src_path)
        if post_st.st_size != pre_st.st_size or post_st.st_mtime_ns != pre_st.st_mtime_ns:
            raise SourceModifiedError(
                errno.EAGAIN,
                f"Backfill source modified during staging copy: {src_disp}",
            )
        if os.path.lexists(dst_path):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dst_disp)

        os.makedirs(dst_path.parent, exist_ok=True)
        _commit_temp_file(bf_payload, dst_path, active_backend, noreplace=True)
        shutil.rmtree(bf_dir, ignore_errors=True)
        sync_parent_dir_mtime(src_path, dst_path, non_posix=non_posix)
        return FileCopyResult(
            src_path=src_disp,
            dst_path=dst_disp,
            bytes_copied=res.bytes_copied,
            blake2b=res.blake2b,
            src_size=res.src_size,
            src_mtime_ns=res.src_mtime_ns,
            sparse_hole_bytes=res.sparse_hole_bytes,
        )
    finally:
        if os.path.lexists(bf_dir):
            shutil.rmtree(bf_dir, ignore_errors=True)


def _stats_match_for_remove(
    src_st: os.stat_result,
    exp_size: int,
    exp_mtime_ns: int,
    *,
    non_posix: bool,
) -> bool:
    if src_st.st_size != exp_size:
        return False
    if non_posix:
        return abs(src_st.st_mtime_ns - exp_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
    return src_st.st_mtime_ns == exp_mtime_ns


def _open_dir_fd_nofollow(path: str | Path) -> int:
    return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)


def _safe_remove_dirfd_recursive(
    src_dfd: int,
    dst_dfd: int | None,
    rel_prefix: str,
    full_prefix: Path,
    dst_prefix: Path | None,
    manifest_map: Mapping[str, FileInfo] | None,
    *,
    non_posix: bool,
    sim_backend: SimulateOverlayBackend | None,
) -> tuple[int, int, int, int, bool]:
    files_removed = 0
    files_preserved = 0
    dirs_removed = 0
    bytes_removed = 0
    kept_any = False

    with os.scandir(src_dfd) as it:
        entries = list(it)

    for entry in entries:
        rel = f"{rel_prefix}/{entry.name}" if rel_prefix else entry.name
        entry_full = full_prefix / entry.name
        dst_entry_full = (dst_prefix / entry.name) if dst_prefix is not None else None
        src_st = os.stat(entry.name, dir_fd=src_dfd, follow_symlinks=False)

        if stat.S_ISDIR(src_st.st_mode):
            sub_src_fd: int | None = None
            sub_dst_fd: int | None = None
            subdir_entered = False
            sub_kept = False
            try:
                sub_src_fd = os.open(
                    entry.name,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                    dir_fd=src_dfd,
                )
                if dst_dfd is not None:
                    try:
                        sub_dst_fd = os.open(
                            entry.name,
                            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                            dir_fd=dst_dfd,
                        )
                    except OSError:
                        sub_dst_fd = None

                sim_dst_dir_ok = (
                    sim_backend is not None
                    and dst_entry_full is not None
                    and not sim_backend._is_under_deleted(sim_backend._norm(dst_entry_full))
                    and sim_backend.is_dir(dst_entry_full)
                )
                if sub_dst_fd is not None or manifest_map is not None or sim_dst_dir_ok:
                    subdir_entered = True
                    fr, fp, dr, br, sub_kept = _safe_remove_dirfd_recursive(
                        sub_src_fd,
                        sub_dst_fd,
                        rel,
                        entry_full,
                        dst_entry_full,
                        manifest_map,
                        non_posix=non_posix,
                        sim_backend=sim_backend,
                    )
                    files_removed += fr
                    files_preserved += fp
                    dirs_removed += dr
                    bytes_removed += br
            finally:
                if sub_src_fd is not None:
                    os.close(sub_src_fd)
                if sub_dst_fd is not None:
                    os.close(sub_dst_fd)

            if subdir_entered and not sub_kept:
                if sim_backend is not None:
                    sim_backend.simulate_delete(entry_full, 0)
                    dirs_removed += 1
                else:
                    try:
                        os.rmdir(entry.name, dir_fd=src_dfd)
                        dirs_removed += 1
                    except OSError:
                        kept_any = True
            else:
                kept_any = True
            continue

        verified = False
        file_size = src_st.st_size if stat.S_ISREG(src_st.st_mode) else 0
        sim_deleted_on_dst = (
            sim_backend is not None
            and dst_entry_full is not None
            and sim_backend._is_under_deleted(sim_backend._norm(dst_entry_full))
        )

        if stat.S_ISLNK(src_st.st_mode):
            src_lnk = os.readlink(entry.name, dir_fd=src_dfd)
            if manifest_map is not None:
                m_info = manifest_map.get(rel)
                if m_info is not None and m_info.is_symlink and m_info.symlink_target == src_lnk:
                    verified = True
            elif dst_dfd is not None and not sim_deleted_on_dst:
                try:
                    dst_st = os.stat(entry.name, dir_fd=dst_dfd, follow_symlinks=False)
                    if stat.S_ISLNK(dst_st.st_mode):
                        dst_lnk = os.readlink(entry.name, dir_fd=dst_dfd)
                        if dst_lnk == src_lnk:
                            verified = True
                except OSError:
                    verified = False
        elif stat.S_ISREG(src_st.st_mode):
            if manifest_map is not None:
                m_info = manifest_map.get(rel)
                if (
                    m_info is not None
                    and not m_info.is_symlink
                    and _stats_match_for_remove(
                        src_st, m_info.size_bytes, m_info.mtime_ns, non_posix=non_posix
                    )
                ):
                    verified = True
            elif sim_backend is not None and dst_entry_full is not None:
                norm_dst = sim_backend._norm(dst_entry_full)
                if norm_dst in sim_backend.virtual_files:
                    verified = sim_backend.virtual_files[norm_dst] == src_st.st_size
                elif not sim_backend._is_under_deleted(norm_dst) and dst_dfd is not None:
                    try:
                        dst_st = os.stat(entry.name, dir_fd=dst_dfd, follow_symlinks=False)
                        if stat.S_ISREG(dst_st.st_mode) and _stats_match_for_remove(
                            src_st, dst_st.st_size, dst_st.st_mtime_ns, non_posix=non_posix
                        ):
                            verified = True
                    except OSError:
                        verified = False
            elif dst_dfd is not None:
                try:
                    dst_st = os.stat(entry.name, dir_fd=dst_dfd, follow_symlinks=False)
                    if stat.S_ISREG(dst_st.st_mode) and _stats_match_for_remove(
                        src_st, dst_st.st_size, dst_st.st_mtime_ns, non_posix=non_posix
                    ):
                        verified = True
                except OSError:
                    verified = False

        if verified:
            if sim_backend is not None:
                sim_backend.simulate_delete(entry_full, file_size)
            else:
                os.unlink(entry.name, dir_fd=src_dfd)
            files_removed += 1
            bytes_removed += file_size
        else:
            files_preserved += 1
            kept_any = True

    return files_removed, files_preserved, dirs_removed, bytes_removed, kept_any


def safe_remove_copied_tree(
    target_dir: str | Path,
    copied_dst_dir: str | Path | None = None,
    *,
    manifest: Sequence[FileInfo] | Mapping[str, FileInfo] | None = None,
    non_posix: bool = False,
    backend: SystemBackend | None = None,
    remove_root: bool = True,
) -> SafeRemoveResult:
    """Safely remove files/symlinks using dir_fd pinning after verifying size/mtime_ns/symlink."""
    active_backend = _resolve_backend(backend)
    src_path = Path(target_dir)
    if copied_dst_dir is None and manifest is None:
        raise ValueError("safe_remove_copied_tree requires copied_dst_dir or manifest")

    manifest_map: Mapping[str, FileInfo] | None = None
    if manifest is not None:
        if isinstance(manifest, Mapping):
            manifest_map = manifest
        else:
            manifest_map = {fi.rel_path: fi for fi in manifest}

    if not os.path.isdir(src_path) or os.path.islink(src_path):
        return SafeRemoveResult(target_dir=os.fspath(src_path))
    if copied_dst_dir is not None and not active_backend.is_dir(copied_dst_dir):
        return SafeRemoveResult(target_dir=os.fspath(src_path))

    sim_backend = (
        active_backend
        if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend)
        else None
    )

    dst_path = Path(copied_dst_dir) if copied_dst_dir is not None else None
    src_dfd = _open_dir_fd_nofollow(src_path)
    dst_dfd: int | None = None
    try:
        if dst_path is not None and os.path.isdir(dst_path) and not os.path.islink(dst_path):
            dst_dfd = _open_dir_fd_nofollow(dst_path)
        fr, fp, dr, br, kept_any = _safe_remove_dirfd_recursive(
            src_dfd,
            dst_dfd,
            "",
            src_path,
            dst_path,
            manifest_map,
            non_posix=non_posix,
            sim_backend=sim_backend,
        )
    finally:
        os.close(src_dfd)
        if dst_dfd is not None:
            os.close(dst_dfd)

    if remove_root and fp == 0 and not kept_any:
        if sim_backend is not None:
            sim_backend.simulate_delete(src_path, 0)
            dr += 1
        else:
            try:
                os.rmdir(src_path)
                dr += 1
            except OSError:
                pass

    return SafeRemoveResult(
        target_dir=os.fspath(src_path),
        files_removed=fr,
        files_preserved=fp,
        dirs_removed=dr,
        bytes_removed=br,
    )


def safe_remove_copied_file(
    target_file: str | Path,
    copied_dst_file: str | Path | None = None,
    *,
    expected_size: int | None = None,
    expected_mtime_ns: int | None = None,
    non_posix: bool = False,
    backend: SystemBackend | None = None,
) -> bool:
    """Safely unlink a single file via parent dir_fd after verifying (size, mtime_ns)."""
    active_backend = _resolve_backend(backend)
    src_path = Path(target_file)
    if not os.path.lexists(src_path):
        return False

    if copied_dst_file is not None:
        if not os.path.lexists(copied_dst_file):
            return False
        dst_st = os.lstat(copied_dst_file)
        if not stat.S_ISREG(dst_st.st_mode):
            return False
        exp_sz = dst_st.st_size
        exp_mt = dst_st.st_mtime_ns
    elif expected_size is not None and expected_mtime_ns is not None:
        exp_sz = expected_size
        exp_mt = expected_mtime_ns
    else:
        raise ValueError(
            "safe_remove_copied_file requires copied_dst_file or (expected_size, expected_mtime_ns)"
        )

    parent_fd = _open_dir_fd_nofollow(src_path.parent)
    try:
        src_st = os.stat(src_path.name, dir_fd=parent_fd, follow_symlinks=False)
        if not stat.S_ISREG(src_st.st_mode):
            return False
        if not _stats_match_for_remove(src_st, exp_sz, exp_mt, non_posix=non_posix):
            return False
        if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
            active_backend.simulate_delete(src_path, src_st.st_size)
        else:
            os.unlink(src_path.name, dir_fd=parent_fd)
        return True
    finally:
        os.close(parent_fd)


def execute_transfer_job(
    job: TransferJob,
    *,
    backend: SystemBackend | None = None,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
) -> TransferResult:
    """Execute a structured TransferJob via copier primitives and return TransferResult."""
    t0 = time.monotonic()
    active_backend = _resolve_backend(backend)
    try:
        _check_cancelled(cancel_event, f"{job.src_path} -> {job.dst_path}")

        if job.kind == TransferKind.MIRROR and job.unit_type == "dir":
            mode = (
                MirrorMode.ARCHIVE
                if job.archive_deleted
                else (MirrorMode.MIRROR if job.prune_deleted else MirrorMode.ADDITIVE)
            )
            return sync_dir_incremental(
                job.src_path,
                job.dst_path,
                mode=mode,
                archive_deleted=job.archive_deleted,
                backend=active_backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                job=job,
            )

        if (
            job.kind == TransferKind.REPLICATE
            and job.unit_type == "dir"
            and not job.atomic_swap
            and active_backend.is_dir(job.dst_path)
        ):
            return sync_dir_incremental(
                job.src_path,
                job.dst_path,
                mode=MirrorMode.MIRROR,
                archive_deleted=False,
                backend=active_backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                job=job,
            )

        if job.kind == TransferKind.STAGE_BACKFILL or job.noreplace:
            fres = promote_backfill_file(
                job.src_path,
                job.dst_path,
                staging_root=job.dst_branch or None,
                backend=active_backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
            )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=fres.bytes_copied,
                files_copied=1,
                elapsed_seconds=time.monotonic() - t0,
            )

        if job.unit_type == "dir":
            tres = copy_tree_verified(
                job.src_path,
                job.dst_path,
                backend=active_backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                update_only=job.update_only,
                atomic_swap=job.atomic_swap,
            )
            if job.remove_source:
                safe_remove_copied_tree(
                    job.src_path,
                    job.dst_path,
                    non_posix=job.non_posix,
                    backend=active_backend,
                )
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=tres.bytes_copied,
                files_copied=tres.files_copied,
                elapsed_seconds=time.monotonic() - t0,
            )

        fres = copy_file_verified(
            job.src_path,
            job.dst_path,
            backend=active_backend,
            verify_checksum=job.verify_checksum,
            non_posix=job.non_posix,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            noreplace=job.noreplace,
        )
        if job.remove_source:
            safe_remove_copied_file(
                job.src_path,
                job.dst_path,
                non_posix=job.non_posix,
                backend=active_backend,
            )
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


__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "DEFAULT_FADVISE_INTERVAL",
    "DEFAULT_PROGRESS_INTERVAL",
    "DEFAULT_SYNC_EXCLUDES",
    "NON_POSIX_MTIME_TOLERANCE_NS",
    "ChecksumMismatchError",
    "CopyError",
    "FileCopyResult",
    "SafeRemoveResult",
    "SourceModifiedError",
    "SpecialFileError",
    "TransferCancelledError",
    "TreeCopyResult",
    "copy_file_verified",
    "copy_tree_verified",
    "execute_transfer_job",
    "promote_backfill_file",
    "safe_remove_copied_file",
    "safe_remove_copied_tree",
    "sync_dir_incremental",
    "sync_parent_dir_mtime",
]
