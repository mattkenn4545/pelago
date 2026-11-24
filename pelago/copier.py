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
from collections.abc import Set as AbstractSet
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pelago.models import (
    MIB,
    FileInfo,
    MirrorMode,
    ReplicaConflict,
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
CONFLICT_DIR_NAME = ".pelago-conflicts"

_SEEK_DATA = getattr(os, "SEEK_DATA", 3)
_SEEK_HOLE = getattr(os, "SEEK_HOLE", 4)
_ZERO_CHUNK = b"\x00" * MIB

DEFAULT_SYNC_EXCLUDES: frozenset[str] = frozenset(
    {
        ".mergerfs",
        ".pelago-archive",
        CONFLICT_DIR_NAME,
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
    copied_files: tuple[tuple[str, int, int, str], ...] = ()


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


def compute_file_blake2b(
    path: str | Path,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    cancel_event: threading.Event | None = None,
    context: str = "",
    io_yield_cb: Callable[[], None] | None = None,
) -> str:
    """Stream-hash a regular file with BLAKE2b and fadvise(DONTNEED) to protect page cache."""
    file_path = Path(path)
    disp = os.fspath(file_path)
    eff_ctx = context or disp
    _check_cancelled(cancel_event, eff_ctx)
    pre_st = os.lstat(file_path)
    _validate_regular_lstat(pre_st, disp)
    eff_chunk = (
        MIB
        if (io_yield_cb is not None and chunk_size == DEFAULT_CHUNK_SIZE)
        else max(1, int(chunk_size))
    )

    fd = os.open(file_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    fadvise_done_at_eof = False
    try:
        st = os.fstat(fd)
        _validate_regular_lstat(st, disp)
        hasher = hashlib.blake2b()
        unflushed = 0
        while True:
            _check_cancelled(cancel_event, eff_ctx)
            buf = os.read(fd, eff_chunk)
            if not buf:
                break
            hasher.update(buf)
            unflushed += len(buf)
            if unflushed >= DEFAULT_FADVISE_INTERVAL:
                _safe_fadvise_dontneed(fd, 0, 0)
                unflushed = 0
            if io_yield_cb is not None:
                io_yield_cb()
        _safe_fadvise_dontneed(fd, 0, 0)
        fadvise_done_at_eof = True
        return hasher.hexdigest()
    finally:
        if not fadvise_done_at_eof:
            with suppress(OSError):
                _safe_fadvise_dontneed(fd, 0, 0)
        os.close(fd)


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
        if exc.errno == errno.EEXIST:
            if isinstance(exc, FileExistsError):
                raise
            raise FileExistsError(
                errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
            ) from exc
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
    sync_file: bool = True,
    sync_parent_dir: bool = True,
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
        if sync_file:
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
        if sync_file:
            _safe_fdatasync(dst_fd)
        os.close(dst_fd)
        dst_fd = None

        if tmp_path != dst_path:
            _commit_temp_file(tmp_path, dst_path, active_backend, noreplace=noreplace)
        if sync_parent_dir:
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


def _create_temp_symlink(
    target: str,
    dst_path: Path,
    src_st: os.stat_result,
    *,
    backend: SystemBackend | None = None,
    noreplace: bool = False,
) -> None:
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
        if noreplace:
            _commit_temp_file(tmp_link, dst_path, _resolve_backend(backend), noreplace=True)
        else:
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
    backend: SystemBackend | None = None,
    noreplace: bool = False,
) -> tuple[bool, FileCopyResult | None]:
    ino_key = (src_st.st_dev, src_st.st_ino)
    existing_target = inode_map.get(ino_key)
    if existing_target is not None and not non_posix and src_st.st_nlink > 1:
        os.makedirs(dst_file.parent, exist_ok=True)
        if atomic:
            tmp_link = dst_file.parent / f".pelago-tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
            try:
                os.link(existing_target, tmp_link)
                if noreplace:
                    _commit_temp_file(
                        tmp_link, dst_file, _resolve_backend(backend), noreplace=True
                    )
                else:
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


def _normalize_conflict_relpath(rel_path: str, fallback_name: str = "") -> str:
    p = rel_path.lstrip("/")
    while p.startswith("./"):
        p = p[2:]
    p = p.rstrip("/")
    while "//" in p:
        p = p.replace("//", "/")
    parts = [seg for seg in p.split("/") if seg and seg != "."]
    if any(seg == ".." for seg in parts):
        raise ValueError(f"Unsafe conflict relative path: {rel_path!r}")
    if not parts:
        if fallback_name and fallback_name not in (".", ".."):
            return fallback_name
        raise ValueError(f"Conflict relative path cannot be empty: {rel_path!r}")
    return "/".join(parts)


def _sim_collect_children(
    cur_dir: Path,
    backend: SimulateOverlayBackend,
    exclude_names: frozenset[str],
) -> list[tuple[str, Path, str, int, int]]:
    """List merged on-disk + virtual entries under cur_dir for SimulateOverlayBackend."""
    norm_cur = backend._norm(cur_dir)
    by_name: dict[str, tuple[str, Path, str, int, int]] = {}
    if os.path.isdir(cur_dir) and not os.path.islink(cur_dir) and not backend._is_under_deleted(norm_cur):
        with os.scandir(cur_dir) as it:
            for entry in it:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                ep = Path(entry.path)
                norm_ep = backend._norm(ep)
                if backend._is_under_deleted(norm_ep):
                    continue
                st = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(st.st_mode):
                    etype = "dir"
                    sz = 0
                elif stat.S_ISLNK(st.st_mode):
                    etype = "symlink"
                    sz = 0
                elif stat.S_ISREG(st.st_mode):
                    etype = "file"
                    sz = backend.virtual_files.get(norm_ep, st.st_size)
                else:
                    _validate_regular_lstat(st, entry.path)
                    continue
                by_name[entry.name] = (entry.name, ep, etype, sz, st.st_mtime_ns)

    prefix = "/" if norm_cur == "/" else norm_cur.rstrip("/") + "/"
    for d_str in list(backend.created_dirs):
        if not d_str.startswith(prefix):
            continue
        rest = d_str[len(prefix) :]
        if "/" in rest or not rest:
            continue
        if _is_ignored_sync_name(rest, exclude_names):
            continue
        by_name.setdefault(rest, (rest, Path(d_str), "dir", 0, int(backend.now() * 1_000_000_000)))

    for f_str, f_sz in list(backend.virtual_files.items()):
        if not f_str.startswith(prefix):
            continue
        rest = f_str[len(prefix) :]
        if "/" in rest or not rest:
            continue
        if _is_ignored_sync_name(rest, exclude_names):
            continue
        if rest in by_name and by_name[rest][2] == "file":
            old = by_name[rest]
            by_name[rest] = (old[0], old[1], "file", f_sz, old[4])
        else:
            by_name[rest] = (rest, Path(f_str), "file", f_sz, int(backend.now() * 1_000_000_000))

    return [by_name[name] for name in sorted(by_name, key=os.fsencode)]


def _sim_tree_bytes(
    src_root: Path,
    backend: SimulateOverlayBackend,
    exclude_names: frozenset[str],
) -> int:
    total = 0
    stack: list[Path] = [src_root]
    while stack:
        cur = stack.pop()
        for _name, ep, etype, sz, _mt in _sim_collect_children(cur, backend, exclude_names):
            if etype == "dir":
                stack.append(ep)
            elif etype == "file":
                total += sz
    return total


def _archive_sim_tree_or_entry(
    src_path: Path,
    target_path: Path,
    backend: SimulateOverlayBackend,
) -> None:
    if backend.is_dir(src_path):
        backend.mkdir(target_path, parents=True, exist_ok=True)
        stack: list[tuple[Path, Path]] = [(src_path, target_path)]
        while stack:
            cur_s, cur_d = stack.pop()
            for name, ep, etype, sz, _mt in _sim_collect_children(cur_s, backend, frozenset()):
                d_child = cur_d / name
                if etype == "dir":
                    backend.mkdir(d_child, parents=True, exist_ok=True)
                    stack.append((ep, d_child))
                else:
                    backend.simulate_move(ep, d_child, sz)
        backend.simulate_delete(src_path, 0)
        return

    norm_s = backend._norm(src_path)
    if norm_s in backend.virtual_files:
        sz = backend.virtual_files[norm_s]
    elif os.path.lexists(src_path) and os.path.isfile(src_path) and not os.path.islink(src_path):
        sz = os.lstat(src_path).st_size
    else:
        sz = 0
    backend.mkdir(target_path.parent, parents=True, exist_ok=True)
    backend.simulate_move(src_path, target_path, sz)


def archive_to_conflicts(
    src_entry: str | Path,
    branch_root: str | Path,
    rel_path: str,
    *,
    disk_label: str = "",
    timestamp_label: str | None = None,
    token: str | None = None,
    conflict_root: str | Path | None = None,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    non_posix: bool = False,
) -> tuple[Path, str]:
    """Archive a losing file, symlink, or dir tree into .pelago-conflicts without overwriting."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src_entry)
    branch_path = Path(branch_root)
    conflict_base = (
        Path(conflict_root) if conflict_root is not None else (branch_path / CONFLICT_DIR_NAME)
    )
    clean_rel = _normalize_conflict_relpath(rel_path, fallback_name=src_path.name)
    clean_disk = disk_label.strip("/").replace("/", "_")
    ts_label = timestamp_label or datetime.fromtimestamp(active_backend.now()).strftime(
        "%Y%m%d-%H%M%S"
    )
    if token is None:
        snapshot_base = f"{ts_label}-{uuid.uuid4().hex[:4]}"
    elif token == "":
        snapshot_base = ts_label
    else:
        snapshot_base = f"{ts_label}-{token}"

    def _build_target(attempt_idx: int) -> tuple[Path, Path]:
        snap_dir = snapshot_base if attempt_idx == 0 else f"{snapshot_base}-{attempt_idx}"
        rel_under = (
            Path(snap_dir) / clean_disk / clean_rel
            if clean_disk
            else Path(snap_dir) / clean_rel
        )
        return conflict_base / rel_under, rel_under

    if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
        norm_src = active_backend._norm(src_path)
        on_disk = os.path.lexists(src_path) and not active_backend._is_under_deleted(norm_src)
        in_sim = norm_src in active_backend.virtual_files or norm_src in active_backend.created_dirs
        if not (on_disk or in_sim):
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), os.fspath(src_path))
        attempt = 0
        while True:
            target_path, rel_under = _build_target(attempt)
            if active_backend.path_exists(target_path) or os.path.lexists(target_path):
                attempt += 1
                continue
            blocked_ancestor = False
            cur_anc = target_path.parent
            while cur_anc != conflict_base and cur_anc != cur_anc.parent:
                if active_backend.is_file(cur_anc) or (
                    os.path.lexists(cur_anc) and not os.path.isdir(cur_anc)
                ):
                    blocked_ancestor = True
                    break
                cur_anc = cur_anc.parent
            if blocked_ancestor:
                attempt += 1
                continue
            break
        _archive_sim_tree_or_entry(src_path, target_path, active_backend)
    else:
        st = os.lstat(src_path)
        attempt = 0
        while True:
            target_path, rel_under = _build_target(attempt)
            if os.path.lexists(target_path):
                attempt += 1
                continue
            try:
                os.makedirs(target_path.parent, exist_ok=True)
            except OSError as exc:
                if exc.errno in (errno.EEXIST, errno.ENOTDIR):
                    attempt += 1
                    continue
                raise

            moved_or_copied = False
            exdev = False
            try:
                active_backend.renameat2(None, src_path, None, target_path, RENAME_NOREPLACE)
                moved_or_copied = True
            except OSError as exc:
                if exc.errno == errno.EEXIST:
                    attempt += 1
                    continue
                if exc.errno in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP, errno.ENOTSUP):
                    if os.path.lexists(target_path):
                        attempt += 1
                        continue
                    try:
                        os.replace(src_path, target_path)
                        moved_or_copied = True
                    except OSError as rep_exc:
                        if rep_exc.errno == errno.EXDEV:
                            exdev = True
                        else:
                            raise
                elif exc.errno == errno.EXDEV:
                    exdev = True
                else:
                    raise

            if exdev:
                if stat.S_ISDIR(st.st_mode):
                    copy_tree_verified(
                        src_path,
                        target_path,
                        backend=active_backend,
                        verify_checksum=verify_checksum,
                        non_posix=non_posix,
                        allow_overwrite=False,
                        exclude_names=frozenset(),
                    )
                    rem = safe_remove_copied_tree(
                        src_path,
                        target_path,
                        non_posix=non_posix,
                        backend=active_backend,
                    )
                    if rem.files_preserved == 0 and os.path.isdir(src_path):
                        with suppress(OSError):
                            os.rmdir(src_path)
                elif stat.S_ISLNK(st.st_mode):
                    _create_temp_symlink(
                        os.readlink(src_path),
                        target_path,
                        st,
                        backend=active_backend,
                        noreplace=True,
                    )
                    os.unlink(src_path)
                elif stat.S_ISREG(st.st_mode):
                    copy_file_verified(
                        src_path,
                        target_path,
                        backend=active_backend,
                        verify_checksum=verify_checksum,
                        non_posix=non_posix,
                        noreplace=True,
                    )
                    safe_remove_copied_file(
                        src_path,
                        target_path,
                        non_posix=non_posix,
                        backend=active_backend,
                    )
                else:
                    _validate_regular_lstat(st, os.fspath(src_path))
                moved_or_copied = True

            if moved_or_copied:
                _fsync_dir(target_path.parent)
                _fsync_dir(src_path.parent)
                break

    norm_branch = os.path.abspath(os.fspath(branch_path)).rstrip("/") or "/"
    norm_target = os.path.abspath(os.fspath(target_path))
    prefix = "/" if norm_branch == "/" else norm_branch + "/"
    if norm_target.startswith(prefix):
        branch_rel = os.path.relpath(norm_target, norm_branch)
    else:
        branch_rel = f"{CONFLICT_DIR_NAME}/{os.fspath(rel_under)}"
    return target_path, branch_rel


def _archive_trees_identical(src_dir: Path, dst_dir: Path) -> bool:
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
                if not stat.S_ISLNK(dst.st_mode):
                    return False
                if os.readlink(se.path) != os.readlink(de.path):
                    return False
            elif stat.S_ISREG(sst.st_mode):
                if not stat.S_ISREG(dst.st_mode) or sst.st_size != dst.st_size:
                    return False
                if compute_file_blake2b(se.path) != compute_file_blake2b(de.path):
                    return False
            else:
                return False
    return True


def _sim_archive_trees_identical(
    src_dir: Path,
    dst_dir: Path,
    backend: SimulateOverlayBackend,
) -> bool:
    if not backend.is_dir(dst_dir):
        return False
    stack: list[tuple[Path, Path]] = [(src_dir, dst_dir)]
    while stack:
        cur_s, cur_d = stack.pop()
        s_items = {
            name: (ep, etype, sz)
            for name, ep, etype, sz, _ in _sim_collect_children(cur_s, backend, frozenset())
        }
        d_items = {
            name: (ep, etype, sz)
            for name, ep, etype, sz, _ in _sim_collect_children(cur_d, backend, frozenset())
        }
        if s_items.keys() != d_items.keys():
            return False
        for name, (s_ep, s_type, s_sz) in s_items.items():
            d_ep, d_type, d_sz = d_items[name]
            if s_type != d_type:
                return False
            if s_type == "dir":
                stack.append((s_ep, d_ep))
            elif s_type == "file" and s_sz != d_sz:
                return False
    return True


def replicate_conflict_archive(
    src_archive_abs: str | Path,
    archive_rel: str,
    target_branch_roots: Sequence[str | Path],
    *,
    backend: SystemBackend | None = None,
    verify_checksum: bool = True,
    non_posix: bool = False,
) -> tuple[str, ...]:
    """Replicate a .pelago-conflicts archive across target branch roots without overwriting."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src_archive_abs)
    clean_rel = _normalize_conflict_relpath(archive_rel)
    is_sim = active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend)

    src_hash: str | None = None
    src_link_target: str | None = None
    src_st: os.stat_result | None = None
    src_is_dir = False
    src_is_link = False
    src_is_reg = False
    src_sim_size = 0

    if is_sim:
        assert isinstance(active_backend, SimulateOverlayBackend)
        norm_src = active_backend._norm(src_path)
        on_disk = os.path.lexists(src_path) and not active_backend._is_under_deleted(norm_src)
        in_sim = norm_src in active_backend.virtual_files or norm_src in active_backend.created_dirs
        if not (on_disk or in_sim):
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), os.fspath(src_path))
        if active_backend.is_dir(src_path):
            src_is_dir = True
        elif on_disk and os.path.islink(src_path):
            src_is_link = True
            src_link_target = os.readlink(src_path)
        else:
            src_is_reg = True
            if norm_src in active_backend.virtual_files:
                src_sim_size = active_backend.virtual_files[norm_src]
            elif on_disk:
                src_sim_size = os.lstat(src_path).st_size
    else:
        src_st = os.lstat(src_path)
        if stat.S_ISDIR(src_st.st_mode):
            src_is_dir = True
        elif stat.S_ISLNK(src_st.st_mode):
            src_is_link = True
            src_link_target = os.readlink(src_path)
        elif stat.S_ISREG(src_st.st_mode):
            src_is_reg = True
        else:
            _validate_regular_lstat(src_st, os.fspath(src_path))

    present_roots: list[str] = []
    seen_norm_roots: set[str] = set()
    norm_src_abs = os.path.normpath(os.path.abspath(os.fspath(src_path)))

    for raw_root in target_branch_roots:
        br_path = Path(raw_root)
        br_disp = os.fspath(br_path)
        norm_br = os.path.normpath(os.path.abspath(br_disp))
        if norm_br in seen_norm_roots:
            continue
        seen_norm_roots.add(norm_br)

        dst_abs = br_path / clean_rel
        norm_dst_abs = os.path.normpath(os.path.abspath(os.fspath(dst_abs)))
        if norm_dst_abs == norm_src_abs:
            present_roots.append(br_disp)
            continue

        if is_sim:
            assert isinstance(active_backend, SimulateOverlayBackend)
            if active_backend.path_exists(br_path) and not active_backend.is_dir(br_path):
                continue
            if src_is_dir:
                if active_backend.path_exists(dst_abs):
                    if _sim_archive_trees_identical(src_path, dst_abs, active_backend):
                        present_roots.append(br_disp)
                        continue
                    if not active_backend.is_dir(dst_abs):
                        continue
                copy_tree_verified(
                    src_path,
                    dst_abs,
                    backend=active_backend,
                    verify_checksum=verify_checksum,
                    non_posix=non_posix,
                    allow_overwrite=False,
                    exclude_names=frozenset(),
                )
                present_roots.append(br_disp)
            elif src_is_link:
                if active_backend.path_exists(dst_abs):
                    if os.path.islink(dst_abs) and os.readlink(dst_abs) == src_link_target:
                        present_roots.append(br_disp)
                    continue
                if not non_posix:
                    active_backend.mkdir(dst_abs.parent, parents=True, exist_ok=True)
                    active_backend.simulate_copy(src_path, dst_abs, 0)
                    present_roots.append(br_disp)
            elif src_is_reg:
                if active_backend.path_exists(dst_abs):
                    if active_backend.is_file(dst_abs):
                        norm_d = active_backend._norm(dst_abs)
                        d_sz = (
                            active_backend.virtual_files[norm_d]
                            if norm_d in active_backend.virtual_files
                            else (os.lstat(dst_abs).st_size if os.path.isfile(dst_abs) else -1)
                        )
                        if d_sz == src_sim_size:
                            present_roots.append(br_disp)
                    continue
                copy_file_verified(
                    src_path,
                    dst_abs,
                    backend=active_backend,
                    verify_checksum=verify_checksum,
                    non_posix=non_posix,
                    noreplace=True,
                )
                present_roots.append(br_disp)
            continue

        # Real filesystem replication
        assert src_st is not None
        if not os.path.isdir(br_path) or os.path.islink(br_path):
            continue
        eff_np = non_posix or active_backend.is_non_posix(br_path)
        try:
            if src_is_dir:
                if os.path.lexists(dst_abs):
                    if _archive_trees_identical(src_path, dst_abs):
                        present_roots.append(br_disp)
                        continue
                    if not (os.path.isdir(dst_abs) and not os.path.islink(dst_abs)):
                        continue
                copy_tree_verified(
                    src_path,
                    dst_abs,
                    backend=active_backend,
                    verify_checksum=verify_checksum,
                    non_posix=eff_np,
                    allow_overwrite=False,
                    exclude_names=frozenset(),
                )
                present_roots.append(br_disp)
            elif src_is_link:
                if eff_np:
                    continue
                assert src_link_target is not None
                if os.path.lexists(dst_abs):
                    if os.path.islink(dst_abs) and os.readlink(dst_abs) == src_link_target:
                        present_roots.append(br_disp)
                    continue
                _create_temp_symlink(
                    src_link_target,
                    dst_abs,
                    src_st,
                    backend=active_backend,
                    noreplace=True,
                )
                present_roots.append(br_disp)
            elif src_is_reg:
                if src_hash is None:
                    src_hash = compute_file_blake2b(src_path)
                if os.path.lexists(dst_abs):
                    d_st = os.lstat(dst_abs)
                    if (
                        stat.S_ISREG(d_st.st_mode)
                        and d_st.st_size == src_st.st_size
                        and compute_file_blake2b(dst_abs) == src_hash
                    ):
                        present_roots.append(br_disp)
                    continue
                copy_file_verified(
                    src_path,
                    dst_abs,
                    backend=active_backend,
                    verify_checksum=verify_checksum,
                    expected_blake2b=src_hash,
                    non_posix=eff_np,
                    noreplace=True,
                )
                present_roots.append(br_disp)
        except OSError:
            continue

    return tuple(present_roots)


@dataclass(slots=True)
class _ConflictContext:
    """Resolved conflict archival settings for a copy_tree_verified invocation."""

    branch_root: Path
    conflict_root: Path | None
    unit_rel: str
    disk_label: str
    src_disk_label: str
    timestamp_label: str
    token: str
    recorder: Callable[[ReplicaConflict], None] | None
    backend: SystemBackend
    verify_checksum: bool
    non_posix: bool

    def archive_and_record(
        self,
        loser_entry: Path,
        file_rel: str,
        *,
        reason: str,
        winner_size: int = 0,
        winner_mtime_ns: int = 0,
        winner_blake2b: str = "",
        loser_size: int = 0,
        loser_mtime_ns: int = 0,
        loser_blake2b: str = "",
    ) -> tuple[Path, str]:
        full_rel = (
            f"{self.unit_rel}/{file_rel}"
            if self.unit_rel and file_rel and file_rel != "."
            else (self.unit_rel or file_rel or loser_entry.name)
        )
        abs_arch, rel_arch = archive_to_conflicts(
            loser_entry,
            self.branch_root,
            full_rel,
            disk_label=self.disk_label,
            timestamp_label=self.timestamp_label,
            token=self.token,
            conflict_root=self.conflict_root,
            backend=self.backend,
            verify_checksum=self.verify_checksum,
            non_posix=self.non_posix,
        )
        if self.recorder is not None:
            loser_lbl = self.disk_label or self.branch_root.name
            self.recorder(
                ReplicaConflict(
                    conflict_id=f"conf-{uuid.uuid4().hex[:12]}",
                    unit_rel=self.unit_rel,
                    file_rel=file_rel or ".",
                    reason=reason,
                    winner_disk=self.src_disk_label,
                    winner_size=winner_size,
                    winner_mtime_ns=winner_mtime_ns,
                    winner_blake2b=winner_blake2b,
                    loser_disk=loser_lbl,
                    loser_size=loser_size,
                    loser_mtime_ns=loser_mtime_ns,
                    loser_blake2b=loser_blake2b,
                    archive_rel=rel_arch,
                    archive_disks_csv=loser_lbl,
                    detected_at=float(self.backend.now()),
                    status="open",
                )
            )
        return abs_arch, rel_arch


def _resolve_conflict_context(
    src_path: Path,
    dst_path: Path,
    *,
    conflict_archive_root: str | Path | None,
    conflict_disk_label: str,
    conflict_recorder: Callable[[ReplicaConflict], None] | None,
    conflict_unit_rel: str,
    backend: SystemBackend,
    verify_checksum: bool,
    non_posix: bool,
) -> _ConflictContext:
    unit_rel = conflict_unit_rel.strip("/") if conflict_unit_rel else dst_path.name
    if conflict_unit_rel:
        parts = [p for p in unit_rel.split("/") if p and p != "."]
        cur = dst_path
        matched = len(parts) > 0
        for seg in reversed(parts):
            if cur.name != seg:
                matched = False
                break
            cur = cur.parent
        branch_root = cur if matched else dst_path.parent
    else:
        branch_root = dst_path.parent

    conflict_root: Path | None = None
    if conflict_archive_root is not None:
        car = Path(conflict_archive_root)
        norm_car = os.path.abspath(os.fspath(car)).rstrip("/") or "/"
        norm_dst = os.path.abspath(os.fspath(dst_path))
        prefix = "/" if norm_car == "/" else norm_car + "/"
        if car.name == CONFLICT_DIR_NAME:
            conflict_root = car
            branch_root = car.parent
        elif norm_dst.startswith(prefix) or norm_dst == norm_car:
            branch_root = car
            conflict_root = car / CONFLICT_DIR_NAME
            if not conflict_unit_rel and norm_dst != norm_car:
                unit_rel = os.path.relpath(norm_dst, norm_car)
        else:
            conflict_root = car

    src_lbl = src_path.parent.name or "source"
    return _ConflictContext(
        branch_root=branch_root,
        conflict_root=conflict_root,
        unit_rel=unit_rel,
        disk_label=conflict_disk_label,
        src_disk_label=src_lbl,
        timestamp_label=datetime.fromtimestamp(backend.now()).strftime("%Y%m%d-%H%M%S"),
        token=uuid.uuid4().hex[:4],
        recorder=conflict_recorder,
        backend=backend,
        verify_checksum=verify_checksum,
        non_posix=non_posix,
    )


def _copy_tree_simulate(
    src_path: Path,
    dst_path: Path,
    backend: SimulateOverlayBackend,
    *,
    update_only: bool,
    allow_overwrite: bool,
    archive_dir: Path | None,
    conflict_ctx: _ConflictContext,
    verify_checksum: bool,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    exclude_names: frozenset[str],
) -> TreeCopyResult:
    total_bytes = _sim_tree_bytes(src_path, backend, exclude_names)
    bytes_done = 0
    files_copied = 0
    symlinks_copied = 0
    dirs_synced = 0

    protect_dst = not allow_overwrite and archive_dir is None
    if protect_dst and backend.path_exists(dst_path) and not backend.is_dir(dst_path):
        conflict_ctx.archive_and_record(dst_path, ".", reason="type-collision")
    backend.mkdir(dst_path, parents=True, exist_ok=True)

    stack: list[tuple[Path, Path, str]] = [(src_path, dst_path, "")]
    while stack:
        _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
        cur_src, cur_dst, cur_rel = stack.pop()
        dirs_synced += 1
        for name, s_entry, etype, sz, s_mtime_ns in _sim_collect_children(
            cur_src, backend, exclude_names
        ):
            rel = f"{cur_rel}/{name}" if cur_rel else name
            target_dst = cur_dst / name
            if etype == "dir":
                if backend.path_exists(target_dst) and not backend.is_dir(target_dst):
                    conflict_ctx.archive_and_record(target_dst, rel, reason="type-collision")
                backend.mkdir(target_dst, parents=True, exist_ok=True)
                stack.append((s_entry, target_dst, rel))
            elif etype == "symlink":
                symlinks_copied += 1
            elif etype == "file":
                if backend.path_exists(target_dst):
                    if backend.is_dir(target_dst):
                        conflict_ctx.archive_and_record(target_dst, rel, reason="type-collision")
                    elif update_only or protect_dst:
                        norm_t = backend._norm(target_dst)
                        on_disk = (
                            norm_t not in backend.virtual_files
                            and os.path.lexists(target_dst)
                            and not backend._is_under_deleted(norm_t)
                            and os.path.isfile(target_dst)
                        )
                        if on_disk:
                            d_st = os.lstat(target_dst)
                            if d_st.st_mtime_ns > s_mtime_ns:
                                continue
                            if (
                                d_st.st_mtime_ns == s_mtime_ns
                                and d_st.st_size == sz
                                and (
                                    update_only
                                    or not verify_checksum
                                    or not os.path.isfile(s_entry)
                                    or compute_file_blake2b(s_entry)
                                    == compute_file_blake2b(target_dst)
                                )
                            ):
                                continue
                            if (
                                d_st.st_size == sz
                                and os.path.isfile(s_entry)
                                and compute_file_blake2b(s_entry) == compute_file_blake2b(target_dst)
                            ):
                                continue
                        elif update_only:
                            continue
                        if protect_dst or conflict_ctx.conflict_root is not None:
                            conflict_ctx.archive_and_record(
                                target_dst,
                                rel,
                                reason="content-conflict",
                                winner_size=sz,
                                winner_mtime_ns=s_mtime_ns,
                            )
                backend.simulate_copy(s_entry, target_dst, sz)
                files_copied += 1
                bytes_done += sz
                if progress_cb is not None:
                    progress_cb(bytes_done, total_bytes)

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
    allow_overwrite: bool = False,
) -> None:
    dst_exists = os.path.lexists(dst_path)
    if not dst_exists:
        if not allow_overwrite:
            try:
                backend.renameat2(None, stage_dir, None, dst_path, RENAME_NOREPLACE)
            except OSError as exc:
                if exc.errno == errno.EEXIST:
                    if isinstance(exc, FileExistsError):
                        raise
                    raise FileExistsError(
                        errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                    ) from exc
                if exc.errno not in (
                    errno.ENOSYS,
                    errno.EINVAL,
                    errno.EOPNOTSUPP,
                    errno.ENOTSUP,
                ):
                    raise
                if os.path.lexists(dst_path):
                    raise FileExistsError(
                        errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path)
                    ) from exc
                os.replace(stage_dir, dst_path)
        else:
            os.replace(stage_dir, dst_path)
        _fsync_dir(dst_path.parent)
        return

    if archive_dir is not None:
        _archive_or_remove_existing_dir(dst_path, archive_dir, token)
        os.replace(stage_dir, dst_path)
        _fsync_dir(dst_path.parent)
        return

    if not allow_overwrite:
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path))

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


def _fsync_staged_file(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError:
        return
    try:
        _safe_fdatasync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _safe_hash_for_conflict(
    path: Path,
    *,
    verify_checksum: bool,
    cancel_event: threading.Event | None,
) -> str:
    if not verify_checksum:
        return ""
    try:
        return compute_file_blake2b(path, cancel_event=cancel_event)
    except OSError:
        return ""


def _archive_top_level_collision(
    dst_path: Path,
    conflict_ctx: _ConflictContext,
    *,
    src_mtime_ns: int,
    cancel_event: threading.Event | None,
) -> None:
    d_st = os.lstat(dst_path)
    loser_sz = d_st.st_size if stat.S_ISREG(d_st.st_mode) else 0
    loser_b2 = (
        _safe_hash_for_conflict(
            dst_path, verify_checksum=conflict_ctx.verify_checksum, cancel_event=cancel_event
        )
        if stat.S_ISREG(d_st.st_mode)
        else ""
    )
    conflict_ctx.archive_and_record(
        dst_path,
        ".",
        reason="type-collision",
        winner_mtime_ns=src_mtime_ns,
        loser_size=loser_sz,
        loser_mtime_ns=d_st.st_mtime_ns,
        loser_blake2b=loser_b2,
    )


def _merge_tree_into_existing(
    src_root: Path,
    dst_root: Path,
    *,
    active_backend: SystemBackend,
    verify_checksum: bool,
    non_posix: bool,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    total_bytes: int,
    bytes_done_ref: list[int],
    files_copied_ref: list[int],
    symlinks_copied_ref: list[int],
    hardlinks_linked_ref: list[int],
    preserve_owner: bool,
    exclude_names: frozenset[str],
    allow_overwrite: bool,
    update_only: bool,
    conflict_ctx: _ConflictContext,
    from_stage: bool,
    stage_dir_meta: Mapping[str, os.stat_result] | None = None,
    copied_files_ref: list[tuple[str, int, int, str]] | None = None,
    staged_file_meta: Mapping[str, tuple[int, int, str]] | None = None,
) -> list[tuple[Path, os.stat_result]]:
    """Merge src_root (live source or staged dir) into pre-existing dst_root without clobbering."""
    inode_map: dict[tuple[int, int], Path] = {}
    inode_hashes: dict[tuple[int, int], tuple[int, int, str]] = {}
    dir_meta_records: list[tuple[Path, os.stat_result]] = []
    should_archive_overwrites = (not allow_overwrite) or (conflict_ctx.conflict_root is not None)
    noreplace_writes = not allow_overwrite

    def _file_progress(file_base: int) -> Callable[[int, int], None] | None:
        if progress_cb is None:
            return None

        def _cb(done_in_file: int, _file_total: int) -> None:
            progress_cb(min(total_bytes, file_base + done_in_file), total_bytes)

        return _cb

    def _copy_single(src_f: Path, dst_f: Path) -> FileCopyResult:
        res = copy_file_verified(
            src_f,
            dst_f,
            backend=active_backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            cancel_event=cancel_event,
            progress_cb=_file_progress(bytes_done_ref[0]),
            preserve_owner=preserve_owner,
            atomic=True,
            noreplace=noreplace_writes,
            sync_file=True,
            sync_parent_dir=True,
        )
        bytes_done_ref[0] += res.bytes_copied
        files_copied_ref[0] += 1
        return res

    def _place_reg_file(
        s_entry: Path, d_entry: Path, st: os.stat_result, rel: str
    ) -> None:
        if from_stage:
            _fsync_staged_file(s_entry)
            _commit_temp_file(s_entry, d_entry, active_backend, noreplace=noreplace_writes)
            if copied_files_ref is not None and staged_file_meta is not None:
                s_meta = staged_file_meta.get(rel)
                if s_meta is not None:
                    copied_files_ref.append((rel, s_meta[0], s_meta[1], s_meta[2]))
            return
        linked, res = _try_hardlink_or_copy(
            s_entry,
            d_entry,
            st,
            inode_map,
            non_posix=non_posix,
            atomic=True,
            copy_fn=_copy_single,
            backend=active_backend,
            noreplace=noreplace_writes,
        )
        if linked:
            hardlinks_linked_ref[0] += 1
            bytes_done_ref[0] += st.st_size
            if progress_cb is not None:
                progress_cb(bytes_done_ref[0], total_bytes)
            if copied_files_ref is not None:
                ino_meta = inode_hashes.get((st.st_dev, st.st_ino))
                if ino_meta is not None:
                    copied_files_ref.append((rel, ino_meta[0], ino_meta[1], ino_meta[2]))
        elif res is not None and copied_files_ref is not None:
            meta = (res.src_size, res.src_mtime_ns, res.blake2b)
            inode_hashes[(st.st_dev, st.st_ino)] = meta
            copied_files_ref.append((rel, meta[0], meta[1], meta[2]))

    def _place_symlink(s_entry: Path, d_entry: Path, target: str, st: os.stat_result) -> None:
        if from_stage:
            _commit_temp_file(s_entry, d_entry, active_backend, noreplace=noreplace_writes)
        else:
            _create_temp_symlink(
                target, d_entry, st, backend=active_backend, noreplace=noreplace_writes
            )
            symlinks_copied_ref[0] += 1

    stack: list[tuple[Path, Path, str]] = [(src_root, dst_root, "")]
    while stack:
        _check_cancelled(cancel_event, f"{src_root} -> {dst_root}")
        cur_src, cur_dst, cur_rel = stack.pop()
        if stage_dir_meta is not None and cur_rel in stage_dir_meta:
            cur_src_st = stage_dir_meta[cur_rel]
        else:
            cur_src_st = os.lstat(cur_src)
        if os.path.lexists(cur_dst) and (not os.path.isdir(cur_dst) or os.path.islink(cur_dst)):
            d_st = os.lstat(cur_dst)
            l_b2 = (
                _safe_hash_for_conflict(
                    cur_dst, verify_checksum=verify_checksum, cancel_event=cancel_event
                )
                if stat.S_ISREG(d_st.st_mode)
                else ""
            )
            conflict_ctx.archive_and_record(
                cur_dst,
                cur_rel or ".",
                reason="type-collision",
                winner_mtime_ns=cur_src_st.st_mtime_ns,
                loser_size=d_st.st_size if stat.S_ISREG(d_st.st_mode) else 0,
                loser_mtime_ns=d_st.st_mtime_ns,
                loser_blake2b=l_b2,
            )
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
            rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name

            if stat.S_ISDIR(st.st_mode):
                if os.path.lexists(d_entry) and (not os.path.isdir(d_entry) or os.path.islink(d_entry)):
                    d_st = os.lstat(d_entry)
                    l_b2 = (
                        _safe_hash_for_conflict(
                            d_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                        )
                        if stat.S_ISREG(d_st.st_mode)
                        else ""
                    )
                    conflict_ctx.archive_and_record(
                        d_entry,
                        rel,
                        reason="type-collision",
                        winner_mtime_ns=st.st_mtime_ns,
                        loser_size=d_st.st_size if stat.S_ISREG(d_st.st_mode) else 0,
                        loser_mtime_ns=d_st.st_mtime_ns,
                        loser_blake2b=l_b2,
                    )
                stack.append((s_entry, d_entry, rel))
                continue

            if stat.S_ISLNK(st.st_mode):
                if non_posix:
                    continue
                target = os.readlink(s_entry)
                if os.path.lexists(d_entry):
                    d_st = os.lstat(d_entry)
                    if stat.S_ISLNK(d_st.st_mode):
                        if os.readlink(d_entry) == target:
                            continue
                        if not allow_overwrite and d_st.st_mtime_ns > st.st_mtime_ns:
                            continue
                    if should_archive_overwrites or not stat.S_ISLNK(d_st.st_mode):
                        l_b2 = (
                            _safe_hash_for_conflict(
                                d_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                            )
                            if stat.S_ISREG(d_st.st_mode)
                            else ""
                        )
                        conflict_ctx.archive_and_record(
                            d_entry,
                            rel,
                            reason="type-collision"
                            if not stat.S_ISLNK(d_st.st_mode)
                            else "content-conflict",
                            winner_mtime_ns=st.st_mtime_ns,
                            loser_size=d_st.st_size if stat.S_ISREG(d_st.st_mode) else 0,
                            loser_mtime_ns=d_st.st_mtime_ns,
                            loser_blake2b=l_b2,
                        )
                    elif stat.S_ISDIR(d_st.st_mode):
                        conflict_ctx.archive_and_record(
                            d_entry,
                            rel,
                            reason="type-collision",
                            winner_mtime_ns=st.st_mtime_ns,
                            loser_mtime_ns=d_st.st_mtime_ns,
                        )
                try:
                    _place_symlink(s_entry, d_entry, target, st)
                except FileExistsError:
                    if os.path.lexists(d_entry) and not allow_overwrite:
                        d_st = os.lstat(d_entry)
                        if stat.S_ISLNK(d_st.st_mode) and (
                            os.readlink(d_entry) == target or d_st.st_mtime_ns > st.st_mtime_ns
                        ):
                            continue
                        l_b2 = (
                            _safe_hash_for_conflict(
                                d_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                            )
                            if stat.S_ISREG(d_st.st_mode)
                            else ""
                        )
                        conflict_ctx.archive_and_record(
                            d_entry,
                            rel,
                            reason="type-collision"
                            if not stat.S_ISLNK(d_st.st_mode)
                            else "content-conflict",
                            winner_mtime_ns=st.st_mtime_ns,
                            loser_size=d_st.st_size if stat.S_ISREG(d_st.st_mode) else 0,
                            loser_mtime_ns=d_st.st_mtime_ns,
                            loser_blake2b=l_b2,
                        )
                        _place_symlink(s_entry, d_entry, target, st)
                    else:
                        raise
                continue

            if not stat.S_ISREG(st.st_mode):
                _validate_regular_lstat(st, entry.path)

            # Regular file merge + conflict resolution
            for _attempt in range(2):
                if not os.path.lexists(d_entry):
                    try:
                        _place_reg_file(s_entry, d_entry, st, rel)
                        break
                    except FileExistsError:
                        if allow_overwrite:
                            raise
                        continue

                d_st = os.lstat(d_entry)
                if not stat.S_ISREG(d_st.st_mode):
                    conflict_ctx.archive_and_record(
                        d_entry,
                        rel,
                        reason="type-collision",
                        winner_size=st.st_size,
                        winner_mtime_ns=st.st_mtime_ns,
                        winner_blake2b=_safe_hash_for_conflict(
                            s_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                        ),
                        loser_mtime_ns=d_st.st_mtime_ns,
                    )
                    try:
                        _place_reg_file(s_entry, d_entry, st, rel)
                        break
                    except FileExistsError:
                        if allow_overwrite:
                            raise
                        continue

                # Both s_entry and d_entry are regular files
                same_mtime = d_st.st_mtime_ns == st.st_mtime_ns or (
                    non_posix
                    and abs(d_st.st_mtime_ns - st.st_mtime_ns) <= NON_POSIX_MTIME_TOLERANCE_NS
                )
                if d_st.st_mtime_ns > st.st_mtime_ns and not (non_posix and same_mtime):
                    if not from_stage:
                        bytes_done_ref[0] += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done_ref[0], total_bytes)
                    break

                if same_mtime and d_st.st_size == st.st_size:
                    if update_only and not from_stage:
                        bytes_done_ref[0] += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done_ref[0], total_bytes)
                        break
                    if not verify_checksum and not should_archive_overwrites:
                        if not from_stage:
                            bytes_done_ref[0] += st.st_size
                            if progress_cb is not None:
                                progress_cb(bytes_done_ref[0], total_bytes)
                        break
                    s_hash = _safe_hash_for_conflict(
                        s_entry, verify_checksum=True, cancel_event=cancel_event
                    )
                    d_hash = _safe_hash_for_conflict(
                        d_entry, verify_checksum=True, cancel_event=cancel_event
                    )
                    if s_hash and s_hash == d_hash:
                        if not from_stage:
                            bytes_done_ref[0] += st.st_size
                            if progress_cb is not None:
                                progress_cb(bytes_done_ref[0], total_bytes)
                        break
                    # Same mtime & size, differing content
                elif same_mtime and d_st.st_size > st.st_size and not allow_overwrite:
                    if not from_stage:
                        bytes_done_ref[0] += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done_ref[0], total_bytes)
                    break
                elif st.st_size == d_st.st_size and (verify_checksum or should_archive_overwrites):
                    s_hash = _safe_hash_for_conflict(
                        s_entry, verify_checksum=True, cancel_event=cancel_event
                    )
                    d_hash = _safe_hash_for_conflict(
                        d_entry, verify_checksum=True, cancel_event=cancel_event
                    )
                    if s_hash and s_hash == d_hash:
                        if st.st_mtime_ns > d_st.st_mtime_ns:
                            _apply_path_metadata(
                                d_entry,
                                st,
                                preserve_owner=preserve_owner,
                                non_posix=non_posix,
                            )
                        if not from_stage:
                            bytes_done_ref[0] += st.st_size
                            if progress_cb is not None:
                                progress_cb(bytes_done_ref[0], total_bytes)
                        break
                else:
                    s_hash = _safe_hash_for_conflict(
                        s_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                    )
                    d_hash = _safe_hash_for_conflict(
                        d_entry, verify_checksum=verify_checksum, cancel_event=cancel_event
                    )

                if should_archive_overwrites:
                    conflict_ctx.archive_and_record(
                        d_entry,
                        rel,
                        reason="content-conflict",
                        winner_size=st.st_size,
                        winner_mtime_ns=st.st_mtime_ns,
                        winner_blake2b=s_hash,
                        loser_size=d_st.st_size,
                        loser_mtime_ns=d_st.st_mtime_ns,
                        loser_blake2b=d_hash,
                    )
                try:
                    _place_reg_file(s_entry, d_entry, st, rel)
                    break
                except FileExistsError:
                    if allow_overwrite:
                        raise
                    continue

    for d_path, d_st in reversed(dir_meta_records):
        _apply_path_metadata(
            d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
        )
        _fsync_dir(d_path)
    _fsync_dir(dst_root.parent)
    return dir_meta_records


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
    allow_overwrite: bool = False,
    conflict_archive_root: str | Path | None = None,
    conflict_disk_label: str = "",
    conflict_recorder: Callable[[ReplicaConflict], None] | None = None,
    conflict_unit_rel: str = "",
) -> TreeCopyResult:
    """Recursively copy a directory tree with symlinks, hardlinks, bottom-up mtimes, and never-clobber."""
    active_backend = _resolve_backend(backend)
    src_path = Path(src_dir)
    dst_path = Path(dst_dir)
    _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")

    conflict_ctx = _resolve_conflict_context(
        src_path,
        dst_path,
        conflict_archive_root=conflict_archive_root,
        conflict_disk_label=conflict_disk_label,
        conflict_recorder=conflict_recorder,
        conflict_unit_rel=conflict_unit_rel,
        backend=active_backend,
        verify_checksum=verify_checksum,
        non_posix=non_posix,
    )

    if active_backend.is_simulate and isinstance(active_backend, SimulateOverlayBackend):
        if not active_backend.is_dir(src_path):
            raise NotADirectoryError(
                errno.ENOTDIR, os.strerror(errno.ENOTDIR), os.fspath(src_path)
            )
        arch_path = Path(archive_dir) if archive_dir is not None else None
        return _copy_tree_simulate(
            src_path,
            dst_path,
            active_backend,
            update_only=update_only,
            allow_overwrite=allow_overwrite,
            archive_dir=arch_path,
            conflict_ctx=conflict_ctx,
            verify_checksum=verify_checksum,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            exclude_names=exclude_names,
        )

    src_root_st = os.lstat(src_path)
    if not stat.S_ISDIR(src_root_st.st_mode):
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), os.fspath(src_path))

    total_bytes = _scan_src_tree_bytes(src_path, exclude_names)
    bytes_done_ref = [0]
    files_copied_ref = [0]
    symlinks_copied_ref = [0]
    hardlinks_linked_ref = [0]
    dir_meta_records: list[tuple[Path, os.stat_result]] = []
    inode_map: dict[tuple[int, int], Path] = {}
    inode_hashes: dict[tuple[int, int], tuple[int, int, str]] = {}

    def _file_progress(file_base: int) -> Callable[[int, int], None] | None:
        if progress_cb is None:
            return None

        def _cb(done_in_file: int, _file_total: int) -> None:
            progress_cb(min(total_bytes, file_base + done_in_file), total_bytes)

        return _cb

    def _copy_staged_single(src_f: Path, dst_f: Path) -> FileCopyResult:
        res = copy_file_verified(
            src_f,
            dst_f,
            backend=active_backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            cancel_event=cancel_event,
            progress_cb=_file_progress(bytes_done_ref[0]),
            preserve_owner=preserve_owner,
            atomic=False,
            sync_file=False,
            sync_parent_dir=False,
        )
        bytes_done_ref[0] += res.bytes_copied
        files_copied_ref[0] += 1
        return res

    dst_is_dir = os.path.isdir(dst_path) and not os.path.islink(dst_path)
    merge_into_existing = (update_only and dst_is_dir) or (
        not allow_overwrite and archive_dir is None and dst_is_dir
    )

    if merge_into_existing:
        merged_copied: list[tuple[str, int, int, str]] = []
        merged_dirs = _merge_tree_into_existing(
            src_path,
            dst_path,
            active_backend=active_backend,
            verify_checksum=verify_checksum,
            non_posix=non_posix,
            cancel_event=cancel_event,
            progress_cb=progress_cb,
            total_bytes=total_bytes,
            bytes_done_ref=bytes_done_ref,
            files_copied_ref=files_copied_ref,
            symlinks_copied_ref=symlinks_copied_ref,
            hardlinks_linked_ref=hardlinks_linked_ref,
            preserve_owner=preserve_owner,
            exclude_names=exclude_names,
            allow_overwrite=allow_overwrite,
            update_only=update_only,
            conflict_ctx=conflict_ctx,
            from_stage=False,
            copied_files_ref=merged_copied,
        )
        if progress_cb is not None:
            progress_cb(total_bytes, total_bytes)
        return TreeCopyResult(
            src_dir=os.fspath(src_path),
            dst_dir=os.fspath(dst_path),
            bytes_copied=bytes_done_ref[0],
            files_copied=files_copied_ref[0],
            symlinks_copied=symlinks_copied_ref[0],
            hardlinks_linked=hardlinks_linked_ref[0],
            dirs_synced=len(merged_dirs),
            copied_files=tuple(merged_copied),
        )

    if not allow_overwrite and archive_dir is None and os.path.lexists(dst_path) and not dst_is_dir:
        _archive_top_level_collision(
            dst_path,
            conflict_ctx,
            src_mtime_ns=src_root_st.st_mtime_ns,
            cancel_event=cancel_event,
        )

    os.makedirs(dst_path.parent, exist_ok=True)
    token = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:10]}"
    stage_dir = dst_path.parent / f".pelago-tmp.{token}"
    os.mkdir(stage_dir, 0o700)
    committed = False
    stage_rel_meta: dict[str, os.stat_result] = {}
    staged_copied: list[tuple[str, int, int, str]] = []
    staged_file_meta: dict[str, tuple[int, int, str]] = {}

    try:
        stack: list[tuple[Path, Path, str]] = [(src_path, stage_dir, "")]
        while stack:
            _check_cancelled(cancel_event, f"{src_path} -> {dst_path}")
            cur_src, cur_dst, cur_rel = stack.pop()
            cur_src_st = os.lstat(cur_src)
            if cur_dst != stage_dir:
                os.mkdir(cur_dst, 0o700)
            dir_meta_records.append((cur_dst, cur_src_st))
            stage_rel_meta[cur_rel] = cur_src_st

            with os.scandir(cur_src) as it:
                entries = sorted(it, key=lambda e: os.fsencode(e.name))
            for entry in entries:
                if _is_ignored_sync_name(entry.name, exclude_names):
                    continue
                st = entry.stat(follow_symlinks=False)
                s_entry = Path(entry.path)
                d_entry = cur_dst / entry.name
                rel = f"{cur_rel}/{entry.name}" if cur_rel else entry.name
                if stat.S_ISDIR(st.st_mode):
                    stack.append((s_entry, d_entry, rel))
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
                        symlinks_copied_ref[0] += 1
                    except OSError as exc:
                        if not non_posix or exc.errno not in (
                            errno.EPERM,
                            errno.ENOTSUP,
                            errno.EOPNOTSUPP,
                            errno.EINVAL,
                        ):
                            raise
                elif stat.S_ISREG(st.st_mode):
                    linked, res = _try_hardlink_or_copy(
                        s_entry,
                        d_entry,
                        st,
                        inode_map,
                        non_posix=non_posix,
                        atomic=False,
                        copy_fn=_copy_staged_single,
                    )
                    if linked:
                        hardlinks_linked_ref[0] += 1
                        bytes_done_ref[0] += st.st_size
                        if progress_cb is not None:
                            progress_cb(bytes_done_ref[0], total_bytes)
                        ino_meta = inode_hashes.get((st.st_dev, st.st_ino))
                        if ino_meta is not None:
                            staged_copied.append((rel, ino_meta[0], ino_meta[1], ino_meta[2]))
                            staged_file_meta[rel] = ino_meta
                    elif res is not None:
                        meta = (res.src_size, res.src_mtime_ns, res.blake2b)
                        inode_hashes[(st.st_dev, st.st_ino)] = meta
                        staged_copied.append((rel, meta[0], meta[1], meta[2]))
                        staged_file_meta[rel] = meta
                else:
                    _validate_regular_lstat(st, entry.path)

        for d_path, d_st in reversed(dir_meta_records):
            _apply_path_metadata(
                d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
            )
            _fsync_dir(d_path)

        arch_path = Path(archive_dir) if archive_dir is not None else None
        final_copied = staged_copied
        try:
            _commit_staged_dir(
                stage_dir,
                dst_path,
                active_backend,
                atomic_swap=atomic_swap,
                archive_dir=arch_path,
                token=token,
                allow_overwrite=allow_overwrite,
            )
            committed = True
        except FileExistsError:
            if allow_overwrite or arch_path is not None:
                raise
            # Mid-copy destination creation race: fall back cleanly without clobbering.
            for d_path, d_st in dir_meta_records:
                with suppress(OSError):
                    os.chmod(d_path, 0o700 | stat.S_IMODE(d_st.st_mode))
            if os.path.lexists(dst_path) and (
                not os.path.isdir(dst_path) or os.path.islink(dst_path)
            ):
                _archive_top_level_collision(
                    dst_path,
                    conflict_ctx,
                    src_mtime_ns=src_root_st.st_mtime_ns,
                    cancel_event=cancel_event,
                )
                try:
                    for d_path, d_st in reversed(dir_meta_records):
                        _apply_path_metadata(
                            d_path, d_st, preserve_owner=preserve_owner, non_posix=non_posix
                        )
                    _commit_staged_dir(
                        stage_dir,
                        dst_path,
                        active_backend,
                        atomic_swap=atomic_swap,
                        archive_dir=arch_path,
                        token=token,
                        allow_overwrite=False,
                    )
                    committed = True
                except FileExistsError:
                    for d_path, d_st in dir_meta_records:
                        with suppress(OSError):
                            os.chmod(d_path, 0o700 | stat.S_IMODE(d_st.st_mode))
                    committed = False
            if not committed:
                merged_stage_copied: list[tuple[str, int, int, str]] = []
                merged_dirs = _merge_tree_into_existing(
                    stage_dir,
                    dst_path,
                    active_backend=active_backend,
                    verify_checksum=verify_checksum,
                    non_posix=non_posix,
                    cancel_event=cancel_event,
                    progress_cb=progress_cb,
                    total_bytes=total_bytes,
                    bytes_done_ref=bytes_done_ref,
                    files_copied_ref=files_copied_ref,
                    symlinks_copied_ref=symlinks_copied_ref,
                    hardlinks_linked_ref=hardlinks_linked_ref,
                    preserve_owner=preserve_owner,
                    exclude_names=exclude_names,
                    allow_overwrite=False,
                    update_only=update_only,
                    conflict_ctx=conflict_ctx,
                    from_stage=True,
                    stage_dir_meta=stage_rel_meta,
                    copied_files_ref=merged_stage_copied,
                    staged_file_meta=staged_file_meta,
                )
                dir_meta_records = merged_dirs
                final_copied = merged_stage_copied
                committed = True

        if progress_cb is not None:
            progress_cb(total_bytes, total_bytes)
        return TreeCopyResult(
            src_dir=os.fspath(src_path),
            dst_dir=os.fspath(dst_path),
            bytes_copied=bytes_done_ref[0],
            files_copied=files_copied_ref[0],
            symlinks_copied=symlinks_copied_ref[0],
            hardlinks_linked=hardlinks_linked_ref[0],
            dirs_synced=len(dir_meta_records),
            copied_files=tuple(final_copied),
        )
    finally:
        if os.path.lexists(stage_dir):
            for root_walk, dirs_walk, _files_walk in os.walk(stage_dir, topdown=True):
                with suppress(OSError):
                    os.chmod(root_walk, 0o700)
                for dw in dirs_walk:
                    with suppress(OSError):
                        os.chmod(os.path.join(root_walk, dw), 0o700)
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


def _normalize_skip_relpaths(skip_relpaths: AbstractSet[str]) -> frozenset[str]:
    cleaned: set[str] = set()
    for raw in skip_relpaths:
        p = raw.lstrip("/")
        while p.startswith("./"):
            p = p[2:]
        p = p.rstrip("/")
        while "//" in p:
            p = p.replace("//", "/")
        if p and p != ".":
            cleaned.add(p)
    return frozenset(cleaned)


def _is_skipped_relpath(rel_path: str, skip_set: frozenset[str]) -> bool:
    if not skip_set:
        return False
    cur = rel_path.strip("/")
    while cur:
        if cur in skip_set:
            return True
        if "/" not in cur:
            break
        cur = cur.rsplit("/", 1)[0]
    return False


def _skipped_ancestor_dirs(skip_set: frozenset[str]) -> frozenset[str]:
    if not skip_set:
        return frozenset()
    ancestors: set[str] = set()
    for rel in skip_set:
        cur = rel
        while "/" in cur:
            cur = cur.rsplit("/", 1)[0]
            if cur:
                ancestors.add(cur)
    return frozenset(ancestors)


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
    skip_set: frozenset[str],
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
            if _is_skipped_relpath(rel, skip_set):
                continue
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
                if _is_skipped_relpath(rel, skip_set):
                    continue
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
    skip_relpaths: AbstractSet[str] = frozenset(),
) -> TransferResult:
    """Perform file-level incremental directory sync supporting mirror/additive/archive modes."""
    t0 = time.monotonic()
    active_backend = _resolve_backend(backend)
    src_path = Path(src_dir)
    dst_path = Path(dst_dir)
    skip_set = _normalize_skip_relpaths(skip_relpaths)
    skip_ancestors = _skipped_ancestor_dirs(skip_set)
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
                skip_set=skip_set,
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
                if _is_skipped_relpath(rel, skip_set):
                    continue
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
                    if _is_skipped_relpath(rel, skip_set):
                        continue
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
                if (
                    rel not in src_dirs
                    and not _is_skipped_relpath(rel, skip_set)
                    and rel not in skip_ancestors
                    and _matches_include_prefixes(rel, include_prefixes)
                ):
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


_SAFE_FILE_TRANSFER_KINDS: frozenset[TransferKind] = frozenset(
    {
        TransferKind.EQUALIZE,
        TransferKind.EVACUATE,
        TransferKind.CONSOLIDATE,
        TransferKind.REPLICATE,
        TransferKind.MIGRATE,
    }
)


def _execute_safe_single_file_job(
    job: TransferJob,
    *,
    backend: SystemBackend,
    cancel_event: threading.Event | None,
    progress_cb: Callable[[int, int], None] | None,
    started_at: float,
) -> TransferResult:
    """Execute a single-file move/replicate job without ever silently clobbering dst_path."""
    src_path = Path(job.src_path)
    dst_path = Path(job.dst_path)
    rel_for_conflict = job.rel_path.strip("/") if job.rel_path else dst_path.name
    if job.dst_branch:
        branch_root = Path(job.dst_branch)
    elif job.rel_path:
        parts = [p for p in rel_for_conflict.split("/") if p and p != "."]
        cur = dst_path
        matched = len(parts) > 0
        for seg in reversed(parts):
            if cur.name != seg:
                matched = False
                break
            cur = cur.parent
        branch_root = cur if matched else dst_path.parent
    else:
        branch_root = dst_path.parent
    dst_disk_lbl = (
        os.path.basename(job.dst_disk.rstrip("/"))
        if job.dst_disk
        else (Path(job.dst_branch).parent.name if job.dst_branch else "")
    )
    is_sim = backend.is_simulate and isinstance(backend, SimulateOverlayBackend)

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

        if is_sim:
            assert isinstance(backend, SimulateOverlayBackend)
            norm_src = backend._norm(src_path)
            if os.path.lexists(src_path) and not backend._is_under_deleted(norm_src):
                s_st = os.lstat(src_path)
                _validate_regular_lstat(s_st, os.fspath(src_path))
                src_size = s_st.st_size
                src_mtime_ns = s_st.st_mtime_ns
                src_on_disk = True
            elif norm_src in backend.virtual_files:
                src_size = backend.virtual_files[norm_src]
                src_mtime_ns = int(backend.now() * 1_000_000_000)
                src_on_disk = False
            else:
                raise FileNotFoundError(
                    errno.ENOENT, os.strerror(errno.ENOENT), os.fspath(src_path)
                )

            norm_dst = backend._norm(dst_path)
            dst_on_disk = (
                norm_dst not in backend.virtual_files
                and os.path.lexists(dst_path)
                and not backend._is_under_deleted(norm_dst)
                and os.path.isfile(dst_path)
                and not os.path.islink(dst_path)
            )
            if backend.is_file(dst_path) and dst_on_disk:
                d_st = os.lstat(dst_path)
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
                    # Destination wins: keep dst and preserve differing source file.
                    return TransferResult(
                        job=job,
                        success=True,
                        bytes_copied=0,
                        files_copied=0,
                        elapsed_seconds=time.monotonic() - started_at,
                    )

            archive_to_conflicts(
                dst_path,
                branch_root,
                rel_for_conflict,
                disk_label=dst_disk_lbl,
                backend=backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
            )
            backend.mkdir(dst_path.parent, parents=True, exist_ok=True)
            backend.simulate_copy(src_path, dst_path, src_size)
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

        # Real filesystem collision resolution
        s_st = os.lstat(src_path)
        _validate_regular_lstat(s_st, os.fspath(src_path))
        d_st = os.lstat(dst_path)

        if not stat.S_ISREG(d_st.st_mode):
            archive_to_conflicts(
                dst_path,
                branch_root,
                rel_for_conflict,
                disk_label=dst_disk_lbl,
                backend=backend,
                verify_checksum=job.verify_checksum,
                non_posix=job.non_posix,
            )
            continue

        if s_st.st_size == d_st.st_size and (
            compute_file_blake2b(src_path, cancel_event=cancel_event)
            == compute_file_blake2b(dst_path, cancel_event=cancel_event)
        ):
            if s_st.st_mtime_ns > d_st.st_mtime_ns:
                _apply_path_metadata(
                    dst_path, s_st, preserve_owner=True, non_posix=job.non_posix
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
            # Destination wins: keep dst and skip source removal because content differs.
            return TransferResult(
                job=job,
                success=True,
                bytes_copied=0,
                files_copied=0,
                elapsed_seconds=time.monotonic() - started_at,
            )

        archive_to_conflicts(
            dst_path,
            branch_root,
            rel_for_conflict,
            disk_label=dst_disk_lbl,
            backend=backend,
            verify_checksum=job.verify_checksum,
            non_posix=job.non_posix,
        )

    raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_path))


def execute_transfer_job(
    job: TransferJob,
    *,
    backend: SystemBackend | None = None,
    cancel_event: threading.Event | None = None,
    progress_cb: Callable[[int, int], None] | None = None,
    allow_overwrite: bool = False,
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

        if job.kind == TransferKind.STAGE_BACKFILL or (
            job.noreplace and job.unit_type == "file"
        ):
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
            dst_disk_lbl = (
                os.path.basename(job.dst_disk.rstrip("/"))
                if job.dst_disk
                else (os.path.basename(Path(job.dst_branch).parent) if job.dst_branch else "")
            )
            conflict_arch_root = (
                Path(job.dst_branch) / CONFLICT_DIR_NAME if job.dst_branch else None
            )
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
                allow_overwrite=allow_overwrite,
                conflict_archive_root=conflict_arch_root,
                conflict_disk_label=dst_disk_lbl,
                conflict_unit_rel=job.rel_path,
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

        if not allow_overwrite and job.kind in _SAFE_FILE_TRANSFER_KINDS:
            return _execute_safe_single_file_job(
                job,
                backend=active_backend,
                cancel_event=cancel_event,
                progress_cb=progress_cb,
                started_at=t0,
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
    "CONFLICT_DIR_NAME",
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
    "archive_to_conflicts",
    "compute_file_blake2b",
    "copy_file_verified",
    "copy_tree_verified",
    "execute_transfer_job",
    "promote_backfill_file",
    "replicate_conflict_archive",
    "safe_remove_copied_file",
    "safe_remove_copied_tree",
    "sync_dir_incremental",
    "sync_parent_dir_mtime",
]
