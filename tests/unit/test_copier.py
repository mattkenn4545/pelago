"""Unit tests for pelago.copier."""

from __future__ import annotations

import errno
import hashlib
import os
import socket
import stat
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from pelago.copier import (
    CONFLICT_DIR_NAME,
    ChecksumMismatchError,
    SourceModifiedError,
    SpecialFileError,
    TransferCancelledError,
    TreeCopyResult,
    _commit_staged_dir,
    archive_to_conflicts,
    compute_file_blake2b,
    copy_file_verified,
    copy_tree_verified,
    execute_transfer_job,
    promote_backfill_file,
    replicate_conflict_archive,
    safe_remove_copied_tree,
    sync_dir_incremental,
)
from pelago.models import (
    MIB,
    FileInfo,
    MirrorMode,
    ReplicaConflict,
    TransferJob,
    TransferKind,
)
from pelago.sys_ops import (
    RENAME_EXCHANGE,
    RENAME_NOREPLACE,
    RealLinuxBackend,
    SimulateOverlayBackend,
    TestBackend,
)


class TestCopierFilesAndTrees(unittest.TestCase):
    """Test verified file copy, sparse holes, hardlinks, symlinks, and error handling."""

    def test_copy_file_verified_regular_metadata_progress_and_fadvise(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src" / "movie.mkv"
            dst = root / "dst" / "movie.mkv"
            src.parent.mkdir()
            payload = os.urandom(512 * 1024 + 137)
            src.write_bytes(payload)
            os.chmod(src, 0o640)
            target_ns = (1_700_000_000_123_456_789, 1_700_000_100_987_654_321)
            os.utime(src, ns=target_ns)

            progress_calls: list[tuple[int, int]] = []
            fadvise_calls: list[tuple[int, int, int, int]] = []
            orig_fadvise = getattr(os, "posix_fadvise", None)

            def _spy_fadvise(fd: int, offset: int, length: int, advice: int) -> None:
                fadvise_calls.append((fd, offset, length, advice))
                if orig_fadvise is not None:
                    orig_fadvise(fd, offset, length, advice)

            with mock.patch("os.posix_fadvise", side_effect=_spy_fadvise):
                res = copy_file_verified(
                    src,
                    dst,
                    chunk_size=128 * 1024,
                    fadvise_interval=256 * 1024,
                    progress_interval=0.0,
                    progress_cb=lambda done, tot: progress_calls.append((done, tot)),
                )

            self.assertEqual(dst.read_bytes(), payload)
            self.assertEqual(res.bytes_copied, len(payload))
            self.assertEqual(res.blake2b, hashlib.blake2b(payload).hexdigest())
            dst_st = os.lstat(dst)
            self.assertEqual(stat.S_IMODE(dst_st.st_mode), 0o640)
            self.assertEqual(dst_st.st_mtime_ns, target_ns[1])
            self.assertEqual(progress_calls[-1], (len(payload), len(payload)))
            self.assertGreater(len(progress_calls), 2)
            self.assertTrue(
                any(
                    off == 0 and ln == 0 and adv == os.POSIX_FADV_DONTNEED
                    for _, off, ln, adv in fadvise_calls
                )
            )

    def test_copy_file_sparse_holes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "sparse.bin"
            dst = root / "out" / "sparse.bin"

            hole_size = 8 * MIB
            head_data = b"HEAD" * 1024
            tail_data = b"TAIL" * 1024
            total_size = len(head_data) + hole_size + len(tail_data) + 4 * MIB

            with open(src, "wb") as fh:
                fh.write(head_data)
                fh.seek(len(head_data) + hole_size)
                fh.write(tail_data)
                fh.truncate(total_size)

            src_st = os.lstat(src)
            if src_st.st_blocks * 512 >= total_size:
                self.skipTest("Filesystem for temporary dir did not create sparse blocks")

            res = copy_file_verified(src, dst, verify_checksum=True)
            dst_st = os.lstat(dst)
            self.assertEqual(dst_st.st_size, total_size)
            self.assertEqual(res.bytes_copied, total_size)
            self.assertGreater(res.sparse_hole_bytes, 0)
            self.assertLess(dst_st.st_blocks * 512, total_size // 2)

            with open(src, "rb") as fs, open(dst, "rb") as fd:
                self.assertEqual(
                    hashlib.blake2b(fs.read()).hexdigest(),
                    hashlib.blake2b(fd.read()).hexdigest(),
                )

            # 100% sparse empty-hole file.
            all_hole = root / "all_hole.bin"
            all_hole_dst = root / "out" / "all_hole.bin"
            with open(all_hole, "wb") as fh:
                fh.truncate(4 * MIB)
            res2 = copy_file_verified(all_hole, all_hole_dst, verify_checksum=True)
            self.assertEqual(os.lstat(all_hole_dst).st_size, 4 * MIB)
            self.assertEqual(res2.sparse_hole_bytes, 4 * MIB)

    def test_rejects_fifo_and_socket_and_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fifo = root / "pipe.fifo"
            os.mkfifo(fifo)
            dst = root / "dst.bin"
            with self.assertRaises(SpecialFileError):
                copy_file_verified(fifo, dst)
            self.assertFalse(dst.exists())

            reg = root / "real.txt"
            reg.write_bytes(b"ok")
            sym = root / "link.txt"
            os.symlink(reg, sym)
            with self.assertRaises(SpecialFileError):
                copy_file_verified(sym, dst)

            sock_path = root / "test.sock"
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.bind(str(sock_path))
                with self.assertRaises(SpecialFileError):
                    copy_file_verified(sock_path, dst)
            finally:
                sock.close()

    def test_inline_blake2b_tamper_detection_and_temp_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "data.bin"
            dst = root / "out" / "data.bin"
            src.write_bytes(b"A" * 65536)

            orig_write = os.write
            corrupted_once = False

            def _tampering_write(fd: int, data: bytes | memoryview) -> int:
                nonlocal corrupted_once
                raw = bytes(data)
                if not corrupted_once and raw.startswith(b"AAAA"):
                    corrupted_once = True
                    tampered = b"B" + raw[1:]
                    return orig_write(fd, tampered)
                return orig_write(fd, data)

            with (
                mock.patch("os.write", side_effect=_tampering_write),
                self.assertRaises(ChecksumMismatchError),
            ):
                copy_file_verified(src, dst, verify_checksum=True)

            self.assertFalse(dst.exists())
            out_dir = dst.parent
            if out_dir.exists():
                self.assertEqual(list(out_dir.iterdir()), [])

    def test_mid_copy_source_mutation_detected_via_fstat(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "mutating.bin"
            dst = root / "out" / "mutating.bin"
            src.write_bytes(b"X" * 131072)
            mutated = False

            def _mutate_cb(_done: int, _total: int) -> None:
                nonlocal mutated
                if not mutated:
                    mutated = True
                    with open(src, "r+b") as fh:
                        fh.seek(0)
                        fh.write(b"Y" * 16)

            with self.assertRaises(SourceModifiedError):
                copy_file_verified(
                    src,
                    dst,
                    chunk_size=32768,
                    progress_interval=0.0,
                    progress_cb=_mutate_cb,
                )

            self.assertFalse(dst.exists())
            self.assertEqual(list(dst.parent.iterdir()), [])

    def test_cancel_event_and_enospc_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "big.bin"
            dst = root / "out" / "big.bin"
            src.write_bytes(b"Z" * 262144)

            cancel_ev = threading.Event()

            def _cancel_cb(_done: int, _total: int) -> None:
                cancel_ev.set()

            with self.assertRaises(TransferCancelledError):
                copy_file_verified(
                    src,
                    dst,
                    chunk_size=32768,
                    progress_interval=0.0,
                    progress_cb=_cancel_cb,
                    cancel_event=cancel_ev,
                )
            self.assertFalse(dst.exists())
            self.assertEqual(list(dst.parent.iterdir()), [])

            # Job wrapper returns TransferResult(cancelled=True).
            job = TransferJob(
                job_id="j-cancel",
                kind=TransferKind.EQUALIZE,
                vault="media",
                src_path=str(src),
                dst_path=str(dst),
                rel_path="big.bin",
                unit_type="file",
                size_bytes=262144,
            )
            res = execute_transfer_job(job, cancel_event=cancel_ev)
            self.assertFalse(res.success)
            self.assertTrue(res.cancelled)

            # ENOSPC failure cleans up partial temp file cleanly.
            with (
                mock.patch("os.write", side_effect=OSError(errno.ENOSPC, "No space left")),
                self.assertRaises(OSError) as ctx,
            ):
                copy_file_verified(src, dst)
            self.assertEqual(ctx.exception.errno, errno.ENOSPC)
            self.assertFalse(dst.exists())
            self.assertEqual(list(dst.parent.iterdir()), [])

    def test_non_posix_tolerance(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "file.mkv"
            dst = root / "exfat" / "file.mkv"
            src.write_bytes(b"payload")

            with (
                mock.patch("os.fchown", side_effect=PermissionError(errno.EPERM, "Operation not permitted")),
                mock.patch("os.fchmod", side_effect=OSError(errno.ENOTSUP, "Not supported")),
                mock.patch("os.utime", side_effect=OSError(errno.EPERM, "Operation not permitted")),
            ):
                res = copy_file_verified(src, dst, non_posix=True)

            self.assertEqual(dst.read_bytes(), b"payload")
            self.assertEqual(res.bytes_copied, 7)

    def test_copy_tree_symlinks_hardlinks_bottom_up_mtimes_and_swap_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src_tree = root / "src" / "ShowA"
            sub = src_tree / "Season 1"
            sub.mkdir(parents=True)

            ep1 = sub / "ep1.mkv"
            ep1.write_bytes(b"video-data" * 100)
            ep1_link = sub / "ep1-hardlink.mkv"
            os.link(ep1, ep1_link)

            sym = src_tree / "latest.mkv"
            os.symlink("Season 1/ep1.mkv", sym)

            sub_ns = (1_600_000_000_000_000_000, 1_600_000_000_111_222_333)
            root_ns = (1_600_000_050_000_000_000, 1_600_000_050_444_555_666)
            os.utime(sub, ns=sub_ns)
            os.utime(src_tree, ns=root_ns)

            dst_tree = root / "dst" / "ShowA"
            tres = copy_tree_verified(src_tree, dst_tree, verify_checksum=True)
            self.assertEqual(tres.hardlinks_linked, 1)
            self.assertEqual(tres.symlinks_copied, 1)
            self.assertEqual(tres.files_copied, 1)
            self.assertTrue((dst_tree / "latest.mkv").is_symlink())
            self.assertEqual(os.readlink(dst_tree / "latest.mkv"), "Season 1/ep1.mkv")
            self.assertEqual(
                os.lstat(dst_tree / "Season 1" / "ep1.mkv").st_ino,
                os.lstat(dst_tree / "Season 1" / "ep1-hardlink.mkv").st_ino,
            )
            self.assertEqual(os.lstat(dst_tree / "Season 1").st_mtime_ns, sub_ns[1])
            self.assertEqual(os.lstat(dst_tree).st_mtime_ns, root_ns[1])

            # Atomic swap over existing destination via RENAME_EXCHANGE (explicit allow_overwrite).
            (sub / "ep2.mkv").write_bytes(b"episode2")
            os.utime(sub, ns=sub_ns)
            os.utime(src_tree, ns=root_ns)
            tres2 = copy_tree_verified(
                src_tree, dst_tree, atomic_swap=True, allow_overwrite=True
            )
            self.assertTrue((dst_tree / "Season 1" / "ep2.mkv").is_file())
            self.assertEqual(tres2.files_copied, 2)

            # Fallback when renameat2(RENAME_EXCHANGE) raises ENOSYS.
            (sub / "ep3.mkv").write_bytes(b"episode3")
            with mock.patch(
                "pelago.sys_ops.RealLinuxBackend.renameat2",
                side_effect=OSError(errno.ENOSYS, "not implemented"),
            ) as mock_r2:
                copy_tree_verified(
                    src_tree, dst_tree, atomic_swap=True, allow_overwrite=True
                )
                self.assertEqual(mock_r2.call_args.args[4], RENAME_EXCHANGE)
            self.assertTrue((dst_tree / "Season 1" / "ep3.mkv").is_file())

            # update_only merge preserves newer destination file.
            newer = dst_tree / "Season 1" / "ep1.mkv"
            newer.write_bytes(b"newer-dst-content")
            newer_ns = (1_800_000_000_000_000_000, 1_800_000_000_000_000_000)
            os.utime(newer, ns=newer_ns)
            copy_tree_verified(src_tree, dst_tree, update_only=True)
            self.assertEqual(newer.read_bytes(), b"newer-dst-content")


class TestSyncBackfillAndSafeRemove(unittest.TestCase):
    """Test sync_dir_incremental, promote_backfill_file, safe_remove_copied_tree, and simulation."""

    def test_sync_dir_incremental_modes_and_inode_preservation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src"
            dst = root / "dst"
            (src / "sub").mkdir(parents=True)
            keep = src / "keep.mkv"
            change = src / "sub" / "change.mkv"
            keep.write_bytes(b"unchanged-content")
            change.write_bytes(b"v1")

            r1 = sync_dir_incremental(src, dst, mode=MirrorMode.MIRROR)
            self.assertTrue(r1.success)
            self.assertEqual(r1.files_copied, 2)
            keep_ino_before = os.lstat(dst / "keep.mkv").st_ino

            # Extra deleted file on dst + changed file in ARCHIVE mode.
            extra = dst / "obsolete.mkv"
            extra.write_bytes(b"old-extra")
            change.write_bytes(b"v2-updated")
            os.utime(change, ns=(1_750_000_000_000_000_000, 1_750_000_000_000_000_000))

            r2 = sync_dir_incremental(
                src,
                dst,
                mode=MirrorMode.ARCHIVE,
                archive_timestamp="20261120-120000",
            )
            self.assertTrue(r2.success)
            self.assertEqual(r2.files_copied, 1)
            self.assertEqual(r2.bytes_copied, len(b"v2-updated"))
            # Unchanged file MUST retain its exact inode!
            self.assertEqual(os.lstat(dst / "keep.mkv").st_ino, keep_ino_before)
            self.assertEqual((dst / "sub" / "change.mkv").read_bytes(), b"v2-updated")
            # Both replaced v1 and deleted extra are archived!
            arch_dir = dst / ".pelago-archive" / "20261120-120000"
            self.assertEqual((arch_dir / "sub" / "change.mkv").read_bytes(), b"v1")
            self.assertEqual((arch_dir / "obsolete.mkv").read_bytes(), b"old-extra")
            self.assertEqual(r2.archived_bytes, len(b"v1") + len(b"old-extra"))
            self.assertFalse(extra.exists())

            # ADDITIVE mode preserves extra files on dst.
            extra2 = dst / "keep-on-dst.mkv"
            extra2.write_bytes(b"additive")
            r3 = sync_dir_incremental(src, dst, mode=MirrorMode.ADDITIVE)
            self.assertTrue(r3.success)
            self.assertEqual(r3.files_copied, 0)
            self.assertTrue(extra2.exists())

            # MIRROR mode prunes deleted files.
            r4 = sync_dir_incremental(src, dst, mode=MirrorMode.MIRROR)
            self.assertTrue(r4.success)
            self.assertFalse(extra2.exists())
            self.assertEqual(r4.deleted_bytes, len(b"additive"))
            self.assertEqual(os.lstat(dst / "keep.mkv").st_ino, keep_ino_before)

            # non_posix 2s tolerance skips re-copy when mtime differs by 1.5s.
            src_st = os.lstat(keep)
            os.utime(
                dst / "keep.mkv",
                ns=(src_st.st_atime_ns, src_st.st_mtime_ns + 1_500_000_000),
            )
            r5 = sync_dir_incremental(src, dst, mode=MirrorMode.MIRROR, non_posix=True)
            self.assertEqual(r5.files_copied, 0)
            self.assertEqual(os.lstat(dst / "keep.mkv").st_ino, keep_ino_before)

    def test_promote_backfill_noreplace_and_parent_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            hdd = root / "hdd"
            stage = root / "stage"
            (hdd / "series").mkdir(parents=True)
            stage.mkdir()

            cold = hdd / "series" / "ep1.mkv"
            cold.write_bytes(b"cold-hdd-payload")
            dir_ns = (1_650_000_000_000_000_000, 1_650_000_000_123_000_000)
            os.utime(cold.parent, ns=dir_ns)

            promoted = stage / "series" / "ep1.mkv"
            res = promote_backfill_file(cold, promoted, staging_root=stage)
            self.assertEqual(promoted.read_bytes(), b"cold-hdd-payload")
            self.assertEqual(res.bytes_copied, len(b"cold-hdd-payload"))
            self.assertEqual(os.lstat(promoted.parent).st_mtime_ns, dir_ns[1])

            # Live staging file MUST NOT be overwritten (RENAME_NOREPLACE).
            promoted.write_bytes(b"newer-live-write")
            with self.assertRaises(FileExistsError):
                promote_backfill_file(cold, promoted, staging_root=stage)
            self.assertEqual(promoted.read_bytes(), b"newer-live-write")

            # Race during transfer: live file appears mid-copy -> RENAME_NOREPLACE aborts cleanly.
            cold2 = hdd / "series" / "ep2.mkv"
            cold2.write_bytes(b"cold-2" * 4096)
            dst2 = stage / "series" / "ep2.mkv"
            raced = False

            def _race_cb(_done: int, _total: int) -> None:
                nonlocal raced
                if not raced:
                    raced = True
                    dst2.write_bytes(b"live-race-winner")

            with self.assertRaises(FileExistsError):
                promote_backfill_file(
                    cold2,
                    dst2,
                    staging_root=stage,
                    progress_cb=_race_cb,
                )
            self.assertEqual(dst2.read_bytes(), b"live-race-winner")
            self.assertFalse(any(p.name.startswith(".pelago-backfill.") for p in stage.iterdir()))

    def test_safe_remove_copied_tree_refuses_modified_files(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src" / "Album"
            dst = root / "dst" / "Album"
            (src / "disc1").mkdir(parents=True)
            (src / "disc2").mkdir(parents=True)
            f1 = src / "disc1" / "t1.flac"
            f2 = src / "disc2" / "t2.flac"
            f1.write_bytes(b"track1")
            f2.write_bytes(b"track2")
            sym = src / "cover.lnk"
            os.symlink("disc1/t1.flac", sym)

            copy_tree_verified(src, dst)

            # Mutate f2 on source (same size, newer mtime_ns) and verify refusal!
            f2.write_bytes(b"TRACK2")
            os.utime(f2, ns=(1_850_000_000_000_000_000, 1_850_000_000_000_000_000))

            res = safe_remove_copied_tree(src, dst)
            self.assertEqual(res.files_removed, 2)  # f1 and sym removed
            self.assertEqual(res.files_preserved, 1)  # f2 preserved
            self.assertFalse(f1.exists())
            self.assertFalse(sym.exists())
            self.assertFalse((src / "disc1").exists())  # empty dir pruned
            self.assertTrue(f2.exists())  # modified file preserved
            self.assertTrue((src / "disc2").exists())

            # Manifest-based verification with non_posix 2s tolerance.
            f2_st = os.lstat(f2)
            manifest = [
                FileInfo(
                    rel_path="disc2/t2.flac",
                    size_bytes=f2_st.st_size,
                    mtime_ns=f2_st.st_mtime_ns + 1_000_000_000,
                )
            ]
            res2 = safe_remove_copied_tree(src, manifest=manifest, non_posix=True)
            self.assertEqual(res2.files_removed, 1)
            self.assertFalse(src.exists())

    def test_simulate_overlay_zero_disk_writes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src_dir = root / "disk01" / "data" / "ShowA"
            dst_dir = root / "disk02" / "data" / "ShowA"
            src_dir.mkdir(parents=True)
            src_file = src_dir / "ep1.mkv"
            src_file.write_bytes(b"A" * 4096)

            sim = SimulateOverlayBackend(TestBackend())
            fres = copy_file_verified(src_file, dst_dir / "ep1.mkv", backend=sim)
            self.assertEqual(fres.bytes_copied, 4096)
            self.assertFalse((root / "disk02").exists())
            self.assertTrue(sim.is_file(dst_dir / "ep1.mkv"))

            tres = copy_tree_verified(src_dir, root / "disk03" / "data" / "ShowA", backend=sim)
            self.assertEqual(tres.files_copied, 1)
            self.assertFalse((root / "disk03").exists())

            sres = sync_dir_incremental(src_dir, root / "mirror" / "ShowA", backend=sim)
            self.assertTrue(sres.success)
            self.assertEqual(sres.files_copied, 1)
            self.assertFalse((root / "mirror").exists())

            pres = promote_backfill_file(src_file, root / "stage" / "ShowA" / "ep1.mkv", backend=sim)
            self.assertEqual(pres.bytes_copied, 4096)
            self.assertFalse((root / "stage").exists())

            rres = safe_remove_copied_tree(src_dir, dst_dir, backend=sim)
            self.assertEqual(rres.files_removed, 1)
            # Source file also remains untouched on disk during simulation.
            self.assertTrue(src_file.exists())

            # Simulated remove with existing real dst_dir where virtual_files holds a different size
            # and a preserved subdirectory must NOT mark preserved files as deleted!
            src2 = root / "src2"
            dst2 = root / "dst2"
            (src2 / "sub_keep").mkdir(parents=True)
            (src2 / "sub_mod").mkdir(parents=True)
            (src2 / "sub_del").mkdir(parents=True)
            (dst2 / "sub_mod").mkdir(parents=True)
            (dst2 / "sub_del").mkdir(parents=True)
            f_keep = src2 / "sub_keep" / "keep.mkv"
            f_mod = src2 / "sub_mod" / "mod.mkv"
            f_del = src2 / "sub_del" / "del.mkv"
            f_keep.write_bytes(b"live-keep")
            f_mod.write_bytes(b"src-mod")
            f_del.write_bytes(b"match-me")
            (dst2 / "sub_mod" / "mod.mkv").write_bytes(b"different-size-on-dst")
            (dst2 / "sub_del" / "del.mkv").write_bytes(b"different-on-disk")

            sim2 = SimulateOverlayBackend(TestBackend())
            # Simulated copy updated dst2/sub_del/del.mkv in virtual_files to matching size!
            sim2.simulate_copy(f_del, dst2 / "sub_del" / "del.mkv", len(b"match-me"))
            rres2 = safe_remove_copied_tree(src2, dst2, backend=sim2)
            self.assertEqual(rres2.files_removed, 1)
            self.assertEqual(rres2.files_preserved, 1)
            self.assertFalse(sim2.path_exists(f_del))
            self.assertTrue(sim2.path_exists(f_mod))
            self.assertTrue(sim2.path_exists(f_keep))

    def test_execute_transfer_job_backfill_preserves_parent_dir_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src_br = root / "hdd"
            stage_root = root / "stage"
            (src_br / "sub").mkdir(parents=True)
            stage_root.mkdir(parents=True)

            sub_file = src_br / "sub" / "recent1.mkv"
            sub_file.write_bytes(b"payload-sub")
            root_file = src_br / "recent2.mkv"
            root_file.write_bytes(b"payload-root")

            sub_mtime_ns = 1_700_009_600_000_000_000
            root_mtime_ns = 1_700_009_500_000_000_000
            os.utime(sub_file, ns=(1_700_009_700_000_000_000, 1_700_009_700_000_000_000))
            os.utime(src_br / "sub", ns=(sub_mtime_ns, sub_mtime_ns))
            os.utime(root_file, ns=(1_700_009_400_000_000_000, 1_700_009_400_000_000_000))

            sub_job = TransferJob(
                job_id="bf-sub",
                kind=TransferKind.STAGE_BACKFILL,
                vault="media",
                src_path=str(sub_file),
                dst_path=str(stage_root / "sub" / "recent1.mkv"),
                rel_path="sub/recent1.mkv",
                unit_type="file",
                size_bytes=sub_file.stat().st_size,
                src_branch=str(src_br),
                dst_branch=str(stage_root),
                noreplace=True,
            )
            res_sub = execute_transfer_job(sub_job)
            self.assertTrue(res_sub.success)
            self.assertEqual((stage_root / "sub").stat().st_mtime_ns, sub_mtime_ns)
            self.assertEqual(
                [p.name for p in (stage_root / "sub").iterdir()],
                ["recent1.mkv"],
            )

            os.utime(src_br, ns=(root_mtime_ns, root_mtime_ns))
            root_job = TransferJob(
                job_id="bf-root",
                kind=TransferKind.STAGE_BACKFILL,
                vault="media",
                src_path=str(root_file),
                dst_path=str(stage_root / "recent2.mkv"),
                rel_path="recent2.mkv",
                unit_type="file",
                size_bytes=root_file.stat().st_size,
                src_branch=str(src_br),
                dst_branch=str(stage_root),
                noreplace=True,
            )
            res_root = execute_transfer_job(root_job)
            self.assertTrue(res_root.success)
            self.assertEqual(stage_root.stat().st_mtime_ns, root_mtime_ns)
            self.assertEqual(
                sorted(p.name for p in stage_root.iterdir()),
                ["recent2.mkv", "sub"],
            )


class TestCopierHardeningAndConflicts(unittest.TestCase):
    """Tests for 1.1.0 copier hardening, small-file sync, conflicts, and skip_relpaths."""

    def test_compute_file_blake2b_streaming_fadvise_cancel_and_specials(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            payload = os.urandom(40_000)
            f = root / "blob.bin"
            f.write_bytes(payload)

            empty = root / "empty.bin"
            empty.write_bytes(b"")
            self.assertEqual(compute_file_blake2b(empty), hashlib.blake2b(b"").hexdigest())

            fadvise_calls: list[tuple[int, int, int, int]] = []
            orig_fadvise = getattr(os, "posix_fadvise", None)

            def _spy_fadvise(fd: int, offset: int, length: int, advice: int) -> None:
                fadvise_calls.append((fd, offset, length, advice))
                if orig_fadvise is not None:
                    orig_fadvise(fd, offset, length, advice)

            with (
                mock.patch("pelago.copier.DEFAULT_FADVISE_INTERVAL", 16_384),
                mock.patch("os.posix_fadvise", side_effect=_spy_fadvise),
            ):
                digest = compute_file_blake2b(f, chunk_size=8_192)

            self.assertEqual(digest, hashlib.blake2b(payload).hexdigest())
            dontneed_calls = [
                c for c in fadvise_calls if c[1] == 0 and c[2] == 0 and c[3] == os.POSIX_FADV_DONTNEED
            ]
            # At least 2 interval calls (at 16384 and 32768) + 1 EOF call.
            self.assertGreaterEqual(len(dontneed_calls), 3)

            # Cancel mid-stream after first chunk.
            cancel_ev = threading.Event()
            orig_read = os.read
            reads = 0

            def _cancelling_read(fd: int, n: int) -> bytes:
                nonlocal reads
                reads += 1
                if reads >= 2:
                    cancel_ev.set()
                return orig_read(fd, n)

            with (
                mock.patch("os.read", side_effect=_cancelling_read),
                self.assertRaises(TransferCancelledError),
            ):
                compute_file_blake2b(f, chunk_size=8_192, cancel_event=cancel_ev, context="test")

            # Reject symlink and FIFO cleanly.
            sym = root / "sym.bin"
            os.symlink(f, sym)
            with self.assertRaises(SpecialFileError):
                compute_file_blake2b(sym)

            fifo = root / "pipe.fifo"
            os.mkfifo(fifo)
            with self.assertRaises(SpecialFileError):
                compute_file_blake2b(fifo)

    def test_copy_file_verified_sync_flags_and_staged_vs_merge_sync(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            small_src = root / "small.bin"
            small_src.write_bytes(b"small-payload" * 100)

            with (
                mock.patch("pelago.copier._safe_fdatasync") as mock_fdata,
                mock.patch("pelago.copier._fsync_dir") as mock_fsync_dir,
            ):
                res_true = copy_file_verified(
                    small_src,
                    root / "out_true" / "small.bin",
                    sync_file=True,
                    sync_parent_dir=True,
                )
            self.assertEqual(res_true.blake2b, hashlib.blake2b(small_src.read_bytes()).hexdigest())
            self.assertEqual(mock_fdata.call_count, 2)
            self.assertEqual(mock_fsync_dir.call_count, 1)

            with (
                mock.patch("pelago.copier._safe_fdatasync") as mock_fdata,
                mock.patch("pelago.copier._fsync_dir") as mock_fsync_dir,
            ):
                res_false = copy_file_verified(
                    small_src,
                    root / "out_false" / "small.bin",
                    sync_file=False,
                    sync_parent_dir=False,
                )
            self.assertEqual(res_false.blake2b, res_true.blake2b)
            self.assertEqual(mock_fdata.call_count, 0)
            self.assertEqual(mock_fsync_dir.call_count, 0)

            # Large file still executes 64MiB-window _flush_window fdatasync even with sync_file=False.
            large_src = root / "large.bin"
            large_src.write_bytes(b"L" * 24_000)
            with (
                mock.patch("pelago.copier._safe_fdatasync") as mock_fdata,
                mock.patch("pelago.copier._fsync_dir") as mock_fsync_dir,
            ):
                res_large = copy_file_verified(
                    large_src,
                    root / "out_large" / "large.bin",
                    chunk_size=4_096,
                    fadvise_interval=8_192,
                    sync_file=False,
                    sync_parent_dir=False,
                )
            self.assertEqual(res_large.bytes_copied, 24_000)
            self.assertGreaterEqual(mock_fdata.call_count, 2)
            self.assertEqual(mock_fsync_dir.call_count, 0)

            # Staged copy_tree_verified passes sync_file=False, sync_parent_dir=False, while
            # merge_into_existing passes sync_file=True, sync_parent_dir=True.
            src_tree = root / "tree_src"
            src_tree.mkdir()
            (src_tree / "a.bin").write_bytes(b"aaa")
            dst_tree = root / "tree_dst"

            seen_flags: list[tuple[bool, bool]] = []
            orig_cfv = copy_file_verified

            def _spy_cfv(*args: object, **kwargs: object) -> object:
                seen_flags.append(
                    (bool(kwargs.get("sync_file", True)), bool(kwargs.get("sync_parent_dir", True)))
                )
                return orig_cfv(*args, **kwargs)  # type: ignore[arg-type]

            with mock.patch("pelago.copier.copy_file_verified", side_effect=_spy_cfv):
                copy_tree_verified(src_tree, dst_tree)
            self.assertEqual(seen_flags, [(False, False)])

            (src_tree / "b.bin").write_bytes(b"bbb")
            seen_flags.clear()
            with mock.patch("pelago.copier.copy_file_verified", side_effect=_spy_cfv):
                copy_tree_verified(src_tree, dst_tree, update_only=True)
            self.assertEqual(seen_flags, [(True, True)])

    def test_commit_staged_dir_noreplace_and_refuses_preexisting_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            backend = RealLinuxBackend()

            # Pre-existing dst refuses commit when allow_overwrite=False (never RENAME_EXCHANGE/rmtree).
            stage1 = root / ".pelago-tmp.1"
            dst1 = root / "Important"
            stage1.mkdir()
            (stage1 / "partial.jpg").write_bytes(b"small")
            dst1.mkdir()
            (dst1 / "huge.jpg").write_bytes(b"KEEP_ME_SAFE")

            with (
                mock.patch.object(backend, "renameat2", wraps=backend.renameat2) as mock_r2,
                mock.patch("pelago.copier.shutil.rmtree") as mock_rm,
                self.assertRaises(FileExistsError) as ctx,
            ):
                _commit_staged_dir(
                    stage1,
                    dst1,
                    backend,
                    atomic_swap=True,
                    archive_dir=None,
                    token="tok1",
                    allow_overwrite=False,
                )
            self.assertEqual(ctx.exception.errno, errno.EEXIST)
            mock_r2.assert_not_called()
            mock_rm.assert_not_called()
            self.assertEqual((dst1 / "huge.jpg").read_bytes(), b"KEEP_ME_SAFE")

            # Non-existing dst attempts RENAME_NOREPLACE first and falls back cleanly on ENOSYS.
            stage2 = root / ".pelago-tmp.2"
            dst2 = root / "NewUnit"
            stage2.mkdir()
            (stage2 / "ok.txt").write_bytes(b"hello")
            with mock.patch.object(backend, "renameat2", wraps=backend.renameat2) as mock_r2_ok:
                _commit_staged_dir(
                    stage2,
                    dst2,
                    backend,
                    atomic_swap=True,
                    archive_dir=None,
                    token="tok2",
                    allow_overwrite=False,
                )
            self.assertEqual(mock_r2_ok.call_args.args[4], RENAME_NOREPLACE)
            self.assertEqual((dst2 / "ok.txt").read_bytes(), b"hello")

            stage3 = root / ".pelago-tmp.3"
            dst3 = root / "FallbackUnit"
            stage3.mkdir()
            (stage3 / "ok3.txt").write_bytes(b"fallback")
            with mock.patch.object(
                backend,
                "renameat2",
                side_effect=OSError(errno.ENOSYS, "not supported"),
            ):
                _commit_staged_dir(
                    stage3,
                    dst3,
                    backend,
                    atomic_swap=True,
                    archive_dir=None,
                    token="tok3",
                    allow_overwrite=False,
                )
            self.assertEqual((dst3 / "ok3.txt").read_bytes(), b"fallback")

            # ENOSYS fallback also refuses if dst exists right before os.replace.
            stage4 = root / ".pelago-tmp.4"
            stage4.mkdir()
            (stage4 / "x.txt").write_bytes(b"x")
            with (
                mock.patch.object(
                    backend,
                    "renameat2",
                    side_effect=OSError(errno.ENOSYS, "not supported"),
                ),
                mock.patch("pelago.copier.os.path.lexists", side_effect=[False, True]),
                self.assertRaises(FileExistsError),
            ):
                _commit_staged_dir(
                    stage4,
                    dst3,
                    backend,
                    atomic_swap=False,
                    archive_dir=None,
                    token="tok4",
                    allow_overwrite=False,
                )
            self.assertEqual((dst3 / "ok3.txt").read_bytes(), b"fallback")

            # execute_transfer_job with atomic_swap=True never clobbers pre-existing dir.
            src_u = root / "disk01" / "data" / "Important"
            dst_u = root / "disk02" / "data" / "Important"
            src_u.mkdir(parents=True)
            dst_u.mkdir(parents=True)
            (src_u / "from_d1.jpg").write_bytes(b"d1")
            (dst_u / "from_d2.jpg").write_bytes(b"d2-precious")
            job = TransferJob(
                job_id="rep-safe",
                kind=TransferKind.REPLICATE,
                vault="images",
                src_path=str(src_u),
                dst_path=str(dst_u),
                rel_path="Important",
                unit_type="dir",
                size_bytes=2,
                src_disk=str(root / "disk01"),
                dst_disk=str(root / "disk02"),
                src_branch=str(root / "disk01" / "data"),
                dst_branch=str(root / "disk02" / "data"),
                atomic_swap=True,
                update_only=False,
            )
            jres = execute_transfer_job(job)
            self.assertTrue(jres.success)
            self.assertEqual((dst_u / "from_d1.jpg").read_bytes(), b"d1")
            self.assertEqual((dst_u / "from_d2.jpg").read_bytes(), b"d2-precious")

    def test_mid_copy_destination_race_falls_back_to_union_merge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            branch_src = root / "disk01" / "data"
            branch_dst = root / "disk02" / "data"
            src_dir = branch_src / "Important"
            dst_dir = branch_dst / "Important"
            src_dir.mkdir(parents=True)
            branch_dst.mkdir(parents=True)

            (src_dir / "from_src.jpg").write_bytes(b"src-unique")
            shared_src = src_dir / "shared.jpg"
            shared_src.write_bytes(b"src-newer-payload")
            os.utime(shared_src, ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))

            backend = RealLinuxBackend()
            recorded: list[ReplicaConflict] = []

            def _raced_renameat2(
                src_dirfd: int | None,
                src: str | bytes | Path,
                dst_dirfd: int | None,
                dst: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                if flags == RENAME_NOREPLACE and Path(dst) == dst_dir:
                    dst_dir.mkdir(parents=True, exist_ok=True)
                    (dst_dir / "from_race_dst.jpg").write_bytes(b"concurrent-writer-kept")
                    shared_dst = dst_dir / "shared.jpg"
                    shared_dst.write_bytes(b"dst-older-divergent")
                    os.utime(shared_dst, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
                    raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst))
                RealLinuxBackend.renameat2(backend, src_dirfd, src, dst_dirfd, dst, flags)

            with mock.patch.object(backend, "renameat2", side_effect=_raced_renameat2):
                tres = copy_tree_verified(
                    src_dir,
                    dst_dir,
                    backend=backend,
                    allow_overwrite=False,
                    conflict_archive_root=branch_dst / CONFLICT_DIR_NAME,
                    conflict_disk_label="disk02",
                    conflict_recorder=recorded.append,
                    conflict_unit_rel="Important",
                )

            self.assertTrue((dst_dir / "from_src.jpg").is_file())
            self.assertEqual((dst_dir / "from_race_dst.jpg").read_bytes(), b"concurrent-writer-kept")
            self.assertEqual((dst_dir / "shared.jpg").read_bytes(), b"src-newer-payload")
            self.assertEqual(len(recorded), 1)
            self.assertEqual(recorded[0].reason, "content-conflict")
            self.assertEqual(recorded[0].file_rel, "shared.jpg")
            self.assertEqual((branch_dst / recorded[0].archive_rel).read_bytes(), b"dst-older-divergent")
            self.assertFalse(any(p.name.startswith(".pelago-tmp.") for p in branch_dst.iterdir()))
            self.assertGreaterEqual(tres.files_copied, 2)

            # Top-level race where dst_path is created as a regular file during staged copy.
            src_top = branch_src / "TopRace"
            dst_top = branch_dst / "TopRace"
            src_top.mkdir()
            (src_top / "inner.txt").write_bytes(b"inner")
            recorded_top: list[ReplicaConflict] = []
            raced_once = False

            def _raced_file_renameat2(
                src_dirfd: int | None,
                src: str | bytes | Path,
                dst_dirfd: int | None,
                dst: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                nonlocal raced_once
                if not raced_once and flags == RENAME_NOREPLACE and Path(dst) == dst_top:
                    raced_once = True
                    dst_top.write_bytes(b"colliding-top-file")
                    raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst))
                RealLinuxBackend.renameat2(backend, src_dirfd, src, dst_dirfd, dst, flags)

            with mock.patch.object(backend, "renameat2", side_effect=_raced_file_renameat2):
                copy_tree_verified(
                    src_top,
                    dst_top,
                    backend=backend,
                    allow_overwrite=False,
                    conflict_archive_root=branch_dst / CONFLICT_DIR_NAME,
                    conflict_disk_label="disk02",
                    conflict_recorder=recorded_top.append,
                    conflict_unit_rel="TopRace",
                )
            self.assertTrue(dst_top.is_dir())
            self.assertEqual((dst_top / "inner.txt").read_bytes(), b"inner")
            self.assertEqual(len(recorded_top), 1)
            self.assertEqual(recorded_top[0].reason, "type-collision")
            self.assertEqual((branch_dst / recorded_top[0].archive_rel).read_bytes(), b"colliding-top-file")

    def test_file_vs_dir_collision_archiving_and_conflict_recorder(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            branch_src = root / "disk01" / "data"
            branch_dst = root / "disk02" / "data"
            src_unit = branch_src / "UnitA"
            dst_unit = branch_dst / "UnitA"
            (src_unit / "sub_or_file").mkdir(parents=True)
            (src_unit / "sub_or_file" / "inner.txt").write_bytes(b"from-src-dir")
            (src_unit / "file_or_dir").write_bytes(b"from-src-file")
            (src_unit / "sym_coll").write_bytes(b"reg-over-sym")
            (src_unit / "same_content.txt").write_bytes(b"identical-bytes")
            os.utime(
                src_unit / "same_content.txt",
                ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000),
            )

            # Pre-existing colliding entries on dst_unit
            dst_unit.mkdir(parents=True)
            (dst_unit / "sub_or_file").write_bytes(b"dst-file-colliding-with-dir")
            (dst_unit / "file_or_dir" / "nested").mkdir(parents=True)
            (dst_unit / "file_or_dir" / "nested" / "old.txt").write_bytes(b"dst-dir-colliding-with-file")
            os.symlink("/nowhere/target", dst_unit / "sym_coll")
            (dst_unit / "same_content.txt").write_bytes(b"identical-bytes")
            os.utime(
                dst_unit / "same_content.txt",
                ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000),
            )
            (dst_unit / "dst_unique.txt").write_bytes(b"keep-dst-unique")

            recorded: list[ReplicaConflict] = []
            copy_tree_verified(
                src_unit,
                dst_unit,
                conflict_archive_root=branch_dst / CONFLICT_DIR_NAME,
                conflict_disk_label="disk02",
                conflict_recorder=recorded.append,
                conflict_unit_rel="UnitA",
            )

            self.assertEqual((dst_unit / "sub_or_file" / "inner.txt").read_bytes(), b"from-src-dir")
            self.assertEqual((dst_unit / "file_or_dir").read_bytes(), b"from-src-file")
            self.assertEqual((dst_unit / "sym_coll").read_bytes(), b"reg-over-sym")
            self.assertEqual((dst_unit / "dst_unique.txt").read_bytes(), b"keep-dst-unique")
            # Identical BLAKE2b mtime drift should converge without creating a conflict!
            self.assertEqual(
                os.lstat(dst_unit / "same_content.txt").st_mtime_ns,
                1_800_000_000_000_000_000,
            )

            self.assertEqual(len(recorded), 3)
            by_rel = {c.file_rel: c for c in recorded}
            self.assertEqual(set(by_rel.keys()), {"sub_or_file", "file_or_dir", "sym_coll"})
            self.assertTrue(all(c.reason == "type-collision" for c in recorded))
            self.assertEqual(
                (branch_dst / by_rel["sub_or_file"].archive_rel).read_bytes(),
                b"dst-file-colliding-with-dir",
            )
            self.assertEqual(
                (branch_dst / by_rel["file_or_dir"].archive_rel / "nested" / "old.txt").read_bytes(),
                b"dst-dir-colliding-with-file",
            )
            self.assertTrue(os.path.islink(branch_dst / by_rel["sym_coll"].archive_rel))
            self.assertEqual(
                os.readlink(branch_dst / by_rel["sym_coll"].archive_rel),
                "/nowhere/target",
            )

    def test_archive_to_conflicts_and_replicate_conflict_archive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            b1 = root / "disk01" / "images"
            b2 = root / "disk02" / "images"
            b3 = root / "disk03" / "images"
            for br in (b1, b2, b3):
                br.mkdir(parents=True)

            # Regular file archival + no-overwrite collision handling on identical timestamp/token.
            f1 = b1 / "Important" / "foo.jpg"
            f1.parent.mkdir(parents=True)
            f1.write_bytes(b"loser-v1")
            abs1, rel1 = archive_to_conflicts(
                f1,
                b1,
                "Important/foo.jpg",
                disk_label="disk01",
                timestamp_label="20261123-195500",
                token="a1b2",
            )
            self.assertFalse(f1.exists())
            self.assertEqual(
                rel1,
                ".pelago-conflicts/20261123-195500-a1b2/disk01/Important/foo.jpg",
            )
            self.assertEqual(abs1.read_bytes(), b"loser-v1")

            f2 = b1 / "Important" / "foo.jpg"
            f2.write_bytes(b"loser-v2")
            abs2, rel2 = archive_to_conflicts(
                f2,
                b1,
                "Important/foo.jpg",
                disk_label="disk01",
                timestamp_label="20261123-195500",
                token="a1b2",
            )
            self.assertNotEqual(abs1, abs2)
            self.assertEqual(abs1.read_bytes(), b"loser-v1")
            self.assertEqual(abs2.read_bytes(), b"loser-v2")
            self.assertIn("20261123-195500-a1b2-1", rel2)

            # Pre-seed identical copy on b2 and verify replicate_conflict_archive skips re-copying b2
            # while copying onto b3.
            (b2 / rel1).parent.mkdir(parents=True, exist_ok=True)
            (b2 / rel1).write_bytes(b"loser-v1")
            b2_ino = os.lstat(b2 / rel1).st_ino

            res_roots = replicate_conflict_archive(abs1, rel1, [b1, b2, b3])
            self.assertEqual(res_roots, (str(b1), str(b2), str(b3)))
            self.assertEqual(os.lstat(b2 / rel1).st_ino, b2_ino)
            self.assertEqual((b3 / rel1).read_bytes(), b"loser-v1")

            # Directory tree archival (including EXDEV fallback) + archive tree replication.
            coll_dir = b1 / "CollDir"
            (coll_dir / "nested").mkdir(parents=True)
            (coll_dir / "nested" / "keep.tmp").write_bytes(b"tmp-inside-conflict")
            os.symlink("nested/keep.tmp", coll_dir / "lnk")
            orig_r2 = RealLinuxBackend.renameat2

            def _exdev_on_coll(
                self_b: RealLinuxBackend,
                src_dfd: int | None,
                src_p: str | bytes | Path,
                dst_dfd: int | None,
                dst_p: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                if Path(os.fsdecode(src_p) if isinstance(src_p, bytes) else src_p) == coll_dir:
                    raise OSError(errno.EXDEV, "cross-device")
                orig_r2(self_b, src_dfd, src_p, dst_dfd, dst_p, flags)

            with mock.patch(
                "pelago.sys_ops.RealLinuxBackend.renameat2",
                autospec=True,
                side_effect=_exdev_on_coll,
            ):
                abs_d, rel_d = archive_to_conflicts(
                    coll_dir,
                    b1,
                    "CollDir",
                    disk_label="disk01",
                    timestamp_label="20261123-195501",
                    token="d3e4",
                )
            self.assertFalse(coll_dir.exists())
            self.assertEqual((abs_d / "nested" / "keep.tmp").read_bytes(), b"tmp-inside-conflict")
            self.assertEqual(os.readlink(abs_d / "lnk"), "nested/keep.tmp")

            dir_roots = replicate_conflict_archive(abs_d, rel_d, [b1, b2, b3])
            self.assertEqual(dir_roots, (str(b1), str(b2), str(b3)))
            self.assertEqual((b3 / rel_d / "nested" / "keep.tmp").read_bytes(), b"tmp-inside-conflict")
            self.assertEqual(os.readlink(b3 / rel_d / "lnk"), "nested/keep.tmp")

            # SimulateOverlayBackend support for file + dir conflict archival & replication.
            sim = SimulateOverlayBackend(TestBackend())
            sim_file = b1 / "SimOnly" / "pic.png"
            sim_file.parent.mkdir(parents=True)
            sim_file.write_bytes(b"SIMPIC")
            sim_dir = b1 / "SimDir"
            (sim_dir / "sub").mkdir(parents=True)
            (sim_dir / "sub" / "doc.txt").write_bytes(b"SIMDOC")

            s_abs, s_rel = archive_to_conflicts(
                sim_file,
                b1,
                "SimOnly/pic.png",
                disk_label="disk01",
                timestamp_label="20261123-195502",
                token="s1f1",
                backend=sim,
            )
            self.assertFalse((b1 / s_rel).exists())
            self.assertTrue(sim.is_file(s_abs))
            sim_roots = replicate_conflict_archive(s_abs, s_rel, [b1, b2], backend=sim)
            self.assertEqual(sim_roots, (str(b1), str(b2)))
            self.assertFalse((b2 / s_rel).exists())
            self.assertTrue(sim.is_file(b2 / s_rel))

            sd_abs, sd_rel = archive_to_conflicts(
                sim_dir,
                b1,
                "SimDir",
                disk_label="disk01",
                timestamp_label="20261123-195503",
                token="s2d2",
                backend=sim,
            )
            self.assertFalse((b1 / sd_rel).exists())
            self.assertTrue(sim.is_dir(sd_abs))
            sd_roots = replicate_conflict_archive(sd_abs, sd_rel, [b1, b2], backend=sim)
            self.assertEqual(sd_roots, (str(b1), str(b2)))
            self.assertFalse((b2 / sd_rel).exists())
            self.assertTrue(sim.is_file(b2 / sd_rel / "sub" / "doc.txt"))

    def test_sync_dir_incremental_skip_relpaths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src"
            dst = root / "dst"
            (src / "sub").mkdir(parents=True)
            (dst / "sub").mkdir(parents=True)
            (dst / "skipdir").mkdir(parents=True)

            (src / "keep.txt").write_bytes(b"src-keep")
            (src / "sub" / "open.tmp").write_bytes(b"src-tmp-new")
            (dst / "sub" / "open.tmp").write_bytes(b"dst-open-writer-untouched")
            (dst / "dst_protected.tmp").write_bytes(b"dst-only-excluded")
            (dst / "skipdir" / "inner.txt").write_bytes(b"protected-dir-file")
            (dst / "stale.txt").write_bytes(b"should-prune")

            res = sync_dir_incremental(
                src,
                dst,
                mode=MirrorMode.MIRROR,
                skip_relpaths=frozenset({"sub/open.tmp", "dst_protected.tmp", "skipdir"}),
            )
            self.assertTrue(res.success)
            self.assertEqual((dst / "keep.txt").read_bytes(), b"src-keep")
            self.assertEqual((dst / "sub" / "open.tmp").read_bytes(), b"dst-open-writer-untouched")
            self.assertEqual((dst / "dst_protected.tmp").read_bytes(), b"dst-only-excluded")
            self.assertEqual((dst / "skipdir" / "inner.txt").read_bytes(), b"protected-dir-file")
            self.assertFalse((dst / "stale.txt").exists())

            # SimulateOverlayBackend honors skip_relpaths too.
            sim = SimulateOverlayBackend(TestBackend())
            res_sim = sync_dir_incremental(
                src,
                dst,
                mode=MirrorMode.MIRROR,
                backend=sim,
                skip_relpaths=frozenset({"sub/open.tmp", "dst_protected.tmp", "skipdir"}),
            )
            self.assertTrue(res_sim.success)
            self.assertTrue(sim.path_exists(dst / "dst_protected.tmp"))
            self.assertTrue(sim.path_exists(dst / "skipdir" / "inner.txt"))
            self.assertFalse(sim.path_exists(dst / "stale.txt"))

    def test_execute_transfer_job_single_file_never_clobbers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            b1 = root / "disk01" / "data"
            b2 = root / "disk02" / "data"
            b1.mkdir(parents=True)
            b2.mkdir(parents=True)

            # 1) EQUALIZE (remove_source=True): pre-existing newer differing dst kept & src preserved.
            src_old = b1 / "keep_newer.mkv"
            dst_new = b2 / "keep_newer.mkv"
            src_old.write_bytes(b"old-src")
            dst_new.write_bytes(b"newer-dst")
            os.utime(src_old, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            os.utime(dst_new, ns=(1_800_000_000_000_000_000, 1_800_000_000_000_000_000))
            res1 = execute_transfer_job(
                TransferJob(
                    job_id="eq-keep-newer",
                    kind=TransferKind.EQUALIZE,
                    vault="media",
                    src_path=str(src_old),
                    dst_path=str(dst_new),
                    rel_path="keep_newer.mkv",
                    unit_type="file",
                    size_bytes=src_old.stat().st_size,
                    src_disk=str(root / "disk01"),
                    dst_disk=str(root / "disk02"),
                    src_branch=str(b1),
                    dst_branch=str(b2),
                    remove_source=True,
                )
            )
            self.assertTrue(res1.success)
            self.assertEqual(dst_new.read_bytes(), b"newer-dst")
            self.assertEqual(src_old.read_bytes(), b"old-src")
            self.assertFalse((b2 / CONFLICT_DIR_NAME).exists())

            # 2) EQUALIZE (remove_source=True): pre-existing older differing dst archived, src promoted.
            src_win = b1 / "sub" / "win.mkv"
            dst_lose = b2 / "sub" / "win.mkv"
            src_win.parent.mkdir(parents=True)
            dst_lose.parent.mkdir(parents=True)
            src_win.write_bytes(b"winner-src")
            dst_lose.write_bytes(b"older-dst-loser")
            os.utime(src_win, ns=(1_850_000_000_000_000_000, 1_850_000_000_000_000_000))
            os.utime(dst_lose, ns=(1_650_000_000_000_000_000, 1_650_000_000_000_000_000))
            res2 = execute_transfer_job(
                TransferJob(
                    job_id="eq-arch-loser",
                    kind=TransferKind.EQUALIZE,
                    vault="media",
                    src_path=str(src_win),
                    dst_path=str(dst_lose),
                    rel_path="sub/win.mkv",
                    unit_type="file",
                    size_bytes=src_win.stat().st_size,
                    src_disk=str(root / "disk01"),
                    dst_disk=str(root / "disk02"),
                    src_branch=str(b1),
                    dst_branch=str(b2),
                    remove_source=True,
                )
            )
            self.assertTrue(res2.success)
            self.assertEqual(dst_lose.read_bytes(), b"winner-src")
            self.assertFalse(src_win.exists())
            archived = list((b2 / CONFLICT_DIR_NAME).rglob("win.mkv"))
            self.assertEqual(len(archived), 1)
            self.assertEqual(archived[0].read_bytes(), b"older-dst-loser")

            # 3) MIGRATE tie-break: same mtime, larger dst kept & src preserved.
            src_small = b1 / "tie.bin"
            dst_big = b2 / "tie.bin"
            src_small.write_bytes(b"small")
            dst_big.write_bytes(b"much-larger-dst")
            tie_ns = (1_750_000_000_000_000_000, 1_750_000_000_000_000_000)
            os.utime(src_small, ns=tie_ns)
            os.utime(dst_big, ns=tie_ns)
            res3 = execute_transfer_job(
                TransferJob(
                    job_id="mig-tie",
                    kind=TransferKind.MIGRATE,
                    vault="media",
                    src_path=str(src_small),
                    dst_path=str(dst_big),
                    rel_path="tie.bin",
                    unit_type="file",
                    size_bytes=src_small.stat().st_size,
                    dst_branch=str(b2),
                    remove_source=True,
                )
            )
            self.assertTrue(res3.success)
            self.assertEqual(dst_big.read_bytes(), b"much-larger-dst")
            self.assertEqual(src_small.read_bytes(), b"small")

            # 4) REPLICATE: identical BLAKE2b converges mtime without conflict archival.
            src_same = b1 / "same.bin"
            dst_same = b2 / "same.bin"
            src_same.write_bytes(b"identical-file-bytes")
            dst_same.write_bytes(b"identical-file-bytes")
            os.utime(src_same, ns=(1_900_000_000_000_000_000, 1_900_000_000_000_000_000))
            os.utime(dst_same, ns=(1_600_000_000_000_000_000, 1_600_000_000_000_000_000))
            dst_ino_before = dst_same.stat().st_ino
            res4 = execute_transfer_job(
                TransferJob(
                    job_id="rep-same",
                    kind=TransferKind.REPLICATE,
                    vault="media",
                    src_path=str(src_same),
                    dst_path=str(dst_same),
                    rel_path="same.bin",
                    unit_type="file",
                    size_bytes=src_same.stat().st_size,
                    dst_branch=str(b2),
                    remove_source=False,
                )
            )
            self.assertTrue(res4.success)
            self.assertEqual(res4.files_copied, 0)
            self.assertEqual(dst_same.stat().st_ino, dst_ino_before)
            self.assertEqual(dst_same.stat().st_mtime_ns, 1_900_000_000_000_000_000)

            # 5) Mid-copy race during RENAME_NOREPLACE on single file falls back safely.
            src_race = b1 / "raced.bin"
            dst_race = b2 / "raced.bin"
            src_race.write_bytes(b"src-race-old")
            os.utime(src_race, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            backend = RealLinuxBackend()
            raced_once = False

            def _raced_file_renameat2(
                src_dfd: int | None,
                src_p: str | bytes | Path,
                dst_dfd: int | None,
                dst_p: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                nonlocal raced_once
                if not raced_once and flags == RENAME_NOREPLACE and Path(dst_p) == dst_race:
                    raced_once = True
                    dst_race.write_bytes(b"concurrent-newer-dst")
                    os.utime(dst_race, ns=(1_850_000_000_000_000_000, 1_850_000_000_000_000_000))
                    raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_p))
                RealLinuxBackend.renameat2(backend, src_dfd, src_p, dst_dfd, dst_p, flags)

            with mock.patch.object(backend, "renameat2", side_effect=_raced_file_renameat2):
                res5 = execute_transfer_job(
                    TransferJob(
                        job_id="evac-race",
                        kind=TransferKind.EVACUATE,
                        vault="media",
                        src_path=str(src_race),
                        dst_path=str(dst_race),
                        rel_path="raced.bin",
                        unit_type="file",
                        size_bytes=src_race.stat().st_size,
                        dst_branch=str(b2),
                        remove_source=True,
                    ),
                    backend=backend,
                )
            self.assertTrue(res5.success)
            self.assertEqual(dst_race.read_bytes(), b"concurrent-newer-dst")
            self.assertEqual(src_race.read_bytes(), b"src-race-old")

            # 6) Strict noreplace=True still fails with EEXIST, while STAGE_SYNC/SCRUB_HEAL replace.
            res_nr = execute_transfer_job(
                TransferJob(
                    job_id="strict-nr",
                    kind=TransferKind.REPLICATE,
                    vault="media",
                    src_path=str(src_race),
                    dst_path=str(dst_race),
                    rel_path="raced.bin",
                    unit_type="file",
                    size_bytes=src_race.stat().st_size,
                    noreplace=True,
                )
            )
            self.assertFalse(res_nr.success)
            self.assertIn("exists", res_nr.error.lower())

            for kind in (TransferKind.STAGE_SYNC, TransferKind.SCRUB_HEAL):
                target_rep = b2 / f"{kind.value}.bin"
                target_rep.write_bytes(b"corrupt-or-stale")
                os.utime(target_rep, ns=(1_950_000_000_000_000_000, 1_950_000_000_000_000_000))
                res_k = execute_transfer_job(
                    TransferJob(
                        job_id=f"job-{kind.value}",
                        kind=kind,
                        vault="media",
                        src_path=str(src_race),
                        dst_path=str(target_rep),
                        rel_path=target_rep.name,
                        unit_type="file",
                        size_bytes=src_race.stat().st_size,
                    )
                )
                self.assertTrue(res_k.success)
                self.assertEqual(target_rep.read_bytes(), b"src-race-old")

            # 7) SimulateOverlayBackend collision safety for single-file TransferJob.
            sim = SimulateOverlayBackend(TestBackend())
            sim_src = b1 / "sim_win.bin"
            sim_dst = b2 / "sim_win.bin"
            sim_src.write_bytes(b"sim-src-new")
            sim_dst.write_bytes(b"sim-dst-old")
            os.utime(sim_src, ns=(1_900_000_000_000_000_000, 1_900_000_000_000_000_000))
            os.utime(sim_dst, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
            res_sim = execute_transfer_job(
                TransferJob(
                    job_id="eq-sim",
                    kind=TransferKind.EQUALIZE,
                    vault="media",
                    src_path=str(sim_src),
                    dst_path=str(sim_dst),
                    rel_path="sim_win.bin",
                    unit_type="file",
                    size_bytes=sim_src.stat().st_size,
                    dst_branch=str(b2),
                    dst_disk=str(root / "disk02"),
                    remove_source=True,
                ),
                backend=sim,
            )
            self.assertTrue(res_sim.success)
            self.assertEqual(sim_dst.read_bytes(), b"sim-dst-old")
            self.assertEqual(sim_src.read_bytes(), b"sim-src-new")
            self.assertTrue(any(CONFLICT_DIR_NAME in dst_m for _, dst_m, _ in sim.recorded_moves))

    def test_merge_tree_verify_checksum_false_archives_same_mtime_size_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            b1 = root / "disk01" / "data"
            b2 = root / "disk02" / "data"
            src_dir = b1 / "Photos"
            dst_dir = b2 / "Photos"
            src_dir.mkdir(parents=True)
            dst_dir.mkdir(parents=True)

            same_ns = (1_750_000_000_000_000_000, 1_750_000_000_000_000_000)
            (src_dir / "img.jpg").write_bytes(b"AAAA-1111")
            (dst_dir / "img.jpg").write_bytes(b"BBBB-2222")
            os.utime(src_dir / "img.jpg", ns=same_ns)
            os.utime(dst_dir / "img.jpg", ns=same_ns)

            recorded: list[ReplicaConflict] = []
            copy_tree_verified(
                src_dir,
                dst_dir,
                verify_checksum=False,
                allow_overwrite=False,
                conflict_archive_root=b2 / CONFLICT_DIR_NAME,
                conflict_disk_label="disk02",
                conflict_recorder=recorded.append,
                conflict_unit_rel="Photos",
            )
            self.assertEqual((dst_dir / "img.jpg").read_bytes(), b"AAAA-1111")
            self.assertEqual(len(recorded), 1)
            self.assertEqual(recorded[0].reason, "content-conflict")
            self.assertEqual((b2 / recorded[0].archive_rel).read_bytes(), b"BBBB-2222")

            # When allow_overwrite=True and update_only=True and verify_checksum=False, skip fast without hashing.
            (src_dir / "fast.jpg").write_bytes(b"1111")
            (dst_dir / "fast.jpg").write_bytes(b"2222")
            os.utime(src_dir / "fast.jpg", ns=same_ns)
            os.utime(dst_dir / "fast.jpg", ns=same_ns)
            with mock.patch("pelago.copier.compute_file_blake2b") as mock_hash:
                copy_tree_verified(
                    src_dir,
                    dst_dir,
                    verify_checksum=False,
                    update_only=True,
                    allow_overwrite=True,
                )
            mock_hash.assert_not_called()
            self.assertEqual((dst_dir / "fast.jpg").read_bytes(), b"2222")

    def test_merge_tree_place_reg_file_avoids_redundant_post_place_hashing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            b1 = root / "disk01" / "data"
            b2 = root / "disk02" / "data"
            src_dir = b1 / "Unit"
            dst_dir = b2 / "Unit"
            src_dir.mkdir(parents=True)
            dst_dir.mkdir(parents=True)

            # Hardlink pair inside live merge_into_existing: non-colliding linked file must not call compute_file_blake2b.
            f1 = src_dir / "a.bin"
            f2 = src_dir / "b.bin"
            f1.write_bytes(b"hardlink-payload")
            os.link(f1, f2)
            with mock.patch("pelago.copier.compute_file_blake2b") as mock_hash:
                copy_tree_verified(src_dir, dst_dir, allow_overwrite=False)
            mock_hash.assert_not_called()

            # Stage promotion fallback (from_stage=True): non-colliding staged files must not call compute_file_blake2b.
            src2 = b1 / "RacedUnit"
            dst2 = b2 / "RacedUnit"
            src2.mkdir()
            (src2 / "unique.bin").write_bytes(b"unique-staged-file")
            backend = RealLinuxBackend()

            def _raced_r2(
                src_dfd: int | None,
                src_p: str | bytes | Path,
                dst_dfd: int | None,
                dst_p: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                if flags == RENAME_NOREPLACE and Path(dst_p) == dst2:
                    dst2.mkdir(parents=True, exist_ok=True)
                    (dst2 / "other.bin").write_bytes(b"preexisting")
                    raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_p))
                RealLinuxBackend.renameat2(backend, src_dfd, src_p, dst_dfd, dst_p, flags)

            with (
                mock.patch.object(backend, "renameat2", side_effect=_raced_r2),
                mock.patch("pelago.copier.compute_file_blake2b") as mock_hash2,
            ):
                copy_tree_verified(src2, dst2, backend=backend, allow_overwrite=False)
            mock_hash2.assert_not_called()
            self.assertEqual((dst2 / "unique.bin").read_bytes(), b"unique-staged-file")
            self.assertEqual((dst2 / "other.bin").read_bytes(), b"preexisting")

    def test_compute_file_blake2b_io_yield_cb(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # Empty file performs 0 reads -> 0 yield callbacks.
            empty = root / "empty.bin"
            empty.write_bytes(b"")
            empty_yields = 0

            def _empty_cb() -> None:
                nonlocal empty_yields
                empty_yields += 1

            self.assertEqual(
                compute_file_blake2b(empty, io_yield_cb=_empty_cb),
                hashlib.blake2b(b"").hexdigest(),
            )
            self.assertEqual(empty_yields, 0)

            # Multi-MiB file with default chunk_size switches to 1 MiB chunks when io_yield_cb is set.
            big = root / "big.bin"
            payload = os.urandom(2 * MIB + 65_537)
            big.write_bytes(payload)
            yield_calls = 0

            def _big_cb() -> None:
                nonlocal yield_calls
                yield_calls += 1

            digest = compute_file_blake2b(big, io_yield_cb=_big_cb)
            self.assertEqual(digest, hashlib.blake2b(payload).hexdigest())
            self.assertEqual(yield_calls, 3)

            # Cancel set from inside io_yield_cb aborts cleanly before next chunk.
            cancel_ev = threading.Event()
            cancel_yields = 0

            def _cancel_cb() -> None:
                nonlocal cancel_yields
                cancel_yields += 1
                if cancel_yields == 1:
                    cancel_ev.set()

            with self.assertRaises(TransferCancelledError):
                compute_file_blake2b(
                    big,
                    chunk_size=512 * 1024,
                    cancel_event=cancel_ev,
                    io_yield_cb=_cancel_cb,
                )
            self.assertEqual(cancel_yields, 1)

    def test_tree_copy_result_copied_files_inline_blake2b(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src" / "Album"
            dst = root / "dst" / "Album"
            (src / "disc1").mkdir(parents=True)

            f_empty = src / "empty.txt"
            f_empty.write_bytes(b"")
            f_a = src / "disc1" / "track1.flac"
            f_a.write_bytes(b"TRACK1-" * 500)
            f_link = src / "disc1" / "track1-link.flac"
            os.link(f_a, f_link)
            os.symlink("disc1/track1.flac", src / "cover.lnk")

            mt_empty = (1_700_000_001_000_000_000, 1_700_000_001_111_222_333)
            mt_a = (1_700_000_002_000_000_000, 1_700_000_002_444_555_666)
            os.utime(f_empty, ns=mt_empty)
            os.utime(f_a, ns=mt_a)

            # Default empty copied_files preserves backward compatibility.
            default_res = TreeCopyResult(src_dir="a", dst_dir="b", bytes_copied=0, files_copied=0)
            self.assertEqual(default_res.copied_files, ())

            # Fresh copy populates copied_files (including hardlink) without calling compute_file_blake2b.
            with mock.patch("pelago.copier.compute_file_blake2b") as mock_hash:
                tres = copy_tree_verified(src, dst, verify_checksum=True)
            mock_hash.assert_not_called()

            by_rel = {rel: (sz, mt, b2) for rel, sz, mt, b2 in tres.copied_files}
            self.assertEqual(
                set(by_rel.keys()),
                {"empty.txt", "disc1/track1.flac", "disc1/track1-link.flac"},
            )
            self.assertEqual(
                by_rel["empty.txt"],
                (0, mt_empty[1], hashlib.blake2b(b"").hexdigest()),
            )
            expected_a_b2 = hashlib.blake2b(b"TRACK1-" * 500).hexdigest()
            self.assertEqual(
                by_rel["disc1/track1.flac"],
                (len(b"TRACK1-" * 500), mt_a[1], expected_a_b2),
            )
            self.assertEqual(
                by_rel["disc1/track1-link.flac"],
                (len(b"TRACK1-" * 500), mt_a[1], expected_a_b2),
            )

            # Union-merge path (`update_only=True` on existing dst) populates only newly copied/hardlinked files.
            f_new = src / "disc1" / "track2.flac"
            f_new.write_bytes(b"NEW-TRACK2")
            f_new_link = src / "disc1" / "track2-link.flac"
            os.link(f_new, f_new_link)
            mt_new = (1_700_000_003_000_000_000, 1_700_000_003_777_888_999)
            os.utime(f_new, ns=mt_new)

            tres_merge = copy_tree_verified(src, dst, verify_checksum=True, update_only=True)
            merge_by_rel = {rel: (sz, mt, b2) for rel, sz, mt, b2 in tres_merge.copied_files}
            self.assertEqual(
                set(merge_by_rel.keys()),
                {"disc1/track2.flac", "disc1/track2-link.flac"},
            )
            expected_new_b2 = hashlib.blake2b(b"NEW-TRACK2").hexdigest()
            self.assertEqual(
                merge_by_rel["disc1/track2.flac"],
                (len(b"NEW-TRACK2"), mt_new[1], expected_new_b2),
            )
            self.assertEqual(
                merge_by_rel["disc1/track2-link.flac"],
                (len(b"NEW-TRACK2"), mt_new[1], expected_new_b2),
            )

            # Mid-copy destination race fallback (`from_stage=True`) reports only committed staged files.
            src_race = root / "src_race"
            dst_race = root / "dst_race"
            src_race.mkdir()
            s_win = src_race / "staged_win.bin"
            s_old = src_race / "dst_wins.bin"
            s_win.write_bytes(b"from-stage-payload")
            s_old.write_bytes(b"older-staged")
            os.utime(s_old, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))

            backend = RealLinuxBackend()

            def _raced_r2(
                src_dfd: int | None,
                src_p: str | bytes | Path,
                dst_dfd: int | None,
                dst_p: str | bytes | Path,
                flags: int = 0,
            ) -> None:
                if flags == RENAME_NOREPLACE and Path(dst_p) == dst_race:
                    dst_race.mkdir(parents=True, exist_ok=True)
                    d_newer = dst_race / "dst_wins.bin"
                    d_newer.write_bytes(b"newer-concurrent-dst")
                    os.utime(d_newer, ns=(1_850_000_000_000_000_000, 1_850_000_000_000_000_000))
                    raise OSError(errno.EEXIST, os.strerror(errno.EEXIST), os.fspath(dst_p))
                RealLinuxBackend.renameat2(backend, src_dfd, src_p, dst_dfd, dst_p, flags)

            with mock.patch.object(backend, "renameat2", side_effect=_raced_r2):
                tres_race = copy_tree_verified(
                    src_race, dst_race, backend=backend, verify_checksum=True, allow_overwrite=False
                )
            race_by_rel = {rel: (sz, mt, b2) for rel, sz, mt, b2 in tres_race.copied_files}
            self.assertEqual(set(race_by_rel.keys()), {"staged_win.bin"})
            self.assertEqual(
                race_by_rel["staged_win.bin"][2],
                hashlib.blake2b(b"from-stage-payload").hexdigest(),
            )


if __name__ == "__main__":
    unittest.main()
