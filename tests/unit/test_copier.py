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
    ChecksumMismatchError,
    SourceModifiedError,
    SpecialFileError,
    TransferCancelledError,
    copy_file_verified,
    copy_tree_verified,
    execute_transfer_job,
    promote_backfill_file,
    safe_remove_copied_tree,
    sync_dir_incremental,
)
from pelago.models import (
    MIB,
    FileInfo,
    MirrorMode,
    TransferJob,
    TransferKind,
)
from pelago.sys_ops import RENAME_EXCHANGE, SimulateOverlayBackend, TestBackend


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

            # Atomic swap over existing destination via RENAME_EXCHANGE.
            (sub / "ep2.mkv").write_bytes(b"episode2")
            os.utime(sub, ns=sub_ns)
            os.utime(src_tree, ns=root_ns)
            tres2 = copy_tree_verified(src_tree, dst_tree, atomic_swap=True)
            self.assertTrue((dst_tree / "Season 1" / "ep2.mkv").is_file())
            self.assertEqual(tres2.files_copied, 2)

            # Fallback when renameat2(RENAME_EXCHANGE) raises ENOSYS.
            (sub / "ep3.mkv").write_bytes(b"episode3")
            with mock.patch(
                "pelago.sys_ops.RealLinuxBackend.renameat2",
                side_effect=OSError(errno.ENOSYS, "not implemented"),
            ) as mock_r2:
                copy_tree_verified(src_tree, dst_tree, atomic_swap=True)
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


if __name__ == "__main__":
    unittest.main()
