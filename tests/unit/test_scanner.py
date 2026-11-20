"""Unit tests for pelago.scanner."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pelago.models import (
    ColocateConfig,
    DiskSpec,
    DiskState,
    PoolConfig,
    SplitClass,
    StageSpec,
    StorageConfig,
    VaultConfig,
)
from pelago.scanner import (
    classify_path,
    classify_unit_for_relpath,
    compute_source_state_digest,
    compute_tree_digest,
    find_open_writers,
    has_open_writer,
    scan_branch_units,
    scan_files_in_root,
    scan_pool_snapshot,
    unit_root_for_relpath,
)
from pelago.sys_ops import SimulateOverlayBackend, TestBackend


class TestSplitClassification(unittest.TestCase):
    """Test colocate split classification and unit_root_for_relpath."""

    def test_classify_path_and_unit_root_rules(self) -> None:
        cfg = ColocateConfig(
            depth=2,
            rules=(
                ("movies", 1),
                ("series", 2),
                ("series/Daily/clips", 0),
                ("scratch", 0),
            ),
        )
        self.assertEqual(classify_path("movies", cfg), SplitClass.UNIT)
        self.assertEqual(classify_path("series", cfg), SplitClass.SPAN)
        self.assertEqual(classify_path("series/Daily", cfg), SplitClass.SPAN)
        self.assertEqual(classify_path("series/ShowA", cfg), SplitClass.UNIT)
        self.assertEqual(classify_path("series/Daily/clips", cfg), SplitClass.FILE_LEVEL)
        self.assertEqual(classify_path("scratch", cfg), SplitClass.FILE_LEVEL)
        self.assertEqual(classify_path("other", cfg), SplitClass.SPAN)
        self.assertEqual(classify_path("other/item", cfg), SplitClass.UNIT)

        self.assertEqual(unit_root_for_relpath("loose.mkv", cfg), "loose.mkv")
        self.assertEqual(unit_root_for_relpath("movies/Avatar/Avatar.mkv", cfg), "movies")
        self.assertEqual(
            unit_root_for_relpath("series/ShowA/Season 1/ep1.mkv", cfg),
            "series/ShowA",
        )
        self.assertEqual(unit_root_for_relpath("series/loose.mkv", cfg), "series/loose.mkv")
        self.assertEqual(
            unit_root_for_relpath("series/Daily/clips/c1.mp4", cfg),
            "series/Daily/clips/c1.mp4",
        )
        self.assertEqual(
            classify_unit_for_relpath("series/ShowA/Season 1/ep1.mkv", cfg),
            ("dir", "series/ShowA"),
        )
        self.assertEqual(
            classify_unit_for_relpath("scratch/temp.mkv", cfg),
            ("file", "scratch/temp.mkv"),
        )

        flat_cfg = ColocateConfig(depth=0)
        self.assertEqual(unit_root_for_relpath("a/b/c.mkv", flat_cfg), "a/b/c.mkv")


class TestAdversarialScanningAndDigests(unittest.TestCase):
    """Test 1-pass os.scandir with adversarial and PEP 383 surrogateescape filenames."""

    def test_scan_adversarial_filenames_and_filters(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = ColocateConfig(depth=2, exclude_glob=("*.tmp",))

            adv_names = [
                "Song $(id).mkv",
                "`cmd`.mkv",
                "O'Reilly & \"Friends\".mkv",
                "a]b.mkv",
                "tab\there.mkv",
                "nl\nhere.mkv",
                os.fsdecode(b"raw_\xff\xfe_name.mkv"),
            ]

            unit_dir = root / "series" / "Weird Show $(whoami)"
            unit_dir.mkdir(parents=True)
            for idx, name in enumerate(adv_names):
                p = os.path.join(os.fspath(unit_dir), name)
                with open(p, "wb") as fh:
                    fh.write(f"payload-{idx}".encode())

            # Excluded unit (contains *.tmp) should be skipped by default, visible if include_excluded=True.
            exc_dir = root / "series" / "Downloading"
            exc_dir.mkdir(parents=True)
            (exc_dir / "part1.mkv").write_bytes(b"12345")
            (exc_dir / "part2.tmp").write_bytes(b"tmp")

            # Ignored Pelago internal dirs must be skipped.
            (root / ".pelago-tmp.123").mkdir()
            (root / ".pelago-tmp.123" / "junk.mkv").write_bytes(b"junk")
            (root / ".scratch").mkdir()
            (root / ".scratch" / "scratch.mkv").write_bytes(b"scratch")

            units = scan_branch_units(root, cfg, disk_name="disk01")
            self.assertEqual(len(units), 1)
            self.assertEqual(units[0].rel_path, "series/Weird Show $(whoami)")
            self.assertEqual(units[0].file_count, len(adv_names))

            all_units = scan_branch_units(root, cfg, disk_name="disk01", include_excluded=True)
            self.assertEqual(len(all_units), 2)
            exc_unit = next(u for u in all_units if u.rel_path == "series/Downloading")
            self.assertTrue(exc_unit.has_excluded)

            # scan_files_in_root captures full metadata and preserves raw surrogateescape names.
            sym_path = os.path.join(os.fspath(unit_dir), "link.mkv")
            os.symlink("a]b.mkv", sym_path)
            files = scan_files_in_root(root, colocate=cfg, include_symlinks=True)
            rel_set = {f.rel_path for f in files}
            for name in adv_names:
                self.assertIn(f"series/Weird Show $(whoami)/{name}", rel_set)
            sym_info = next(f for f in files if f.is_symlink)
            self.assertEqual(sym_info.symlink_target, "a]b.mkv")

            # Digests handle non-UTF-8 and adversarial filenames deterministically.
            d1 = compute_tree_digest(unit_dir, include_mtime_ns=True)
            d2 = compute_tree_digest(unit_dir, include_mtime_ns=False)
            sd1 = compute_source_state_digest(unit_dir)
            self.assertNotEqual(d1, "missing")
            self.assertNotEqual(d2, "missing")
            self.assertNotEqual(sd1, "missing")

            # Modifying dir inode mtime alone must NOT alter unit max_mtime_ns (uses file mtimes only).
            units_before = scan_branch_units(root, cfg, disk_name="disk01")
            unit_dir_st = os.lstat(unit_dir)
            os.utime(unit_dir, ns=(unit_dir_st.st_atime_ns, unit_dir_st.st_mtime_ns + 50_000_000_000))
            units_after = scan_branch_units(root, cfg, disk_name="disk01")
            self.assertEqual(units_before[0].max_mtime_ns, units_after[0].max_mtime_ns)

            # Modifying mtime changes mtime-sensitive digests but not content-only digest.
            target_f = os.path.join(os.fspath(unit_dir), adv_names[-1])
            st = os.lstat(target_f)
            os.utime(target_f, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
            self.assertNotEqual(compute_tree_digest(unit_dir, include_mtime_ns=True), d1)
            self.assertNotEqual(compute_source_state_digest(unit_dir), sd1)
            self.assertEqual(compute_tree_digest(unit_dir, include_mtime_ns=False), d2)


class TestOpenWriterDetection(unittest.TestCase):
    """Test F_SETLEASE primary detection and /proc fallback."""

    def test_fsetlease_open_writer_vs_clean_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "staged.mkv"
            f.write_bytes(b"initial")
            non_utf8 = os.path.join(td, os.fsdecode(b"stage_\xff_raw.mkv"))
            with open(non_utf8, "wb") as fh:
                fh.write(b"raw")

            self.assertFalse(has_open_writer(f))
            self.assertFalse(has_open_writer(non_utf8))

            wfd = os.open(f, os.O_WRONLY | os.O_APPEND)
            wfd_raw = os.open(non_utf8, os.O_RDWR)
            try:
                self.assertTrue(has_open_writer(f))
                self.assertTrue(has_open_writer(non_utf8))
                self.assertEqual(find_open_writers([f, non_utf8]), {str(f), non_utf8})
            finally:
                os.close(wfd)
                os.close(wfd_raw)

            self.assertFalse(has_open_writer(f))
            self.assertFalse(has_open_writer(non_utf8))

            # O_RDONLY FD does NOT block F_RDLCK lease -> False.
            rfd = os.open(f, os.O_RDONLY)
            try:
                self.assertFalse(has_open_writer(f))
            finally:
                os.close(rfd)

    def test_proc_fallback_staging_vault_mount_and_inode_match(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stage_root = root / "stage" / "media"
            vault_mount = root / "mnt" / "media"
            (stage_root / "movies").mkdir(parents=True)
            (vault_mount / "movies").mkdir(parents=True)

            f_direct = stage_root / "movies" / "direct.mkv"
            f_via_mount = stage_root / "movies" / "via_mount.mkv"
            f_hardlink = stage_root / "movies" / "hardlinked.mkv"
            f_readonly = stage_root / "movies" / "readonly.mkv"
            for p in (f_direct, f_via_mount, f_hardlink, f_readonly):
                p.write_bytes(b"data")

            alt_link = root / "elsewhere_link.mkv"
            os.link(f_hardlink, alt_link)

            proc_root = root / "proc"
            # PID 101: direct O_WRONLY on f_direct; O_RDONLY on f_readonly
            p101_fd = proc_root / "101" / "fd"
            p101_info = proc_root / "101" / "fdinfo"
            p101_fd.mkdir(parents=True)
            p101_info.mkdir(parents=True)
            os.symlink(f_direct, p101_fd / "3")
            (p101_info / "3").write_text("pos:\t0\nflags:\t0100001\n", encoding="utf-8")
            os.symlink(f_readonly, p101_fd / "4")
            (p101_info / "4").write_text("pos:\t0\nflags:\t0100000\n", encoding="utf-8")

            # PID 202: O_RDWR via vault_mount path + O_WRONLY via hardlink inode match
            p202_fd = proc_root / "202" / "fd"
            p202_info = proc_root / "202" / "fdinfo"
            p202_fd.mkdir(parents=True)
            p202_info.mkdir(parents=True)
            os.symlink(vault_mount / "movies" / "via_mount.mkv", p202_fd / "5")
            (p202_info / "5").write_text("pos:\t0\nflags:\t0100002\n", encoding="utf-8")
            os.symlink(alt_link, p202_fd / "6")
            (p202_info / "6").write_text("pos:\t0\nflags:\t0100001\n", encoding="utf-8")

            with mock.patch("pelago.sys_ops.RealLinuxBackend.probe_rdlock_lease", return_value=None):
                writers = find_open_writers(
                    [f_direct, f_via_mount, f_hardlink, f_readonly],
                    staging_root=stage_root,
                    vault_mount=vault_mount,
                    proc_root=proc_root,
                )
                self.assertEqual(
                    writers,
                    {str(f_direct), str(f_via_mount), str(f_hardlink)},
                )
                self.assertTrue(
                    has_open_writer(
                        f_via_mount,
                        staging_root=stage_root,
                        vault_mount=vault_mount,
                        proc_root=proc_root,
                    )
                )
                self.assertFalse(
                    has_open_writer(
                        f_readonly,
                        staging_root=stage_root,
                        vault_mount=vault_mount,
                        proc_root=proc_root,
                    )
                )


class TestPoolSnapshotScanner(unittest.TestCase):
    """Test scan_pool_snapshot with TestBackend and SimulateOverlayBackend."""

    def test_scan_pool_snapshot_test_backend_and_simulate(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base = root / "disks"
            for slot in ("01", "02"):
                (base / f"disk{slot}" / "media" / "movies").mkdir(parents=True)
                (base / f"disk{slot}" / "plots").mkdir(parents=True)
                (base / f"disk{slot}" / ".pelago-test-df").write_text(
                    "1000000 100000\n", encoding="utf-8"
                )
            (base / "disk01" / "media" / "movies" / "m1.mkv").write_bytes(b"x" * 50000)
            (base / "disk02" / "plots" / "p1.plot").write_bytes(b"p" * 200000)

            stage_dir = root / "stage" / "media"
            stage_dir.mkdir(parents=True)
            (root / "stage" / ".pelago-test-df").write_text("500000 50000\n", encoding="utf-8")

            pool_cfg = PoolConfig(
                name="main",
                disk_mount_base=str(base),
                disk_label_prefix="pelago-main-",
                disks=(
                    DiskSpec(slot="01", device="/dev/fake1", state=DiskState.NORMAL),
                    DiskSpec(slot="02", device="/dev/fake2", state=DiskState.NORMAL),
                ),
            )
            v_media = VaultConfig(
                name="media",
                pool="main",
                mount=str(root / "mnt" / "media"),
                branch_subdir="media",
                storage=StorageConfig(replication=1),
                colocate=ColocateConfig(depth=1),
                resolved_staging=(StageSpec(path=str(stage_dir), root_path=str(root / "stage")),),
                pool_config=pool_cfg,
            )
            v_plots = VaultConfig(
                name="plots",
                pool="main",
                mount=str(root / "mnt" / "plots"),
                branch_subdir="plots",
                storage=StorageConfig(replication=-1),
                colocate=ColocateConfig(depth=0),
                pool_config=pool_cfg,
            )

            with mock.patch.dict(
                os.environ,
                {"PELAGO_TEST_MODE": "1", "PELAGO_TEST_AUTO_BRANCHES": "1"},
            ):
                backend = TestBackend()
                snap = scan_pool_snapshot(pool_cfg, backend, vaults=[v_media, v_plots])

                self.assertEqual(snap.pool_name, "main")
                self.assertEqual(len(snap.vault_branches["media"]), 3)
                d1_root = str(base / "disk01")
                d2_root = str(base / "disk02")
                self.assertEqual(snap.reapable_by_disk.get(d2_root), 200000)
                self.assertEqual(
                    snap.disk_stats[d1_root].avail_bytes,
                    1000000 - 100000 - 50000,
                )

                # SimulateOverlayBackend move updates virtual snapshot view without disk writes.
                sim = SimulateOverlayBackend(backend)
                sim.simulate_move(
                    base / "disk01" / "media" / "movies" / "m1.mkv",
                    base / "disk02" / "media" / "movies" / "m1.mkv",
                    50000,
                    src_root=d1_root,
                    dst_root=d2_root,
                )
                sim.simulate_copy(
                    base / "disk01" / "media" / "movies" / "s1.mkv",
                    base / "disk02" / "media" / "series_dir" / "ep1.mkv",
                    1234,
                )
                sim.simulate_copy(
                    base / "disk01" / "media" / "movies" / "s2.mkv",
                    base / "disk02" / "media" / "series_dir" / "ep2.mkv",
                    2345,
                )
                sim_snap = scan_pool_snapshot(pool_cfg, sim, vaults=[v_media, v_plots])
                self.assertEqual(sim_snap.disk_stats[d1_root].avail_bytes, 900000)
                d2_units = sim_snap.branch_units[("media", str(base / "disk02" / "media"))]
                self.assertIn("movies", d2_units)
                self.assertEqual(d2_units["movies"].unit_type, "dir")
                self.assertEqual(d2_units["series_dir"].unit_type, "dir")
                self.assertEqual(d2_units["series_dir"].size_bytes, 3579)
                self.assertEqual(d2_units["series_dir"].file_count, 2)

            # PELAGO_TEST_BRANCHES must win over PELAGO_TEST_AUTO_BRANCHES=1 when non-empty.
            override_br = str(base / "disk01" / "media")
            with mock.patch.dict(
                os.environ,
                {
                    "PELAGO_TEST_MODE": "1",
                    "PELAGO_TEST_AUTO_BRANCHES": "1",
                    "PELAGO_TEST_BRANCHES": f"{override_br}=RO",
                },
            ):
                snap_ovr = scan_pool_snapshot(pool_cfg, TestBackend(), vaults=[v_media])
                self.assertEqual(len(snap_ovr.vault_branches["media"]), 1)
                self.assertEqual(snap_ovr.vault_branches["media"][0].mode, "RO")


if __name__ == "__main__":
    unittest.main()
