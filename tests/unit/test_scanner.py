"""Unit tests for pelago.scanner."""

from __future__ import annotations

import os
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pelago.conf import resolve_vault_config
from pelago.models import (
    ColocateConfig,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    PoolConfig,
    SplitClass,
    StageSpec,
    StorageConfig,
    VaultConfig,
)
from pelago.scanner import (
    CONFLICT_DIR_NAME,
    branch_file_stats,
    branch_unit_exists,
    classify_path,
    classify_unit_for_relpath,
    compute_source_state_digest,
    compute_tree_digest,
    find_open_writers,
    has_open_writer,
    is_ignored_entry_name,
    scan_branch_units,
    scan_branch_units_cached,
    scan_files_in_root,
    scan_pool_snapshot,
    scan_unit_entries,
    unit_has_excluded_on_any_branch,
    unit_root_for_relpath,
)
from pelago.state_db import VaultStateDB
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


class TestReplicaVisibilityAndUnitEntries(unittest.TestCase):
    """Test 1.1.0 conflict ignore, include_excluded_dir_units, scan_unit_entries, and branch checks."""

    def test_conflict_dir_ignored_and_include_excluded_dir_units_repro(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base = root / "disks"
            d1 = base / "disk01" / "images"
            d2 = base / "disk02" / "images"
            (d1 / "Important").mkdir(parents=True)
            (d2 / "Important" / "2024").mkdir(parents=True)
            (d2 / "TmpOnly").mkdir(parents=True)
            (d2 / "FilterTmpOnly").mkdir(parents=True)
            for slot in ("01", "02"):
                (base / f"disk{slot}" / ".pelago-test-df").write_text(
                    "1000000 10000\n", encoding="utf-8"
                )

            # Reproduce 17:17:45 incident: disk01 has small clean Important; disk02 has larger Important + ~WRL1471.tmp
            (d1 / "Important" / "doc.docx").write_bytes(b"a" * 600)
            (d2 / "Important" / "big.jpg").write_bytes(b"b" * 1000)
            (d2 / "Important" / "2024" / "~WRL1471.tmp").write_bytes(b"t" * 128)
            # Zero-byte .tmp-only dir and include_glob-filtered .tmp-only dir
            (d2 / "TmpOnly" / "only.tmp").write_bytes(b"")
            (d2 / "FilterTmpOnly" / "only.tmp").write_bytes(b"t" * 64)

            # Conflict archive inside .pelago-conflicts must NEVER be scanned as vault payload
            self.assertEqual(CONFLICT_DIR_NAME, ".pelago-conflicts")
            self.assertTrue(is_ignored_entry_name(CONFLICT_DIR_NAME))
            conflict_file = d2 / CONFLICT_DIR_NAME / "20261124-120000" / "disk01" / "Important" / "old.docx"
            conflict_file.parent.mkdir(parents=True)
            conflict_file.write_bytes(b"conflict-payload")

            cfg = ColocateConfig(depth=1, exclude_glob=("*.tmp",))
            cfg_strict = ColocateConfig(depth=1, include_glob=("*.docx", "*.jpg"), exclude_glob=("*.tmp",))

            # Default scan_branch_units keeps REPLICATION<=1 exclusion behavior
            default_d2 = scan_branch_units(d2, cfg, disk_name="disk02")
            self.assertEqual(default_d2, [])

            # include_excluded_dir_units=True exposes Important, TmpOnly (0B .tmp), and FilterTmpOnly
            vis_d2 = {u.rel_path: u for u in scan_branch_units(d2, cfg, disk_name="disk02", include_excluded_dir_units=True)}
            self.assertEqual(set(vis_d2.keys()), {"Important", "TmpOnly", "FilterTmpOnly"})
            self.assertTrue(vis_d2["Important"].has_excluded)
            self.assertTrue(vis_d2["TmpOnly"].has_excluded)
            self.assertTrue(vis_d2["FilterTmpOnly"].has_excluded)
            self.assertNotIn(CONFLICT_DIR_NAME, vis_d2)

            vis_strict = {u.rel_path: u for u in scan_branch_units(d2, cfg_strict, disk_name="disk02", include_excluded_dir_units=True)}
            self.assertIn("Important", vis_strict)
            self.assertIn("FilterTmpOnly", vis_strict)
            self.assertTrue(vis_strict["FilterTmpOnly"].has_excluded)

            # scan_files_in_root and branch_file_stats must also ignore .pelago-conflicts
            scanned_files = scan_files_in_root(d2)
            self.assertFalse(any(CONFLICT_DIR_NAME in f.rel_path for f in scanned_files))
            f_cnt, _f_bytes = branch_file_stats(d2)
            self.assertEqual(f_cnt, 4)

            pool_cfg = PoolConfig(
                name="main",
                disk_mount_base=str(base),
                disk_label_prefix="p-",
                disks=(
                    DiskSpec(slot="01", device="/dev/fake1", state=DiskState.NORMAL),
                    DiskSpec(slot="02", device="/dev/fake2", state=DiskState.NORMAL),
                ),
            )
            v_rep1 = VaultConfig(
                name="images_r1",
                pool="main",
                mount=str(root / "mnt" / "r1"),
                branch_subdir="images",
                storage=StorageConfig(replication=1),
                colocate=cfg,
                pool_config=pool_cfg,
            )
            v_rep2 = VaultConfig(
                name="images_r2",
                pool="main",
                mount=str(root / "mnt" / "r2"),
                branch_subdir="images",
                storage=StorageConfig(replication=2),
                colocate=cfg,
                pool_config=pool_cfg,
            )

            with mock.patch.dict(os.environ, {"PELAGO_TEST_MODE": "1"}):
                backend = TestBackend()
                snap_r1 = scan_pool_snapshot(pool_cfg, backend, vaults=[v_rep1])
                self.assertEqual(snap_r1.branch_units[("images_r1", str(d2))], {})

                snap_r2 = scan_pool_snapshot(pool_cfg, backend, vaults=[v_rep2])
                d2_r2_units = snap_r2.branch_units[("images_r2", str(d2))]
                self.assertIn("Important", d2_r2_units)
                self.assertTrue(d2_r2_units["Important"].has_excluded)
                self.assertIn("TmpOnly", d2_r2_units)
                self.assertNotIn(CONFLICT_DIR_NAME, d2_r2_units)

                # Explicit override include_excluded_dir_units=False/True works symmetrically
                snap_r2_off = scan_pool_snapshot(
                    pool_cfg, backend, vaults=[v_rep2], include_excluded_dir_units=False
                )
                self.assertEqual(snap_r2_off.branch_units[("images_r2", str(d2))], {})
                snap_r1_on = scan_pool_snapshot(
                    pool_cfg, backend, vaults=[v_rep1], include_excluded_dir_units=True
                )
                self.assertIn("Important", snap_r1_on.branch_units[("images_r1", str(d2))])

                # SimulateOverlayBackend honors include_excluded_dir_units & ignores .pelago-conflicts
                sim = SimulateOverlayBackend(backend)
                sim.simulate_copy(
                    d2 / "Important" / "2024" / "~WRL1471.tmp",
                    d1 / "Important" / "~WRL99.tmp",
                    64,
                )
                sim.simulate_copy(
                    d2 / "Important" / "2024" / "~WRL1471.tmp",
                    d1 / "NewExcDir" / "part.tmp",
                    32,
                )
                sim.simulate_copy(
                    d1 / "Important" / "doc.docx",
                    d1 / CONFLICT_DIR_NAME / "20261124" / "disk02" / "leak.docx",
                    100,
                )
                sim_r1 = scan_pool_snapshot(pool_cfg, sim, vaults=[v_rep1])
                self.assertNotIn("Important", sim_r1.branch_units[("images_r1", str(d1))])
                self.assertNotIn("NewExcDir", sim_r1.branch_units[("images_r1", str(d1))])

                sim_r2 = scan_pool_snapshot(pool_cfg, sim, vaults=[v_rep2])
                d1_sim_units = sim_r2.branch_units[("images_r2", str(d1))]
                self.assertIn("Important", d1_sim_units)
                self.assertTrue(d1_sim_units["Important"].has_excluded)
                self.assertIn("NewExcDir", d1_sim_units)
                self.assertTrue(d1_sim_units["NewExcDir"].has_excluded)
                self.assertNotIn(CONFLICT_DIR_NAME, d1_sim_units)

    def test_scan_unit_entries_and_simulate_overlay(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            br = root / "disk01" / "images"
            unit = br / "Important"
            (unit / "sub").mkdir(parents=True)
            (unit / CONFLICT_DIR_NAME).mkdir()
            (unit / CONFLICT_DIR_NAME / "ignored.docx").write_bytes(b"ign")
            (unit / ".rebalance.tmp").write_bytes(b"ign")
            (unit / ".pelago-meta").write_text("meta", encoding="utf-8")
            (unit / "doc.docx").write_bytes(b"doc")
            (unit / "zero.txt").write_bytes(b"")
            (unit / ".DS_Store").write_bytes(b"dot")
            (unit / "sub" / "photo.jpg").write_bytes(b"jpg")
            (unit / "sub" / "~WRL1471.tmp").write_bytes(b"tmp")
            os.symlink("doc.docx", unit / "alias.lnk")
            os.symlink("missing", unit / "bad.tmp")

            cfg = ColocateConfig(depth=1, exclude_glob=("*.tmp",))

            # Keys relative to unit_path; rel_path relative to unit_path when branch_path omitted
            entries_unit = scan_unit_entries(unit, cfg)
            self.assertEqual(
                set(entries_unit.keys()),
                {"doc.docx", "zero.txt", ".DS_Store", "sub", "sub/photo.jpg", "sub/~WRL1471.tmp", "alias.lnk", "bad.tmp"},
            )
            self.assertEqual(entries_unit["sub/photo.jpg"].rel_path, "sub/photo.jpg")
            self.assertEqual(entries_unit["sub"].entry_type, "dir")
            self.assertFalse(entries_unit["doc.docx"].is_excluded)
            self.assertFalse(entries_unit["zero.txt"].is_excluded)
            self.assertFalse(entries_unit["alias.lnk"].is_excluded)
            self.assertEqual(entries_unit["alias.lnk"].symlink_target, "doc.docx")
            self.assertTrue(entries_unit["sub/~WRL1471.tmp"].is_excluded)
            self.assertTrue(entries_unit["bad.tmp"].is_excluded)
            self.assertTrue(entries_unit[".DS_Store"].is_excluded)

            # With branch_path provided, UnitEntryInfo.rel_path is relative to branch_path
            entries_br = scan_unit_entries(unit, cfg, unit_rel="Important", branch_path=str(br))
            self.assertEqual(entries_br["sub/~WRL1471.tmp"].rel_path, "Important/sub/~WRL1471.tmp")
            self.assertEqual(entries_br["doc.docx"].rel_path, "Important/doc.docx")

            # Single-file and single-symlink units use "." as dict key
            solo = br / "solo.jpg"
            solo.write_bytes(b"solo")
            solo_tmp = br / "solo.tmp"
            os.symlink("solo.jpg", solo_tmp)
            e_solo = scan_unit_entries(solo, cfg)
            self.assertEqual(list(e_solo.keys()), ["."])
            self.assertEqual(e_solo["."].rel_path, "")
            self.assertFalse(e_solo["."].is_excluded)

            e_solo_br = scan_unit_entries(solo_tmp, cfg, branch_path=str(br))
            self.assertEqual(list(e_solo_br.keys()), ["."])
            self.assertEqual(e_solo_br["."].entry_type, "symlink")
            self.assertEqual(e_solo_br["."].rel_path, "solo.tmp")
            self.assertTrue(e_solo_br["."].is_excluded)

            # SimulateOverlayBackend deletes real entry & adds virtual entries (incl. excluded)
            sim = SimulateOverlayBackend(TestBackend())
            sim.simulate_delete(unit / "doc.docx", 3)
            sim.simulate_copy(solo, unit / "vdir" / "added.jpg", 120)
            sim.simulate_copy(solo, unit / "vdir" / "wip.tmp", 16)
            sim.simulate_copy(solo, unit / CONFLICT_DIR_NAME / "leak.jpg", 99)

            e_sim = scan_unit_entries(unit, cfg, branch_path=str(br), backend=sim)
            self.assertNotIn("doc.docx", e_sim)
            self.assertIn("vdir", e_sim)
            self.assertEqual(e_sim["vdir"].entry_type, "dir")
            self.assertEqual(e_sim["vdir"].rel_path, "Important/vdir")
            self.assertFalse(e_sim["vdir/added.jpg"].is_excluded)
            self.assertEqual(e_sim["vdir/added.jpg"].size_bytes, 120)
            self.assertTrue(e_sim["vdir/wip.tmp"].is_excluded)
            self.assertFalse(any(CONFLICT_DIR_NAME in k for k in e_sim))

    def test_unit_has_excluded_on_any_branch_and_branch_unit_exists(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            b1 = root / "disk01" / "media"
            b2 = root / "disk02" / "media"
            b3 = root / "disk03" / "media"
            (b1 / "series" / "ShowA").mkdir(parents=True)
            (b2 / "series" / "ShowA").mkdir(parents=True)
            (b3 / "series" / "ShowA").mkdir(parents=True)
            (b1 / "series" / "Clean").mkdir(parents=True)
            (b2 / "series" / "Clean").mkdir(parents=True)

            (b1 / "series" / "ShowA" / "ep1.mkv").write_bytes(b"111")
            (b2 / "series" / "ShowA" / "ep2.mkv").write_bytes(b"222")
            (b3 / "series" / "ShowA" / "downloading.tmp").write_bytes(b"tmp")
            (b1 / "series" / "Clean" / "ep1.mkv").write_bytes(b"ok")
            (b2 / "series" / "Clean" / ".pelago-meta").write_text("m", encoding="utf-8")

            os.symlink("/nonexistent/target", b2 / "broken.lnk")
            cfg = ColocateConfig(depth=2, exclude_glob=("*.tmp",))

            self.assertTrue(branch_unit_exists(b3, "series/ShowA"))
            self.assertTrue(branch_unit_exists(b2, "broken.lnk"))
            self.assertFalse(branch_unit_exists(b1, "series/Missing"))

            self.assertTrue(
                unit_has_excluded_on_any_branch([str(b1), str(b2), str(b3)], "series/ShowA", cfg)
            )
            self.assertFalse(
                unit_has_excluded_on_any_branch([str(b1), str(b2), str(b3)], "series/Clean", cfg)
            )

            sim = SimulateOverlayBackend(TestBackend())
            self.assertTrue(branch_unit_exists(b3, "series/ShowA", backend=sim))
            sim.simulate_delete(b3 / "series" / "ShowA" / "downloading.tmp", 3)
            self.assertFalse(
                unit_has_excluded_on_any_branch(
                    [str(b1), str(b2), str(b3)], "series/ShowA", cfg, backend=sim
                )
            )
            sim.simulate_copy(b1 / "series" / "Clean" / "ep1.mkv", b2 / "series" / "Clean" / "part.tmp", 5)
            self.assertTrue(
                unit_has_excluded_on_any_branch(
                    [str(b1), str(b2)], "series/Clean", cfg, backend=sim
                )
            )
            sim.simulate_copy(b1 / "series" / "Clean" / "ep1.mkv", b2 / "VirtualUnit" / "f.mkv", 10)
            self.assertTrue(branch_unit_exists(b2, "VirtualUnit", backend=sim))


class TestDirCacheScanner(unittest.TestCase):
    """Test 1.2.0 dir_cache-assisted scanning, rolling full-walk, exactness, and snapshot wiring."""

    def test_cold_cache_hit_skips_scandir_and_surgical_dirty_rescan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_dir = root / "state"
            br = root / "disk01" / "media"
            (br / "series" / "ShowA" / "Season 1").mkdir(parents=True)
            (br / "series" / "ShowA" / "Season 2").mkdir(parents=True)
            (br / "series" / "ShowA" / "Season 3").mkdir(parents=True)
            (br / "series" / "ShowB" / "Season 1").mkdir(parents=True)

            (br / "series" / "ShowA" / "Season 1" / "ep1.mkv").write_bytes(b"a" * 100)
            (br / "series" / "ShowA" / "Season 2" / "ep2.mkv").write_bytes(b"b" * 200)
            (br / "series" / "ShowA" / "Season 3" / "ep3.mkv").write_bytes(b"c" * 300)
            (br / "series" / "ShowB" / "Season 1" / "ep1.mkv").write_bytes(b"d" * 400)

            cfg = ColocateConfig(depth=2, exclude_glob=("*.tmp",))
            real_scandir = os.scandir

            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as db:
                # (a) Cold scan populates dir_cache and returns exact units + all units dirty.
                scandir_paths_cold: list[str] = []

                def _spy_scandir(p: str | os.PathLike[str] = ".") -> object:
                    scandir_paths_cold.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_scandir):
                    units_cold, dirty_cold = scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", now_ts=1000.0
                    )

                expected = scan_branch_units(br, cfg, disk_name="disk01")
                self.assertEqual(units_cold, expected)
                self.assertEqual(dirty_cold, {"series/ShowA", "series/ShowB"})
                cached = db.get_dir_cache_for_branch(str(br))
                self.assertEqual(
                    set(cached.keys()),
                    {
                        ("series/ShowA", ""),
                        ("series/ShowA", "Season 1"),
                        ("series/ShowA", "Season 2"),
                        ("series/ShowA", "Season 3"),
                        ("series/ShowB", ""),
                        ("series/ShowB", "Season 1"),
                    },
                )
                self.assertEqual(cached[("series/ShowA", "Season 2")].total_bytes, 200)
                self.assertGreater(len(scandir_paths_cold), 6)

                # (b) Warm cache hit skips os.scandir inside all UNIT subdirs while preserving exact totals.
                scandir_paths_hit: list[str] = []

                def _spy_hit(p: str | os.PathLike[str] = ".") -> object:
                    scandir_paths_hit.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_hit):
                    units_hit, dirty_hit = scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", now_ts=1010.0
                    )

                self.assertEqual(units_hit, expected)
                self.assertEqual(dirty_hit, set())
                # Only SPAN routing dirs (branch root + series/) are scandir'd on cache hit.
                self.assertEqual(set(scandir_paths_hit), {str(br), str(br / "series")})

                # (c) Directory mtime/ctime change triggers surgical re-scan ONLY of dirty subdir.
                s2_dir = br / "series" / "ShowA" / "Season 2"
                new_file = s2_dir / "ep2b.mkv"
                new_file.write_bytes(b"e" * 50)
                s2_st = os.lstat(s2_dir)
                os.utime(s2_dir, ns=(s2_st.st_atime_ns, s2_st.st_mtime_ns + 1_000_000_000))

                scandir_paths_dirty: list[str] = []

                def _spy_dirty(p: str | os.PathLike[str] = ".") -> object:
                    scandir_paths_dirty.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_dirty):
                    units_dirty, dirty_rels = scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", now_ts=1020.0
                    )

                expected_after = scan_branch_units(br, cfg, disk_name="disk01")
                self.assertEqual(units_dirty, expected_after)
                self.assertEqual(dirty_rels, {"series/ShowA"})
                # Only SPAN dirs + Season 2 were scanned; ShowA root, Season 1, Season 3, ShowB all skipped.
                self.assertEqual(
                    set(scandir_paths_dirty),
                    {str(br), str(br / "series"), str(s2_dir)},
                )
                self.assertEqual(
                    db.get_dir_cache_for_branch(str(br))[("series/ShowA", "Season 2")].total_bytes,
                    250,
                )

                # Adding a brand new nested subdir scans only dirty parent + new subdir; siblings skipped.
                new_sub = s2_dir / "Extras" / "Behind"
                new_sub.mkdir(parents=True)
                (new_sub / "clip.mkv").write_bytes(b"f" * 75)
                s2_st2 = os.lstat(s2_dir)
                os.utime(s2_dir, ns=(s2_st2.st_atime_ns, s2_st2.st_mtime_ns + 1_000_000_000))

                scandir_paths_new_sub: list[str] = []

                def _spy_new_sub(p: str | os.PathLike[str] = ".") -> object:
                    scandir_paths_new_sub.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_new_sub):
                    units_sub, dirty_sub = scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", now_ts=1030.0
                    )

                self.assertEqual(units_sub, scan_branch_units(br, cfg, disk_name="disk01"))
                self.assertEqual(dirty_sub, {"series/ShowA"})
                self.assertEqual(
                    set(scandir_paths_new_sub),
                    {str(br), str(br / "series"), str(s2_dir), str(s2_dir / "Extras"), str(new_sub)},
                )

                # (e) full_scan=True walks every dir and marks all existing units dirty.
                scandir_paths_full: list[str] = []

                def _spy_full(p: str | os.PathLike[str] = ".") -> object:
                    scandir_paths_full.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_full):
                    units_full, dirty_full = scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", full_scan=True, now_ts=1040.0
                    )

                self.assertEqual(units_full, units_sub)
                self.assertEqual(dirty_full, {"series/ShowA", "series/ShowB"})
                self.assertIn(str(br / "series" / "ShowB" / "Season 1"), scandir_paths_full)
                self.assertEqual(
                    db.get_dir_cache_for_branch(str(br))[("series/ShowB", "Season 1")].last_full_scan_at,
                    1040.0,
                )

    def test_rolling_full_walk_catches_inplace_edit_without_dir_mtime_change(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_dir = root / "state"
            br = root / "disk01" / "media"
            for idx in range(5):
                u = br / f"unit_{idx:02d}"
                u.mkdir(parents=True)
                (u / "file.bin").write_bytes(b"x" * 100)

            cfg = ColocateConfig(depth=1)
            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as db:
                units_init, _ = scan_branch_units_cached(
                    br, cfg, db=db, disk_name="disk01", full_scan_interval_seconds=1500, now_ts=1000.0
                )
                self.assertEqual(len(units_init), 5)

                # In-place file modification (overwrite + extend) preserves parent dir mtime & ctime.
                target_dir = br / "unit_04"
                target_file = target_dir / "file.bin"
                dir_st_before = os.lstat(target_dir)
                with open(target_file, "r+b") as fh:
                    fh.seek(0)
                    fh.write(b"y" * 250)
                f_st = os.lstat(target_file)
                os.utime(target_file, ns=(f_st.st_atime_ns, f_st.st_mtime_ns + 5_000_000_000))
                dir_st_after = os.lstat(target_dir)
                self.assertEqual(dir_st_before.st_mtime_ns, dir_st_after.st_mtime_ns)
                self.assertEqual(dir_st_before.st_ctime_ns, dir_st_after.st_ctime_ns)

                # Fast pass immediately after (delta 10s < due_step 300s) does NOT trigger rolling check yet.
                units_fast, dirty_fast = scan_branch_units_cached(
                    br, cfg, db=db, disk_name="disk01", full_scan_interval_seconds=1500, now_ts=1010.0
                )
                self.assertEqual(dirty_fast, set())
                self.assertEqual(next(u for u in units_fast if u.rel_path == "unit_04").size_bytes, 100)

                # Rolling passes across 1500s smoothly catch unit_04 without marking untouched units dirty.
                caught = False
                for step_ts in (1300.0, 1600.0, 1900.0, 2200.0, 2500.0):
                    units_step, dirty_step = scan_branch_units_cached(
                        br,
                        cfg,
                        db=db,
                        disk_name="disk01",
                        full_scan_interval_seconds=1500,
                        now_ts=step_ts,
                    )
                    if "unit_04" in dirty_step:
                        caught = True
                        self.assertEqual(dirty_step, {"unit_04"})
                        self.assertEqual(
                            next(u for u in units_step if u.rel_path == "unit_04").size_bytes,
                            250,
                        )
                    else:
                        self.assertEqual(dirty_step, set())
                self.assertTrue(caught)
                self.assertEqual(
                    scan_branch_units_cached(
                        br, cfg, db=db, disk_name="disk01", full_scan_interval_seconds=1500, now_ts=2510.0
                    )[0],
                    scan_branch_units(br, cfg, disk_name="disk01"),
                )

                # full_scan_interval_seconds=0 forces full-walk verification immediately while only marking actual edits dirty.
                with open(br / "unit_01" / "file.bin", "r+b") as fh:
                    fh.write(b"z" * 180)
                u_zero, d_zero = scan_branch_units_cached(
                    br, cfg, db=db, disk_name="disk01", full_scan_interval_seconds=0, now_ts=2511.0
                )
                self.assertEqual(d_zero, {"unit_01"})
                self.assertEqual(next(u for u in u_zero if u.rel_path == "unit_01").size_bytes, 180)

    def test_exactness_across_depths_rules_globs_symlinks_deletions_and_surrogates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_dir = root / "state"
            br = root / "disk01" / "vault"

            # Populate rich tree covering loose files, nested units, excluded/empty/symlink-only dirs,
            # FILE_LEVEL rule subtree, and PEP 383 surrogateescape names.
            raw_name = os.fsdecode(b"raw_\xff\xfe.mkv")
            (br / "movies" / "Avatar").mkdir(parents=True)
            (br / "movies" / "Avatar" / "Avatar.mkv").write_bytes(b"m" * 512)
            (br / "movies" / "Avatar" / "notes.txt").write_bytes(b"txt")
            (br / "movies" / "OnlyTxt").mkdir(parents=True)
            (br / "movies" / "OnlyTxt" / "readme.txt").write_bytes(b"readme")
            (br / "movies" / "TmpOnly").mkdir(parents=True)
            (br / "movies" / "TmpOnly" / "part.tmp").write_bytes(b"")
            (br / "movies" / "SymOnly").mkdir(parents=True)
            os.symlink("missing", br / "movies" / "SymOnly" / "alias.lnk")
            (br / "movies" / "EmptyIgnored").mkdir(parents=True)
            (br / "movies" / "EmptyIgnored" / ".pelago-meta").write_text("m", encoding="utf-8")
            (br / "series" / "ShowA" / "S1").mkdir(parents=True)
            with open(os.path.join(os.fspath(br / "series" / "ShowA" / "S1"), raw_name), "wb") as fh:
                fh.write(b"raw" * 10)
            (br / "series" / "loose_ep.mkv").write_bytes(b"l" * 88)
            (br / "series" / "Daily" / "clips" / "2026").mkdir(parents=True)
            (br / "series" / "Daily" / "clips" / "2026" / "c1.mp4").write_bytes(b"c" * 64)
            (br / "series" / "Daily" / "clips" / "2026" / "zero.mp4").write_bytes(b"")
            (br / "root_loose.mkv").write_bytes(b"r" * 44)
            (br / ".pelago-conflicts" / "x").mkdir(parents=True)
            (br / ".pelago-conflicts" / "x" / "old.mkv").write_bytes(b"ign")

            configs = [
                ("d0", ColocateConfig(depth=0, exclude_glob=("*.tmp",))),
                ("d1", ColocateConfig(depth=1, exclude_glob=("*.tmp",))),
                (
                    "rules",
                    ColocateConfig(
                        depth=2,
                        rules=(
                            ("movies", 2),
                            ("series", 2),
                            ("series/Daily/clips", 0),
                        ),
                        exclude_glob=("*.tmp",),
                    ),
                ),
                (
                    "inc",
                    ColocateConfig(
                        depth=2,
                        rules=(("movies", 2), ("series", 2)),
                        include_glob=("*.mkv", "*.mp4"),
                        exclude_glob=("*.tmp",),
                    ),
                ),
            ]

            for label, cfg in configs:
                for inc_exc in (False, True):
                    with VaultStateDB(f"v_{label}_{inc_exc}", state_dir=state_dir, auto_import=False) as db:
                        expected = scan_branch_units(
                            br, cfg, disk_name="disk01", include_excluded_dir_units=inc_exc
                        )
                        cold_u, _ = scan_branch_units_cached(
                            br,
                            cfg,
                            db=db,
                            disk_name="disk01",
                            include_excluded_dir_units=inc_exc,
                            now_ts=1000.0,
                        )
                        self.assertEqual(cold_u, expected, f"cold mismatch {label} inc_exc={inc_exc}")

                        hit_u, hit_dirty = scan_branch_units_cached(
                            br,
                            cfg,
                            db=db,
                            disk_name="disk01",
                            include_excluded_dir_units=inc_exc,
                            now_ts=1005.0,
                        )
                        self.assertEqual(hit_u, expected, f"hit mismatch {label} inc_exc={inc_exc}")
                        self.assertEqual(hit_dirty, set(), f"unexpected dirty {label} inc_exc={inc_exc}")

            # Verify depth=0 cache hit skips all os.scandir calls and catches in-place edit via rolling walk.
            d0_cfg = ColocateConfig(depth=0, exclude_glob=("*.tmp",))
            real_scandir = os.scandir
            with VaultStateDB("d0_roll", state_dir=state_dir, auto_import=False) as db0:
                u0, _ = scan_branch_units_cached(
                    br, d0_cfg, db=db0, disk_name="disk01", full_scan_interval_seconds=600, now_ts=1000.0
                )
                self.assertEqual(u0, scan_branch_units(br, d0_cfg, disk_name="disk01"))

                scandir_d0: list[str] = []

                def _spy_d0(p: str | os.PathLike[str] = ".") -> object:
                    scandir_d0.append(os.fspath(p))
                    return real_scandir(p)

                with mock.patch("pelago.scanner.os.scandir", side_effect=_spy_d0):
                    u0_hit, dirty0_hit = scan_branch_units_cached(
                        br, d0_cfg, db=db0, disk_name="disk01", full_scan_interval_seconds=600, now_ts=1005.0
                    )
                self.assertEqual(u0_hit, u0)
                self.assertEqual(dirty0_hit, set())
                self.assertEqual(scandir_d0, [])

                # Edit clip in-place without changing its parent dir mtime -> rolling catches within 600s.
                clip = br / "series" / "Daily" / "clips" / "2026" / "c1.mp4"
                with open(clip, "r+b") as fh:
                    fh.write(b"Z" * 128)
                u0_roll, dirty0_roll = scan_branch_units_cached(
                    br, d0_cfg, db=db0, disk_name="disk01", full_scan_interval_seconds=600, now_ts=1600.0
                )
                self.assertIn("series/Daily/clips/2026/c1.mp4", dirty0_roll)
                self.assertEqual(u0_roll, scan_branch_units(br, d0_cfg, disk_name="disk01"))

            # Verify deletions, dir->symlink replacement, and type swaps update dir_cache cleanly.
            rules_cfg = configs[2][1]
            with VaultStateDB("mut", state_dir=state_dir, auto_import=False) as dbm:
                scan_branch_units_cached(br, rules_cfg, db=dbm, disk_name="disk01", now_ts=1000.0)
                # Delete a unit, replace a subdir inside ShowA with a symlink to outside, delete loose file.
                shutil.rmtree(br / "movies" / "Avatar")
                s1 = br / "series" / "ShowA" / "S1"
                outside = root / "outside_target"
                outside.mkdir()
                (outside / "leak.mkv").write_bytes(b"leak" * 50)
                shutil.rmtree(s1)
                os.symlink(outside, s1)
                (br / "root_loose.mkv").unlink()

                u_mut, d_mut = scan_branch_units_cached(
                    br, rules_cfg, db=dbm, disk_name="disk01", now_ts=1010.0
                )
                self.assertEqual(u_mut, scan_branch_units(br, rules_cfg, disk_name="disk01"))
                self.assertEqual(d_mut, {"movies/Avatar", "series/ShowA", "root_loose.mkv"})
                c_map = dbm.get_dir_cache_for_branch(str(br))
                self.assertFalse(any(u == "movies/Avatar" for u, _ in c_map))
                self.assertNotIn(("series/ShowA", "S1"), c_map)
                self.assertNotIn(("root_loose.mkv", "."), c_map)

    def test_scan_pool_snapshot_wiring_plots_disabled_readonly_simulate_and_db_errors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base = root / "disks"
            state_dir = root / "state"
            for slot in ("01", "02"):
                (base / f"disk{slot}" / "media" / "movies" / "Avatar").mkdir(parents=True)
                (base / f"disk{slot}" / "plots").mkdir(parents=True)
                (base / f"disk{slot}" / ".pelago-test-df").write_text(
                    "1000000 100000\n", encoding="utf-8"
                )
            (base / "disk01" / "media" / "movies" / "Avatar" / "a.mkv").write_bytes(b"a" * 1000)
            (base / "disk02" / "media" / "movies" / "Avatar" / "b.mkv").write_bytes(b"b" * 2000)
            (base / "disk01" / "plots" / "p1.plot").write_bytes(b"p" * 4000)

            stage_dir = root / "stage" / "media"
            stage_dir.mkdir(parents=True)
            (root / "stage" / ".pelago-test-df").write_text("500000 50000\n", encoding="utf-8")
            (stage_dir / "staged.mkv").write_bytes(b"s" * 500)

            pool_cfg = PoolConfig(
                name="main",
                disk_mount_base=str(base),
                disk_label_prefix="p-",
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
                colocate=ColocateConfig(depth=2),
                integrity=IntegrityConfig(full_scan_interval_seconds=86400),
                resolved_staging=(StageSpec(path=str(stage_dir), root_path=str(root / "stage")),),
                pool_config=pool_cfg,
            )
            v_plots = VaultConfig(
                name="plots",
                pool="main",
                mount=str(root / "mnt" / "plots"),
                branch_subdir="plots",
                storage=StorageConfig(replication=-1),
                colocate=ColocateConfig(depth=0, include_glob=("*.plot",)),
                pool_config=pool_cfg,
            )

            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "PELAGO_TEST_MODE": "1",
                        "PELAGO_TEST_AUTO_BRANCHES": "1",
                        "PELAGO_TEST_NOW": "2000",
                    },
                ),
                VaultStateDB("media", state_dir=state_dir, auto_import=False) as db_media,
                VaultStateDB("plots", state_dir=state_dir, auto_import=False) as db_plots,
            ):
                backend = TestBackend()
                # Cold snapshot populates dir_cache for media only; plots (replication=-1) stays 0 rows.
                snap1 = scan_pool_snapshot(
                    pool_cfg,
                    backend,
                    vaults=[v_media, v_plots],
                    dir_cache_dbs={"media": db_media, "plots": db_plots},
                )
                self.assertEqual(snap1.dir_cache_used, {"media"})
                self.assertEqual(snap1.dirty_unit_rels["media"], {"movies/Avatar"})
                self.assertNotIn("plots", snap1.dirty_unit_rels)
                self.assertEqual(db_plots.count_dir_cache_rows(), 0)
                self.assertGreater(db_media.count_dir_cache_rows(), 0)
                # Staging branch must not be cached in dir_cache.
                self.assertEqual(db_media.get_dir_cache_for_branch(str(stage_dir)), {})

                # Second snapshot is a clean cache hit with empty dirty_unit_rels["media"].
                snap2 = scan_pool_snapshot(
                    pool_cfg,
                    backend,
                    vaults=[v_media, v_plots],
                    dir_cache_dbs={"media": db_media, "plots": db_plots},
                )
                self.assertEqual(snap2.dir_cache_used, {"media"})
                self.assertEqual(snap2.dirty_unit_rels["media"], set())

                # full_scan=True marks units dirty cleanly.
                snap_full = scan_pool_snapshot(
                    pool_cfg,
                    backend,
                    vaults=[v_media, v_plots],
                    dir_cache_dbs={"media": db_media, "plots": db_plots},
                    full_scan=True,
                )
                self.assertEqual(snap_full.dirty_unit_rels["media"], {"movies/Avatar"})

                # Readonly DB skips writes cleanly and still uses cached data.
                with VaultStateDB("media", state_dir=state_dir, readonly=True) as ro_media:
                    snap_ro = scan_pool_snapshot(
                        pool_cfg,
                        backend,
                        vaults=[v_media],
                        dir_cache_dbs={"media": ro_media},
                    )
                    self.assertEqual(snap_ro.dir_cache_used, {"media"})
                    self.assertEqual(snap_ro.dirty_unit_rels["media"], set())

                # SimulateOverlayBackend never writes to dir_cache and preserves _filter_units_for_simulate.
                sim = SimulateOverlayBackend(backend)
                sim.simulate_copy(
                    base / "disk01" / "media" / "movies" / "Avatar" / "a.mkv",
                    base / "disk02" / "media" / "movies" / "NewSim" / "n.mkv",
                    777,
                )
                rows_before = db_media.count_dir_cache_rows()
                with mock.patch.object(
                    db_media, "upsert_dir_cache_batch", side_effect=AssertionError("must not write")
                ):
                    snap_sim = scan_pool_snapshot(
                        pool_cfg,
                        sim,
                        vaults=[v_media],
                        dir_cache_dbs={"media": db_media},
                    )
                self.assertEqual(db_media.count_dir_cache_rows(), rows_before)
                d2_units = snap_sim.branch_units[("media", str(base / "disk02" / "media"))]
                self.assertIn("movies/NewSim", d2_units)
                self.assertEqual(d2_units["movies/NewSim"].size_bytes, 777)
                self.assertIn("movies/NewSim", snap_sim.dirty_unit_rels["media"])

                # sqlite3.DatabaseError falls back cleanly without crashing scanning helpers.
                with mock.patch.object(
                    db_media,
                    "get_dir_cache_for_branch",
                    side_effect=sqlite3.DatabaseError("corrupt page"),
                ):
                    u_err, d_err = scan_branch_units_cached(
                        base / "disk01" / "media", v_media.colocate, db=db_media, disk_name="disk01"
                    )
                    self.assertEqual(
                        u_err,
                        scan_branch_units(base / "disk01" / "media", v_media.colocate, disk_name="disk01"),
                    )
                    self.assertEqual(d_err, {"movies/Avatar"})

                    snap_err = scan_pool_snapshot(
                        pool_cfg,
                        backend,
                        vaults=[v_media, v_plots],
                        dir_cache_dbs={"media": db_media, "plots": db_plots},
                    )
                    self.assertNotIn("media", snap_err.dir_cache_used)
                    self.assertIn(("media", str(base / "disk01" / "media")), snap_err.branch_units)

    def test_scan_pool_snapshot_normalizes_unmanaged_custom_mount_disk_name(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base = root / "disks"
            ext_mnt = root / "external" / "btrfs_drive"
            (base / "disk01" / "media" / "Movies").mkdir(parents=True)
            (ext_mnt / "media" / "Shows").mkdir(parents=True)
            (base / "disk01" / "media" / "Movies" / "m.mkv").write_bytes(b"a" * 128)
            (ext_mnt / "media" / "Shows" / "s.mkv").write_bytes(b"b" * 256)

            pool_cfg = PoolConfig(
                name="mix",
                disk_mount_base=str(base),
                disk_label_prefix="pelago-mix-",
                disks=(
                    DiskSpec(slot="01", device="d1", managed=True),
                    DiskSpec(slot="02", managed=False, mount_path=str(ext_mnt)),
                ),
            )
            v_media = resolve_vault_config(
                VaultConfig(
                    name="media",
                    pool="mix",
                    mount=str(root / "mnt" / "media"),
                    branch_subdir="media",
                ),
                pool_cfg=pool_cfg,
                check_siblings=False,
            )
            backend = TestBackend()
            snap = scan_pool_snapshot(pool_cfg, backend, vaults=[v_media])
            branches = {br.disk_name: br for br in snap.vault_branches["media"]}
            self.assertIn("disk01", branches)
            self.assertIn("disk02", branches)
            self.assertEqual(branches["disk02"].disk_root, str(ext_mnt))
            self.assertEqual(branches["disk02"].slot, "02")
            u2 = snap.branch_units[("media", str(ext_mnt / "media"))]["Shows"]
            self.assertEqual(u2.disk_name, "disk02")


if __name__ == "__main__":
    unittest.main()
