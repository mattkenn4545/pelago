"""Unit tests for pelago.__init__, pelago.models, and pelago.sys_ops."""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
import subprocess
import tempfile
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path
from unittest import mock

import pelago
from pelago.models import (
    GIB,
    KIB,
    MIB,
    PIB,
    TIB,
    ActiveTransfer,
    BalanceStrategy,
    BranchInfo,
    CacheMode,
    ColocateConfig,
    DiskSpec,
    DiskState,
    FileInfo,
    FsStats,
    MigrationSource,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    MountEntry,
    PoolConfig,
    PoolSnapshot,
    ReapEvent,
    RebalanceConfig,
    RebalanceScope,
    ReplicaConflict,
    ReplicaManifestEntry,
    ScrubIssue,
    ScrubReport,
    SeedSpec,
    SplitClass,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TransferJob,
    TransferKind,
    TransferResult,
    TriState,
    UnitEntryInfo,
    UnitInfo,
    VaultConfig,
    format_bytes,
    format_duration,
    format_human_bytes,
    parse_duration,
    parse_size,
    validate_name,
)
from pelago.sys_ops import (
    RENAME_EXCHANGE,
    RENAME_NOREPLACE,
    FileLock,
    PrivilegeManager,
    RealLinuxBackend,
    SimulateOverlayBackend,
    SystemBackend,
    TestBackend,
    find_mount_for_path,
    fs_key,
    get_backend,
    getxattr,
    is_non_posix_fs,
    list_mounts,
    listxattr,
    make_disk_busy_yield_cb,
    mirror_lock_path,
    parse_mountinfo,
    pool_lock_path,
    probe_rdlock_lease,
    read_disk_in_flight,
    removexattr,
    renameat2,
    resolve_backing_block_dev,
    safe_display,
    set_io_priority_idle,
    setxattr,
    statvfs_info,
    systemd_escape_mount,
    vault_lock_path,
)


class TestFhsPaths(unittest.TestCase):
    """Test dynamic FHS path resolution and environment overrides."""

    def test_version_and_defaults(self) -> None:
        self.assertEqual(pelago.__version__, "1.2.0")
        env_keys = (
            "PELAGO_CONF_DIR",
            "PELAGO_POOL_DIR",
            "PELAGO_SHARE_DIR",
            "PELAGO_STATE_DIR",
            "PELAGO_LOG_DIR",
            "PELAGO_LOCK_DIR",
        )
        clean_env = {k: v for k, v in os.environ.items() if k not in env_keys}
        with mock.patch.dict(os.environ, clean_env, clear=True):
            self.assertEqual(pelago.get_conf_dir(), Path("/etc/pelago/vaults.d"))
            self.assertEqual(pelago.get_pool_dir(), Path("/etc/pelago/pools.d"))
            self.assertEqual(pelago.get_state_dir(), Path("/var/lib/pelago"))
            self.assertEqual(pelago.get_log_dir(), Path("/var/log/pelago"))
            self.assertEqual(pelago.get_lock_dir(), Path("/run/lock/pelago"))
            expected_share = Path(__file__).resolve().parent.parent.parent / "share"
            self.assertEqual(pelago.get_share_dir(), expected_share)

    def test_dynamic_overrides_and_state_dir_derivation(self) -> None:
        with mock.patch.dict(
            os.environ,
            {
                "PELAGO_CONF_DIR": "/tmp/custom-conf",
                "PELAGO_POOL_DIR": "/tmp/custom-pool",
                "PELAGO_SHARE_DIR": "/tmp/custom-share",
                "PELAGO_STATE_DIR": "/tmp/custom-state",
                "PELAGO_LOG_DIR": "",
                "PELAGO_LOCK_DIR": "",
            },
        ):
            self.assertEqual(pelago.get_conf_dir(), Path("/tmp/custom-conf"))
            self.assertEqual(pelago.get_pool_dir(), Path("/tmp/custom-pool"))
            self.assertEqual(pelago.get_share_dir(), Path("/tmp/custom-share"))
            self.assertEqual(pelago.get_state_dir(), Path("/tmp/custom-state"))
            self.assertEqual(pelago.get_log_dir(), Path("/tmp/custom-state/log"))
            self.assertEqual(pelago.get_lock_dir(), Path("/tmp/custom-state/lock"))

        with mock.patch.dict(
            os.environ,
            {
                "PELAGO_STATE_DIR": "/tmp/custom-state",
                "PELAGO_LOG_DIR": "/tmp/explicit-log",
                "PELAGO_LOCK_DIR": "/tmp/explicit-lock",
            },
        ):
            self.assertEqual(pelago.get_log_dir(), Path("/tmp/explicit-log"))
            self.assertEqual(pelago.get_lock_dir(), Path("/tmp/explicit-lock"))


class TestModelsAndParsers(unittest.TestCase):
    """Test 0.5.5-compatible parsers, formatters, validators, and domain models."""

    def test_parse_size(self) -> None:
        self.assertEqual(parse_size(0), 0)
        self.assertEqual(parse_size(4096), 4096)
        self.assertEqual(parse_size("512"), 512)
        self.assertEqual(parse_size("512B"), 512)
        self.assertEqual(parse_size(" 10 k "), 10 * KIB)
        self.assertEqual(parse_size("2KiB"), 2 * KIB)
        self.assertEqual(parse_size("5M"), 5 * MIB)
        self.assertEqual(parse_size("5MiB"), 5 * MIB)
        self.assertEqual(parse_size("20G"), 20 * GIB)
        self.assertEqual(parse_size("3TiB"), 3 * TIB)
        self.assertEqual(parse_size("1PB"), 1 * PIB)

        for bad_val in ("", "   ", "-1G", "1.5G", "abc", "10XB"):
            with self.assertRaises(ValueError):
                parse_size(bad_val)
        with self.assertRaises(ValueError):
            parse_size(-1)
        with self.assertRaises(TypeError):
            parse_size(True)

    def test_format_bytes_and_human_bytes(self) -> None:
        self.assertEqual(format_bytes(0), "0.00 MiB")
        self.assertEqual(format_bytes(50 * MIB), "50.00 MiB")
        self.assertEqual(format_bytes(GIB - 1), "1024.00 MiB")
        self.assertEqual(format_bytes(GIB), "1.00 GiB")
        self.assertEqual(format_bytes(-2 * GIB), "-2.00 GiB")

        self.assertEqual(format_human_bytes(512), "512 B")
        self.assertEqual(format_human_bytes(1536), "1.50 KiB")
        self.assertEqual(format_human_bytes(5 * MIB), "5.00 MiB")
        self.assertEqual(format_human_bytes(2 * GIB), "2.00 GiB")
        self.assertEqual(format_human_bytes(3 * TIB), "3.00 TiB")

    def test_parse_and_format_duration(self) -> None:
        self.assertEqual(parse_duration(0), 0)
        self.assertEqual(parse_duration("0"), 0)
        self.assertEqual(parse_duration(" 45 s "), 45)
        self.assertEqual(parse_duration("15m"), 900)
        self.assertEqual(parse_duration("2H"), 7200)
        self.assertEqual(parse_duration("7d"), 7 * 86400)

        for bad_val in ("", "off", "-5m", "1.5h", "1w"):
            with self.assertRaises(ValueError):
                parse_duration(bad_val)
        with self.assertRaises(ValueError):
            parse_duration(-1)
        with self.assertRaises(TypeError):
            parse_duration(False)

        self.assertEqual(format_duration(-5), "0s")
        self.assertEqual(format_duration(59), "59s")
        self.assertEqual(format_duration(60), "1m")
        self.assertEqual(format_duration(65), "1m05s")
        self.assertEqual(format_duration(3600), "1h")
        self.assertEqual(format_duration(3660), "1h01m")
        self.assertEqual(format_duration(86400), "1d")
        self.assertEqual(format_duration(90000), "1d01h")

    def test_validate_name_and_enums(self) -> None:
        for ok in ("media", "pool_01", "chia-plots", "A1"):
            validate_name(ok)
        for bad in ("", "a/b", "my vault", "bad.name", "foo\n"):
            with self.assertRaises(ValueError):
                validate_name(bad)

        self.assertEqual(DiskState.NORMAL, "normal")
        self.assertEqual(BalanceStrategy.EQUAL_USED_PCT, "equal-used-pct")
        self.assertEqual(CacheMode.AUTO_FULL, "auto-full")
        self.assertEqual(RebalanceScope.YIELD, "yield")
        self.assertEqual(MirrorMode.ARCHIVE, "archive")
        self.assertEqual(SplitClass.FILE_LEVEL, "file")
        self.assertEqual(TransferKind.STAGE_BACKFILL, "stage-backfill")
        self.assertEqual(TransferKind.SCRUB_HEAL, "scrub-heal")
        self.assertEqual(TransferKind.CONFLICT_ARCHIVE, "conflict-archive")
        self.assertEqual(TriState.parse("auto"), TriState.AUTO)
        self.assertEqual(TriState.parse(1), TriState.TRUE)
        self.assertEqual(TriState.parse("0"), TriState.FALSE)
        self.assertEqual(TriState.parse(True), TriState.TRUE)
        with self.assertRaises(ValueError):
            TriState.parse("maybe")

    def test_vault_config_and_pool_snapshot_updates(self) -> None:
        cfg = VaultConfig(
            name="media",
            pool="main",
            storage=StorageConfig(min_free_gib=50, replication=1),
            colocate=ColocateConfig(depth=2, rules=(("series", 2),)),
            rebalance=RebalanceConfig(threshold_gib=100),
            staging=StagingConfig(paths=(StageSpec(path="/mnt/stage"),)),
            mirrors=MirrorsConfig(
                seeds=(SeedSpec(path="/mnt/seed"),),
                paths=(MirrorSpec(path="/mnt/usb"),),
            ),
            disks=(DiskSpec(slot="01", device="/dev/disk/by-id/fake"),),
            migration_sources=(MigrationSource(path="/old/media", streams=2),),
            pool_config=PoolConfig(
                name="main",
                disk_mount_base="/mnt/main-disks",
                disk_label_prefix="pelago-main-",
            ),
        )
        self.assertEqual(cfg.effective_min_free_bytes, 50 * GIB)
        self.assertEqual(cfg.effective_threshold_bytes, 100 * GIB)
        self.assertEqual(cfg.effective_hysteresis_bytes, 10 * GIB)
        self.assertTrue(cfg.warm_retention_active)
        self.assertEqual(cfg.colocate.rules_dict, {"series": 2})

        small_thresh = VaultConfig(
            name="plots",
            rebalance=RebalanceConfig(threshold_bytes=20 * MIB),
            storage=StorageConfig(replication=-1),
        )
        self.assertEqual(small_thresh.effective_hysteresis_bytes, 2 * MIB)
        self.assertFalse(small_thresh.warm_retention_active)

        snap = PoolSnapshot(
            pool_name="main",
            captured_at=1000.0,
            disk_stats={
                "/mnt/d1": FsStats(1000, 400, 400, "ext4"),
                "/mnt/d2": FsStats(1000, 900, 900, "ext4"),
            },
            vault_branches={
                "media": [
                    BranchInfo(
                        path="/mnt/d1/media",
                        disk_root="/mnt/d1",
                        disk_name="disk01",
                        total_bytes=1000,
                        avail_bytes=400,
                        free_bytes=400,
                        vault_file_bytes=300,
                        vault_file_count=2,
                    ),
                    BranchInfo(
                        path="/mnt/d2/media",
                        disk_root="/mnt/d2",
                        disk_name="disk02",
                        total_bytes=1000,
                        avail_bytes=900,
                        free_bytes=900,
                        vault_file_bytes=0,
                        vault_file_count=0,
                    ),
                ],
                "plots": [
                    BranchInfo(
                        path="/mnt/d1/plots",
                        disk_root="/mnt/d1",
                        disk_name="disk01",
                        total_bytes=1000,
                        avail_bytes=400,
                        free_bytes=400,
                        vault_file_bytes=200,
                        vault_file_count=1,
                    ),
                ],
            },
            branch_units={
                ("media", "/mnt/d1/media"): {
                    "series/ShowA": UnitInfo(
                        unit_type="dir",
                        rel_path="series/ShowA",
                        size_bytes=250,
                        file_count=2,
                        branch_path="/mnt/d1/media",
                        disk_name="disk01",
                    )
                },
                ("plots", "/mnt/d1/plots"): {
                    "p1.plot": UnitInfo(
                        unit_type="file",
                        rel_path="p1.plot",
                        size_bytes=200,
                        file_count=1,
                        branch_path="/mnt/d1/plots",
                        disk_name="disk01",
                    )
                },
            },
            reapable_by_disk={"/mnt/d1": 200},
        )
        cloned = snap.clone()
        unit = snap.branch_units[("media", "/mnt/d1/media")]["series/ShowA"]
        snap.apply_move("media", "/mnt/d1/media", "/mnt/d2/media", unit, "/mnt/d1", "/mnt/d2")
        self.assertEqual(snap.disk_stats["/mnt/d1"].avail_bytes, 650)
        self.assertEqual(snap.disk_stats["/mnt/d2"].avail_bytes, 650)
        # Sibling vault branch avail_bytes on /mnt/d1 must also update cleanly.
        self.assertEqual(snap.vault_branches["plots"][0].avail_bytes, 650)
        self.assertEqual(snap.vault_branches["media"][0].vault_file_bytes, 50)
        self.assertEqual(snap.vault_branches["media"][1].vault_file_bytes, 250)
        # Cloned snapshot stays isolated.
        self.assertEqual(cloned.disk_stats["/mnt/d1"].avail_bytes, 400)

        snap.apply_reap("plots", "/mnt/d1/plots", "p1.plot", 200, "/mnt/d1")
        self.assertEqual(snap.disk_stats["/mnt/d1"].avail_bytes, 850)
        self.assertEqual(snap.reapable_by_disk["/mnt/d1"], 0)

        # Smoke-instantiate transport/state dataclasses to ensure signatures stay sound.
        _ = FileInfo(rel_path="a.mkv", size_bytes=10, mtime_ns=123)
        job = TransferJob(
            job_id="j1",
            kind=TransferKind.EQUALIZE,
            vault="media",
            src_path="/a",
            dst_path="/b",
            rel_path="a",
            unit_type="file",
            size_bytes=10,
        )
        _ = TransferResult(job=job, success=True, bytes_copied=10, files_copied=1)
        _ = ActiveTransfer(
            transfer_id="t1",
            kind=TransferKind.MIGRATE,
            vault="media",
            src_label="old",
            dst_label="disk01",
            unit_type="dir",
            rel_path="series/ShowA",
            total_bytes=100,
        )
        _ = ReapEvent(
            timestamp=1.0,
            pool_name="main",
            src_vault="plots",
            target_vault="media",
            disk="disk01",
            unit_type="file",
            rel_path="p1.plot",
            size_bytes=200,
        )
        entry_info = UnitEntryInfo(rel_path="ep01.mkv", entry_type="file", size_bytes=123)
        self.assertFalse(entry_info.is_excluded)
        manifest = ReplicaManifestEntry(
            unit_rel="series/ShowA",
            file_rel="ep01.mkv",
            disks_csv="disk01,disk02",
        )
        self.assertEqual(manifest.disks, ("disk01", "disk02"))
        conflict = ReplicaConflict(
            conflict_id="c1",
            unit_rel="series/ShowA",
            file_rel="ep01.mkv",
            reason="hash-mismatch",
            winner_disk="disk01",
            archive_disks_csv="disk01,disk02",
        )
        self.assertEqual(conflict.archive_disks, ("disk01", "disk02"))
        self.assertEqual(conflict.status, "open")
        issue = ScrubIssue(
            unit_rel="series/ShowA",
            file_rel="ep01.mkv",
            disk_name="disk02",
            branch_path="/mnt/d2/media",
            issue_type="corrupt",
        )
        report = ScrubReport(vault="media", files_checked=1, corrupt_count=1, issues=(issue,))
        self.assertEqual(report.issues[0].issue_type, "corrupt")
        with self.assertRaises(FrozenInstanceError):
            manifest.blake2b = "deadbeef"  # type: ignore[misc]


class TestSysOpsSyscalls(unittest.TestCase):
    """Test real Linux syscalls, mountinfo parsing, locks, and privilege guards."""

    def test_renameat2_noreplace_and_exchange(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "src.txt"
            dst = root / "dst.txt"
            src.write_bytes(b"from-src")
            dst.write_bytes(b"existing-dst")

            with self.assertRaises(FileExistsError) as ctx:
                renameat2(None, src, None, dst, RENAME_NOREPLACE)
            self.assertEqual(ctx.exception.errno, errno.EEXIST)
            self.assertEqual(src.read_bytes(), b"from-src")
            self.assertEqual(dst.read_bytes(), b"existing-dst")

            dst_new = root / "fresh.txt"
            renameat2(None, src, None, dst_new, RENAME_NOREPLACE)
            self.assertFalse(src.exists())
            self.assertEqual(dst_new.read_bytes(), b"from-src")

            # Exchange two directories atomically using open dir_fds and non-UTF8 names.
            dir_a = root / "dir_a"
            dir_b = root / os.fsdecode(b"dir_\xff_b")
            dir_a.mkdir()
            dir_b.mkdir()
            (dir_a / "a.txt").write_bytes(b"A")
            (dir_b / "b.txt").write_bytes(b"B")

            root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                renameat2(
                    root_fd,
                    "dir_a",
                    root_fd,
                    b"dir_\xff_b",
                    RENAME_EXCHANGE,
                )
            finally:
                os.close(root_fd)

            self.assertTrue((dir_a / "b.txt").is_file())
            self.assertTrue((dir_b / "a.txt").is_file())

    def test_probe_rdlock_lease(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "lease_target.bin"
            p.write_bytes(b"payload")

            rfd = os.open(p, os.O_RDONLY)
            try:
                # No open writers -> False, and lease must be unlocked cleanly.
                self.assertIs(probe_rdlock_lease(rfd), False)

                # Open writer FD -> True.
                wfd = os.open(p, os.O_WRONLY | os.O_APPEND)
                try:
                    self.assertIs(probe_rdlock_lease(rfd), True)
                finally:
                    os.close(wfd)

                # Writer closed -> False again.
                self.assertIs(probe_rdlock_lease(rfd), False)
            finally:
                os.close(rfd)

            # Unsupported FD (pipe) -> None fallback.
            pr, pw = os.pipe()
            try:
                self.assertIsNone(probe_rdlock_lease(pr))
            finally:
                os.close(pr)
                os.close(pw)

    def test_mountinfo_unescaping_and_longest_prefix(self) -> None:
        sample = (
            "25 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n"
            "30 25 8:16 / /mnt/media-disks/disk\\04001 rw,noatime - ext4 /dev/sdb1 rw\n"
            "31 25 8:32 / /mnt/media-disks/disk\\04001_extra rw - ext4 /dev/sdc1 rw\n"
            "32 25 0:50 / /mnt/weird\\011tab\\012nl\\134040 rw - cifs //nas/share rw\n"
            "33 25 0:51 / /mnt/stacked rw - ext4 /dev/sdd1 rw\n"
            "34 33 0:52 / /mnt/stacked rw master:2 - fuse.mergerfs pelago-test rw\n"
        )
        mounts = parse_mountinfo(sample)
        self.assertEqual(len(mounts), 6)
        self.assertIsInstance(mounts[0], MountEntry)
        self.assertEqual(mounts[1].mount_point, "/mnt/media-disks/disk 01")
        self.assertEqual(mounts[3].mount_point, "/mnt/weird\ttab\nnl\\040")
        self.assertEqual(mounts[3].fstype, "cifs")

        m1 = find_mount_for_path("/mnt/media-disks/disk 01/series/Show", mounts=mounts)
        self.assertIsNotNone(m1)
        assert m1 is not None
        self.assertEqual(m1.mount_id, 30)

        # Prefix collision guard: disk 01 must NOT match disk 01_extra.
        m2 = find_mount_for_path("/mnt/media-disks/disk 01_extra/file", mounts=mounts)
        self.assertIsNotNone(m2)
        assert m2 is not None
        self.assertEqual(m2.mount_id, 31)

        # Stacked mount at same path picks topmost (latest) entry.
        m3 = find_mount_for_path("/mnt/stacked/sub", mounts=mounts)
        self.assertIsNotNone(m3)
        assert m3 is not None
        self.assertEqual(m3.mount_id, 34)
        self.assertEqual(m3.fstype, "fuse.mergerfs")

        # Fallback to root '/'.
        m_root = find_mount_for_path("/var/lib/pelago/test", mounts=mounts)
        self.assertIsNotNone(m_root)
        assert m_root is not None
        self.assertEqual(m_root.mount_point, "/")

        # Live /proc/self/mountinfo parses cleanly and statvfs_info works on temp dir.
        self.assertGreater(len(list_mounts()), 0)
        with tempfile.TemporaryDirectory() as td:
            st = statvfs_info(td)
            self.assertGreater(st.total_bytes, 0)
            self.assertGreaterEqual(st.free_bytes, st.avail_bytes)

    def test_is_non_posix_fs(self) -> None:
        for ft in (
            "vfat",
            "exfat",
            "ntfs",
            "ntfs3",
            "fuseblk",
            "cifs",
            "smb2",
            "smb3",
            "smbfs",
            "fuse.rclone",
            "fuse.sshfs",
        ):
            self.assertTrue(is_non_posix_fs(ft), ft)
        for ft in ("ext4", "xfs", "zfs", "btrfs", "tmpfs", ""):
            self.assertFalse(is_non_posix_fs(ft), ft)

    def test_systemd_escape_mount(self) -> None:
        cases = [
            ("/", "-.mount"),
            ("///", "-.mount"),
            ("/.", "-.mount"),
            ("/mnt/media", "mnt-media.mount"),
            ("/mnt/media/", "mnt-media.mount"),
            ("/mnt/media-disks/disk01", r"mnt-media\x2ddisks-disk01.mount"),
            ("/.hidden", r"\x2ehidden.mount"),
            ("/mnt/.hidden", "mnt-.hidden.mount"),
            ("/mnt/a b/c:d", r"mnt-a\x20b-c:d.mount"),
            ("/mnt/foo@bar", r"mnt-foo\x40bar.mount"),
            ("/mnt/café", r"mnt-caf\xc3\xa9.mount"),
        ]
        for raw, expected in cases:
            self.assertEqual(systemd_escape_mount(raw), expected, raw)

        if shutil.which("systemd-escape"):
            for raw, _ in cases:
                res = subprocess.run(
                    ["systemd-escape", "-p", "--suffix=mount", raw],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(systemd_escape_mount(raw), res.stdout.strip(), raw)

        for bad in ("relative/path", "", "/mnt/a/../b"):
            with self.assertRaises(ValueError):
                systemd_escape_mount(bad)

    def test_pep383_helpers(self) -> None:
        raw = b"bad-\xff-name.mkv"
        decoded = os.fsdecode(raw)
        self.assertEqual(fs_key(decoded), raw)
        self.assertEqual(fs_key(raw), raw)
        disp = safe_display(decoded)
        self.assertIn("\ufffd", disp)
        disp.encode("utf-8")

    def test_privilege_manager_thread_assertion_and_root_mocks(self) -> None:
        pm = PrivilegeManager(test_mode=False)
        # Safe no-op when unprivileged (unless running test suite as root).
        if os.geteuid() != 0:
            pm.drop_to("nobody")
            with pm.as_root():
                pass

        pm.worker_thread_enter()
        self.assertEqual(pm.active_worker_threads, 1)
        try:
            with self.assertRaises(AssertionError), pm.as_root():
                pass
            with self.assertRaises(AssertionError):
                pm.drop_to("nobody")
            with self.assertRaises(AssertionError):
                pm.restore_root()
        finally:
            pm.worker_thread_exit()
        self.assertEqual(pm.active_worker_threads, 0)

        with self.assertRaises(RuntimeError):
            pm.worker_thread_exit()

        with self.assertRaises(RuntimeError), pm.worker_thread():
            self.assertEqual(pm.active_worker_threads, 1)
            raise RuntimeError("boom")
        self.assertEqual(pm.active_worker_threads, 0)

        # Mocked root privilege drop/restore sequence.
        calls: list[tuple[str, object]] = []
        fake_pw = mock.Mock(pw_uid=1000, pw_gid=1000)
        fake_grp = mock.Mock(gr_gid=1001)
        with (
            mock.patch("os.geteuid", return_value=0),
            mock.patch("os.getegid", return_value=0),
            mock.patch("os.getgroups", return_value=[0]),
            mock.patch("pwd.getpwnam", return_value=fake_pw),
            mock.patch("grp.getgrnam", return_value=fake_grp),
            mock.patch("os.initgroups", side_effect=lambda u, g: calls.append(("initgroups", (u, g)))),
            mock.patch("os.setegid", side_effect=lambda g: calls.append(("setegid", g))),
            mock.patch("os.seteuid", side_effect=lambda u: calls.append(("seteuid", u))),
            mock.patch("os.setgroups", side_effect=lambda gs: calls.append(("setgroups", list(gs)))),
        ):
            root_pm = PrivilegeManager(test_mode=False)
            root_pm.drop_to("vaultuser", "media")
            self.assertTrue(root_pm.is_dropped)
            with root_pm.as_root():
                self.assertFalse(root_pm.is_dropped)
            self.assertTrue(root_pm.is_dropped)
            root_pm.restore_root()
            self.assertFalse(root_pm.is_dropped)

        self.assertEqual(
            calls,
            [
                ("initgroups", ("vaultuser", 1001)),
                ("setegid", 1001),
                ("seteuid", 1000),
                ("seteuid", 0),
                ("setegid", 0),
                ("setgroups", [0]),
                ("initgroups", ("vaultuser", 1001)),
                ("setegid", 1001),
                ("seteuid", 1000),
                ("seteuid", 0),
                ("setegid", 0),
                ("setgroups", [0]),
            ],
        )

    def test_file_lock_raii_and_cloexec(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {"PELAGO_LOCK_DIR": td}):
                self.assertEqual(pool_lock_path("main"), Path(td) / "pelago-pool-main.lock")
                self.assertEqual(vault_lock_path("media"), Path(td) / "pelago-vault-media.lock")
                m_lock = mirror_lock_path("/mnt/usb")
                self.assertEqual(m_lock.parent, Path(td))

            lp = Path(td) / "sub" / "test.lock"
            self.assertFalse(FileLock.is_path_locked(lp))
            self.assertFalse(lp.exists())

            with FileLock(lp, exclusive=True) as lk:
                self.assertTrue(lk.is_held)
                self.assertTrue(FileLock.is_path_locked(lp))
                assert lk._fd is not None
                self.assertEqual(fcntl.fcntl(lk._fd, fcntl.F_GETFD) & fcntl.FD_CLOEXEC, fcntl.FD_CLOEXEC)
                with (
                    self.assertRaises(BlockingIOError),
                    FileLock(lp, exclusive=True, blocking=False),
                ):
                    pass

            self.assertFalse(FileLock.is_path_locked(lp))

    def test_real_xattr_helpers_if_supported(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "xattr_test"
            f.write_bytes(b"data")
            try:
                setxattr(f, "user.pelago.test", "ok")
            except OSError as exc:
                if exc.errno in (errno.EOPNOTSUPP, errno.ENOTSUP):
                    self.skipTest("Filesystem for temp dir does not support user xattrs")
                raise
            self.assertEqual(getxattr(f, "user.pelago.test"), b"ok")
            self.assertIn("user.pelago.test", listxattr(f))
            removexattr(f, "user.pelago.test")
            self.assertNotIn("user.pelago.test", listxattr(f))

    def test_set_io_priority_idle(self) -> None:
        for machine, expected_nr in (
            ("x86_64", 251),
            ("aarch64", 30),
            ("arm64", 30),
            ("riscv64", 30),
        ):
            mock_libc = mock.MagicMock()
            mock_libc.syscall.return_value = 0
            with (
                mock.patch("os.uname", return_value=mock.Mock(machine=machine)),
                mock.patch("ctypes.CDLL", return_value=mock_libc) as mock_cdll,
            ):
                self.assertTrue(set_io_priority_idle(), machine)
                mock_cdll.assert_called_once_with("libc.so.6", use_errno=True)
                mock_libc.syscall.assert_called_once_with(expected_nr, 1, 0, 3 << 13)

        # Unsupported architecture returns False without calling libc.
        with (
            mock.patch("os.uname", return_value=mock.Mock(machine="ppc64le")),
            mock.patch("ctypes.CDLL") as mock_cdll,
        ):
            self.assertFalse(set_io_priority_idle())
            mock_cdll.assert_not_called()

        # Non-zero syscall return (e.g. EPERM -> -1) returns False cleanly.
        mock_libc_perm = mock.MagicMock()
        mock_libc_perm.syscall.return_value = -1
        with (
            mock.patch("os.uname", return_value=mock.Mock(machine="x86_64")),
            mock.patch("ctypes.CDLL", return_value=mock_libc_perm),
        ):
            self.assertFalse(set_io_priority_idle())

        # OSError from CDLL or syscall returns False cleanly.
        with (
            mock.patch("os.uname", return_value=mock.Mock(machine="x86_64")),
            mock.patch("ctypes.CDLL", side_effect=OSError(errno.ENOENT, "missing libc")),
        ):
            self.assertFalse(set_io_priority_idle())

        mock_libc_err = mock.MagicMock()
        mock_libc_err.syscall.side_effect = OSError(errno.EPERM, "Operation not permitted")
        with (
            mock.patch("os.uname", return_value=mock.Mock(machine="x86_64")),
            mock.patch("ctypes.CDLL", return_value=mock_libc_err),
        ):
            self.assertFalse(set_io_priority_idle())

    def test_resolve_backing_block_dev(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            sys_block = root / "sys" / "dev" / "block"
            sys_block.mkdir(parents=True)

            # 1) SCSI partition with explicit sysfs `partition` marker file -> climbs to 'sds'
            sds1_real = root / "sys" / "devices" / "pci0" / "block" / "sds" / "sds1"
            sds1_real.mkdir(parents=True)
            (sds1_real / "partition").write_text("1\n", encoding="utf-8")
            os.symlink(os.path.relpath(sds1_real, sys_block), sys_block / "65:33")

            # 2) SCSI partition resolved via `block/<disk>/<part>` even without `partition` file
            sdt1_real = root / "sys" / "devices" / "pci0" / "block" / "sdt" / "sdt1"
            sdt1_real.mkdir(parents=True)
            os.symlink(os.path.relpath(sdt1_real, sys_block), sys_block / "65:49")

            # 3) Whole disk `sdu`
            sdu_real = root / "sys" / "devices" / "pci0" / "block" / "sdu"
            sdu_real.mkdir(parents=True)
            os.symlink(os.path.relpath(sdu_real, sys_block), sys_block / "65:64")

            # 4) NVMe partition (`nvme/nvme1/nvme1n1/nvme1n1p1` with `partition` file)
            nvme_p1 = root / "sys" / "devices" / "pci0" / "nvme" / "nvme1" / "nvme1n1" / "nvme1n1p1"
            nvme_p1.mkdir(parents=True)
            (nvme_p1 / "partition").write_text("1\n", encoding="utf-8")
            os.symlink(os.path.relpath(nvme_p1, sys_block), sys_block / "259:15")

            # 5) NVMe whole disk
            os.symlink(os.path.relpath(nvme_p1.parent, sys_block), sys_block / "259:0")

            target = root / "file.bin"
            target.write_bytes(b"ok")

            for maj, min_, expected in (
                (65, 33, "sds"),
                (65, 49, "sdt"),
                (65, 64, "sdu"),
                (259, 15, "nvme1n1"),
                (259, 0, "nvme1n1"),
                (0, 38, ""),  # virtual tmpfs/zfs/fuse
                (99, 99, ""),  # missing sysfs node
            ):
                fake_st = mock.Mock(st_dev=os.makedev(maj, min_))
                with mock.patch("os.stat", return_value=fake_st):
                    self.assertEqual(
                        resolve_backing_block_dev(target, sys_block_dir=sys_block),
                        expected,
                        f"{maj}:{min_}",
                    )

            self.assertEqual(
                resolve_backing_block_dev(root / "does-not-exist", sys_block_dir=sys_block),
                "",
            )

    def test_read_disk_in_flight(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ds = Path(td) / "diskstats"
            ds.write_text(
                "   8       0 sda 100 0 2000 50 20 0 400 10 0 60 60 0 0 0 0 0 0\n"
                "   8       1 sda1 90 0 1800 40 20 0 400 10 7 50 50 0 0 0 0 0 0\n"
                "  65      32 sds 500 1 10000 200 10 0 100 5 3 205 205 0 0 0 0 0 0\n"
                "  65      33 sds1 490 1 9900 195 10 0 100 5 2 200 200 0 0 0 0 0 0\n"
                " 259       3 nvme0n1 10 0 20 1 0 0 0 0 0 1 1 0 0 0 0 0 0\n"
                "   8      99 bad_short 1 2 3\n"
                "   8     100 bad_val 1 2 3 4 5 6 7 8 notanint 10 11\n",
                encoding="utf-8",
            )
            self.assertEqual(read_disk_in_flight("sda", diskstats_path=ds), 0)
            self.assertEqual(read_disk_in_flight("sda1", diskstats_path=ds), 7)
            self.assertEqual(read_disk_in_flight("sds", diskstats_path=ds), 3)
            self.assertEqual(read_disk_in_flight("sds1", diskstats_path=ds), 2)
            self.assertEqual(read_disk_in_flight("nvme0n1", diskstats_path=ds), 0)
            self.assertIsNone(read_disk_in_flight("missing", diskstats_path=ds))
            self.assertIsNone(read_disk_in_flight("", diskstats_path=ds))
            self.assertIsNone(read_disk_in_flight("bad_short", diskstats_path=ds))
            self.assertIsNone(read_disk_in_flight("bad_val", diskstats_path=ds))
            self.assertIsNone(read_disk_in_flight("sda", diskstats_path=Path(td) / "missing"))

        if Path("/proc/diskstats").exists():
            # Live /proc/diskstats should parse cleanly without raising.
            first_dev = ""
            for line in Path("/proc/diskstats").read_text(encoding="utf-8", errors="replace").splitlines():
                parts = line.split()
                if len(parts) >= 12:
                    first_dev = parts[2]
                    break
            if first_dev:
                live_val = read_disk_in_flight(first_dev)
                self.assertIsNotNone(live_val)
                assert live_val is not None
                self.assertGreaterEqual(live_val, 0)

    def test_make_disk_busy_yield_cb(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "data.bin"
            p.write_bytes(b"payload")

            # Disabled returns immediate no-op without touching diskstats or sleep.
            with (
                mock.patch("pelago.sys_ops.resolve_backing_block_dev") as mock_res,
                mock.patch("pelago.sys_ops.read_disk_in_flight") as mock_in_flight,
                mock.patch("time.sleep") as mock_sleep,
            ):
                cb_off = make_disk_busy_yield_cb(p, enabled=False)
                cb_off()
                mock_res.assert_not_called()
                mock_in_flight.assert_not_called()
                mock_sleep.assert_not_called()

            # Virtual/unresolvable backing device returns immediate no-op.
            with (
                mock.patch("pelago.sys_ops.resolve_backing_block_dev", return_value=""),
                mock.patch("pelago.sys_ops.read_disk_in_flight") as mock_in_flight,
                mock.patch("time.sleep") as mock_sleep,
            ):
                cb_virt = make_disk_busy_yield_cb(p, enabled=True)
                cb_virt()
                mock_in_flight.assert_not_called()
                mock_sleep.assert_not_called()

            # Sleeps bounded [min_sleep_s, max_sleep_s] only when in_flight > self_in_flight.
            sleeps: list[float] = []
            with (
                mock.patch("pelago.sys_ops.resolve_backing_block_dev", return_value="sds"),
                mock.patch(
                    "pelago.sys_ops.read_disk_in_flight",
                    side_effect=[0, 1, 2, 6, 1, None],
                ) as mock_in_flight,
                mock.patch("time.sleep", side_effect=sleeps.append),
            ):
                cb = make_disk_busy_yield_cb(
                    p,
                    enabled=True,
                    min_sleep_s=0.025,
                    max_sleep_s=0.1,
                    self_in_flight=1,
                )
                for _ in range(6):
                    cb()
            self.assertEqual(mock_in_flight.call_count, 6)
            # Only calls with in_flight=2 and in_flight=6 (> self_in_flight=1) slept.
            self.assertEqual(len(sleeps), 2)
            self.assertAlmostEqual(sleeps[0], 0.025, places=6)
            self.assertAlmostEqual(sleeps[1], 0.1, places=6)

            # Respects deadline_mono: clamps remaining sleep and stops once expired.
            deadline_sleeps: list[float] = []
            with (
                mock.patch("pelago.sys_ops.resolve_backing_block_dev", return_value="sds"),
                mock.patch("pelago.sys_ops.read_disk_in_flight", return_value=5),
                mock.patch("time.monotonic", side_effect=[100.0, 100.085, 100.12]),
                mock.patch("time.sleep", side_effect=deadline_sleeps.append),
            ):
                cb_dl = make_disk_busy_yield_cb(
                    p,
                    enabled=True,
                    min_sleep_s=0.025,
                    max_sleep_s=0.1,
                    deadline_mono=100.1,
                )
                cb_dl()
                cb_dl()
            self.assertEqual(len(deadline_sleeps), 1)
            self.assertAlmostEqual(deadline_sleeps[0], 0.015, places=6)


class TestBackends(unittest.TestCase):
    """Test RealLinuxBackend, TestBackend, and SimulateOverlayBackend."""

    def test_test_backend_df_and_env_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            br = root / "disk01" / "data"
            br.mkdir(parents=True)
            (br / ".pelago-test-df").write_text("104857600 20971520\n", encoding="utf-8")
            (br / "movie.mkv").write_bytes(b"x" * 1048576)
            (br / ".pelago-mirror-id").write_text("id=abc\n", encoding="utf-8")

            stage_root = root / "stage"
            stage_sub = stage_root / "data"
            stage_sub.mkdir(parents=True)
            (stage_root / ".pelago-test-df").write_text("50000000 10000000\n", encoding="utf-8")
            (stage_sub / "s1.bin").write_bytes(b"y" * 5000000)

            with mock.patch.dict(
                os.environ,
                {
                    "PELAGO_TEST_MODE": "1",
                    "PELAGO_TEST_NOW": "1700000123",
                    "PELAGO_TEST_BRANCHES": f"{br}=RW",
                    "PELAGO_TEST_MIRROR_FSTYPE": "exfat",
                    "PELAGO_TEST_MIRROR_MOUNT": "/",
                },
            ):
                backend = get_backend()
                self.assertIsInstance(backend, TestBackend)
                self.assertIsInstance(backend, SystemBackend)
                self.assertTrue(backend.is_test_mode)
                self.assertFalse(backend.is_simulate)
                self.assertEqual(backend.now_epoch(), 1700000123)
                self.assertTrue(backend.is_mounted(br))
                self.assertFalse(backend.is_mounted(root / "missing"))
                self.assertTrue(backend.is_non_posix(br))
                self.assertEqual(backend.mirror_mount_target(br), "/")

                st = backend.statvfs_info(br)
                self.assertEqual(st.total_bytes, 104857600)
                self.assertEqual(st.avail_bytes, 104857600 - 20971520 - 1048576)

                # Parent disk dir finds child .pelago-test-df; staging subdir uses fallback_root.
                st_disk = backend.statvfs_info(root / "disk01")
                self.assertEqual(st_disk.avail_bytes, st.avail_bytes)

                st_stage = backend.statvfs_info(stage_sub, fallback_root=stage_root)
                self.assertEqual(st_stage.avail_bytes, 50000000 - 10000000 - 5000000)

                # xattr overlay + PELAGO_TEST_BRANCHES.
                self.assertEqual(
                    backend.getxattr(root / "mnt" / ".mergerfs", "user.mergerfs.branches"),
                    f"{br}=RW".encode(),
                )
                backend.setxattr(root / "mnt" / ".mergerfs", "user.mergerfs.branches", f"{br}=NC")
                self.assertEqual(
                    backend.getxattr(root / "mnt" / ".mergerfs", "user.mergerfs.branches"),
                    f"{br}=NC".encode(),
                )
                self.assertIn(
                    "user.mergerfs.branches",
                    backend.listxattr(root / "mnt" / ".mergerfs"),
                )
                backend.removexattr(root / "mnt" / ".mergerfs", "user.mergerfs.branches")
                self.assertEqual(backend.systemctl(["restart", "fake.mount"]).returncode, 0)

    def test_simulate_overlay_backend(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            d1 = root / "disk01" / "media"
            d2 = root / "disk02" / "media"
            d1.mkdir(parents=True)
            d2.mkdir(parents=True)
            (d1 / ".pelago-test-df").write_text("1000 400\n", encoding="utf-8")
            (d2 / ".pelago-test-df").write_text("1000 0\n", encoding="utf-8")
            src = d1 / "ep1.mkv"
            src.write_bytes(b"a" * 200)

            with mock.patch.dict(os.environ, {"PELAGO_TEST_MODE": "1", "PELAGO_SIMULATE": "1"}):
                sim = get_backend()
                self.assertIsInstance(sim, SimulateOverlayBackend)
                assert isinstance(sim, SimulateOverlayBackend)
                self.assertTrue(sim.is_simulate)
                self.assertTrue(sim.is_test_mode)

                self.assertEqual(sim.statvfs_info(d1).avail_bytes, 400)
                self.assertEqual(sim.statvfs_info(d2).avail_bytes, 1000)

                sim.simulate_move(src, d2 / "ep1.mkv", 200, src_root=d1, dst_root=d2)
                self.assertEqual(sim.statvfs_info(d1).avail_bytes, 600)
                self.assertEqual(sim.statvfs_info(d2).avail_bytes, 800)
                self.assertFalse(sim.path_exists(src))
                self.assertTrue(sim.is_file(d2 / "ep1.mkv"))
                # Underlying disk file must remain completely untouched.
                self.assertTrue(src.exists())
                self.assertFalse((d2 / "ep1.mkv").exists())

                sim.simulate_copy(d2 / "ep1.mkv", d1 / "dup.mkv", 100, dst_root=d1)
                self.assertEqual(sim.statvfs_info(d1).avail_bytes, 500)
                sim.simulate_delete(d2 / "ep1.mkv", 200, root=d2)
                self.assertEqual(sim.statvfs_info(d2).avail_bytes, 1000)
                self.assertFalse(sim.path_exists(d2 / "ep1.mkv"))

                # Simulated mkdir + RENAME_NOREPLACE collision detection.
                sim.mkdir(d2 / "newdir")
                self.assertTrue(sim.is_dir(d2 / "newdir"))
                with self.assertRaises(FileExistsError):
                    sim.renameat2(None, d1 / "dup.mkv", None, d1 / "dup.mkv", RENAME_NOREPLACE)

                # Simulated xattrs & command capture.
                sim.setxattr(root / ".mergerfs", "user.mergerfs.category.create", "ff")
                self.assertEqual(
                    sim.getxattr(root / ".mergerfs", "user.mergerfs.category.create"),
                    b"ff",
                )
                sim.systemctl(["enable", "pelago.timer"])
                self.assertEqual(sim.recorded_commands, [("systemctl", "enable", "pelago.timer")])

                real_only = get_backend(simulate=False, test_mode=False)
                self.assertIsInstance(real_only, RealLinuxBackend)
                self.assertFalse(real_only.is_simulate)
                self.assertFalse(real_only.is_test_mode)


if __name__ == "__main__":
    unittest.main()
