"""Unit tests for pelago.top (direct-ANSI TUI, diskstats, clipping, and CLI)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pelago.conf import save_pool_config, save_vault_config
from pelago.models import (
    ActiveTransfer,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    PoolConfig,
    RebalanceConfig,
    ReplicaConflict,
    ReplicaManifestEntry,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TransferKind,
    TriState,
    VaultConfig,
)
from pelago.state_db import CatalogEntry, VaultStateDB
from pelago.sys_ops import TestBackend
from pelago.top import (
    ReapableCacheEntry,
    TopTrackerState,
    char_display_width,
    clip_ansi_line,
    collect_top_snapshot,
    compute_diskstats_deltas,
    display_width,
    fit_log_line,
    middle_truncate,
    parse_diskstats,
    render_help_lines,
    render_top_lines,
    strip_ansi,
)


def _setup_test_env(tmp: str) -> dict[str, str]:
    root = Path(tmp)
    env_dirs = {
        "PELAGO_TEST_MODE": "1",
        "PELAGO_CONF_DIR": str(root / "etc" / "pelago"),
        "PELAGO_POOL_DIR": str(root / "etc" / "pelago" / "pools"),
        "PELAGO_STATE_DIR": str(root / "var" / "lib" / "pelago"),
        "PELAGO_LOG_DIR": str(root / "var" / "log" / "pelago"),
        "PELAGO_LOCK_DIR": str(root / "run" / "pelago"),
    }
    for d in env_dirs.values():
        if d != "1":
            Path(d).mkdir(parents=True, exist_ok=True)
    return env_dirs


class TopAnsiWidthTests(unittest.TestCase):
    def test_strip_ansi_and_wide_char_widths(self) -> None:
        raw = "\033[1;36mHello\033[0m 世界\u0301"
        self.assertEqual(strip_ansi(raw), "Hello 世界\u0301")
        self.assertEqual(char_display_width("A"), 1)
        self.assertEqual(char_display_width("界"), 2)
        self.assertEqual(char_display_width("\u0301"), 0)
        self.assertEqual(char_display_width("\n"), 0)
        # "Hello" (5) + " " (1) + "世" (2) + "界" (2) + combining(0) = 10
        self.assertEqual(display_width(raw), 10)

    def test_middle_truncate_preserves_width_budget(self) -> None:
        long_name = "Movies/東京物語_Tokyo.Story.1953.Criterion.Bluray.Remux.mkv"
        trunc = middle_truncate(long_name, 26)
        self.assertIn("...", trunc)
        self.assertLessEqual(display_width(trunc), 26)
        self.assertTrue(trunc.startswith("Movies/"))
        self.assertTrue(trunc.endswith(".mkv"))

    def test_clip_ansi_line_resets_style_and_never_splits_wide_char(self) -> None:
        styled = "\033[33m警告: ファイルテストデータ\033[0m"
        clipped, width = clip_ansi_line(styled, 12)
        self.assertLessEqual(width, 12)
        self.assertLessEqual(display_width(clipped), 12)
        self.assertTrue(clipped.endswith("\033[0m"))
        self.assertIn("...", strip_ansi(clipped))

    def test_fit_log_line_truncates_structured_move(self) -> None:
        log = "2026-11-20 12:00:00 [MOVE] disk01:Movies/Very/Long/Nested/Path/Feature.Film.2026.2160p.Remux.mkv -> disk02 (18.4 GiB)"
        fitted = fit_log_line(log, 64)
        self.assertLessEqual(display_width(fitted), 64)
        self.assertIn("-> disk02", fitted)


class DiskstatsTests(unittest.TestCase):
    def test_parse_and_compute_deltas_with_noise_floor(self) -> None:
        s1 = (
            "   8       0 sda 100 0 2000 0 50 0 1000 0 0 0 0\n"
            "   8      16 sdb 200 0 4000 0 10 0 200 0 0 0 0\n"
        )
        # sda reads +20000 sectors (10 MiB over 1s = 10 MiB/s) and writes +200 sectors (100 KiB/s < 512 KiB/s floor)
        s2 = (
            "   8       0 sda 200 0 22000 0 60 0 1200 0 0 0 0\n"
            "   8      16 sdb 205 0 4100 0 200 0 40200 0 0 0 0\n"
        )
        p1 = parse_diskstats(s1)
        p2 = parse_diskstats(s2)
        self.assertEqual(p1["sda"], (2000 * 512, 1000 * 512))
        deltas = compute_diskstats_deltas(p1, p2, 1.0)
        self.assertEqual(deltas["sda"], (20000 * 512, 0))
        self.assertEqual(deltas["sdb"], (0, 40000 * 512))
        self.assertEqual(compute_diskstats_deltas(p1, p2, 0.0), {})


class TopSnapshotAndRenderTests(unittest.TestCase):
    def test_collect_render_json_once_and_reap_cache(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_test_env(tmp)
            root = Path(tmp)
            disk_base = root / "mnt" / "disks"
            d1_br = disk_base / "disk01" / "main"
            d2_br = disk_base / "disk02" / "main"
            reap_d1 = disk_base / "disk01" / "scratch"
            stage_dir = root / "mnt" / "nvme-stage"
            vault_mnt = root / "mnt" / "main"
            scratch_mnt = root / "mnt" / "scratch"
            for p in (d1_br, d2_br, reap_d1, stage_dir, vault_mnt, scratch_mnt):
                p.mkdir(parents=True, exist_ok=True)

            # Seed files on HDD and warm+backfill+pending staging
            warm_f = stage_dir / "Shows" / "ep01.mkv"
            bf_f = stage_dir / "Shows" / "ep02.mkv"
            pend_f = stage_dir / "Shows" / "ep03.mkv"
            warm_f.parent.mkdir(parents=True, exist_ok=True)
            warm_f.write_bytes(b"a" * 2048)
            bf_f.write_bytes(b"b" * 1024)
            pend_f.write_bytes(b"c" * 512)
            # Reapable file in scratch (-1 vault)
            (reap_d1 / "temp.bin").write_bytes(b"z" * 4096)

            with mock.patch.dict(os.environ, env, clear=False):
                pcfg = PoolConfig(
                    name="mainpool",
                    disk_mount_base=str(disk_base),
                    disk_label_prefix="PELAGO",
                    disks=(
                        DiskSpec(slot="01", device="d1", state=DiskState.NORMAL),
                        DiskSpec(slot="02", device="d2", state=DiskState.CORDONED),
                    ),
                    conf_path=str(root / "etc" / "pelago" / "pools" / "mainpool.toml"),
                )
                save_pool_config(pcfg)

                vcfg = VaultConfig(
                    name="main",
                    mount=str(vault_mnt),
                    pool="mainpool",
                    branch_subdir="main",
                    storage=StorageConfig(replication=1),
                    staging=StagingConfig(
                        paths=(StageSpec(path=str(stage_dir), ttl_seconds=86400),),
                    ),
                    rebalance=RebalanceConfig(priority=80),
                    conf_path=str(root / "etc" / "pelago" / "main.toml"),
                )
                save_vault_config(vcfg)

                scfg = VaultConfig(
                    name="scratch",
                    mount=str(scratch_mnt),
                    pool="mainpool",
                    branch_subdir="scratch",
                    storage=StorageConfig(replication=-1),
                    rebalance=RebalanceConfig(priority=10),
                    conf_path=str(root / "etc" / "pelago" / "scratch.toml"),
                )
                save_vault_config(scfg)

                ws = os.stat(warm_f)
                bs = os.stat(bf_f)
                with VaultStateDB("main") as vdb:
                    vdb.upsert_catalog_entry(
                        CatalogEntry(
                            stage_root=str(stage_dir),
                            rel_path="Shows/ep01.mkv",
                            size_bytes=ws.st_size,
                            mtime_ns=ws.st_mtime_ns,
                            disks_csv="disk01",
                            origin="live",
                            synced_at=100.0,
                        )
                    )
                    vdb.upsert_catalog_entry(
                        CatalogEntry(
                            stage_root=str(stage_dir),
                            rel_path="Shows/ep02.mkv",
                            size_bytes=bs.st_size,
                            mtime_ns=bs.st_mtime_ns,
                            disks_csv="disk01",
                            origin="backfill",
                            synced_at=101.0,
                        )
                    )
                    vdb.upsert_active_transfer(
                        ActiveTransfer(
                            transfer_id="xfer-1",
                            kind=TransferKind.STAGE_BACKFILL,
                            vault="main",
                            src_label="disk01",
                            dst_label="nvme-stage",
                            unit_type="file",
                            rel_path="Shows/ep02.mkv",
                            total_bytes=10240,
                            bytes_done=5120,
                            pid=os.getpid(),
                            started_at=1.0,
                        )
                    )
                    vdb.update_transfer_progress("xfer-1", 6144)

                log_file = root / "var" / "log" / "pelago" / "main.log"
                log_file.write_text(
                    "[2026-11-20 12:00:00] [STAGE] nvme-stage:Shows/ep01.mkv -> disk01 (2.0 KiB)\n",
                    encoding="utf-8",
                )

                backend = TestBackend()
                tracker = TopTrackerState()
                snap = collect_top_snapshot(backend=backend, state=tracker)

                self.assertEqual(len(snap["pools"]), 1)
                pool_row = snap["pools"][0]
                self.assertEqual(pool_row["pool"], "mainpool")
                self.assertGreaterEqual(pool_row["reapable_total_bytes"], 4096)

                main_row = next(v for v in snap["vaults"] if v["vault"] == "main")
                self.assertEqual(main_row["warm_files"], 2)
                self.assertEqual(main_row["backfill_files"], 1)
                self.assertEqual(main_row["pending_files"], 1)
                self.assertEqual(len(snap["active_transfers"]), 1)
                self.assertEqual(snap["active_transfers"][0]["op_tag"], "STAGE-BACKFILL")

                # Verify 30s reapable cache hit returns cached entry without rescanning
                sentinel = ReapableCacheEntry(
                    captured_at=9999999999.0,
                    total_bytes=123456,
                    total_files=7,
                    by_disk={},
                    reapable_vaults=("scratch",),
                )
                tracker.reap_cache["mainpool"] = sentinel
                snap_cached = collect_top_snapshot(backend=backend, state=tracker, reap_cache_ttl=30.0)
                self.assertEqual(snap_cached["pools"][0]["reapable_total_bytes"], 123456)

                # Render TUI lines and verify help lines
                lines = render_top_lines(snap, rows=35, cols=120, once=True, use_color=False, use_ascii=True)
                joined = "\n".join(lines)
                self.assertIn("POOL mainpool", joined)
                self.assertIn("STAGE-BACKFILL", joined)
                self.assertIn("[1 backfill]", joined)
                self.assertIn("Shows/ep01.mkv", joined)
                self.assertIn("RECONCILER ACTIVITY", joined)

                help_lines = render_help_lines(cols=90, use_color=False, use_ascii=True)
                self.assertIn("BAR COLOR LEGEND", "\n".join(help_lines))

                # Non-interactive --once --json and --once CLI calls
                from pelago.top import run_top_cli

                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = run_top_cli(["--once", "--json"], backend=backend)
                self.assertEqual(rc, 0)
                parsed_json = json.loads(buf.getvalue())
                self.assertEqual(parsed_json["pools"][0]["pool"], "mainpool")

                buf_txt = io.StringIO()
                with contextlib.redirect_stdout(buf_txt):
                    rc_txt = run_top_cli(["--once"], backend=backend)
                self.assertEqual(rc_txt, 0)
                self.assertIn("Pelago", buf_txt.getvalue())
                self.assertEqual(parsed_json["open_conflicts"], 0)
                self.assertEqual(parsed_json["pools"][0]["open_conflicts"], 0)
                self.assertNotIn("[CONFLICTS]", buf_txt.getvalue())

                # Record open conflicts in vault DB and verify JSON + warning badges
                with VaultStateDB("main") as vdb:
                    for idx in range(2):
                        vdb.record_replica_conflict(
                            ReplicaConflict(
                                conflict_id=f"conf-top-{idx}",
                                unit_rel="Shows",
                                file_rel=f"ep0{idx + 1}.mkv",
                                reason="content-conflict",
                                winner_disk="disk01",
                                loser_disk="disk02",
                                archive_rel=f".pelago-conflicts/20261123/disk02/Shows/ep0{idx + 1}.mkv",
                                archive_disks_csv="disk01,disk02",
                                detected_at=1000.0 + idx,
                                status="open",
                            )
                        )

                snap_conf = collect_top_snapshot(backend=backend, state=TopTrackerState())
                self.assertEqual(snap_conf["open_conflicts"], 2)
                self.assertEqual(snap_conf["pools"][0]["open_conflicts"], 2)
                main_conf_row = next(v for v in snap_conf["vaults"] if v["vault"] == "main")
                self.assertEqual(main_conf_row["open_conflicts"], 2)

                lines_conf = render_top_lines(
                    snap_conf, rows=35, cols=140, once=True, use_color=False, use_ascii=True
                )
                joined_conf = "\n".join(lines_conf)
                self.assertIn("[CONFLICTS] 2 open conflict(s)", joined_conf)
                self.assertIn("[2 conflicts]", joined_conf)

                buf_cjson = io.StringIO()
                with contextlib.redirect_stdout(buf_cjson):
                    self.assertEqual(run_top_cli(["--once", "--json"], backend=backend), 0)
                cjson = json.loads(buf_cjson.getvalue())
                self.assertEqual(cjson["open_conflicts"], 2)
                self.assertEqual(cjson["pools"][0]["open_conflicts"], 2)

    def test_interactive_tty_restores_termios_and_handles_keys(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_test_env(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                from pelago.top import run_top_cli

                fake_stdout = mock.MagicMock()
                fake_stdout.isatty.return_value = True
                written: list[str] = []
                fake_stdout.write.side_effect = written.append

                fake_stdin = mock.MagicMock()
                fake_stdin.isatty.return_value = True
                fake_stdin.fileno.return_value = 99

                keys = iter([b"h", b"r", b"q"])

                def fake_select(rlist, _w, _x, _timeout):
                    return ([99] if 99 in rlist else [], [], [])

                def fake_os_read(fd, _n):
                    if fd == 99:
                        return next(keys)
                    return b""

                orig_attrs = [0, 0, 0, 0, 0, 0, []]
                with (
                    mock.patch("pelago.top.sys.stdout", fake_stdout),
                    mock.patch("pelago.top.sys.stdin", fake_stdin),
                    mock.patch("pelago.top.termios.tcgetattr", return_value=orig_attrs),
                    mock.patch("pelago.top.termios.tcsetattr") as tcset_mock,
                    mock.patch("pelago.top.tty.setcbreak") as cbreak_mock,
                    mock.patch("pelago.top.select.select", side_effect=fake_select),
                    mock.patch("pelago.top.os.read", side_effect=fake_os_read),
                    mock.patch("pelago.top._resolve_term_size", return_value=(30, 100)),
                    mock.patch("pelago.top.signal.signal"),
                    mock.patch("pelago.top.signal.getsignal", return_value=None),
                    mock.patch("pelago.top.signal.set_wakeup_fd", return_value=-1),
                ):
                    rc = run_top_cli([], backend=TestBackend())

                self.assertEqual(rc, 0)
                cbreak_mock.assert_called_once_with(99)
                tcset_mock.assert_called_once()
                all_out = "".join(written)
                self.assertIn("\033[?2026h", all_out)
                self.assertIn("\033[?2026l", all_out)
                self.assertIn("BAR COLOR LEGEND", all_out)
                self.assertTrue(all_out.endswith("\033[?7h\033[?25h\033[?1049l"))

    def test_interactive_tty_handles_stdin_eof_and_restores_before_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_test_env(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                from pelago.top import run_top_cli

                fake_stdout = mock.MagicMock()
                fake_stdout.isatty.return_value = True
                written: list[str] = []
                fake_stdout.write.side_effect = written.append

                fake_stdin = mock.MagicMock()
                fake_stdin.isatty.return_value = True
                fake_stdin.fileno.return_value = 99

                select_calls: list[list[int]] = []

                def fake_select(rlist, _w, _x, _timeout):
                    select_calls.append(list(rlist))
                    if len(select_calls) == 1 and 99 in rlist:
                        return ([99], [], [])
                    return ([], [], [])

                collect_calls = 0

                def fake_collect(**_kw: object) -> dict[str, object]:
                    nonlocal collect_calls
                    collect_calls += 1
                    if collect_calls >= 3:
                        raise FileNotFoundError("vault missing")
                    return {
                        "version": "1.0.0",
                        "hostname": "host",
                        "timestamp": 1.0,
                        "timestamp_human": "2026-11-20 16:00:00",
                        "pools": [],
                        "vaults": [],
                        "active_transfers": [],
                        "recent_logs": [],
                        "has_log_files": False,
                    }

                orig_attrs = [0, 0, 0, 0, 0, 0, []]
                err = io.StringIO()
                with (
                    mock.patch("pelago.top.sys.stdout", fake_stdout),
                    mock.patch("pelago.top.sys.stdin", fake_stdin),
                    mock.patch("pelago.top.termios.tcgetattr", return_value=orig_attrs),
                    mock.patch("pelago.top.termios.tcsetattr") as tcset_mock,
                    mock.patch("pelago.top.tty.setcbreak"),
                    mock.patch("pelago.top.select.select", side_effect=fake_select),
                    mock.patch("pelago.top.os.read", return_value=b""),
                    mock.patch("pelago.top.collect_top_snapshot", side_effect=fake_collect),
                    mock.patch("pelago.top._resolve_term_size", return_value=(30, 100)),
                    mock.patch("pelago.top.signal.signal"),
                    mock.patch("pelago.top.signal.getsignal", return_value=None),
                    mock.patch("pelago.top.signal.set_wakeup_fd", return_value=-1),
                    contextlib.redirect_stderr(err),
                ):
                    rc = run_top_cli([], backend=TestBackend())

                self.assertEqual(rc, 1)
                self.assertIn(99, select_calls[0])
                # Second select call after EOF must drop stdin_fd (99) so it cannot spin at 100% CPU
                self.assertEqual(len(select_calls), 2)
                self.assertNotIn(99, select_calls[1])
                tcset_mock.assert_called_once()
                all_out = "".join(written)
                self.assertTrue(all_out.endswith("\033[?7h\033[?25h\033[?1049l"))
                self.assertIn("ERROR: vault missing", err.getvalue())

    def test_integrity_and_db_error_alerts_and_corrupt_db_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_test_env(tmp)
            env["PELAGO_TEST_NOW"] = "1100"
            root = Path(tmp)
            disk_base = root / "mnt" / "disks"
            for sub in ("media", "archive"):
                (disk_base / "disk01" / sub).mkdir(parents=True, exist_ok=True)
                (disk_base / "disk02" / sub).mkdir(parents=True, exist_ok=True)
                (root / "mnt" / sub).mkdir(parents=True, exist_ok=True)

            with mock.patch.dict(os.environ, env, clear=False):
                pcfg = PoolConfig(
                    name="mainpool",
                    disk_mount_base=str(disk_base),
                    disk_label_prefix="PELAGO",
                    disks=(
                        DiskSpec(slot="01", device="d1", state=DiskState.NORMAL),
                        DiskSpec(slot="02", device="d2", state=DiskState.NORMAL),
                    ),
                    conf_path=str(root / "etc" / "pelago" / "pools" / "mainpool.toml"),
                )
                save_pool_config(pcfg)

                media_cfg = VaultConfig(
                    name="media",
                    mount=str(root / "mnt" / "media"),
                    pool="mainpool",
                    branch_subdir="media",
                    storage=StorageConfig(replication=2),
                    integrity=IntegrityConfig(
                        enabled=TriState.AUTO,
                        verify_deadline_seconds=600,
                        verify_deadline_raw="10m",
                    ),
                    conf_path=str(root / "etc" / "pelago" / "media.toml"),
                )
                save_vault_config(media_cfg)

                archive_cfg = VaultConfig(
                    name="archive",
                    mount=str(root / "mnt" / "archive"),
                    pool="mainpool",
                    branch_subdir="archive",
                    storage=StorageConfig(replication=2),
                    integrity=IntegrityConfig(
                        enabled=TriState.TRUE,
                        verify_deadline_seconds=600,
                        verify_deadline_raw="10m",
                    ),
                    conf_path=str(root / "etc" / "pelago" / "archive.toml"),
                )
                save_vault_config(archive_cfg)

                with VaultStateDB("media") as mdb:
                    mdb.upsert_replica_manifest_batch(
                        [
                            ReplicaManifestEntry(
                                unit_rel="Shows",
                                file_rel="ok.mkv",
                                size_bytes=2048,
                                blake2b="11" * 32,
                                disks_csv="disk01,disk02",
                                synced_at=1000.0,
                                verified_at=1000.0,
                            ),
                            ReplicaManifestEntry(
                                unit_rel="Shows",
                                file_rel="late.mkv",
                                size_bytes=4096,
                                blake2b="22" * 32,
                                disks_csv="disk01,disk02",
                                synced_at=100.0,
                                verified_at=100.0,
                            ),
                        ]
                    )
                    mdb.set_integrity_pacing_state(
                        {
                            "budget_deficit": "1",
                            "budget_deficit_streak": "3",
                            "required_bytes_per_pass": "8192",
                            "achieved_bytes_per_pass": "1024",
                            "last_pass_at": "1090.0",
                        }
                    )

                with VaultStateDB("archive"):
                    pass
                archive_db_path = Path(env["PELAGO_STATE_DIR"]) / "vaults" / "archive.db"
                archive_db_path.write_bytes(b"corrupt-db-payload" * 100)

                backend = TestBackend()
                snap = collect_top_snapshot(backend=backend, state=TopTrackerState())

                self.assertEqual(snap["db_errors"], ["archive"])
                self.assertEqual(snap["integrity_overdue_files"], 1)
                self.assertTrue(snap["integrity_budget_deficit"])
                self.assertEqual(snap["pools"][0]["db_errors"], ["archive"])
                self.assertEqual(snap["pools"][0]["integrity_overdue_files"], 1)
                self.assertTrue(snap["pools"][0]["integrity_budget_deficit"])

                media_row = next(v for v in snap["vaults"] if v["vault"] == "media")
                archive_row = next(v for v in snap["vaults"] if v["vault"] == "archive")
                self.assertEqual(media_row["db_health"]["status"], "ok")
                self.assertEqual(media_row["integrity_summary"]["overdue_files"], 1)
                self.assertTrue(media_row["integrity_summary"]["budget_deficit"])
                self.assertEqual(archive_row["db_health"]["status"], "corrupt")
                self.assertIsNone(archive_row["integrity_summary"])

                lines = render_top_lines(
                    snap, rows=40, cols=160, once=True, use_color=False, use_ascii=True
                )
                joined = "\n".join(lines)
                self.assertIn("[DB-ERROR]", joined)
                self.assertIn("[INTEGRITY-OVERDUE]", joined)
                self.assertIn("[INTEGRITY-BUDGET]", joined)
                self.assertIn("Integrity: 2/2 (1 ok)", joined)

                from pelago.top import run_top_cli

                buf_json = io.StringIO()
                with contextlib.redirect_stdout(buf_json):
                    self.assertEqual(run_top_cli(["--once", "--json"], backend=backend), 0)
                parsed = json.loads(buf_json.getvalue())
                self.assertEqual(parsed["db_errors"], ["archive"])
                self.assertEqual(parsed["integrity_overdue_files"], 1)
                self.assertTrue(parsed["integrity_budget_deficit"])

                buf_txt = io.StringIO()
                with contextlib.redirect_stdout(buf_txt):
                    self.assertEqual(run_top_cli(["--once"], backend=backend), 0)
                self.assertIn("[DB-ERROR]", buf_txt.getvalue())
                self.assertIn("[INTEGRITY-OVERDUE]", buf_txt.getvalue())
                self.assertIn("[INTEGRITY-BUDGET]", buf_txt.getvalue())
