"""Unit tests for pelago.cli, pelago.ctl, pelago.setup, and bin wrappers."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import types
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from pelago import __version__
from pelago.cli import main as cli_main
from pelago.conf import (
    load_pool_config,
    load_vault_config,
    save_pool_config,
    save_vault_config,
)
from pelago.copier import (
    archive_to_conflicts,
    compute_file_blake2b,
    replicate_conflict_archive,
)
from pelago.ctl import (
    collect_pool_status,
    collect_vault_status,
    run_config_cli,
    run_conflicts_cli,
    run_db_cli,
    run_init_cli,
    run_pool_cli,
    run_stage_add_cli,
    run_stage_evict_cli,
    run_stage_remove_cli,
    run_status_cli,
)
from pelago.models import (
    BalanceStrategy,
    DiskFilesystem,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    PoolConfig,
    RebalanceConfig,
    ReplicaConflict,
    ReplicaManifestEntry,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TriState,
    VaultConfig,
)
from pelago.scanner import scan_branch_units_cached
from pelago.setup import (
    _lock_unmounted_dir,
    ensure_timer_enabled,
    render_disk_mount_unit,
    render_vault_mount_unit,
    run_setup_cli,
    setup_pool,
    sync_vault_live_options,
)
from pelago.state_db import CatalogEntry, DirCacheEntry, LogSilenceState, VaultStateDB
from pelago.sys_ops import FileLock, TestBackend, vault_lock_path

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _setup_env(tmp: str, *, include_presets: bool = False) -> dict[str, str]:
    root = Path(tmp)
    env = {
        "PELAGO_TEST_MODE": "1",
        "PELAGO_CONF_DIR": str(root / "etc" / "pelago"),
        "PELAGO_POOL_DIR": str(root / "etc" / "pelago" / "pools"),
        "PELAGO_STATE_DIR": str(root / "var" / "lib" / "pelago"),
        "PELAGO_LOG_DIR": str(root / "var" / "log" / "pelago"),
        "PELAGO_LOCK_DIR": str(root / "run" / "pelago"),
        "PELAGO_SYSTEMD_UNIT_DIR": str(root / "etc" / "systemd" / "system"),
    }
    for k, v in env.items():
        if k != "PELAGO_TEST_MODE":
            Path(v).mkdir(parents=True, exist_ok=True)
    if include_presets:
        share_dir = root / "share" / "pelago"
        (share_dir / "presets").mkdir(parents=True, exist_ok=True)
        (share_dir / "systemd").mkdir(parents=True, exist_ok=True)
        env["PELAGO_SHARE_DIR"] = str(share_dir)
    else:
        env["PELAGO_SHARE_DIR"] = str(_REPO_ROOT / "share")
    return env


class CliRoutingTests(unittest.TestCase):
    def test_version_help_and_missing_vault_arg_errors(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(cli_main(["--version"]), 0)
        self.assertIn(__version__, buf.getvalue())

        for bad_args in (
            ["-v"],
            ["rebalance", "-v"],
            ["status", "--vault"],
            ["setup", "-v"],
            ["migrate", "-v"],
        ):
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = cli_main(bad_args)
            self.assertNotEqual(rc, 0, f"expected non-zero for {bad_args}")
            self.assertIn("requires", err.getvalue().lower())

    def test_global_flags_before_and_after_subcommands(self) -> None:
        calls: list[tuple[str, object]] = []

        def _rebalance(argv, *, vault_name=None, simulate=False, json_output=False) -> int:
            calls.append(("rebalance", (argv, vault_name, simulate, json_output)))
            return 0

        def _rec_vault(
            vault_name,
            *,
            backend=None,
            simulate=False,
            plan_only=False,
            sync_dirs_only=False,
            mirrors_only=False,
            force_prune=False,
            incoming_size=0,
            json_output=False,
            full_scan=False,
        ) -> int:
            calls.append(
                (
                    "reconcile_vault",
                    (
                        vault_name,
                        simulate,
                        plan_only,
                        sync_dirs_only,
                        mirrors_only,
                        force_prune,
                        incoming_size,
                        json_output,
                        full_scan,
                    ),
                )
            )
            return 0

        def _rec_pool(
            pool_name,
            *,
            backend=None,
            simulate=False,
            plan_only=False,
            json_output=False,
            force_prune=False,
            full_scan=False,
        ) -> int:
            calls.append(
                ("reconcile_pool", (pool_name, simulate, plan_only, json_output, force_prune, full_scan))
            )
            return 0

        fake_rec = types.SimpleNamespace(
            run_rebalance_cli=_rebalance,
            reconcile_vault=_rec_vault,
            reconcile_pool=_rec_pool,
        )

        def _migrate(argv, *, vault_name=None, simulate=False, json_output=False) -> int:
            calls.append(("migrate", (argv, vault_name, simulate, json_output)))
            return 0

        fake_mig = types.SimpleNamespace(run_migrate_cli=_migrate)

        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            with (
                mock.patch.dict(os.environ, env, clear=False),
                mock.patch.dict(sys.modules, {"pelago.reconcile": fake_rec, "pelago.migrate": fake_mig}),
            ):
                save_vault_config(
                    VaultConfig(
                        name="media",
                        mount=str(Path(tmp) / "mnt" / "media"),
                        pool="main",
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "media.toml"),
                    )
                )
                save_pool_config(
                    PoolConfig(
                        name="main",
                        disk_mount_base=str(Path(tmp) / "mnt" / "disks"),
                        disk_label_prefix="PELAGO",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "main.toml"),
                    )
                )
                self.assertEqual(
                    cli_main(["--simulate", "-v", "media", "rebalance", "--plan", "--json"]),
                    0,
                )
                self.assertEqual(
                    cli_main(["reconcile", "--vault", "media", "--sync-dirs", "--dry-run", "--incoming-size", "1G"]),
                    0,
                )
                self.assertEqual(
                    cli_main(["reconcile", "--pool", "main", "--plan", "--force-prune", "--json"]),
                    0,
                )
                self.assertEqual(
                    cli_main(["migrate", "add", "/legacy/src", "-v", "media", "--dry-run"]),
                    0,
                )

        self.assertEqual(calls[0], ("rebalance", (["--plan"], "media", True, True)))
        self.assertEqual(
            calls[1],
            ("reconcile_vault", ("media", True, False, True, False, False, 1024**3, False, False)),
        )
        self.assertEqual(calls[2], ("reconcile_pool", ("main", False, True, True, True, False)))
        self.assertEqual(calls[3], ("migrate", (["add", "/legacy/src"], "media", True, False)))

    def test_cli_reconcile_rebalance_alias_symmetry_and_help(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(cli_main(["--help"]), 0)
        help_out = buf.getvalue()
        self.assertNotIn("parity-safe", help_out)
        self.assertNotIn("1.0.0 .toml", help_out)

        rec_calls: list[dict[str, object]] = []

        def _rec_vault(vault_name: str, **kwargs: object) -> int:
            rec_calls.append({"vault": vault_name, **kwargs})
            return 0

        fake_rec = types.SimpleNamespace(reconcile_vault=_rec_vault, reconcile_pool=lambda *a, **k: 0)
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            with (
                mock.patch.dict(os.environ, env, clear=False),
                mock.patch.dict(sys.modules, {"pelago.reconcile": fake_rec}),
            ):
                save_vault_config(
                    VaultConfig(
                        name="media",
                        mount=str(Path(tmp) / "mnt" / "media"),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "media.toml"),
                    )
                )
                self.assertEqual(
                    cli_main(["reconcile", "media", "--status", "--once", "--verbose"]),
                    0,
                )
        self.assertEqual(len(rec_calls), 1)
        self.assertTrue(rec_calls[0]["status_only"])
        self.assertTrue(rec_calls[0]["once"])
        self.assertTrue(rec_calls[0]["verbose"])

        with (
            mock.patch("pelago.reconcile.reconcile_pool", return_value=0) as pool_mock,
            mock.patch("pelago.reconcile.reconcile_vault", return_value=0) as vault_mock,
        ):
            self.assertEqual(cli_main(["rebalance", "-p", "main", "--plan", "--json"]), 0)
            self.assertEqual(cli_main(["rebalance", "media", "--sync-dirs-only"]), 0)
        pool_mock.assert_called_once_with(
            "main",
            simulate=False,
            plan_only=True,
            json_output=True,
            force_prune=False,
            full_scan=False,
        )
        self.assertTrue(vault_mock.call_args.kwargs["sync_dirs_only"])

    def test_pelago_top_argv0_and_bin_wrappers(self) -> None:
        with (
            mock.patch("pelago.cli.run_top_cli", return_value=0) as top_mock,
            mock.patch.object(sys, "argv", ["/usr/bin/pelago-top", "main", "--once", "--json"]),
        ):
            rc = cli_main(None)
        self.assertEqual(rc, 0)
        top_mock.assert_called_once_with(
            ["main", "--once"], vault_name=None, json_output=True
        )

        res = subprocess.run(
            [str(_REPO_ROOT / "bin" / "pelago"), "--version"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(res.returncode, 0)
        self.assertIn(__version__, res.stdout)

        res_top = subprocess.run(
            [str(_REPO_ROOT / "bin" / "pelago-top"), "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(res_top.returncode, 0)
        self.assertIn("Interactive keys", res_top.stdout)

    def test_cli_routing_for_conflicts_and_scrub(self) -> None:
        calls: list[tuple[str, object]] = []

        def _fake_scrub(
            argv: list[str],
            *,
            vault_name: str | None = None,
            simulate: bool = False,
            json_output: bool = False,
        ) -> int:
            calls.append(("scrub", (argv, vault_name, simulate, json_output)))
            return 0 if "--help" in argv else 2

        fake_rec = types.SimpleNamespace(run_scrub_cli=_fake_scrub)

        def _fake_conflicts(
            argv: list[str],
            *,
            vault_name: str | None = None,
            simulate: bool = False,
            json_output: bool = False,
        ) -> int:
            calls.append(("conflicts", (argv, vault_name, simulate, json_output)))
            return 0

        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            with (
                mock.patch.dict(os.environ, env, clear=False),
                mock.patch.dict(sys.modules, {"pelago.reconcile": fake_rec}),
                mock.patch("pelago.cli.run_conflicts_cli", side_effect=_fake_conflicts),
            ):
                rc_scrub = cli_main(
                    ["--simulate", "-v", "media", "scrub", "--repair", "--seed-missing", "--json"]
                )
                rc_conf = cli_main(["conflicts", "list", "--vault", "media", "--status", "open", "--json"])
                rc_help_s = cli_main(["help", "scrub"])
                rc_help_c = cli_main(["help", "conflicts"])

                usage_buf = io.StringIO()
                with contextlib.redirect_stdout(usage_buf):
                    self.assertEqual(cli_main(["--help"]), 0)

        self.assertEqual(rc_scrub, 2)
        self.assertEqual(rc_conf, 0)
        self.assertEqual(rc_help_s, 0)
        self.assertEqual(rc_help_c, 0)
        self.assertEqual(calls[0], ("scrub", (["--repair", "--seed-missing"], "media", True, True)))
        self.assertEqual(calls[1], ("conflicts", (["list", "--status", "open"], "media", False, True)))
        self.assertEqual(calls[2], ("scrub", (["--help"], None, False, False)))
        self.assertEqual(calls[3], ("conflicts", (["--help"], None, False, False)))
        self.assertIn("conflicts", usage_buf.getvalue())
        self.assertIn("scrub", usage_buf.getvalue())

    def test_cli_routing_for_db_and_full_scan(self) -> None:
        calls: list[tuple[str, object]] = []

        def _fake_db(
            argv: list[str],
            *,
            vault_name: str | None = None,
            simulate: bool = False,
            json_output: bool = False,
        ) -> int:
            calls.append(("db", (argv, vault_name, simulate, json_output)))
            return 0

        def _rec_vault(
            vault_name: str,
            *,
            backend: object = None,
            simulate: bool = False,
            plan_only: bool = False,
            sync_dirs_only: bool = False,
            mirrors_only: bool = False,
            force_prune: bool = False,
            incoming_size: int = 0,
            json_output: bool = False,
            full_scan: bool = False,
        ) -> int:
            calls.append(("reconcile_vault", (vault_name, simulate, plan_only, json_output, full_scan)))
            return 0

        def _rec_pool(
            pool_name: str,
            *,
            backend: object = None,
            simulate: bool = False,
            plan_only: bool = False,
            json_output: bool = False,
            force_prune: bool = False,
            full_scan: bool = False,
        ) -> int:
            calls.append(("reconcile_pool", (pool_name, simulate, plan_only, json_output, full_scan)))
            return 0

        fake_rec = types.SimpleNamespace(reconcile_vault=_rec_vault, reconcile_pool=_rec_pool)

        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                save_pool_config(
                    PoolConfig(
                        name="main",
                        disk_mount_base=str(Path(tmp) / "mnt" / "disks"),
                        disk_label_prefix="PELAGO",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "main.toml"),
                    )
                )
                save_vault_config(
                    VaultConfig(
                        name="media",
                        mount=str(Path(tmp) / "mnt" / "media"),
                        pool="main",
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "media.toml"),
                    )
                )

                help_buf = io.StringIO()
                with contextlib.redirect_stdout(help_buf):
                    self.assertEqual(cli_main(["--help"]), 0)
                    self.assertEqual(cli_main(["help", "db"]), 0)
                    self.assertEqual(cli_main(["reconcile", "--help"]), 0)
                    self.assertEqual(run_pool_cli(["reconcile", "--help"]), 0)
                help_text = help_buf.getvalue()
                self.assertIn("db <subcmd>", help_text)
                self.assertIn("pelago db status", help_text)
                self.assertIn("pelago db repair", help_text)
                self.assertIn("--full-scan", help_text)

                with (
                    mock.patch("pelago.cli.run_db_cli", side_effect=_fake_db),
                    mock.patch.dict(sys.modules, {"pelago.reconcile": fake_rec}),
                ):
                    self.assertEqual(
                        cli_main(["-v", "media", "--simulate", "db", "repair", "--force", "--json"]),
                        0,
                    )
                    self.assertEqual(
                        cli_main(["reconcile", "-v", "media", "--full-scan", "--plan"]),
                        0,
                    )
                    self.assertEqual(
                        cli_main(["reconcile", "-v", "media", "--plan"]),
                        0,
                    )
                    self.assertEqual(
                        cli_main(["reconcile", "--pool", "main", "--full-scan", "--json"]),
                        0,
                    )
                    self.assertEqual(
                        run_pool_cli(["reconcile", "main", "--full-scan", "--simulate"]),
                        0,
                    )
                    self.assertEqual(
                        run_pool_cli(["reconcile", "main", "--simulate"]),
                        0,
                    )

        self.assertEqual(calls[0], ("db", (["repair", "--force"], "media", True, True)))
        self.assertEqual(calls[1], ("reconcile_vault", ("media", False, True, False, True)))
        self.assertEqual(calls[2], ("reconcile_vault", ("media", False, True, False, False)))
        self.assertEqual(calls[3], ("reconcile_pool", ("main", False, False, True, True)))
        self.assertEqual(calls[4], ("reconcile_pool", ("main", True, False, False, True)))
        self.assertEqual(calls[5], ("reconcile_pool", ("main", True, False, False, False)))


class CtlCommandsTests(unittest.TestCase):
    def test_init_with_toml_and_conf_presets_and_pool_attach(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp, include_presets=True)
            share_presets = Path(env["PELAGO_SHARE_DIR"]) / "presets"
            (share_presets / "fastmedia.toml").write_text(
                'vault_mount = "@VAULT_MOUNT@"\n'
                'user = "@VAULT_USER@"\n'
                "[storage]\n"
                'balance_strategy = "equal-free"\n'
                "replication = 1\n",
                encoding="utf-8",
            )
            (share_presets / "legacy.conf").write_text(
                'BALANCE_STRATEGY="equal-used"\nREPLICATION="2"\nCACHE_FILES="full"\n',
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, env, clear=False):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    self.assertEqual(run_init_cli(["--list-presets"]), 0)
                self.assertIn("fastmedia", out.getvalue())
                self.assertIn("legacy", out.getvalue())

                save_pool_config(
                    PoolConfig(
                        name="pool0",
                        disk_mount_base="/mnt/pool0",
                        disk_label_prefix="PELAGO",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "pool0.toml"),
                    )
                )
                rc1 = run_init_cli(["media", "--preset", "fastmedia", "--pool", "pool0"])
                self.assertEqual(rc1, 0)
                v1 = load_vault_config("media")
                self.assertEqual(v1.pool, "pool0")
                self.assertEqual(v1.storage.balance_strategy, BalanceStrategy.EQUAL_FREE)

                rc2 = run_init_cli(["legacyv", "--preset", "legacy", "--mount", "/mnt/legacyv"])
                self.assertEqual(rc2, 0)
                v2 = load_vault_config("legacyv")
                self.assertEqual(v2.storage.balance_strategy, BalanceStrategy.EQUAL_USED)
                self.assertEqual(v2.storage.replication, 2)

                # Missing --preset value fails with "requires"
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    self.assertEqual(run_init_cli(["bad", "--preset"]), 1)
                self.assertIn("requires", err.getvalue().lower())

    def test_status_json_and_text_with_pool_mirrors_staging_and_transfers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            disk_base = root / "mnt" / "disks"
            br1 = disk_base / "disk01" / "main"
            br_reap = disk_base / "disk01" / "tmp"
            stage_dir = root / "mnt" / "nvme"
            mir_dir = root / "mnt" / "backup"
            vault_mnt = root / "mnt" / "main"
            tmp_mnt = root / "mnt" / "tmp"
            for p in (br1, br_reap, stage_dir, mir_dir, vault_mnt, tmp_mnt):
                p.mkdir(parents=True, exist_ok=True)
            (br_reap / "reap.dat").write_bytes(b"r" * 4096)
            staged_f = stage_dir / "Shows" / "s01.mkv"
            staged_f.parent.mkdir(parents=True, exist_ok=True)
            staged_f.write_bytes(b"x" * 1024)

            with mock.patch.dict(os.environ, env, clear=False):
                save_pool_config(
                    PoolConfig(
                        name="p1",
                        disk_mount_base=str(disk_base),
                        disk_label_prefix="PELAGO",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "p1.toml"),
                    )
                )
                save_vault_config(
                    VaultConfig(
                        name="main",
                        mount=str(vault_mnt),
                        pool="p1",
                        branch_subdir="main",
                        storage=StorageConfig(replication=1, drop_cache_on_close=False),
                        staging=StagingConfig(paths=(StageSpec(path=str(stage_dir), ttl_seconds=600),)),
                        mirrors=MirrorsConfig(
                            paths=(
                                MirrorSpec(
                                    path=str(mir_dir),
                                    mode=MirrorMode.MIRROR,
                                    transient=True,
                                    stale_after_seconds=60,
                                ),
                            )
                        ),
                        rebalance=RebalanceConfig(priority=75),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "main.toml"),
                    )
                )
                save_vault_config(
                    VaultConfig(
                        name="tmpvault",
                        mount=str(tmp_mnt),
                        pool="p1",
                        branch_subdir="tmp",
                        storage=StorageConfig(replication=-1),
                        rebalance=RebalanceConfig(priority=10),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "tmpvault.toml"),
                    )
                )

                fs = os.stat(staged_f)
                with VaultStateDB("main") as vdb:
                    vdb.upsert_catalog_entry(
                        CatalogEntry(
                            stage_root=str(stage_dir),
                            rel_path="Shows/s01.mkv",
                            size_bytes=fs.st_size,
                            mtime_ns=fs.st_mtime_ns,
                            disks_csv="disk01",
                            origin="live",
                            synced_at=50.0,
                        )
                    )
                    vdb.set_log_silence(
                        LogSilenceState(
                            channel="reconcile",
                            sig="busy",
                            tag="REBALANCE-BUSY",
                            first_ts=10.0,
                            silenced=True,
                            suppressed_count=4,
                        )
                    )

                backend = TestBackend()
                out_txt = io.StringIO()
                with contextlib.redirect_stdout(out_txt):
                    rc = run_status_cli(["main"], backend=backend)
                self.assertEqual(rc, 0)
                txt = out_txt.getvalue()
                self.assertIn("Priority   : 75", txt)
                self.assertIn("drop-on-close=0", txt)
                self.assertIn("warm=1 (1.00 KiB)", txt)
                self.assertIn("silenced", txt)

                out_json = io.StringIO()
                with contextlib.redirect_stdout(out_json):
                    rc_j = run_status_cli(["--all", "--json"], backend=backend)
                self.assertEqual(rc_j, 0)
                payload = json.loads(out_json.getvalue())
                self.assertEqual(len(payload["vaults"]), 2)

                out_pool = io.StringIO()
                with contextlib.redirect_stdout(out_pool):
                    rc_p = run_pool_cli(["status", "p1", "--json"], backend=backend)
                self.assertEqual(rc_p, 0)
                pool_json = json.loads(out_pool.getvalue())
                self.assertEqual(pool_json["pool"], "p1")

    def test_stage_add_partial_merge_and_pool_stage_add(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            s_dir = root / "mnt" / "nvme"
            s_dir.mkdir(parents=True, exist_ok=True)
            with mock.patch.dict(os.environ, env, clear=False):
                save_vault_config(
                    VaultConfig(
                        name="v1",
                        mount=str(root / "mnt" / "v1"),
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=Path(env["PELAGO_CONF_DIR"]) / "v1.toml",
                    )
                )
                backend = TestBackend()
                self.assertEqual(
                    run_stage_add_cli(
                        ["v1", str(s_dir), "--ttl", "12h", "--high-water", "85"],
                        backend=backend,
                    ),
                    0,
                )
                # Second call merges ONLY --backfill-age without wiping ttl=43200 or high_water=85
                self.assertEqual(
                    run_stage_add_cli(["v1", str(s_dir), "--backfill-age", "7d"], backend=backend),
                    0,
                )
                v_loaded = load_vault_config("v1")
                spec = v_loaded.staging.paths[0]
                self.assertEqual(spec.ttl_seconds, 12 * 3600)
                self.assertEqual(spec.high_water_pct, 85)
                self.assertEqual(spec.backfill_age_seconds, 7 * 86400)

                # Also verify pool stage-add partial merge
                save_pool_config(
                    PoolConfig(
                        name="p1",
                        disk_mount_base=str(root / "mnt" / "p1"),
                        disk_label_prefix="PELAGO",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "p1.toml"),
                    )
                )
                p_stage = root / "mnt" / "pool-nvme"
                p_stage.mkdir(parents=True, exist_ok=True)
                self.assertEqual(
                    run_pool_cli(["stage-add", "p1", str(p_stage), "--ttl", "6h"], backend=backend),
                    0,
                )
                self.assertEqual(
                    run_pool_cli(
                        ["stage-add", "p1", str(p_stage), "--low-water", "50"], backend=backend
                    ),
                    0,
                )
                p_loaded = load_pool_config("p1")
                self.assertEqual(p_loaded.staging[0].ttl_seconds, 6 * 3600)
                self.assertEqual(p_loaded.staging[0].low_water_pct, 50)

    def test_stage_evict_evicts_replicated_and_skips_open_writer_or_missing_replica(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            dbase = root / "mnt" / "disks"
            br1 = dbase / "disk01" / "v1"
            sdir = root / "mnt" / "stage"
            (br1 / "Movies").mkdir(parents=True, exist_ok=True)
            (sdir / "Movies").mkdir(parents=True, exist_ok=True)

            safe_file = sdir / "Movies" / "safe.mkv"
            busy_file = sdir / "Movies" / "busy.mkv"
            norep_file = sdir / "Movies" / "noreplica.mkv"
            safe_file.write_bytes(b"a" * 512)
            busy_file.write_bytes(b"b" * 512)
            norep_file.write_bytes(b"c" * 512)

            # Live HDD copies for safe & busy, NOT for noreplica
            (br1 / "Movies" / "safe.mkv").write_bytes(b"a" * 512)
            (br1 / "Movies" / "busy.mkv").write_bytes(b"b" * 512)

            # Backdate staging mtimes so they are older than TTL=60s
            old_ts = 1_000_000.0
            for f in (safe_file, busy_file, norep_file):
                os.utime(f, (old_ts, old_ts))

            with mock.patch.dict(os.environ, env, clear=False):
                save_vault_config(
                    VaultConfig(
                        name="v1",
                        mount=str(root / "mnt" / "v1"),
                        disk_mount_base=str(dbase),
                        branch_subdir="v1",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        storage=StorageConfig(replication=1),
                        staging=StagingConfig(paths=(StageSpec(path=str(sdir), ttl_seconds=60),)),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "v1.toml"),
                    )
                )
                with VaultStateDB("v1") as vdb:
                    for rel, p in (
                        ("Movies/safe.mkv", safe_file),
                        ("Movies/busy.mkv", busy_file),
                        ("Movies/noreplica.mkv", norep_file),
                    ):
                        st = os.stat(p)
                        vdb.upsert_catalog_entry(
                            CatalogEntry(
                                stage_root=str(sdir),
                                rel_path=rel,
                                size_bytes=st.st_size,
                                mtime_ns=st.st_mtime_ns,
                                disks_csv="disk01",
                                origin="live",
                                synced_at=10.0,
                            )
                        )

                class _LeaseTestBackend(TestBackend):
                    def probe_rdlock_lease(self, fd: int) -> bool | None:
                        return os.readlink(f"/proc/self/fd/{fd}").endswith("busy.mkv")

                backend = _LeaseTestBackend()

                # Dry-run must leave all files intact
                self.assertEqual(
                    run_stage_evict_cli(["v1", "--all", "--dry-run"], backend=backend),
                    0,
                )
                self.assertTrue(safe_file.exists())

                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    rc = run_stage_evict_cli(["v1", "--all"], backend=backend)
                self.assertEqual(rc, 0)
                self.assertIn("live HDD copies=0", err.getvalue())

                self.assertFalse(safe_file.exists())
                self.assertTrue(busy_file.exists())
                self.assertTrue(norep_file.exists())

                with VaultStateDB("v1", readonly=True) as vdb:
                    cat = {e.rel_path for e in vdb.list_catalog_entries(str(sdir))}
                self.assertNotIn("Movies/safe.mkv", cat)
                self.assertIn("Movies/busy.mkv", cat)

    def test_config_reserved_stub(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run_config_cli([]), 0)
        self.assertIn("reserved", out.getvalue().lower())

        out_help = io.StringIO()
        with contextlib.redirect_stdout(out_help):
            self.assertEqual(run_config_cli(["--help"]), 0)
        self.assertIn("Usage: pelago config", out_help.getvalue())

        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(run_config_cli(["migrate"]), 1)
        self.assertIn("Unknown config subcommand", err.getvalue())
    def test_stage_evict_excludes_drained_with_multi_segment_branch_subdir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            dbase = root / "mnt" / "disks"
            br1 = dbase / "disk01" / "team" / "media"
            br2 = dbase / "disk02" / "team" / "media"
            sdir = root / "mnt" / "nvme"
            br1.mkdir(parents=True, exist_ok=True)
            br2.mkdir(parents=True, exist_ok=True)
            sdir.mkdir(parents=True, exist_ok=True)

            sf = sdir / "clip.mkv"
            sf.write_bytes(b"z" * 256)
            (br1 / "clip.mkv").write_bytes(b"z" * 256)

            with mock.patch.dict(os.environ, env, clear=False):
                save_vault_config(
                    VaultConfig(
                        name="v1",
                        mount=str(root / "mnt" / "v1"),
                        disk_mount_base=str(dbase),
                        branch_subdir="team/media",
                        disks=(
                            DiskSpec(slot="01", device="d1", state=DiskState.DRAINED),
                            DiskSpec(slot="02", device="d2", state=DiskState.NORMAL),
                        ),
                        storage=StorageConfig(replication=1),
                        staging=StagingConfig(paths=(StageSpec(path=str(sdir), ttl_seconds=60),)),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "v1.toml"),
                    )
                )
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    rc = run_stage_evict_cli(["v1", "--all", "--force"], backend=TestBackend())
                self.assertEqual(rc, 0)
                self.assertIn("live HDD copies=0 < required=1", err.getvalue())
                self.assertTrue(sf.exists())

    def test_stage_remove_sets_and_restores_force_flush_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            dbase = root / "mnt" / "disks"
            br1 = dbase / "disk01" / "v1"
            sdir = root / "mnt" / "nvme"
            br1.mkdir(parents=True, exist_ok=True)
            sdir.mkdir(parents=True, exist_ok=True)
            sf = sdir / "fresh.mkv"
            sf.write_bytes(b"k" * 128)

            observed_env: list[str | None] = []

            def _fake_reconcile(vault_name: str, **_kw: object) -> int:
                observed_env.append(os.environ.get("PELAGO_FORCE_FLUSH_STAGE"))
                (br1 / "fresh.mkv").write_bytes(b"k" * 128)
                sf.unlink()
                return 0

            fake_rec = types.SimpleNamespace(reconcile_vault=_fake_reconcile)
            with (
                mock.patch.dict(os.environ, env, clear=False),
                mock.patch.dict(sys.modules, {"pelago.reconcile": fake_rec}),
            ):
                os.environ.pop("PELAGO_FORCE_FLUSH_STAGE", None)
                save_vault_config(
                    VaultConfig(
                        name="v1",
                        mount=str(root / "mnt" / "v1"),
                        disk_mount_base=str(dbase),
                        branch_subdir="v1",
                        disks=(DiskSpec(slot="01", device="d1"),),
                        staging=StagingConfig(paths=(StageSpec(path=str(sdir), ttl_seconds=86400),)),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "v1.toml"),
                    )
                )
                rc = run_stage_remove_cli(["v1", str(sdir)], backend=TestBackend())
                self.assertEqual(rc, 0)
                self.assertEqual(observed_env, [str(sdir).rstrip("/")])
                self.assertNotIn("PELAGO_FORCE_FLUSH_STAGE", os.environ)

    def test_pool_mirror_add_chowns_and_chmods_vault_subdir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            mir_root = root / "mnt" / "mirror"
            mir_root.mkdir(parents=True, exist_ok=True)
            with mock.patch.dict(os.environ, env, clear=False):
                pcfg = PoolConfig(
                    name="p1",
                    disk_mount_base=str(root / "mnt" / "disks"),
                    disk_label_prefix="PELAGO",
                    disks=(DiskSpec(slot="01", device="d1"),),
                    conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "p1.toml"),
                )
                save_pool_config(pcfg)
                save_vault_config(
                    VaultConfig(
                        name="teammedia",
                        mount=str(root / "mnt" / "teammedia"),
                        pool="p1",
                        branch_subdir="team/media",
                        user="alice",
                        group="media",
                        storage=StorageConfig(replication=1),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "teammedia.toml"),
                    )
                )
                dest = str(mir_root / "team" / "media")
                pw_entry = types.SimpleNamespace(pw_uid=1001)
                gr_entry = types.SimpleNamespace(gr_gid=1002)
                with (
                    mock.patch("pelago.ctl.os.geteuid", return_value=0),
                    mock.patch("pelago.ctl.pwd.getpwnam", return_value=pw_entry),
                    mock.patch("pelago.ctl.grp.getgrnam", return_value=gr_entry),
                    mock.patch("pelago.ctl.os.chown") as chown_mock,
                    mock.patch("pelago.ctl.os.chmod") as chmod_mock,
                ):
                    rc = run_pool_cli(
                        ["mirror-add", "p1", str(mir_root), "--mode=mirror"],
                        backend=TestBackend(),
                    )
                self.assertEqual(rc, 0)
                chown_mock.assert_called_with(dest, 1001, 1002)
                chmod_mock.assert_called_with(dest, 0o775)


class SetupCommandsTests(unittest.TestCase):
    def test_render_units_live_xattrs_and_timer_selection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            unit_dir = Path(env["PELAGO_SYSTEMD_UNIT_DIR"])

            disk_unit = render_disk_mount_unit(
                "mainpool",
                "01",
                "ata-DISK_1",
                "PELAGO01",
                "/mnt/pool/disk01",
                unit_dir=unit_dir,
            )
            self.assertTrue(disk_unit.is_file())
            disk_txt = disk_unit.read_text(encoding="utf-8")
            self.assertIn("/dev/disk/by-label/PELAGO01", disk_txt)
            self.assertIn("ata-DISK_1", disk_txt)

            with mock.patch.dict(os.environ, env, clear=False):
                pcfg = PoolConfig(
                    name="mainpool",
                    disk_mount_base=str(root / "mnt" / "disks"),
                    disk_label_prefix="PELAGO",
                    disks=(DiskSpec(slot="01", device="ata-DISK_1"),),
                    conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "mainpool.toml"),
                )
                save_pool_config(pcfg)
                vcfg = VaultConfig(
                    name="media",
                    mount=str(root / "mnt" / "media"),
                    pool="mainpool",
                    pool_config=pcfg,
                    branch_subdir="media",
                    storage=StorageConfig(drop_cache_on_close=False),
                    conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "media.toml"),
                )
                save_vault_config(vcfg)

                v_unit = render_vault_mount_unit(vcfg, unit_dir=unit_dir)
                self.assertTrue(v_unit.is_file())
                self.assertIn("dropcacheonclose=false", v_unit.read_text(encoding="utf-8"))

                setxattr_calls: list[tuple[str, str, str]] = []
                systemctl_calls: list[list[str]] = []

                class _FakeSetupBackend(TestBackend):
                    def is_mounted(self, path: str | Path) -> bool:
                        return os.fspath(path) == vcfg.mount

                    def setxattr(
                        self,
                        path: str | Path,
                        attr: str,
                        value: bytes | str,
                        flags: int = 0,
                        *,
                        follow_symlinks: bool = True,
                    ) -> None:
                        val_str = (
                            value.decode("utf-8") if isinstance(value, bytes) else value
                        )
                        setxattr_calls.append((os.fspath(path), attr, val_str))

                    def systemctl(self, args: list[str]) -> subprocess.CompletedProcess[str]:
                        systemctl_calls.append(args)
                        return subprocess.CompletedProcess(["systemctl", *args], 0, "", "")

                fake_b = _FakeSetupBackend()
                sync_vault_live_options(vcfg, backend=fake_b)
                xattr_map = {name: val for _, name, val in setxattr_calls}
                self.assertEqual(xattr_map["user.mergerfs.dropcacheonclose"], "false")
                self.assertIn("user.mergerfs.category.create", xattr_map)

                # Pooled vault enables pelago-pool-reconcile@<pool>.timer
                ensure_timer_enabled(vcfg, backend=fake_b)
                # Standalone vault enables pelago-reconcile@<vault>.timer
                standalone = VaultConfig(
                    name="solo",
                    mount=str(root / "mnt" / "solo"),
                    disks=(DiskSpec(slot="01", device="ata-DISK_2"),),
                )
                ensure_timer_enabled(standalone, backend=fake_b)

                self.assertIn(["enable", "--now", "pelago-pool-reconcile@mainpool.timer"], systemctl_calls)
                self.assertIn(["enable", "--now", "pelago-reconcile@solo.timer"], systemctl_calls)

                # Dry-run setup CLI succeeds cleanly
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    rc = run_setup_cli(["media"], simulate=True, backend=fake_b)
                self.assertEqual(rc, 0)
                self.assertIn("[SIMULATE]", out.getvalue())

    def test_status_isolates_pelago_test_branches_for_pool_reapable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            d1 = root / "disks" / "disk01"
            d2 = root / "disks" / "disk02"
            for d in (d1, d2):
                (d / "media").mkdir(parents=True)
                (d / "plots").mkdir(parents=True)
                (d / "media" / ".pelago-test-df").write_text("1000 500\n", encoding="utf-8")
                (d / "plots" / ".pelago-test-df").write_text("1000 500\n", encoding="utf-8")
            (d1 / "plots" / "new.plot").write_bytes(b"P" * 80)

            env = {
                "PELAGO_CONF_DIR": str(root / "etc" / "vaults.d"),
                "PELAGO_POOL_DIR": str(root / "etc" / "pools.d"),
                "PELAGO_STATE_DIR": str(root / "state"),
                "PELAGO_TEST_MODE": "1",
                "PELAGO_TEST_BRANCHES": f"{d1 / 'media'}=RW:{d2 / 'media'}=RW",
            }
            with mock.patch.dict(os.environ, env):
                pcfg = PoolConfig(
                    name="prpool",
                    disk_mount_base=str(root / "disks"),
                    disk_label_prefix="pr-",
                    disks=(
                        DiskSpec(slot="01", device="ata-1"),
                        DiskSpec(slot="02", device="ata-2"),
                    ),
                    conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "prpool.toml"),
                )
                save_pool_config(pcfg)
                save_vault_config(
                    VaultConfig(
                        name="pr_media",
                        pool="prpool",
                        pool_config=pcfg,
                        mount=str(root / "mnt" / "pr_media"),
                        branch_subdir="media",
                        storage=StorageConfig(replication=1, min_free_bytes=100),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "pr_media.toml"),
                    )
                )
                save_vault_config(
                    VaultConfig(
                        name="pr_plots",
                        pool="prpool",
                        pool_config=pcfg,
                        mount=str(root / "mnt" / "pr_plots"),
                        branch_subdir="plots",
                        storage=StorageConfig(replication=-1, min_free_bytes=100),
                        conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "pr_plots.toml"),
                    )
                )

                pool_st = collect_pool_status("prpool")
                self.assertEqual(pool_st["reapable"]["total_bytes"], 80)
                self.assertEqual(pool_st["reapable"]["total_files"], 1)

                media_st = collect_vault_status("pr_media")
                self.assertEqual(media_st["reapable"]["total_bytes"], 80)
                self.assertGreater(media_st["effective_free_bytes"], media_st["raw_free_bytes"])

                plots_st = collect_vault_status("pr_plots")
                self.assertEqual(plots_st["reapable"]["total_bytes"], 80)
                self.assertEqual(plots_st["reapable"]["total_files"], 1)

                # Reapable headroom scans should only scan REPLICATION < 0 vaults
                from pelago.scanner import scan_pool_snapshot as real_scan

                seen_vault_sets: list[list[str]] = []

                def _spy_scan(*args: object, **kwargs: object) -> object:
                    v_arg = kwargs.get("vaults")
                    if isinstance(v_arg, list | tuple):
                        seen_vault_sets.append([v.name for v in v_arg])
                    return real_scan(*args, **kwargs)  # type: ignore[arg-type]

                with mock.patch("pelago.ctl.scan_pool_snapshot", side_effect=_spy_scan):
                    collect_pool_status("prpool")
                    collect_vault_status("pr_media")
                self.assertEqual(seen_vault_sets, [["pr_plots"], ["pr_plots"]])


class ConflictsCliTests(unittest.TestCase):
    def _build_replicated_vault_with_conflict(
        self, root: Path, env: dict[str, str]
    ) -> tuple[VaultConfig, Path, Path, Path, str]:
        dbase = root / "mnt" / "disks"
        br1 = dbase / "disk01" / "images"
        br2 = dbase / "disk02" / "images"
        br1.mkdir(parents=True, exist_ok=True)
        br2.mkdir(parents=True, exist_ok=True)

        pcfg = PoolConfig(
            name="mainpool",
            disk_mount_base=str(dbase),
            disk_label_prefix="PELAGO",
            disks=(
                DiskSpec(slot="01", device="d1"),
                DiskSpec(slot="02", device="d2"),
            ),
            conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "mainpool.toml"),
        )
        save_pool_config(pcfg)
        vcfg = VaultConfig(
            name="images",
            mount=str(root / "mnt" / "images"),
            pool="mainpool",
            pool_config=pcfg,
            branch_subdir="images",
            storage=StorageConfig(replication=2),
            conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "images.toml"),
        )
        save_vault_config(vcfg)

        # Canonical winner content on disk01 & disk02
        canon1 = br1 / "Album" / "pic.jpg"
        canon2 = br2 / "Album" / "pic.jpg"
        canon1.parent.mkdir(parents=True, exist_ok=True)
        canon2.parent.mkdir(parents=True, exist_ok=True)
        canon1.write_bytes(b"WINNER-NEW-DATA")
        canon2.write_bytes(b"WINNER-NEW-DATA")
        os.utime(canon1, ns=(2_000_000_000, 2_000_000_000))
        os.utime(canon2, ns=(2_000_000_000, 2_000_000_000))

        # Archive loser version to .pelago-conflicts/ and replicate across disk01 + disk02
        loser_tmp = root / "tmp_loser" / "pic.jpg"
        loser_tmp.parent.mkdir(parents=True, exist_ok=True)
        loser_tmp.write_bytes(b"LOSER-OLD-VERSION")
        os.utime(loser_tmp, ns=(1_500_000_000, 1_500_000_000))
        loser_hash = compute_file_blake2b(loser_tmp)
        winner_hash = compute_file_blake2b(canon1)

        abs_arch, rel_arch = archive_to_conflicts(
            loser_tmp,
            br2,
            "Album/pic.jpg",
            disk_label="disk02",
            timestamp_label="20261123-120000",
            token="abcd",
        )
        arch_disks = replicate_conflict_archive(abs_arch, rel_arch, [br1, br2])
        self.assertEqual(set(arch_disks), {str(br1), str(br2)})

        cid = "conf-0001abcd"
        with VaultStateDB("images") as vdb:
            vdb.upsert_replica_manifest(
                ReplicaManifestEntry(
                    unit_rel="Album",
                    file_rel="pic.jpg",
                    entry_type="file",
                    size_bytes=len(b"WINNER-NEW-DATA"),
                    mtime_ns=2_000_000_000,
                    blake2b=winner_hash,
                    disks_csv="disk01,disk02",
                    synced_at=1000.0,
                )
            )
            vdb.record_replica_conflict(
                ReplicaConflict(
                    conflict_id=cid,
                    unit_rel="Album",
                    file_rel="pic.jpg",
                    reason="content-conflict",
                    winner_disk="disk01",
                    winner_size=len(b"WINNER-NEW-DATA"),
                    winner_mtime_ns=2_000_000_000,
                    winner_blake2b=winner_hash,
                    loser_disk="disk02",
                    loser_size=len(b"LOSER-OLD-VERSION"),
                    loser_mtime_ns=1_500_000_000,
                    loser_blake2b=loser_hash,
                    archive_rel=rel_arch,
                    archive_disks_csv="disk01,disk02",
                    detected_at=1000.0,
                    status="open",
                )
            )
        return vcfg, br1, br2, abs_arch, cid

    def test_status_surfaces_open_conflicts_and_list_show(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _vcfg, _br1, _br2, _arch, cid = self._build_replicated_vault_with_conflict(root, env)
                backend = TestBackend()

                st_vault = collect_vault_status("images", backend=backend)
                self.assertEqual(st_vault["open_conflicts"], 1)

                out_st = io.StringIO()
                with contextlib.redirect_stdout(out_st):
                    self.assertEqual(run_status_cli(["images"], backend=backend), 0)
                self.assertIn("[CONFLICTS]", out_st.getvalue())
                self.assertIn("1 open conflict(s) in .pelago-conflicts/", out_st.getvalue())
                self.assertIn("pelago conflicts list images", out_st.getvalue())

                st_pool = collect_pool_status("mainpool", backend=backend)
                self.assertEqual(st_pool["open_conflicts"], 1)
                self.assertEqual(st_pool["open_conflicts_by_vault"], {"images": 1})

                out_pool = io.StringIO()
                with contextlib.redirect_stdout(out_pool):
                    self.assertEqual(run_pool_cli(["status", "mainpool"], backend=backend), 0)
                self.assertIn("[CONFLICTS] 1 open conflict(s)", out_pool.getvalue())

                # List shorthand & JSON
                out_list = io.StringIO()
                with contextlib.redirect_stdout(out_list):
                    self.assertEqual(run_conflicts_cli(["images", "--json"], backend=backend), 0)
                list_payload = json.loads(out_list.getvalue())
                self.assertEqual(list_payload["open_conflicts"], 1)
                self.assertEqual(list_payload["total"], 1)
                self.assertEqual(list_payload["conflicts"][0]["conflict_id"], cid)
                self.assertEqual(list_payload["conflicts"][0]["canonical_rel"], "Album/pic.jpg")

                # Show human and JSON
                out_show = io.StringIO()
                with contextlib.redirect_stdout(out_show):
                    self.assertEqual(run_conflicts_cli(["show", cid, "--json"], backend=backend), 0)
                show_payload = json.loads(out_show.getvalue())
                self.assertEqual(set(show_payload["archive_present_branches"]), {"disk01", "disk02"})
                self.assertEqual(set(show_payload["canonical_present_branches"]), {"disk01", "disk02"})
                self.assertIsNotNone(show_payload["canonical_manifest"])

                out_show_txt = io.StringIO()
                with contextlib.redirect_stdout(out_show_txt):
                    self.assertEqual(run_conflicts_cli(["show", cid], backend=backend), 0)
                self.assertIn("Conflict ID      : conf-0001abcd", out_show_txt.getvalue())
                self.assertIn("Album/pic.jpg", out_show_txt.getvalue())

    def test_restore_to_canonical_and_path_and_simulate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _vcfg, br1, br2, _arch, cid = self._build_replicated_vault_with_conflict(root, env)
                backend = TestBackend()

                # Simulate first: must not touch canonical files or DB status
                out_sim = io.StringIO()
                with contextlib.redirect_stdout(out_sim):
                    rc_sim = run_conflicts_cli(
                        ["restore", cid, "--to-canonical", "--simulate", "--json"], backend=backend
                    )
                self.assertEqual(rc_sim, 0)
                sim_payload = json.loads(out_sim.getvalue())
                self.assertTrue(sim_payload["simulate"])
                self.assertEqual((br1 / "Album" / "pic.jpg").read_bytes(), b"WINNER-NEW-DATA")
                with VaultStateDB("images", readonly=True) as vdb:
                    c_sim = vdb.get_replica_conflict(cid)
                    assert c_sim is not None
                    self.assertEqual(c_sim.status, "open")

                # Restore to custom --path refuses overwrite if target already exists
                existing_dest = root / "recovered_existing.jpg"
                existing_dest.write_bytes(b"KEEP-ME")
                err_buf = io.StringIO()
                with contextlib.redirect_stderr(err_buf):
                    rc_exist = run_conflicts_cli(
                        ["restore", cid, "--path", str(existing_dest)], backend=backend
                    )
                self.assertEqual(rc_exist, 1)
                self.assertEqual(existing_dest.read_bytes(), b"KEEP-ME")

                # Restore to custom --path succeeds cleanly without touching canonical replicas
                custom_dest = root / "recovered_pic.jpg"
                out_path = io.StringIO()
                with contextlib.redirect_stdout(out_path):
                    rc_path = run_conflicts_cli(
                        ["restore", cid, "--path", str(custom_dest), "--json"], backend=backend
                    )
                self.assertEqual(rc_path, 0)
                self.assertEqual(custom_dest.read_bytes(), b"LOSER-OLD-VERSION")
                self.assertEqual((br1 / "Album" / "pic.jpg").read_bytes(), b"WINNER-NEW-DATA")

                # Reset conflict back to open and test default --to-canonical restore
                with VaultStateDB("images") as vdb:
                    vdb.update_conflict_status(cid, "open", note="")

                out_canon = io.StringIO()
                with contextlib.redirect_stdout(out_canon):
                    rc_canon = run_conflicts_cli(
                        ["restore", cid, "--to-canonical", "--json"], backend=backend
                    )
                self.assertEqual(rc_canon, 0)
                canon_payload = json.loads(out_canon.getvalue())
                self.assertEqual(canon_payload["status"], "resolved")
                self.assertEqual(set(canon_payload["restored_to"]), {"disk01", "disk02"})
                self.assertEqual(len(canon_payload["archived_canonical"]), 1)

                # Both branches now hold restored content, old canonical backed up & replicated on both!
                self.assertEqual((br1 / "Album" / "pic.jpg").read_bytes(), b"LOSER-OLD-VERSION")
                self.assertEqual((br2 / "Album" / "pic.jpg").read_bytes(), b"LOSER-OLD-VERSION")
                backup_rel = canon_payload["archived_canonical"][0]
                self.assertEqual((br1 / backup_rel).read_bytes(), b"WINNER-NEW-DATA")
                self.assertEqual((br2 / backup_rel).read_bytes(), b"WINNER-NEW-DATA")

                # Manifest and conflict DB updated cleanly
                expected_hash = compute_file_blake2b(br1 / "Album" / "pic.jpg")
                with VaultStateDB("images", readonly=True) as vdb:
                    mf = vdb.get_replica_manifest("Album", "pic.jpg")
                    assert mf is not None
                    self.assertEqual(mf.blake2b, expected_hash)
                    self.assertEqual(set(mf.disks), {"disk01", "disk02"})
                    c_after = vdb.get_replica_conflict(cid)
                    assert c_after is not None
                    self.assertEqual(c_after.status, "resolved")
                    self.assertEqual(vdb.count_open_conflicts(), 0)

    def test_dismiss_shared_archive_guard_and_prune_policies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _vcfg, br1, br2, _arch, cid1 = self._build_replicated_vault_with_conflict(root, env)
                backend = TestBackend()

                # Create second open conflict sharing same archive_rel + third old resolved conflict
                with VaultStateDB("images") as vdb:
                    c1 = vdb.get_replica_conflict(cid1)
                    assert c1 is not None
                    cid2 = "conf-0002shared"
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id=cid2,
                            unit_rel="Album",
                            file_rel="pic.jpg",
                            reason="content-conflict",
                            winner_disk="disk01",
                            loser_disk="disk02",
                            archive_rel=c1.archive_rel,
                            archive_disks_csv="disk01,disk02",
                            detected_at=1000.0,
                            status="open",
                        )
                    )
                    # Also add a separate archived file for a resolved conflict
                    old_tmp = root / "tmp_old.bin"
                    old_tmp.write_bytes(b"OLD-RESOLVED")
                    abs_old, rel_old = archive_to_conflicts(
                        old_tmp,
                        br1,
                        "Movies/old.bin",
                        disk_label="disk01",
                        timestamp_label="20261101-010000",
                        token="old1",
                    )
                    replicate_conflict_archive(abs_old, rel_old, [br1, br2])
                    cid_old = "conf-0003old"
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id=cid_old,
                            unit_rel="Movies/old.bin",
                            file_rel=".",
                            reason="content-conflict",
                            winner_disk="disk01",
                            loser_disk="disk02",
                            archive_rel=rel_old,
                            archive_disks_csv="disk01,disk02",
                            detected_at=100.0,
                            status="resolved",
                            resolved_at=200.0,
                        )
                    )

                # Dismiss cid1 --delete-archive: MUST keep archive because cid2 is still open!
                out_d1 = io.StringIO()
                with contextlib.redirect_stdout(out_d1):
                    rc_d1 = run_conflicts_cli(
                        ["dismiss", cid1, "--delete-archive", "--json"], backend=backend
                    )
                self.assertEqual(rc_d1, 0)
                d1_payload = json.loads(out_d1.getvalue())
                self.assertTrue(d1_payload["dismissed"][0]["skipped_shared"])
                self.assertEqual(d1_payload["deleted_archive_files"], 0)
                self.assertTrue((br1 / c1.archive_rel).exists())
                self.assertTrue((br2 / c1.archive_rel).exists())

                # Dismiss cid2 --delete-archive: now no other open conflict references it -> deleted!
                out_d2 = io.StringIO()
                with contextlib.redirect_stdout(out_d2):
                    rc_d2 = run_conflicts_cli(
                        ["dismiss", cid2, "--delete-archive", "--json"], backend=backend
                    )
                self.assertEqual(rc_d2, 0)
                d2_payload = json.loads(out_d2.getvalue())
                self.assertFalse(d2_payload["dismissed"][0]["skipped_shared"])
                self.assertEqual(d2_payload["deleted_archive_files"], 2)
                self.assertFalse((br1 / c1.archive_rel).exists())
                self.assertFalse((br2 / c1.archive_rel).exists())

                # Re-open cid1 (with its own new archive) to verify prune --resolved-only protects open conflicts
                open_tmp = root / "tmp_open.bin"
                open_tmp.write_bytes(b"STILL-OPEN")
                abs_open, rel_open = archive_to_conflicts(
                    open_tmp,
                    br1,
                    "Album/open.bin",
                    disk_label="disk01",
                    timestamp_label="20261101-020000",
                    token="opn1",
                )
                replicate_conflict_archive(abs_open, rel_open, [br1, br2])
                with VaultStateDB("images") as vdb:
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id="conf-open-keep",
                            unit_rel="Album/open.bin",
                            file_rel=".",
                            reason="content-conflict",
                            winner_disk="disk01",
                            loser_disk="disk02",
                            archive_rel=rel_open,
                            archive_disks_csv="disk01,disk02",
                            detected_at=500.0,
                            status="open",
                        )
                    )

                # Test --older-than 7d under PELAGO_TEST_NOW=1000000:
                # cid_old (resolved_at=200 -> age=999800 > 7d) is pruned,
                # cid1/cid2 (dismissed at real time.time() > 1000000 -> age=0 < 7d) kept,
                # conf-open-keep (open, age=999500 > 7d) NEVER pruned without --all!
                with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": "1000000"}, clear=False):
                    # Simulate first
                    out_psim = io.StringIO()
                    with contextlib.redirect_stdout(out_psim):
                        self.assertEqual(
                            run_conflicts_cli(
                                ["prune", "--resolved-only", "--older-than", "7d", "--simulate", "--json"],
                                backend=backend,
                            ),
                            0,
                        )
                    self.assertEqual(json.loads(out_psim.getvalue())["pruned_count"], 1)
                    self.assertTrue((br1 / rel_old).exists())

                    # Real prune --resolved-only --older-than 7d
                    out_p1 = io.StringIO()
                    with contextlib.redirect_stdout(out_p1):
                        self.assertEqual(
                            run_conflicts_cli(
                                ["prune", "--older-than", "7d", "--json"], backend=backend
                            ),
                            0,
                        )
                    p1_payload = json.loads(out_p1.getvalue())
                    self.assertEqual(p1_payload["pruned_count"], 1)
                    self.assertEqual(p1_payload["pruned"][0]["conflict_id"], cid_old)
                    self.assertFalse((br1 / rel_old).exists())
                    self.assertFalse((br2 / rel_old).exists())
                    self.assertTrue((br1 / rel_open).exists())

                    # Prune with explicit --all --older-than 7d removes even open conflict + empties .pelago-conflicts/
                    out_p2 = io.StringIO()
                    with contextlib.redirect_stdout(out_p2):
                        self.assertEqual(
                            run_conflicts_cli(
                                ["prune", "--all", "--older-than", "7d", "--json"], backend=backend
                            ),
                            0,
                        )
                    p2_payload = json.loads(out_p2.getvalue())
                    self.assertEqual(p2_payload["pruned_count"], 1)
                    self.assertEqual(p2_payload["pruned"][0]["conflict_id"], "conf-open-keep")
                    self.assertFalse((br1 / ".pelago-conflicts").exists())
                    self.assertFalse((br2 / ".pelago-conflicts").exists())

                    # Dismiss --all on remaining dismissed vs open conflicts
                    with VaultStateDB("images") as vdb:
                        vdb.update_conflict_status(cid1, "open")
                    out_dall = io.StringIO()
                    with contextlib.redirect_stdout(out_dall):
                        self.assertEqual(
                            run_conflicts_cli(["dismiss", "--all", "--json"], backend=backend),
                            0,
                        )
                    self.assertEqual(json.loads(out_dall.getvalue())["dismissed_count"], 1)
                    with VaultStateDB("images", readonly=True) as vdb:
                        self.assertEqual(vdb.count_open_conflicts(), 0)

    def test_restore_divergent_canonical_dir_type_and_cli_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _vcfg, br1, br2, _arch, cid = self._build_replicated_vault_with_conflict(root, env)
                backend = TestBackend()

                # Divergent current canonical files on disk01 vs disk02: both preserved on restore!
                (br2 / "Album" / "pic.jpg").write_bytes(b"DISK2-DIVERGENT-CANON")
                out_res = io.StringIO()
                with contextlib.redirect_stdout(out_res):
                    self.assertEqual(
                        run_conflicts_cli(["restore", cid, "--json"], backend=backend), 0
                    )
                res_payload = json.loads(out_res.getvalue())
                self.assertEqual(len(res_payload["archived_canonical"]), 2)
                archived_contents = {(br1 / rel).read_bytes() for rel in res_payload["archived_canonical"]}
                self.assertEqual(archived_contents, {b"WINNER-NEW-DATA", b"DISK2-DIVERGENT-CANON"})
                self.assertEqual((br1 / "Album" / "pic.jpg").read_bytes(), b"LOSER-OLD-VERSION")
                self.assertEqual((br2 / "Album" / "pic.jpg").read_bytes(), b"LOSER-OLD-VERSION")

                # Type-collision directory archive restore (file at Docs/sub replaced by archived dir Docs/sub/)
                (br1 / "Docs").mkdir(parents=True, exist_ok=True)
                (br2 / "Docs").mkdir(parents=True, exist_ok=True)
                (br1 / "Docs" / "sub").write_bytes(b"FILE-WINNER")
                (br2 / "Docs" / "sub").write_bytes(b"FILE-WINNER")
                loser_dir = root / "tmp_dir_loser" / "sub"
                loser_dir.mkdir(parents=True, exist_ok=True)
                (loser_dir / "nested.txt").write_bytes(b"DIR-LOSER-PAYLOAD")
                abs_darch, rel_darch = archive_to_conflicts(
                    loser_dir,
                    br2,
                    "Docs/sub",
                    disk_label="disk02",
                    timestamp_label="20261123-130000",
                    token="dir1",
                )
                replicate_conflict_archive(abs_darch, rel_darch, [br1, br2])
                with VaultStateDB("images") as vdb:
                    vdb.upsert_replica_manifest(
                        ReplicaManifestEntry(
                            unit_rel="Docs",
                            file_rel="sub",
                            entry_type="file",
                            size_bytes=len(b"FILE-WINNER"),
                            mtime_ns=1000,
                            blake2b="old",
                            disks_csv="disk01,disk02",
                            synced_at=100.0,
                        )
                    )
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id="conf-dir-type",
                            unit_rel="Docs",
                            file_rel="sub",
                            reason="type-collision",
                            winner_disk="disk01",
                            loser_disk="disk02",
                            archive_rel=rel_darch,
                            archive_disks_csv="disk01,disk02",
                            detected_at=1200.0,
                            status="open",
                        )
                    )

                out_dir = io.StringIO()
                with contextlib.redirect_stdout(out_dir):
                    self.assertEqual(
                        run_conflicts_cli(["restore", "conf-dir-type", "--json"], backend=backend), 0
                    )
                self.assertTrue((br1 / "Docs" / "sub" / "nested.txt").is_file())
                self.assertEqual(
                    (br2 / "Docs" / "sub" / "nested.txt").read_bytes(), b"DIR-LOSER-PAYLOAD"
                )
                with VaultStateDB("images", readonly=True) as vdb:
                    self.assertIsNone(vdb.get_replica_manifest("Docs", "sub"))
                    nested_mf = vdb.get_replica_manifest("Docs", "sub/nested.txt")
                    assert nested_mf is not None
                    self.assertEqual(set(nested_mf.disks), {"disk01", "disk02"})

                # Error handling & help checks
                help_out = io.StringIO()
                with contextlib.redirect_stdout(help_out):
                    self.assertEqual(run_conflicts_cli(["--help"], backend=backend), 0)
                self.assertIn("pelago conflicts restore", help_out.getvalue())

                for bad_args in (
                    ["boguscmd"],
                    ["show", "missing-id"],
                    ["list", "--status", "bogus"],
                    ["restore", cid, "--to-canonical", "--path", "/tmp/x"],
                    ["prune", "--resolved-only", "--all"],
                    ["dismiss", "--all", cid],
                ):
                    err = io.StringIO()
                    with contextlib.redirect_stderr(err):
                        rc_bad = run_conflicts_cli(bad_args, backend=backend)
                    self.assertEqual(rc_bad, 1, f"expected rc=1 for {bad_args}")

    def test_conflicts_alert_without_archive_rel_and_canonical_restore_verified_at(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _vcfg, br1, br2, _arch, cid = self._build_replicated_vault_with_conflict(root, env)
                backend = TestBackend()

                # Seed scrub-corrupt / auto-healed alert with archive_rel == ""
                alert_id = "conf-scrub-noarc"
                with VaultStateDB("images") as vdb:
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id=alert_id,
                            unit_rel="Album",
                            file_rel="pic.jpg",
                            reason="scrub-corrupt",
                            winner_disk="disk01",
                            winner_size=15,
                            loser_disk="",
                            archive_rel="",
                            archive_disks_csv="",
                            detected_at=900.0,
                            status="open",
                            note="auto-healed from disk01; corrupt copy discarded",
                        )
                    )

                out_list = io.StringIO()
                with contextlib.redirect_stdout(out_list):
                    self.assertEqual(run_conflicts_cli(["list", "images", "--json"], backend=backend), 0)
                rows = json.loads(out_list.getvalue())["conflicts"]
                alert_row = next(r for r in rows if r["conflict_id"] == alert_id)
                self.assertEqual(alert_row["archive_rel"], "")
                self.assertEqual(alert_row["archive_disks"], [])

                out_show = io.StringIO()
                with contextlib.redirect_stdout(out_show):
                    self.assertEqual(run_conflicts_cli(["show", alert_id], backend=backend), 0)
                self.assertIn("Archive On Disk  : (none)", out_show.getvalue())
                self.assertIn("scrub-corrupt", out_show.getvalue())

                # Restore must fail cleanly when archive_rel == ""
                err_res = io.StringIO()
                with contextlib.redirect_stderr(err_res):
                    rc_res = run_conflicts_cli(["restore", alert_id], backend=backend)
                self.assertEqual(rc_res, 1)
                self.assertIn(f"no archived payload exists for {alert_id}", err_res.getvalue())

                # Dismiss & prune must succeed without touching missing archive paths
                out_dis = io.StringIO()
                with contextlib.redirect_stdout(out_dis):
                    self.assertEqual(
                        run_conflicts_cli(
                            ["dismiss", alert_id, "--delete-archive", "--json"], backend=backend
                        ),
                        0,
                    )
                dis_payload = json.loads(out_dis.getvalue())
                self.assertEqual(dis_payload["dismissed_count"], 1)
                self.assertEqual(dis_payload["deleted_archive_files"], 0)

                with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": "54321"}, clear=False):
                    out_prn = io.StringIO()
                    with contextlib.redirect_stdout(out_prn):
                        self.assertEqual(
                            run_conflicts_cli(["prune", "--resolved-only", "--json"], backend=backend),
                            0,
                        )
                    prn_payload = json.loads(out_prn.getvalue())
                    self.assertEqual(prn_payload["pruned_count"], 1)
                    self.assertEqual(prn_payload["deleted_archive_files"], 0)

                    # Canonical file restore sets verified_at = float(backend.now())
                    out_canon = io.StringIO()
                    with contextlib.redirect_stdout(out_canon):
                        self.assertEqual(
                            run_conflicts_cli(["restore", cid, "--to-canonical", "--json"], backend=backend),
                            0,
                        )
                    with VaultStateDB("images", readonly=True) as vdb:
                        mf = vdb.get_replica_manifest("Album", "pic.jpg")
                        assert mf is not None
                        self.assertEqual(mf.verified_at, 54321.0)

                    # Canonical dir restore also sets verified_at = float(backend.now())
                    loser_dir = root / "tmp_dir_ver" / "sub"
                    loser_dir.mkdir(parents=True, exist_ok=True)
                    (loser_dir / "item.bin").write_bytes(b"DIR-RESTORE-VERIFIED")
                    abs_darch, rel_darch = archive_to_conflicts(
                        loser_dir,
                        br2,
                        "Docs/sub",
                        disk_label="disk02",
                        timestamp_label="20261124-010000",
                        token="dver",
                    )
                    replicate_conflict_archive(abs_darch, rel_darch, [br1, br2])
                    with VaultStateDB("images") as vdb:
                        vdb.record_replica_conflict(
                            ReplicaConflict(
                                conflict_id="conf-dir-ver",
                                unit_rel="Docs",
                                file_rel="sub",
                                reason="content-conflict",
                                winner_disk="disk01",
                                loser_disk="disk02",
                                archive_rel=rel_darch,
                                archive_disks_csv="disk01,disk02",
                                detected_at=1000.0,
                                status="open",
                            )
                        )
                    out_dres = io.StringIO()
                    with contextlib.redirect_stdout(out_dres):
                        self.assertEqual(
                            run_conflicts_cli(["restore", "conf-dir-ver", "--json"], backend=backend),
                            0,
                        )
                    with VaultStateDB("images", readonly=True) as vdb:
                        nested = vdb.get_replica_manifest("Docs", "sub/item.bin")
                        assert nested is not None
                        self.assertEqual(nested.verified_at, 54321.0)

                    # Canonical symlink restore also sets verified_at = float(backend.now())
                    link_src_dir = root / "tmp_link_src"
                    link_src_dir.mkdir(parents=True, exist_ok=True)
                    link_tmp = link_src_dir / "link.sym"
                    os.symlink("target.bin", link_tmp)
                    abs_larch, rel_larch = archive_to_conflicts(
                        link_tmp,
                        br2,
                        "Links/link.sym",
                        disk_label="disk02",
                        timestamp_label="20261124-020000",
                        token="lver",
                    )
                    replicate_conflict_archive(abs_larch, rel_larch, [br1, br2])
                    with VaultStateDB("images") as vdb:
                        vdb.record_replica_conflict(
                            ReplicaConflict(
                                conflict_id="conf-link-ver",
                                unit_rel="Links",
                                file_rel="link.sym",
                                reason="type-collision",
                                winner_disk="disk01",
                                loser_disk="disk02",
                                archive_rel=rel_larch,
                                archive_disks_csv="disk01,disk02",
                                detected_at=1000.0,
                                status="open",
                            )
                        )
                    out_lres = io.StringIO()
                    with contextlib.redirect_stdout(out_lres):
                        self.assertEqual(
                            run_conflicts_cli(["restore", "conf-link-ver", "--json"], backend=backend),
                            0,
                        )
                    with VaultStateDB("images", readonly=True) as vdb:
                        lmf = vdb.get_replica_manifest("Links", "link.sym")
                        assert lmf is not None
                        self.assertEqual(lmf.verified_at, 54321.0)


class DbCliAndIntegrityStatusTests(unittest.TestCase):
    def _build_pool_and_vaults(
        self, root: Path, env: dict[str, str]
    ) -> tuple[PoolConfig, VaultConfig, VaultConfig, VaultConfig, Path, Path]:
        dbase = root / "mnt" / "disks"
        br1 = dbase / "disk01" / "media"
        br2 = dbase / "disk02" / "media"
        br1_bak = dbase / "disk01" / "backup"
        br1_scr = dbase / "disk01" / "scratch"
        for p in (br1, br2, br1_bak, br1_scr):
            p.mkdir(parents=True, exist_ok=True)

        pcfg = PoolConfig(
            name="mainpool",
            disk_mount_base=str(dbase),
            disk_label_prefix="PELAGO",
            disks=(
                DiskSpec(slot="01", device="d1"),
                DiskSpec(slot="02", device="d2"),
            ),
            conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "mainpool.toml"),
        )
        save_pool_config(pcfg)

        media = VaultConfig(
            name="media",
            mount=str(root / "mnt" / "media"),
            pool="mainpool",
            pool_config=pcfg,
            branch_subdir="media",
            user="nonexistent_pelago_test_user",
            group="nonexistent_pelago_test_group",
            storage=StorageConfig(replication=2),
            integrity=IntegrityConfig(
                enabled=TriState.AUTO,
                verify_deadline_seconds=600,
                verify_deadline_raw="10m",
            ),
            conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "media.toml"),
        )
        save_vault_config(media)

        backup = VaultConfig(
            name="backup",
            mount=str(root / "mnt" / "backup"),
            pool="mainpool",
            pool_config=pcfg,
            branch_subdir="backup",
            storage=StorageConfig(replication=1),
            integrity=IntegrityConfig(
                enabled=TriState.TRUE,
                verify_deadline_seconds=600,
                verify_deadline_raw="10m",
            ),
            conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "backup.toml"),
        )
        save_vault_config(backup)

        scratch = VaultConfig(
            name="scratch",
            mount=str(root / "mnt" / "scratch"),
            pool="mainpool",
            pool_config=pcfg,
            branch_subdir="scratch",
            storage=StorageConfig(replication=-1),
            conf_path=str(Path(env["PELAGO_CONF_DIR"]) / "scratch.toml"),
        )
        save_vault_config(scratch)

        return pcfg, media, backup, scratch, br1, br2

    def test_db_status_healthy_missing_corrupt_and_repair(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            env["PELAGO_TEST_NOW"] = "1100"
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _pcfg, _media, _backup, _scratch, br1, _br2 = self._build_pool_and_vaults(root, env)
                backend = TestBackend()

                # Populate media DB with schema v3 manifest, dir_cache, conflict, and pacing alerts
                with VaultStateDB("media") as vdb:
                    vdb.upsert_replica_manifest_batch(
                        [
                            ReplicaManifestEntry(
                                unit_rel="Album",
                                file_rel="fresh.jpg",
                                size_bytes=1000,
                                blake2b="11" * 32,
                                disks_csv="disk01,disk02",
                                synced_at=1000.0,
                                verified_at=1000.0,
                            ),
                            ReplicaManifestEntry(
                                unit_rel="Album",
                                file_rel="overdue.jpg",
                                size_bytes=2000,
                                blake2b="22" * 32,
                                disks_csv="disk01,disk02",
                                synced_at=100.0,
                                verified_at=100.0,
                            ),
                            ReplicaManifestEntry(
                                unit_rel="Album",
                                file_rel="unbaselined.jpg",
                                size_bytes=500,
                                blake2b="",
                                disks_csv="disk01,disk02",
                                synced_at=1050.0,
                                verified_at=0.0,
                            ),
                        ]
                    )
                    vdb.upsert_dir_cache_batch(
                        [DirCacheEntry(branch_path=str(br1), unit_rel="Album", dir_rel="")]
                    )
                    vdb.record_replica_conflict(
                        ReplicaConflict(
                            conflict_id="conf-db-1",
                            unit_rel="Album",
                            file_rel="fresh.jpg",
                            reason="scrub-corrupt",
                            winner_disk="disk01",
                            detected_at=1050.0,
                        )
                    )
                    vdb.set_integrity_pacing_state(
                        {
                            "budget_deficit": "1",
                            "budget_deficit_streak": "4",
                            "required_bytes_per_pass": "4096",
                            "achieved_bytes_per_pass": "1024",
                            "last_pass_at": "1090.0",
                        }
                    )

                # Healthy media status (JSON + table)
                out_json = io.StringIO()
                with contextlib.redirect_stdout(out_json):
                    self.assertEqual(run_db_cli(["status", "media", "--json"], backend=backend), 0)
                st_m = json.loads(out_json.getvalue())
                self.assertEqual(st_m["status"], "ok")
                self.assertEqual(st_m["schema_version"], "3")
                self.assertIn(st_m["journal_mode"], ("DELETE", "TRUNCATE"))
                self.assertEqual(st_m["sync_mode"], "FULL")
                self.assertGreater(st_m["size_bytes"], 0)
                self.assertEqual(st_m["manifest_rows"], 3)
                self.assertEqual(st_m["dir_cache_rows"], 1)
                self.assertEqual(st_m["conflict_rows"], 1)
                self.assertTrue(st_m["integrity_active"])
                self.assertEqual(st_m["integrity"]["baselined_files"], 2)
                self.assertEqual(st_m["integrity"]["unbaselined_files"], 1)
                self.assertEqual(st_m["integrity"]["overdue_files"], 1)
                self.assertTrue(st_m["integrity"]["budget_deficit"])
                self.assertEqual(set(st_m["alerts"]), {"INTEGRITY-OVERDUE", "INTEGRITY-BUDGET"})

                out_tbl = io.StringIO()
                with contextlib.redirect_stdout(out_tbl):
                    self.assertEqual(run_db_cli(["status", "media"], backend=backend), 0)
                tbl_txt = out_tbl.getvalue()
                self.assertIn("/FULL", tbl_txt)
                self.assertIn("[INTEGRITY-OVERDUE]", tbl_txt)
                self.assertIn("[INTEGRITY-BUDGET]", tbl_txt)
                self.assertIn("media.db", tbl_txt)

                # Missing DB status exits 0 cleanly; repair without --force skips cleanly
                out_miss = io.StringIO()
                with contextlib.redirect_stdout(out_miss):
                    self.assertEqual(run_db_cli(["status", "backup", "--json"], backend=backend), 0)
                self.assertEqual(json.loads(out_miss.getvalue())["status"], "missing")

                # Integrity-inactive vault (replication=-1)
                with VaultStateDB("scratch"):
                    pass
                out_scr = io.StringIO()
                with contextlib.redirect_stdout(out_scr):
                    self.assertEqual(run_db_cli(["status", "scratch", "--json"], backend=backend), 0)
                scr_json = json.loads(out_scr.getvalue())
                self.assertFalse(scr_json["integrity_active"])
                self.assertIsNone(scr_json["integrity"])

                # Healthy repair without --force exits 0 and leaves DB intact
                out_healthy_rep = io.StringIO()
                with contextlib.redirect_stdout(out_healthy_rep):
                    self.assertEqual(run_db_cli(["repair", "media", "--json"], backend=backend), 0)
                rep_skip = json.loads(out_healthy_rep.getvalue())
                self.assertEqual(rep_skip["action"], "skipped_healthy")
                self.assertFalse(rep_skip["repaired"])

                # Corrupt media.db page 2 -> db status returns 1 and reports [DB-ERROR]
                media_db_path = Path(env["PELAGO_STATE_DIR"]) / "vaults" / "media.db"
                raw = bytearray(media_db_path.read_bytes())
                for off in range(4096, min(len(raw), 4160)):
                    raw[off] ^= 0xFF
                media_db_path.write_bytes(bytes(raw))

                out_cor = io.StringIO()
                with contextlib.redirect_stdout(out_cor):
                    rc_cor = run_db_cli(["status", "media"], backend=backend)
                self.assertEqual(rc_cor, 1)
                self.assertIn("[DB-ERROR]", out_cor.getvalue())
                self.assertIn("pelago db repair media", out_cor.getvalue())

                out_all = io.StringIO()
                with contextlib.redirect_stdout(out_all):
                    rc_all = run_db_cli(["status", "--all", "--json"], backend=backend)
                self.assertEqual(rc_all, 1)
                all_json = json.loads(out_all.getvalue())
                self.assertEqual(all_json["corrupt_vaults"], ["media"])
                self.assertEqual(len(all_json["vaults"]), 3)

                # Simulate repair does not touch corrupt DB
                out_sim = io.StringIO()
                with contextlib.redirect_stdout(out_sim):
                    self.assertEqual(
                        run_db_cli(["repair", "media", "--simulate", "--json"], backend=backend), 0
                    )
                self.assertEqual(json.loads(out_sim.getvalue())["action"], "would_quarantine")
                self.assertEqual(VaultStateDB.inspect_db_health("media").status, "corrupt")

                # Active FileLock contention prevents repair cleanly
                held_lock = FileLock(vault_lock_path("media"), exclusive=True, blocking=False)
                held_lock.acquire()
                try:
                    err_lock = io.StringIO()
                    with contextlib.redirect_stderr(err_lock):
                        rc_locked = run_db_cli(["repair", "media"], backend=backend)
                    self.assertEqual(rc_locked, 1)
                    self.assertIn("lock", err_lock.getvalue().lower())
                finally:
                    held_lock.release()

                # Real repair quarantines corrupt DB and recreates schema v3 DB
                out_rep = io.StringIO()
                with contextlib.redirect_stdout(out_rep):
                    self.assertEqual(run_db_cli(["repair", "media"], backend=backend), 0)
                rep_txt = out_rep.getvalue()
                self.assertIn("[DB-REPAIR]", rep_txt)
                self.assertIn("pelago scrub media --seed-missing", rep_txt)
                self.assertIn("pelago reconcile media", rep_txt)
                self.assertEqual(VaultStateDB.inspect_db_health("media").status, "ok")
                quarantined_files = [
                    p
                    for p in (Path(env["PELAGO_STATE_DIR"]) / "vaults").glob("media.db.corrupt.*")
                    if not p.name.endswith("-journal")
                ]
                self.assertEqual(len(quarantined_files), 1)

                # --force quarantines even a healthy DB
                out_force = io.StringIO()
                with contextlib.redirect_stdout(out_force):
                    self.assertEqual(
                        run_db_cli(["repair", "media", "--force", "--json"], backend=backend), 0
                    )
                force_payload = json.loads(out_force.getvalue())
                self.assertTrue(force_payload["repaired"])
                self.assertTrue(Path(force_payload["quarantine_path"]).is_file())
                self.assertEqual(VaultStateDB.inspect_db_health("media").status, "ok")

                # Invalid invocations fail cleanly
                for bad in (["bogus"], ["status", "--all", "media"], ["repair"]):
                    err_b = io.StringIO()
                    with contextlib.redirect_stderr(err_b):
                        self.assertEqual(run_db_cli(bad, backend=backend), 1)

    def test_status_uses_dir_cache_and_isolates_corrupt_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            env["PELAGO_TEST_NOW"] = "1100"
            root = Path(tmp)
            with mock.patch.dict(os.environ, env, clear=False):
                _pcfg, media, _backup, _scratch, br1, br2 = self._build_pool_and_vaults(root, env)
                backend = TestBackend()

                # Create real files on media disk01 & disk02 and populate dir_cache + integrity metrics
                for br in (br1, br2):
                    f = br / "Show" / "ep01.mkv"
                    f.parent.mkdir(parents=True, exist_ok=True)
                    f.write_bytes(b"M" * 4096)

                with VaultStateDB("media") as vdb:
                    scan_branch_units_cached(br1, media.colocate, db=vdb, disk_name="disk01", now_ts=1000.0)
                    scan_branch_units_cached(br2, media.colocate, db=vdb, disk_name="disk02", now_ts=1000.0)
                    vdb.upsert_replica_manifest(
                        ReplicaManifestEntry(
                            unit_rel="Show",
                            file_rel="ep01.mkv",
                            size_bytes=4096,
                            blake2b="aa" * 32,
                            disks_csv="disk01,disk02",
                            synced_at=100.0,
                            verified_at=100.0,
                        )
                    )
                    vdb.set_integrity_pacing_state(
                        {
                            "budget_deficit": "1",
                            "budget_deficit_streak": "3",
                            "required_bytes_per_pass": "8192",
                            "achieved_bytes_per_pass": "2048",
                            "last_pass_at": "1050.0",
                        }
                    )

                with VaultStateDB("backup") as bdb:
                    bdb.upsert_replica_manifest(
                        ReplicaManifestEntry(
                            unit_rel="Docs",
                            file_rel="late.txt",
                            size_bytes=512,
                            blake2b="bb" * 32,
                            disks_csv="disk01",
                            synced_at=100.0,
                            verified_at=100.0,
                        )
                    )

                from pelago.scanner import scan_pool_snapshot as real_scan

                seen_dir_cache_args: list[tuple[list[str], bool]] = []

                def _spy_scan(*args: object, **kwargs: object) -> object:
                    dc_arg = kwargs.get("dir_cache_dbs")
                    if isinstance(dc_arg, dict):
                        seen_dir_cache_args.append(
                            (sorted(dc_arg.keys()), all(db.readonly for db in dc_arg.values()))
                        )
                    else:
                        seen_dir_cache_args.append(([], True))
                    return real_scan(*args, **kwargs)  # type: ignore[arg-type]

                with mock.patch("pelago.ctl.scan_pool_snapshot", side_effect=_spy_scan):
                    st_media = collect_vault_status("media", backend=backend)

                self.assertIn((["media"], True), seen_dir_cache_args)
                d1_entry = next(d for d in st_media["drives"] if d["name"] == "disk01")
                self.assertEqual(d1_entry["file_count"], 1)
                self.assertEqual(d1_entry["file_bytes"], 4096)
                self.assertEqual(st_media["db_health"]["status"], "ok")
                self.assertEqual(st_media["integrity_summary"]["overdue_files"], 1)
                self.assertTrue(st_media["integrity_summary"]["budget_deficit"])

                out_st = io.StringIO()
                with contextlib.redirect_stdout(out_st):
                    self.assertEqual(run_status_cli(["media"], backend=backend), 0)
                st_txt = out_st.getvalue()
                self.assertIn("Integrity  :", st_txt)
                self.assertIn("[INTEGRITY-OVERDUE]", st_txt)
                self.assertIn("[INTEGRITY-BUDGET]", st_txt)

                # If scan_pool_snapshot raises sqlite3.DatabaseError on dir_cache_dbs, status degrades safely
                def _fail_dir_cache(*args: object, **kwargs: object) -> object:
                    if kwargs.get("dir_cache_dbs"):
                        raise sqlite3.DatabaseError("simulated page fault")
                    return real_scan(*args, **kwargs)  # type: ignore[arg-type]

                with mock.patch("pelago.ctl.scan_pool_snapshot", side_effect=_fail_dir_cache):
                    st_fallback = collect_vault_status("media", backend=backend)
                self.assertEqual(st_fallback["db_health"]["status"], "corrupt")
                d1_fb = next(d for d in st_fallback["drives"] if d["name"] == "disk01")
                self.assertEqual(d1_fb["file_count"], 1)
                self.assertEqual(d1_fb["file_bytes"], 4096)

                # Corrupt media.db on disk: pelago status & pool status must NOT crash and isolate sibling backup!
                media_db_path = Path(env["PELAGO_STATE_DIR"]) / "vaults" / "media.db"
                media_db_path.write_bytes(b"corrupt-header" * 100)

                out_cor_st = io.StringIO()
                with contextlib.redirect_stdout(out_cor_st):
                    self.assertEqual(run_status_cli(["media"], backend=backend), 0)
                self.assertIn("[DB-ERROR]", out_cor_st.getvalue())
                self.assertIn("pelago db repair media", out_cor_st.getvalue())

                st_pool = collect_pool_status("mainpool", backend=backend)
                self.assertEqual(st_pool["db_errors"], ["media"])
                self.assertEqual(st_pool["db_health"]["media"]["status"], "corrupt")
                self.assertEqual(st_pool["db_health"]["backup"]["status"], "ok")
                self.assertEqual(st_pool["integrity_by_vault"]["backup"]["overdue_files"], 1)
                self.assertEqual(st_pool["integrity_summary"]["overdue_files"], 1)

                out_pool_st = io.StringIO()
                with contextlib.redirect_stdout(out_pool_st):
                    self.assertEqual(run_pool_cli(["status", "mainpool"], backend=backend), 0)
                pool_txt = out_pool_st.getvalue()
                self.assertIn("[DB-ERROR] media:", pool_txt)
                self.assertIn("Integrity  :", pool_txt)
                self.assertIn("[INTEGRITY-OVERDUE]", pool_txt)


class OptionAAndXfsTests(unittest.TestCase):
    def test_render_disk_and_vault_mount_units_xfs_and_unmanaged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env = _setup_env(tmp)
            root = Path(tmp)
            unit_dir = Path(env["PELAGO_SYSTEMD_UNIT_DIR"])

            ext4_u = render_disk_mount_unit(
                "mainpool",
                "01",
                "ata-E1",
                "pelago-main-01",
                "/mnt/main/disk01",
                filesystem="ext4",
                unit_dir=unit_dir,
            )
            ext4_txt = ext4_u.read_text(encoding="utf-8")
            self.assertIn("What=/dev/disk/by-label/pelago-main-01", ext4_txt)
            self.assertIn("Type=ext4", ext4_txt)
            self.assertIn("nodiratime", ext4_txt)

            xfs_u = render_disk_mount_unit(
                "xpool",
                "01",
                "ata-X1",
                "pelago-xpool-01",
                "/mnt/xpool/disk01",
                filesystem=DiskFilesystem.XFS,
                unit_dir=unit_dir,
            )
            xfs_txt = xfs_u.read_text(encoding="utf-8")
            self.assertIn("What=/dev/disk/by-partlabel/pelago-xpool-01", xfs_txt)
            self.assertIn("Type=xfs", xfs_txt)
            self.assertIn("Options=noatime,nofail,x-systemd.device-timeout=12s", xfs_txt)

            with mock.patch.dict(os.environ, env, clear=False):
                pcfg = PoolConfig(
                    name="mixpool",
                    disk_mount_base=str(root / "mnt" / "disks"),
                    disk_label_prefix="pelago-mix-",
                    disks=(
                        DiskSpec(slot="01", device="/dev/disk/by-id/ata-M1", managed=True),
                        DiskSpec(
                            slot="02",
                            managed=False,
                            mount_path=str(root / "mnt" / "external_btrfs"),
                        ),
                    ),
                    conf_path=str(Path(env["PELAGO_POOL_DIR"]) / "mixpool.toml"),
                )
                vcfg = VaultConfig(
                    name="media",
                    mount=str(root / "mnt" / "media"),
                    pool="mixpool",
                    pool_config=pcfg,
                    branch_subdir="media",
                )
                v_u = render_vault_mount_unit(vcfg, unit_dir=unit_dir)
                v_txt = v_u.read_text(encoding="utf-8")
                self.assertIn(f"{root}/mnt/disks/disk01/media=RW", v_txt)
                self.assertIn(f"{root}/mnt/external_btrfs/media=RW", v_txt)
                self.assertIn("Wants=", v_txt)
                wants_line = next(ln for ln in v_txt.splitlines() if ln.startswith("Wants="))
                self.assertIn("disk01.mount", wants_line)
                self.assertNotIn("external_btrfs", wants_line)
                self.assertIn("After=local-fs.target", v_txt)
                self.assertNotIn("RequiresMountsFor=", v_txt)

    def test_setup_xfs_and_unmanaged_and_chattr_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env = _setup_env(td)
            root = Path(td)
            unit_dir = Path(env["PELAGO_SYSTEMD_UNIT_DIR"])
            pdir = Path(env["PELAGO_POOL_DIR"])

            # Verify _lock_unmounted_dir falls back to 0o555 when chattr +i is unsupported
            lock_dir = root / "lock_target"

            class _NoChattrBackend(TestBackend):
                def is_mounted(self, path: str | Path) -> bool:
                    return False

                def run_command(self, args: list[str], *, check: bool = False, capture_output: bool = True):  # type: ignore[override]
                    if args and args[0] == "chattr" and "+i" in args:
                        return subprocess.CompletedProcess(args, 1, "", "Operation not supported")
                    return subprocess.CompletedProcess(args, 0, "", "")

            _lock_unmounted_dir(str(lock_dir), _NoChattrBackend())
            self.assertEqual(os.stat(lock_dir).st_mode & 0o777, 0o555)
            os.chmod(lock_dir, 0o755)

            ext_dir = root / "ext_btrfs"
            ext_dir.mkdir(parents=True)
            recorded_cmds: list[list[str]] = []

            class _SetupMockBackend(TestBackend):
                def __init__(self, *, non_posix_ext: bool = False) -> None:
                    super().__init__()
                    self.non_posix_ext = non_posix_ext

                def is_non_posix(self, path: str | Path) -> bool:
                    if str(path).rstrip("/") == str(ext_dir):
                        return self.non_posix_ext
                    return False

                def get_fstype(self, path: str | Path) -> str:
                    if str(path).rstrip("/") == str(ext_dir):
                        return "exfat" if self.non_posix_ext else "btrfs"
                    return "xfs"

                def run_command(self, args: list[str], *, check: bool = False, capture_output: bool = True):  # type: ignore[override]
                    recorded_cmds.append(list(args))
                    return subprocess.CompletedProcess(args, 0, "", "")

            pcfg = PoolConfig(
                name="xpool",
                disk_mount_base=str(root / "xpool-disks"),
                disk_label_prefix="pelago-xpool-",
                filesystem=DiskFilesystem.XFS,
                mkfs_args=("-m", "crc=1"),
                disks=(
                    DiskSpec(slot="01", device="/dev/disk/by-id/ata-XFS1", managed=True),
                    DiskSpec(slot="02", managed=False, mount_path=str(ext_dir)),
                ),
                conf_path=str(pdir / "xpool.toml"),
            )
            with mock.patch.dict(os.environ, env, clear=False):
                save_pool_config(pcfg)

                import stat as _stat

                fake_blk = os.stat_result((_stat.S_IFBLK | 0o660, 0, 0, 1, 0, 0, 0, 0, 0, 0))
                real_stat = os.stat
                real_exists = os.path.exists

                def _fake_stat(path: str | Path, *a: object, **kw: object) -> os.stat_result:
                    if str(path) == "/dev/disk/by-id/ata-XFS1":
                        return fake_blk
                    return real_stat(path, *a, **kw)  # type: ignore[arg-type]

                def _fake_exists(path: str | Path) -> bool:
                    if str(path) == "/dev/disk/by-id/ata-XFS1":
                        return True
                    return real_exists(path)

                with (
                    mock.patch("pelago.setup.os.stat", side_effect=_fake_stat),
                    mock.patch("pelago.setup.os.path.exists", side_effect=_fake_exists),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    rc = setup_pool(
                        "xpool",
                        backend=_SetupMockBackend(non_posix_ext=False),
                        pool_dir=pdir,
                        unit_dir=unit_dir,
                    )
                self.assertEqual(rc, 0)
                self.assertTrue(any(c[:2] == ["parted", "-s"] and "xfs" in c and "name" in c for c in recorded_cmds))
                mkfs_xfs_cmds = [c for c in recorded_cmds if c and c[0] == "mkfs.xfs"]
                self.assertEqual(len(mkfs_xfs_cmds), 1)
                self.assertIn("-L", mkfs_xfs_cmds[0])
                l_idx = mkfs_xfs_cmds[0].index("-L")
                self.assertEqual(mkfs_xfs_cmds[0][l_idx + 1], "pelago-xpool")
                self.assertEqual(len(list(unit_dir.glob("*.mount"))), 1)

                # Non-POSIX unmanaged disk must be rejected cleanly
                err_buf = io.StringIO()
                with (
                    mock.patch("pelago.setup.os.stat", side_effect=_fake_stat),
                    mock.patch("pelago.setup.os.path.exists", side_effect=_fake_exists),
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(err_buf),
                ):
                    rc_bad = setup_pool(
                        "xpool",
                        backend=_SetupMockBackend(non_posix_ext=True),
                        pool_dir=pdir,
                        unit_dir=unit_dir,
                    )
                self.assertEqual(rc_bad, 1)
                self.assertIn("non-POSIX", err_buf.getvalue())

    def test_pool_init_xfs_flags_and_unmanaged_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env = _setup_env(td)
            root = Path(td)
            pdir = Path(env["PELAGO_POOL_DIR"])
            cdir = Path(env["PELAGO_CONF_DIR"])
            with mock.patch.dict(os.environ, env, clear=False):
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(
                        run_pool_cli(
                            ["init", "xpool", "--filesystem", "xfs", "--mkfs-args", "-m crc=1"]
                        ),
                        0,
                    )
                loaded = load_pool_config("xpool", pool_dir=pdir)
                self.assertEqual(loaded.filesystem, DiskFilesystem.XFS)
                self.assertEqual(loaded.mkfs_args, ("-m", "crc=1"))

                with contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(
                        run_pool_cli(
                            ["init", "badx", "--filesystem", "xfs", "--ext4-args", "-m 0"]
                        ),
                        1,
                    )

                ext_dir = root / "ext_drive"
                (ext_dir / "media").mkdir(parents=True)
                d1_dir = root / "disks" / "disk01"
                (d1_dir / "media").mkdir(parents=True)
                v_mnt = root / "mnt" / "media"
                v_mnt.mkdir(parents=True)

                mix_p = PoolConfig(
                    name="mix",
                    disk_mount_base=str(root / "disks"),
                    disk_label_prefix="pelago-mix-",
                    disks=(
                        DiskSpec(slot="01", device="/dev/disk/by-id/ata-1", managed=True),
                        DiskSpec(slot="02", managed=False, mount_path=str(ext_dir)),
                    ),
                    conf_path=str(pdir / "mix.toml"),
                )
                save_pool_config(mix_p)
                mix_v = VaultConfig(
                    name="media",
                    mount=str(v_mnt),
                    pool="mix",
                    pool_config=mix_p,
                    branch_subdir="media",
                    conf_path=str(cdir / "media.toml"),
                )
                save_vault_config(mix_v)

                backend = TestBackend()
                pst = collect_pool_status("mix", backend=backend)
                self.assertFalse(pst["disks"][1]["managed"])
                self.assertEqual(pst["disks"][1]["mount_path"], str(ext_dir))

                vst = collect_vault_status("media", backend=backend)
                d2_drv = next(d for d in vst["drives"] if d["name"] == "disk02")
                self.assertFalse(d2_drv["managed"])
                self.assertEqual(d2_drv["path"], str(ext_dir))

                # Unmanaged hot-remove / hot-add / remove-disk --skip-drain must never stop/umount/chattr ext_dir
                recorded_sys: list[list[str]] = []
                recorded_cmd: list[list[str]] = []

                class _LifecycleBackend(TestBackend):
                    def systemctl(self, args, *, check=False):  # type: ignore[override]
                        recorded_sys.append(list(args))
                        return subprocess.CompletedProcess(["systemctl", *args], 0, "", "")

                    def run_command(self, args, *, check=False, capture_output=True):  # type: ignore[override]
                        recorded_cmd.append(list(args))
                        return subprocess.CompletedProcess(args, 0, "", "")

                lc_backend = _LifecycleBackend()
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(
                        run_pool_cli(["hot-remove", "mix", "disk02"], backend=lc_backend), 0
                    )
                    self.assertEqual(
                        run_pool_cli(["hot-add", "mix", "disk02"], backend=lc_backend), 0
                    )
                    self.assertEqual(
                        run_pool_cli(["cordon", "mix", "disk02"], backend=lc_backend), 0
                    )
                    self.assertEqual(
                        run_pool_cli(
                            ["remove-disk", "mix", "disk02", "--skip-drain"], backend=lc_backend
                        ),
                        0,
                    )
                self.assertEqual(
                    [c for c in recorded_cmd if c and c[0] in ("umount", "chattr")], []
                )
                self.assertFalse(
                    any("ext_drive" in " ".join(c) and c[0] in ("stop", "disable") for c in recorded_sys)
                )
                self.assertEqual([d.slot for d in load_pool_config("mix", pool_dir=pdir).disks], ["01"])

                # Also verify reconcile._finalize_removing_disk leaves unmanaged mount untouched
                from pelago.models import PoolSnapshot
                from pelago.reconcile import _VaultLogger, _finalize_removing_disk

                mix_rem = replace(
                    mix_p,
                    disks=(
                        mix_p.disks[0],
                        replace(mix_p.disks[1], state=DiskState.REMOVING),
                    ),
                )
                save_pool_config(mix_rem)
                snap_rem = PoolSnapshot(pool_name="mix")
                rec_sys2: list[list[str]] = []
                rec_cmd2: list[list[str]] = []

                class _FinBackend(TestBackend):
                    @property
                    def is_test_mode(self) -> bool:
                        return False

                    def is_mounted(self, path: str | Path) -> bool:
                        return os.path.isdir(path)

                    def systemctl(self, args, *, check=False):  # type: ignore[override]
                        rec_sys2.append(list(args))
                        return subprocess.CompletedProcess(["systemctl", *args], 0, "", "")

                    def run_command(self, args, *, check=False, capture_output=True):  # type: ignore[override]
                        rec_cmd2.append(list(args))
                        return subprocess.CompletedProcess(args, 0, "", "")

                fin_be = _FinBackend()
                v_logger = _VaultLogger(mix_v, fin_be, None, simulate=False, verbose=False)
                updated_fin = _finalize_removing_disk(
                    mix_rem, mix_rem.disks[1], [mix_v], snap_rem, fin_be, v_logger
                )
                self.assertEqual([d.slot for d in updated_fin.disks], ["01"])
                self.assertEqual(rec_sys2, [["daemon-reload"]])
                self.assertEqual(rec_cmd2, [])
