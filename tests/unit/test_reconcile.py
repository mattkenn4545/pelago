"""Unit and integration tests for pelago.reconcile and pelago.migrate."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from pelago import get_state_dir
from pelago.conf import (
    load_pool_config,
    load_vault_config,
    save_pool_config,
    save_vault_config,
)
from pelago.migrate import migrate_vault, run_migrate_cli
from pelago.models import (
    BalanceStrategy,
    ColocateConfig,
    DiskSpec,
    DiskState,
    MigrationSource,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    PoolConfig,
    RebalanceConfig,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TransferJob,
    TransferKind,
    TriState,
    VaultConfig,
)
from pelago.reconcile import reconcile_pool, reconcile_vault, run_rebalance_cli
from pelago.state_db import PoolStateDB, VaultStateDB
from pelago.sys_ops import (
    FileLock,
    get_backend,
    mirror_lock_path,
    pool_lock_path,
    vault_lock_path,
)


class _ReconcileTestBase(unittest.TestCase):
    """Hermetic temporary-directory sandbox for reconcile & migrate integration tests."""

    def setUp(self) -> None:
        super().setUp()
        self._td = tempfile.TemporaryDirectory(prefix="pelago-test-")
        self.root = Path(self._td.name)
        self.conf_dir = self.root / "etc" / "vaults.d"
        self.pool_dir = self.root / "etc" / "pools.d"
        self.state_dir = self.root / "var" / "lib"
        self.log_dir = self.root / "var" / "log"
        self.lock_dir = self.root / "run" / "lock"
        self.share_dir = self.root / "share"
        self.disks_base = self.root / "disks"
        self.mounts_base = self.root / "mnt"

        for d in (
            self.conf_dir,
            self.pool_dir,
            self.state_dir,
            self.log_dir,
            self.lock_dir,
            self.share_dir,
            self.disks_base,
            self.mounts_base,
        ):
            d.mkdir(parents=True, exist_ok=True)

        env_patch = {
            "PELAGO_TEST_MODE": "1",
            "PELAGO_CONF_DIR": str(self.conf_dir),
            "PELAGO_POOL_DIR": str(self.pool_dir),
            "PELAGO_STATE_DIR": str(self.state_dir),
            "PELAGO_LOG_DIR": str(self.log_dir),
            "PELAGO_LOCK_DIR": str(self.lock_dir),
            "PELAGO_SHARE_DIR": str(self.share_dir),
        }
        self._env_patcher = mock.patch.dict(os.environ, env_patch)
        self._env_patcher.start()

    def tearDown(self) -> None:
        self._env_patcher.stop()
        self._td.cleanup()
        super().tearDown()

    def _make_disk(
        self,
        slot: str,
        *,
        total_bytes: int = 10_000,
        base_used: int = 0,
        fstype: str = "",
        state: DiskState = DiskState.NORMAL,
    ) -> DiskSpec:
        d_root = self.disks_base / f"disk{slot}"
        d_root.mkdir(parents=True, exist_ok=True)
        suffix = f" {fstype}" if fstype else ""
        (d_root / ".pelago-test-df").write_text(
            f"{total_bytes} {base_used}{suffix}\n", encoding="utf-8"
        )
        return DiskSpec(slot=slot, device=f"/dev/pelago-test-{slot}", state=state)

    def _make_pool(
        self,
        name: str = "main",
        *,
        disks: tuple[DiskSpec, ...],
        staging: tuple[StageSpec, ...] = (),
        mirrors: tuple[MirrorSpec, ...] = (),
    ) -> PoolConfig:
        cfg = PoolConfig(
            name=name,
            disk_mount_base=str(self.disks_base),
            disk_label_prefix=f"pelago-{name}-",
            disks=disks,
            staging=staging,
            mirrors=mirrors,
        )
        save_pool_config(cfg)
        return load_pool_config(name)

    def _make_vault(
        self,
        name: str = "media",
        *,
        pool: str = "main",
        branch_subdir: str = "",
        strategy: BalanceStrategy = BalanceStrategy.EQUAL_FREE,
        replication: int = 1,
        priority: int = 50,
        min_free_bytes: int = 100,
        threshold_bytes: int = 500,
        hysteresis_bytes: int = 100,
        colocate: ColocateConfig | None = None,
        staging: StagingConfig | None = None,
        mirrors: MirrorsConfig | None = None,
        migration_sources: tuple[MigrationSource, ...] = (),
        chia_bin: str = "",
        log_quiet_after_seconds: int = 900,
        log_quiet_after_raw: str = "15m",
        disks: tuple[DiskSpec, ...] = (),
    ) -> VaultConfig:
        subdir = branch_subdir or name
        if pool:
            for d_dir in self.disks_base.iterdir():
                if d_dir.is_dir() and d_dir.name.startswith("disk"):
                    (d_dir / subdir).mkdir(parents=True, exist_ok=True)
        else:
            for d in disks:
                (self.disks_base / f"disk{d.slot}" / subdir).mkdir(parents=True, exist_ok=True)

        v_mount = self.mounts_base / name
        v_mount.mkdir(parents=True, exist_ok=True)

        cfg = VaultConfig(
            name=name,
            pool=pool,
            mount=str(v_mount),
            branch_subdir=subdir,
            user="root",
            group="root",
            disk_mount_base="" if pool else str(self.disks_base),
            disk_label_prefix="" if pool else f"pelago-{name}-",
            disks=disks,
            storage=StorageConfig(
                balance_strategy=strategy,
                min_free_gib=max(1, min_free_bytes // (1024**3)),
                min_free_bytes=min_free_bytes,
                replication=replication,
            ),
            colocate=colocate if colocate is not None else ColocateConfig(depth=1),
            rebalance=RebalanceConfig(
                enabled=True,
                threshold_gib=1,
                threshold_bytes=threshold_bytes,
                hysteresis_bytes=hysteresis_bytes,
                priority=priority,
                parallel=2,
                log_quiet_after_seconds=log_quiet_after_seconds,
                log_quiet_after_raw=log_quiet_after_raw,
                verify_checksum=True,
            ),
            staging=staging if staging is not None else StagingConfig(),
            mirrors=mirrors if mirrors is not None else MirrorsConfig(),
            migration_sources=migration_sources,
            chia_bin=chia_bin,
        )
        save_vault_config(cfg)
        return cfg

    @staticmethod
    def _write_file(path: Path, payload: bytes, *, mtime_sec: float | None = None) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        if mtime_sec is not None:
            os.utime(path, (mtime_sec, mtime_sec))
        return path


class TestEqualizerAndPlanCLI(_ReconcileTestBase):
    """Equalizer water-filling, --simulate safety, --plan/--json, and rebalance CLI."""

    def test_equalizer_water_filling_and_simulate_non_mutation(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", min_free_bytes=100, threshold_bytes=500, hysteresis_bytes=100)

        d1_a = self.disks_base / "disk01" / "media" / "show_a" / "ep1.mkv"
        d1_b = self.disks_base / "disk01" / "media" / "show_b" / "ep2.mkv"
        self._write_file(d1_a, b"a" * 2000)
        self._write_file(d1_b, b"b" * 2000)

        # Simulate must leave all source files untouched and destination empty.
        rc_sim = run_rebalance_cli(["media", "--simulate"])
        self.assertEqual(rc_sim, 0)
        self.assertTrue(d1_a.is_file())
        self.assertTrue(d1_b.is_file())
        self.assertFalse((self.disks_base / "disk02" / "media" / "show_a").exists())
        self.assertFalse((self.disks_base / "disk02" / "media" / "show_b").exists())

        # Live equalize without FUSE mount moves 1 unit (2000B) to disk02 so spread is 0.
        rc_live = reconcile_vault("media")
        self.assertEqual(rc_live, 0)

        d1_units = [
            p.name
            for p in (self.disks_base / "disk01" / "media").iterdir()
            if not p.name.startswith(".pelago-")
        ]
        d2_units = [
            p.name
            for p in (self.disks_base / "disk02" / "media").iterdir()
            if not p.name.startswith(".pelago-")
        ]
        self.assertEqual(len(d1_units), 1)
        self.assertEqual(len(d2_units), 1)
        self.assertNotEqual(d1_units[0], d2_units[0])
        moved_name = d2_units[0]
        moved_file = next((self.disks_base / "disk02" / "media" / moved_name).iterdir())
        self.assertEqual(moved_file.stat().st_size, 2000)

    def test_plan_json_human_and_cli_flags(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", min_free_bytes=100, threshold_bytes=500, hysteresis_bytes=50)

        self._write_file(self.disks_base / "disk01" / "media" / "MovieA" / "a.mkv", b"x" * 2500)

        out_json = io.StringIO()
        with contextlib.redirect_stdout(out_json):
            rc_j = run_rebalance_cli(["media", "--plan", "--json"])
        self.assertEqual(rc_j, 0)
        parsed = json.loads(out_json.getvalue())
        self.assertEqual(parsed["vault"], "media")
        self.assertEqual(parsed["strategy"], "equal-free")
        self.assertTrue(len(parsed["branches"]) == 2)
        # Ensure --plan never moved files.
        self.assertTrue((self.disks_base / "disk01" / "media" / "MovieA" / "a.mkv").is_file())

        out_txt = io.StringIO()
        with contextlib.redirect_stdout(out_txt):
            rc_t = run_rebalance_cli(["media", "--plan"])
        self.assertEqual(rc_t, 0)
        self.assertIn("Pelago Balance Plan: media", out_txt.getvalue())

        # Verify --sync-dirs (for depth=2 spanning dir parent), --once, --verbose, and --pool flags.
        self._make_vault("media2", colocate=ColocateConfig(depth=2))
        self._write_file(
            self.disks_base / "disk01" / "media2" / "SharedParent" / "ShowA" / "f.bin", b"z" * 100
        )
        self.assertEqual(run_rebalance_cli(["media2", "--sync-dirs", "--verbose"]), 0)
        self.assertTrue((self.disks_base / "disk02" / "media2" / "SharedParent").is_dir())
        self.assertEqual(run_rebalance_cli(["--pool", "main", "--plan", "--json"]), 0)


class TestPoolOrchestrationAndPriority(_ReconcileTestBase):
    """Pool-wide orchestration, role/priority ordering, shared snapshot, decoupled mirrors."""

    def test_reconcile_pool_priority_order_and_decoupled_mirrors(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        mirror_dst = self.root / "mirror_target"
        mirror_dst.mkdir(parents=True, exist_ok=True)
        (mirror_dst / ".pelago-mirror-id").write_text("id=poolmir\n", encoding="utf-8")

        self._make_pool("main", disks=disks)
        self._make_vault(
            "replicated",
            replication=2,
            priority=10,
            min_free_bytes=100,
            threshold_bytes=200,
        )
        self._make_vault(
            "primary",
            replication=1,
            priority=90,
            min_free_bytes=100,
            threshold_bytes=200,
            mirrors=MirrorsConfig(
                paths=(
                    MirrorSpec(
                        path=str(mirror_dst),
                        mode=MirrorMode.MIRROR,
                        mirror_id="poolmir",
                        require_mount=False,
                    ),
                )
            ),
        )
        self._make_vault(
            "secondary",
            replication=1,
            priority=20,
            min_free_bytes=100,
            threshold_bytes=200,
        )
        self._make_vault(
            "ephemeral",
            replication=-1,
            priority=100,
            min_free_bytes=100,
            threshold_bytes=200,
        )

        # Put unit on replicated to verify replica creation, and file on primary to verify mirror.
        self._write_file(self.disks_base / "disk01" / "replicated" / "RepDir" / "r.bin", b"r" * 400)
        self._write_file(self.disks_base / "disk01" / "primary" / "PriDir" / "p.bin", b"p" * 400)

        call_order: list[str] = []
        import pelago.reconcile as rec_mod

        orig_core = rec_mod._run_vault_core_stages
        orig_mirrors = rec_mod._sync_mirrors

        def _spy_core(vault: VaultConfig, *args: object, **kwargs: object) -> object:
            call_order.append(vault.name)
            return orig_core(vault, *args, **kwargs)  # type: ignore[arg-type]

        mirror_called_after_core: list[tuple[str, bool]] = []

        def _spy_mirrors(vault: VaultConfig, *args: object, **kwargs: object) -> bool:
            pool_locked = FileLock.is_path_locked(pool_lock_path("main"))
            mirror_called_after_core.append((vault.name, pool_locked))
            return orig_mirrors(vault, *args, **kwargs)  # type: ignore[arg-type]

        with (
            mock.patch.object(rec_mod, "_run_vault_core_stages", side_effect=_spy_core),
            mock.patch.object(rec_mod, "_sync_mirrors", side_effect=_spy_mirrors),
        ):
            rc = reconcile_pool("main")

        self.assertEqual(rc, 0)
        # Priority order: REPLICATION > 1 -> REPLICATION == 1 sorted by priority -> REPLICATION == -1
        self.assertEqual(call_order, ["replicated", "primary", "secondary", "ephemeral"])
        self.assertIn(("primary", False), mirror_called_after_core)
        self.assertTrue((self.disks_base / "disk02" / "replicated" / "RepDir" / "r.bin").is_file())
        self.assertTrue((mirror_dst / "PriDir" / "p.bin").is_file())


class TestRecoveryConsolidationReplicationAndReap(_ReconcileTestBase):
    """Crash recovery, consolidation, incremental replication/evacuation, and -1 reaping."""

    def test_crash_recovery_rebalance_stale_backfill_and_dedup(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", colocate=ColocateConfig(depth=0))

        now_s = 1_700_000_000.0
        rebal_left = self._write_file(
            self.disks_base / "disk01" / "media" / ".rebalance.leftover", b"tmp", mtime_sec=now_s - 10
        )
        stale_bf = self._write_file(
            self.disks_base / "disk01" / "media" / ".pelago-backfill.stale",
            b"stale",
            mtime_sec=now_s - 4000,
        )
        fresh_bf = self._write_file(
            self.disks_base / "disk01" / "media" / ".pelago-backfill.fresh",
            b"fresh",
            mtime_sec=now_s - 30,
        )
        dup_old = self._write_file(
            self.disks_base / "disk01" / "media" / "dup.mkv", b"old", mtime_sec=now_s - 500
        )
        dup_new = self._write_file(
            self.disks_base / "disk02" / "media" / "dup.mkv", b"new_data", mtime_sec=now_s - 50
        )

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            rc = reconcile_vault("media")
        self.assertEqual(rc, 0)
        self.assertFalse(rebal_left.exists())
        self.assertFalse(stale_bf.exists())
        self.assertTrue(fresh_bf.exists())
        self.assertFalse(dup_old.exists())
        self.assertTrue(dup_new.exists())
        self.assertEqual(dup_new.read_bytes(), b"new_data")

    def test_split_unit_consolidation(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", colocate=ColocateConfig(depth=1), threshold_bytes=5000)

        self._write_file(self.disks_base / "disk01" / "media" / "Season" / "e01.mkv", b"1" * 600)
        self._write_file(self.disks_base / "disk02" / "media" / "Season" / "e02.mkv", b"2" * 400)

        self.assertEqual(reconcile_vault("media"), 0)
        on_d1 = (self.disks_base / "disk01" / "media" / "Season" / "e01.mkv").is_file() and (
            self.disks_base / "disk01" / "media" / "Season" / "e02.mkv"
        ).is_file()
        on_d2 = (self.disks_base / "disk02" / "media" / "Season" / "e01.mkv").is_file() and (
            self.disks_base / "disk02" / "media" / "Season" / "e02.mkv"
        ).is_file()
        self.assertTrue(on_d1 ^ on_d2)
        if on_d1:
            self.assertFalse((self.disks_base / "disk02" / "media" / "Season").exists())
        else:
            self.assertFalse((self.disks_base / "disk01" / "media" / "Season").exists())

    def test_replication_incremental_repair_and_drained_ro_evacuation(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
            self._make_disk("03", total_bytes=20_000, state=DiskState.DRAINED),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        now_s = 1_700_000_000.0
        # Series on disk01 (authoritative) vs stale disk02 replica with unchanged e02.mkv + extra old.mkv
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Series" / "e01.mkv", b"NEW" * 100, mtime_sec=now_s
        )
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Series" / "e02.mkv",
            b"SAME" * 100,
            mtime_sec=now_s - 500,
        )
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Series" / "e01.mkv",
            b"OLD" * 50,
            mtime_sec=now_s - 1000,
        )
        d2_same = self._write_file(
            self.disks_base / "disk02" / "docs" / "Series" / "e02.mkv",
            b"SAME" * 100,
            mtime_sec=now_s - 500,
        )
        d2_extra = self._write_file(
            self.disks_base / "disk02" / "docs" / "Series" / "extra.mkv",
            b"DEL" * 40,
            mtime_sec=now_s - 900,
        )
        d2_same_ino = d2_same.stat().st_ino

        # Drained disk03 has Solo/only.mkv plus disk01 copy -> evacuated to disk02 for 2 RW replicas.
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Solo" / "only.mkv", b"S" * 300, mtime_sec=now_s
        )
        d3_solo = self._write_file(
            self.disks_base / "disk03" / "docs" / "Solo" / "only.mkv", b"S" * 300, mtime_sec=now_s
        )

        self.assertEqual(reconcile_vault("docs"), 0)

        # Verify incremental dir repair updated e01, deleted extra, and preserved e02 inode!
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Series" / "e01.mkv").read_bytes(),
            b"NEW" * 100,
        )
        self.assertFalse(d2_extra.exists())
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Series" / "e02.mkv").stat().st_ino,
            d2_same_ino,
        )

        # Verify drained disk03 Solo/ evacuated onto disk02 and removed from disk03.
        self.assertFalse(d3_solo.exists())
        self.assertTrue((self.disks_base / "disk02" / "docs" / "Solo" / "only.mkv").is_file())

    def test_reap_negative_replication_records_pool_db_and_incoming_size_sim(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=5_000),
            self._make_disk("02", total_bytes=5_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "media",
            replication=1,
            priority=80,
            min_free_bytes=1000,
            threshold_bytes=500,
        )
        self._make_vault(
            "plots",
            replication=-1,
            priority=10,
            min_free_bytes=100,
            threshold_bytes=500,
            colocate=ColocateConfig(depth=0),
        )

        # Fill disk01 so free space drops below media's min_free_bytes (1000B).
        self._write_file(self.disks_base / "disk01" / "media" / "Keep" / "k.mkv", b"k" * 3500)
        plot_file = self._write_file(
            self.disks_base / "disk01" / "plots" / "p1.plot", b"p" * 1000, mtime_sec=1_700_000_000.0
        )

        # Incoming-size simulation checks headroom without mutating disk.
        out_buf = io.StringIO()
        with contextlib.redirect_stdout(out_buf):
            rc_sim = run_rebalance_cli(["media", "--simulate", "--incoming-size", "900"])
        self.assertEqual(rc_sim, 0)
        self.assertTrue(plot_file.is_file())
        self.assertIn("Simulating incoming write of", out_buf.getvalue())
        self.assertIn("Projected reaps (-1)", out_buf.getvalue())

        # Live reconcile reaps p1.plot to restore min_free_bytes on disk01 and logs ReapEvent.
        self.assertEqual(reconcile_vault("media"), 0)
        self.assertFalse(plot_file.exists())

        with PoolStateDB("main", state_dir=get_state_dir(), readonly=True) as pdb:
            events = pdb.list_reap_events()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].src_vault, "plots")
        self.assertEqual(events[0].target_vault, "media")
        self.assertEqual(events[0].rel_path, "p1.plot")
        self.assertEqual(events[0].size_bytes, 1000)


class TestUnifiedStagingAndBackfill(_ReconcileTestBase):
    """Unified staging engine: write-through, F_SETLEASE, catalog-wipe, hysteresis, backfill."""

    def _make_stage_dir(
        self, name: str, *, total_bytes: int = 1000, base_used: int = 0
    ) -> tuple[Path, Path]:
        stage_root = self.root / name
        stage_data = stage_root / "media"
        stage_data.mkdir(parents=True, exist_ok=True)
        (stage_root / ".pelago-test-df").write_text(
            f"{total_bytes} {base_used}\n", encoding="utf-8"
        )
        return stage_root, stage_data

    def test_write_through_immediate_offload_and_scratch_prune(self) -> None:
        disks = (self._make_disk("01", total_bytes=10_000),)
        stage_root, stage_data = self._make_stage_dir("nvme0", total_bytes=2000)
        stage_spec = StageSpec(path=str(stage_root), ttl_seconds=0, ttl_raw="0")
        self._make_pool("main", disks=disks, staging=(stage_spec,))
        self._make_vault(
            "media",
            staging=StagingConfig(
                use_pool_staging=TriState.TRUE,
                warm_retention=TriState.FALSE,
                ttl_seconds=0,
                ttl_raw="0",
                scratch_ttl_seconds=60,
                scratch_ttl_raw="1m",
            ),
        )

        now_s = 1_700_000_000.0
        old_tmp = self._write_file(
            stage_data / ".scratch" / "stale.tmp", b"tmp", mtime_sec=now_s - 300
        )
        item = self._write_file(
            stage_data / "Show" / "ep1.mkv", b"VIDEO" * 40, mtime_sec=now_s - 20
        )

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            rc = reconcile_vault("media")
        self.assertEqual(rc, 0)
        self.assertFalse(old_tmp.exists())
        self.assertFalse(item.exists())
        hdd_copy = self.disks_base / "disk01" / "media" / "Show" / "ep1.mkv"
        self.assertTrue(hdd_copy.is_file())
        self.assertEqual(hdd_copy.read_bytes(), b"VIDEO" * 40)

    def test_warm_retention_fsetlease_skip_catalog_wipe_and_hysteresis(self) -> None:
        disks = (self._make_disk("01", total_bytes=20_000),)
        stage_root, stage_data = self._make_stage_dir("nvme0", total_bytes=1000)
        stage_spec = StageSpec(
            path=str(stage_root),
            ttl_seconds=120,
            ttl_raw="2m",
            min_free_bytes=200,
            min_free_raw="200B",
            high_water_pct=70,
            low_water_pct=50,
        )
        self._make_pool("main", disks=disks, staging=(stage_spec,))
        self._make_vault(
            "media",
            colocate=ColocateConfig(depth=0),
            staging=StagingConfig(
                use_pool_staging=TriState.TRUE,
                warm_retention=TriState.TRUE,
                ttl_seconds=120,
                ttl_raw="2m",
                min_free_bytes=200,
                min_free_raw="200B",
                high_water_pct=70,
                low_water_pct=50,
                high_water_explicit=True,
                low_water_explicit=True,
            ),
        )

        now_s = 1_700_000_000.0
        # Hold open write FD on active_write.bin -> must be skipped by F_SETLEASE/proc detection!
        active_file = self._write_file(
            stage_data / "active_write.bin", b"OPEN" * 25, mtime_sec=now_s - 500
        )
        warm1 = self._write_file(stage_data / "warm1.bin", b"1" * 300, mtime_sec=now_s - 60)
        warm2 = self._write_file(stage_data / "warm2.bin", b"2" * 300, mtime_sec=now_s - 30)
        expired = self._write_file(stage_data / "expired.bin", b"3" * 200, mtime_sec=now_s - 300)

        fd = os.open(active_file, os.O_WRONLY | os.O_APPEND)
        try:
            with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
                rc1 = reconcile_vault("media")
            self.assertEqual(rc1, 0)
            # active_write.bin was held open -> not copied to HDD and not evicted!
            self.assertTrue(active_file.is_file())
            self.assertFalse((self.disks_base / "disk01" / "media" / "active_write.bin").exists())
        finally:
            os.close(fd)

        # expired (>120s) was synced & evicted; warm1 + warm2 (600B) + active (100B) pushed
        # used=70% >= high_water_pct=70% -> oldest LRU warm1 (300B) evicted to drop below 50%!
        self.assertTrue((self.disks_base / "disk01" / "media" / "expired.bin").is_file())
        self.assertTrue((self.disks_base / "disk01" / "media" / "warm1.bin").is_file())
        self.assertTrue((self.disks_base / "disk01" / "media" / "warm2.bin").is_file())
        self.assertFalse(expired.exists())
        self.assertFalse(warm1.exists())
        self.assertTrue(warm2.is_file())

        # Now delete active_write.bin so only warm2.bin remains, wipe staging_catalog, and verify
        # zero-recopy verification!
        active_file.unlink()
        hdd_warm2 = self.disks_base / "disk01" / "media" / "warm2.bin"
        hdd_warm2_ino = hdd_warm2.stat().st_ino
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=False) as vdb:
            vdb.delete_catalog_entries_for_root(str(stage_data))

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            rc2 = reconcile_vault("media")
        self.assertEqual(rc2, 0)
        self.assertEqual(hdd_warm2.stat().st_ino, hdd_warm2_ino)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as vdb:
            entries = vdb.list_catalog_entries(str(stage_data))
        self.assertEqual([e.rel_path for e in entries], ["warm2.bin"])
        log_text = (self.log_dir / "media.log").read_text(encoding="utf-8")
        self.assertIn("[STAGE-CATALOG] Verified existing HDD replica(s)", log_text)

    def test_write_gate_and_cross_vault_pool_reclamation(self) -> None:
        disks = (self._make_disk("01", total_bytes=20_000),)
        stage_root = self.root / "nvme_pool"
        stage_root.mkdir(parents=True, exist_ok=True)
        (stage_root / ".pelago-test-df").write_text("1000 0\n", encoding="utf-8")
        stage_spec = StageSpec(
            path=str(stage_root),
            ttl_seconds=600,
            ttl_raw="10m",
            min_free_bytes=200,
            min_free_raw="200B",
            high_water_pct=70,
            low_water_pct=50,
        )
        self._make_pool("main", disks=disks, staging=(stage_spec,))
        self._make_vault(
            "sib",
            colocate=ColocateConfig(depth=0),
            priority=20,
            staging=StagingConfig(
                use_pool_staging=TriState.TRUE,
                warm_retention=TriState.TRUE,
                ttl_seconds=600,
                ttl_raw="10m",
                min_free_bytes=200,
                min_free_raw="200B",
                high_water_pct=70,
                low_water_pct=50,
                high_water_explicit=True,
                low_water_explicit=True,
            ),
        )
        self._make_vault(
            "vaulta",
            colocate=ColocateConfig(depth=0),
            priority=80,
            staging=StagingConfig(
                use_pool_staging=TriState.TRUE,
                warm_retention=TriState.TRUE,
                ttl_seconds=600,
                ttl_raw="10m",
                min_free_bytes=200,
                min_free_raw="200B",
                high_water_pct=70,
                low_water_pct=50,
                high_water_explicit=True,
                low_water_explicit=True,
            ),
        )
        # Create .mergerfs sentinel on vaulta mount to verify write-gate xattr transition
        merger_ctrl = self.mounts_base / "vaulta" / ".mergerfs"
        merger_ctrl.write_text("", encoding="utf-8")

        now_s = 1_700_000_000.0
        # Populate sib stage + HDD replica first
        sib_stage_file = self._write_file(
            stage_root / "sib" / "sib_old.bin", b"S" * 500, mtime_sec=now_s - 200
        )
        self._write_file(
            self.disks_base / "disk01" / "sib" / "sib_old.bin", b"S" * 500, mtime_sec=now_s - 200
        )
        with VaultStateDB("sib", state_dir=get_state_dir(), readonly=False) as sdb:
            st = sib_stage_file.stat()
            sdb.record_verified_replicas(
                str(stage_root / "sib"),
                "sib_old.bin",
                size_bytes=st.st_size,
                mtime_ns=st.st_mtime_ns,
                disks=["disk01"],
                synced_at=now_s - 100,
            )

        # vaulta holds a newer staged file (400B) so total=900B (90% > 70% high_water!).
        vaulta_file = self._write_file(
            stage_root / "vaulta" / "new.bin", b"V" * 400, mtime_sec=now_s - 20
        )
        backend = get_backend(simulate=False)
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            rc = reconcile_vault("vaulta", backend=backend)
        self.assertEqual(rc, 0)
        self.assertFalse(sib_stage_file.exists())
        self.assertTrue(vaulta_file.is_file())
        self.assertTrue((self.disks_base / "disk01" / "vaulta" / "new.bin").is_file())
        # Remaining used=400B (40% <= low_water 50%), so staging write gate must end =RW.
        gate_val = backend.getxattr(merger_ctrl, "user.mergerfs.branches").decode("utf-8")
        self.assertIn("=RW", gate_val)

    def test_stage4_warm_backfill_and_noreplace_conflict(self) -> None:
        disks = (self._make_disk("01", total_bytes=50_000),)
        stage_root, stage_data = self._make_stage_dir("nvme0", total_bytes=10_000)
        stage_spec = StageSpec(
            path=str(stage_root),
            ttl_seconds=600,
            ttl_raw="10m",
            min_free_bytes=500,
            min_free_raw="500B",
            high_water_pct=85,
            low_water_pct=65,
            backfill_age_seconds=3600,
            backfill_age_raw="1h",
            backfill_max_pct=80,
        )
        self._make_pool("main", disks=disks, staging=(stage_spec,))
        self._make_vault(
            "media",
            colocate=ColocateConfig(depth=0),
            staging=StagingConfig(
                use_pool_staging=TriState.TRUE,
                warm_retention=TriState.TRUE,
                ttl_seconds=600,
                ttl_raw="10m",
                min_free_bytes=500,
                min_free_raw="500B",
                high_water_pct=85,
                low_water_pct=65,
                high_water_explicit=True,
                low_water_explicit=True,
                warm_max_age_seconds=3600,
                warm_max_age_raw="1h",
                warm_max_age_explicit=True,
                backfill_max_pct=80,
                backfill_max_pct_explicit=True,
                backfill_max_file_size_bytes=5000,
                backfill_max_file_size_raw="5000B",
                backfill_per_pass_bytes=5000,
                backfill_per_pass_raw="5000B",
            ),
        )

        now_s = 1_700_000_000.0
        # Recent file on HDD eligible for backfill onto stage
        self._write_file(
            self.disks_base / "disk01" / "media" / "recent.mkv", b"REC" * 100, mtime_sec=now_s - 60
        )
        # File on HDD whose relpath already exists in stage with newer/different content -> RENAME_NOREPLACE preserves stage!
        self._write_file(
            self.disks_base / "disk01" / "media" / "conflict.mkv", b"OLD_HDD" * 20, mtime_sec=now_s - 10
        )
        conflict_stage = self._write_file(
            stage_data / "conflict.mkv", b"KEEP_STAGE", mtime_sec=now_s - 5
        )
        # File larger than backfill_max_file_size_bytes -> never promoted
        self._write_file(
            self.disks_base / "disk01" / "media" / "too_big.mkv", b"B" * 6000, mtime_sec=now_s - 30
        )

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            rc = reconcile_vault("media")
        self.assertEqual(rc, 0)
        self.assertTrue((stage_data / "recent.mkv").is_file())
        self.assertEqual((stage_data / "recent.mkv").read_bytes(), b"REC" * 100)
        self.assertEqual(conflict_stage.read_bytes(), b"KEEP_STAGE")
        self.assertFalse((stage_data / "too_big.mkv").exists())


class TestRemovingDisksFinalization(_ReconcileTestBase):
    """REMOVING_DISKS finalization removes empty removing slot from pool TOML cleanly."""

    def test_removing_empty_disk_finalized_and_nonempty_preserved(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000, state=DiskState.REMOVING),
            self._make_disk("03", total_bytes=10_000, state=DiskState.REMOVING),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", min_free_bytes=100, threshold_bytes=5000)

        # disk02 is empty -> finalized & removed; disk03 still holds a file larger than disk01 avail -> kept.
        self._write_file(
            self.disks_base / "disk03" / "media" / "Stubborn" / "big.mkv", b"X" * 9_950
        )
        self._write_file(self.disks_base / "disk01" / "media" / "Keep" / "ok.mkv", b"O" * 100)

        self.assertEqual(reconcile_vault("media"), 0)
        reloaded = load_pool_config("main")
        slots = [d.slot for d in reloaded.disks]
        self.assertNotIn("02", slots)
        self.assertIn("01", slots)
        self.assertIn("03", slots)

    def test_removing_disk_drains_zero_byte_files_and_symlinks_across_replications(self) -> None:
        # Defect 3 regression (REPLICATION=1): 0-byte regular file, 0-byte dir unit, and standalone symlink
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000, state=DiskState.REMOVING),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("media", min_free_bytes=100, threshold_bytes=5000)

        self._write_file(self.disks_base / "disk01" / "media" / "Keep" / "ok.mkv", b"K" * 100)
        self._write_file(self.disks_base / "disk02" / "media" / "zero.bin", b"")
        self._write_file(self.disks_base / "disk02" / "media" / "ZeroShow" / "empty.mkv", b"")
        symlink_src = self.disks_base / "disk02" / "media" / "alias.lnk"
        os.symlink("/target/referenced", symlink_src)

        self.assertEqual(reconcile_vault("media"), 0)
        self.assertTrue((self.disks_base / "disk01" / "media" / "zero.bin").is_file())
        self.assertTrue((self.disks_base / "disk01" / "media" / "ZeroShow" / "empty.mkv").is_file())
        dst_link = self.disks_base / "disk01" / "media" / "alias.lnk"
        self.assertTrue(dst_link.is_symlink())
        self.assertEqual(os.readlink(dst_link), "/target/referenced")
        reloaded = load_pool_config("main")
        self.assertEqual([d.slot for d in reloaded.disks], ["01"])

    def test_removing_disk_drains_zero_byte_files_replication_2(self) -> None:
        # Defect 3 regression (REPLICATION=2): 0-byte file on REMOVING disk replicated & finalized
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
            self._make_disk("03", total_bytes=10_000, state=DiskState.REMOVING),
        )
        self._make_pool("main2", disks=disks)
        self._make_vault("docs", pool="main2", replication=2, colocate=ColocateConfig(depth=0))

        self._write_file(self.disks_base / "disk03" / "docs" / "empty.txt", b"")
        self.assertEqual(reconcile_vault("docs"), 0)
        self.assertTrue((self.disks_base / "disk01" / "docs" / "empty.txt").is_file())
        self.assertTrue((self.disks_base / "disk02" / "docs" / "empty.txt").is_file())
        self.assertFalse((self.disks_base / "disk03" / "docs" / "empty.txt").exists())
        self.assertEqual([d.slot for d in load_pool_config("main2").disks], ["01", "02"])

    def test_prepare_user_paths_precreates_mirror_locks_and_preempt_calls_under_as_root(
        self,
    ) -> None:
        # Defect 1 & 2 regression: _prepare_user_paths precreates mirror locks and runs inside as_root()
        import pelago.reconcile as rec_mod

        disks = (self._make_disk("01", total_bytes=20_000),)
        mir_dst = self.root / "mir_target"
        mir_dst.mkdir(parents=True, exist_ok=True)
        (mir_dst / ".pelago-mirror-id").write_text("id=m1\n", encoding="utf-8")
        self._make_pool("main", disks=disks)
        self._make_vault(
            "low",
            priority=10,
            mirrors=MirrorsConfig(
                paths=(MirrorSpec(path=str(mir_dst), mirror_id="m1", require_mount=False),)
            ),
        )
        self._make_vault("high", priority=90)
        save_vault_config(replace(load_vault_config("low"), user="nobody", group="nogroup"))
        save_vault_config(replace(load_vault_config("high"), user="daemon", group="daemon"))

        # Verify Defect 2: _prepare_user_paths precreates & chowns vault + mirror lock paths
        low_cfg = load_vault_config("low")
        fake_backend = mock.MagicMock()
        fake_backend.is_test_mode = False
        chown_paths: list[Path] = []
        fake_pw = mock.MagicMock(pw_uid=1001, pw_gid=1001)
        fake_grp = mock.MagicMock(gr_gid=1002)
        with (
            mock.patch("pelago.reconcile.os.geteuid", return_value=0),
            mock.patch("pwd.getpwnam", return_value=fake_pw),
            mock.patch("grp.getgrnam", return_value=fake_grp),
            mock.patch(
                "pelago.reconcile.os.chown",
                side_effect=lambda p, _u, _g: chown_paths.append(Path(p)),
            ),
        ):
            rec_mod._prepare_user_paths(low_cfg, fake_backend)

        expected_mir_vault_lock = mirror_lock_path("vault:low")
        expected_mir_tgt_lock = mirror_lock_path(low_cfg.resolved_mirrors[0].path)
        self.assertIn(vault_lock_path("low"), chown_paths)
        self.assertIn(expected_mir_vault_lock, chown_paths)
        self.assertIn(expected_mir_tgt_lock, chown_paths)
        self.assertTrue(expected_mir_vault_lock.is_file())
        self.assertTrue(expected_mir_tgt_lock.is_file())

        # Verify Defect 1: preemption sibling _prepare_user_paths runs inside as_root() BEFORE as_user()
        events: list[str] = []

        @contextlib.contextmanager
        def _rec_as_root(_self: object) -> object:
            events.append("as_root:enter")
            yield
            events.append("as_root:exit")

        @contextlib.contextmanager
        def _rec_as_user(_self: object, user: str, _group: str | None = None) -> object:
            events.append(f"as_user:{user}:enter")
            yield
            events.append(f"as_user:{user}:exit")

        def _rec_prepare(v: VaultConfig, _b: object) -> None:
            events.append(f"prepare:{v.name}")

        def _fake_check_preempt(
            cur: VaultConfig, _sibs: object, _snap: object, **_kwargs: object
        ) -> object:
            res = mock.MagicMock()
            if cur.name == "low" and "prepare:high" not in events:
                res.preempt = True
                res.target_vault = "high"
                res.reason = "priority"
            else:
                res.preempt = False
                res.target_vault = ""
                res.reason = ""
            return res

        with (
            mock.patch("pelago.reconcile.PrivilegeManager.as_root", _rec_as_root),
            mock.patch("pelago.reconcile.PrivilegeManager.as_user", _rec_as_user),
            mock.patch("pelago.reconcile._prepare_user_paths", side_effect=_rec_prepare),
            mock.patch("pelago.reconcile.check_preemption", side_effect=_fake_check_preempt),
            mock.patch("pelago.reconcile._can_preempt", return_value=True),
        ):
            self.assertEqual(reconcile_vault("low"), 0)

        idx_prep = events.index("prepare:high")
        idx_root = max(i for i, e in enumerate(events[:idx_prep]) if e == "as_root:enter")
        idx_root_exit = events.index("as_root:exit", idx_root)
        idx_user = events.index("as_user:daemon:enter", idx_root)
        self.assertGreater(idx_prep, idx_root)
        self.assertLess(idx_prep, idx_user)
        self.assertLess(idx_prep, idx_root_exit)


class TestOutboundMirrorsAndLogSilence(_ReconcileTestBase):
    """Incremental outbound mirror sync (.pelago-archive, max_delete_pct, sentinel) & log silence."""

    def test_incremental_mirror_archive_sentinel_and_max_delete_fuse(self) -> None:
        disks = (self._make_disk("01", total_bytes=20_000),)
        self._make_pool("main", disks=disks)
        mir_dst = self.root / "mirror_out"
        mir_dst.mkdir(parents=True, exist_ok=True)
        (mir_dst / ".pelago-mirror-id").write_text("id=mir01\n", encoding="utf-8")

        self._make_vault(
            "media",
            colocate=ColocateConfig(depth=0),
            mirrors=MirrorsConfig(
                paths=(
                    MirrorSpec(
                        path=str(mir_dst),
                        mode=MirrorMode.ARCHIVE,
                        mirror_id="mir01",
                        max_delete_pct=25,
                        require_mount=False,
                    ),
                )
            ),
        )

        # Populate vault authoritative branch disk01/media (mirrors bypass FUSE mount)
        src_br = self.disks_base / "disk01" / "media"
        self._write_file(src_br / "keep.mkv", b"KEEP", mtime_sec=1_700_000_000.0)
        self._write_file(src_br / "del1.mkv", b"D1", mtime_sec=1_700_000_000.0)
        self._write_file(src_br / "del2.mkv", b"D2", mtime_sec=1_700_000_000.0)
        self._write_file(src_br / "del3.mkv", b"D3", mtime_sec=1_700_000_000.0)
        self._write_file(src_br / "del4.mkv", b"D4", mtime_sec=1_700_000_000.0)

        self.assertEqual(reconcile_vault("media", mirrors_only=True), 0)
        keep_ino = (mir_dst / "keep.mkv").stat().st_ino
        self.assertTrue((mir_dst / "del1.mkv").is_file())

        # Remove 1/5 = 20% <= 25% -> allowed, archived into .pelago-archive and keep.mkv inode intact!
        (src_br / "del1.mkv").unlink()
        self.assertEqual(reconcile_vault("media", mirrors_only=True), 0)
        self.assertEqual((mir_dst / "keep.mkv").stat().st_ino, keep_ino)
        self.assertFalse((mir_dst / "del1.mkv").exists())
        archived = list((mir_dst / ".pelago-archive").rglob("del1.mkv"))
        self.assertEqual(len(archived), 1)

        # Remove 2/4 = 50% > 25% -> deletion fuse aborts prune unless --force-prune!
        (src_br / "del2.mkv").unlink()
        (src_br / "del3.mkv").unlink()
        self.assertEqual(reconcile_vault("media", mirrors_only=True), 0)
        self.assertTrue((mir_dst / "del2.mkv").is_file())
        self.assertTrue((mir_dst / "del3.mkv").is_file())

        self.assertEqual(reconcile_vault("media", mirrors_only=True, force_prune=True), 0)
        self.assertFalse((mir_dst / "del2.mkv").exists())
        self.assertFalse((mir_dst / "del3.mkv").exists())
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as vdb:
            st_ok = vdb.get_mirror_state(str(mir_dst))
        self.assertIsNotNone(st_ok)
        assert st_ok is not None
        self.assertEqual(st_ok.status, "SYNCED")

        # Corrupt .pelago-mirror-id sentinel -> must refuse sync cleanly!
        (mir_dst / ".pelago-mirror-id").write_text("id=WRONG_DISK\n", encoding="utf-8")
        self._write_file(src_br / "new_never_copied.mkv", b"NEVER")
        self.assertEqual(reconcile_vault("media", mirrors_only=True), 0)
        self.assertFalse((mir_dst / "new_never_copied.mkv").exists())
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as vdb:
            st_bad = vdb.get_mirror_state(str(mir_dst))
        self.assertIsNotNone(st_bad)
        assert st_bad is not None
        self.assertEqual(st_bad.status, "WRONG-TARGET")

    def test_log_silence_no_change_and_resume(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000),
            self._make_disk("02", total_bytes=10_000),
            self._make_disk("03", total_bytes=10_000, state=DiskState.DRAINED),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "media",
            replication=1,
            log_quiet_after_seconds=0,
            log_quiet_after_raw="0",
            min_free_bytes=100,
            threshold_bytes=200,
        )
        # Put an oversized unit on drained disk03 that cannot fit onto healthy branches -> repeated passive warning!
        self._write_file(self.disks_base / "disk01" / "media" / "Fill1" / "f.bin", b"A" * 5000)
        self._write_file(self.disks_base / "disk02" / "media" / "Fill2" / "f.bin", b"B" * 5000)
        self._write_file(self.disks_base / "disk03" / "media" / "TooBig" / "big.bin", b"X" * 6000)

        # Pass 1 records baseline passive signature; Pass 2 transitions to silenced ([NO-CHANGE])
        self.assertEqual(reconcile_vault("media"), 0)
        self.assertEqual(reconcile_vault("media"), 0)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as vdb:
            ls = vdb.get_log_silence("reconcile")
        self.assertIsNotNone(ls)
        assert ls is not None
        self.assertTrue(ls.silenced)
        log_path = self.log_dir / "media.log"
        self.assertIn("[NO-CHANGE]", log_path.read_text(encoding="utf-8"))

        # Pass 3 while still silenced suppresses repeated lines cleanly.
        size_before = log_path.stat().st_size
        self.assertEqual(reconcile_vault("media"), 0)
        self.assertEqual(log_path.stat().st_size, size_before)

        # Trigger activity (skew disk01 by removing Fill2/f.bin and creating movable unit) -> logs [RESUME].
        (self.disks_base / "disk02" / "media" / "Fill2" / "f.bin").unlink()
        self._write_file(self.disks_base / "disk01" / "media" / "Movable" / "m.bin", b"M" * 1000)
        self.assertEqual(reconcile_vault("media"), 0)
        self.assertIn("[RESUME]", log_path.read_text(encoding="utf-8"))


class TestMigrateEngine(_ReconcileTestBase):
    """Tests for pelago.migrate: parallel drain, active_transfers, post-drain hooks, status."""

    def test_migrate_foreground_dirs_files_active_transfers_and_hooks(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        legacy_src = self.root / "legacy_src"
        self._write_file(legacy_src / "Movies" / "Inception" / "part1.mkv", b"INC1" * 100)
        self._write_file(legacy_src / "Movies" / "Inception" / "part2.mkv", b"INC2" * 100)
        self._write_file(legacy_src / "clip.mp4", b"CLIP" * 50)
        empty_sub = legacy_src / "empty_sub" / "nested"
        empty_sub.mkdir(parents=True)

        self._make_vault(
            "media",
            colocate=ColocateConfig(depth=1, rules=(("Movies", 2),)),
            min_free_bytes=100,
            migration_sources=(MigrationSource(path=str(legacy_src), streams=2),),
            chia_bin="/opt/chia/bin/chia",
        )

        # Install executable post-drain hook inside PELAGO_SHARE_DIR
        hooks_dir = self.share_dir / "hooks" / "post-drain.d"
        hooks_dir.mkdir(parents=True, exist_ok=True)
        hook_out = self.root / "hook_env.txt"
        hook_script = hooks_dir / "10-record-env.sh"
        hook_script.write_text(
            "#!/bin/sh\n"
            f'printf "%s|%s|%s|%s|%s\\n" '
            '"$1" "$PELAGO_VAULT_NAME" "$PELAGO_EXT_CHIA_BIN" '
            f'"$PELAGO_MIGRATE_SRC" "$PELAGO_VAULT_MOUNT" > "{hook_out}"\n',
            encoding="utf-8",
        )
        hook_script.chmod(0o755)

        seen_transfers: list[TransferKind] = []
        orig_upsert = VaultStateDB.upsert_active_transfer

        def _spy_upsert(db_self: VaultStateDB, tr: object) -> None:
            kind = getattr(tr, "kind", None)
            if isinstance(kind, TransferKind):
                seen_transfers.append(kind)
            orig_upsert(db_self, tr)  # type: ignore[arg-type]

        with mock.patch.object(VaultStateDB, "upsert_active_transfer", autospec=True, side_effect=_spy_upsert):
            rc = run_migrate_cli(["media", "--streams", "2"])
        self.assertEqual(rc, 0)

        # Co-located dir unit Movies/Inception stayed together on one disk
        on_d1 = (self.disks_base / "disk01" / "media" / "Movies" / "Inception" / "part1.mkv").is_file()
        on_d2 = (self.disks_base / "disk02" / "media" / "Movies" / "Inception" / "part1.mkv").is_file()
        self.assertTrue(on_d1 ^ on_d2)
        target_disk = "disk01" if on_d1 else "disk02"
        self.assertTrue(
            (self.disks_base / target_disk / "media" / "Movies" / "Inception" / "part2.mkv").is_file()
        )

        # Root file migrated and source drained + empty subdirs cleaned while legacy_src itself kept
        self.assertTrue(
            (self.disks_base / "disk01" / "media" / "clip.mp4").is_file()
            or (self.disks_base / "disk02" / "media" / "clip.mp4").is_file()
        )
        self.assertTrue(legacy_src.is_dir())
        self.assertEqual(list(legacy_src.iterdir()), [])

        # active_transfers registered during execution and cleaned up on finish
        self.assertTrue(seen_transfers)
        self.assertTrue(all(k == TransferKind.MIGRATE for k in seen_transfers))
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as vdb:
            self.assertEqual(vdb.get_active_transfers(), [])

        # Verify post-drain hook received clean PELAGO_* env vars & positional $1
        recorded = hook_out.read_text(encoding="utf-8").strip()
        parts = recorded.split("|")
        self.assertEqual(parts[0], str(legacy_src))
        self.assertEqual(parts[1], "media")
        self.assertEqual(parts[2], "/opt/chia/bin/chia")
        self.assertEqual(parts[3], str(legacy_src))
        self.assertEqual(parts[4], str(self.mounts_base / "media"))

        # Verify --skip-hooks suppresses hook execution
        hook_out.unlink()
        src2 = self.root / "legacy_src2"
        self._write_file(src2 / "extra.mp4", b"E" * 64)
        self.assertEqual(run_migrate_cli(["media", "--skip-hooks", str(src2)]), 0)
        self.assertFalse(hook_out.exists())

    def test_migrate_background_systemd_and_subprocess_fallback_and_status(self) -> None:
        disks = (self._make_disk("01", total_bytes=10_000),)
        self._make_pool("main", disks=disks)
        legacy_src = self.root / "legacy_bg"
        self._write_file(legacy_src / "file.bin", b"A" * 100)
        self._make_vault(
            "media",
            migration_sources=(MigrationSource(path=str(legacy_src), streams=1),),
        )

        # --simulate leaves source untouched
        self.assertEqual(run_migrate_cli(["media", "--simulate"]), 0)
        self.assertTrue((legacy_src / "file.bin").is_file())

        # Subprocess fallback path when systemd unavailable (PELAGO_TEST_MODE=1)
        fake_proc = mock.MagicMock()
        fake_proc.pid = 424242
        bg_out = io.StringIO()
        with (
            mock.patch("pelago.migrate.subprocess.Popen", return_value=fake_proc) as popen_mock,
            contextlib.redirect_stdout(bg_out),
        ):
            rc_bg = run_migrate_cli(["media", "--start-background", "--json"])
        self.assertEqual(rc_bg, 0)
        popen_mock.assert_called_once()
        bg_json = json.loads(bg_out.getvalue())
        self.assertEqual(bg_json["mode"], "subprocess")
        self.assertEqual(bg_json["pid"], 424242)

        # --status --json reports state cleanly
        st_out = io.StringIO()
        with contextlib.redirect_stdout(st_out):
            rc_st = run_migrate_cli(["media", "--status", "--json"])
        self.assertEqual(rc_st, 0)
        st_json = json.loads(st_out.getvalue())
        self.assertEqual(st_json["vault"], "media")
        self.assertEqual(st_json["mode"], "subprocess")
        self.assertEqual(st_json["pid"], 424242)

        # Mocked systemd-run path validates unit name & properties
        backend = get_backend(simulate=False)
        captured_cmds: list[list[str]] = []

        def _fake_run(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            captured_cmds.append(list(args))
            return subprocess.CompletedProcess(list(args), 0, "", "")

        with (
            mock.patch("pelago.migrate._systemd_available", return_value=True),
            mock.patch("pelago.migrate.get_backend", return_value=backend),
            mock.patch.object(backend, "run_command", side_effect=_fake_run),
            mock.patch.object(
                backend,
                "systemctl",
                return_value=subprocess.CompletedProcess(["systemctl"], 0, "active\n", ""),
            ),
        ):
            rc_sys = run_migrate_cli(["media", "--start-background", "--json"])
            self.assertEqual(rc_sys, 0)
            self.assertEqual(len(captured_cmds), 1)
            cmd = captured_cmds[0]
            self.assertEqual(cmd[0], "systemd-run")
            self.assertIn("--unit=pelago-migrate-media", cmd)
            self.assertIn("--property=Nice=19", cmd)
            self.assertIn("--property=IOSchedulingClass=idle", cmd)
            # Defect 4 regression: passes PYTHONPATH=<pkg_root> and active PELAGO_* env vars
            self.assertTrue(any(arg.startswith("--setenv=PYTHONPATH=") for arg in cmd))
            self.assertIn(f"--setenv=PELAGO_CONF_DIR={self.conf_dir}", cmd)
            self.assertIn(f"--setenv=PELAGO_STATE_DIR={self.state_dir}", cmd)

    def test_migrate_locks_simulate_wrapper_user_paths_and_non_posix(self) -> None:
        # Defect 5 & 6 regressions: simulate wraps caller backend, pool+vault locks acquired,
        # migrate log/vault lock chowned before as_user(), and non_posix propagated.
        import pelago.migrate as mig_mod

        disks = (
            self._make_disk("01", total_bytes=20_000, fstype="exfat"),
            self._make_disk("02", total_bytes=20_000, fstype="ext4"),
        )
        self._make_pool("main", disks=disks)
        legacy_src = self.root / "legacy_locks"
        self._write_file(legacy_src / "clip.mp4", b"DATA" * 30)
        self._make_vault(
            "media",
            migration_sources=(MigrationSource(path=str(legacy_src), streams=1),),
        )
        v_cfg = load_vault_config("media")

        # 5b: Passing non-simulate backend with simulate=True must wrap in SimulateOverlayBackend
        plain_backend = get_backend(simulate=False)
        rc_sim, payload_sim = migrate_vault(v_cfg, backend=plain_backend, simulate=True)
        self.assertEqual(rc_sim, 0)
        self.assertTrue(payload_sim["simulate"])
        self.assertTrue((legacy_src / "clip.mp4").is_file())
        self.assertFalse((self.disks_base / "disk01" / "media" / "clip.mp4").exists())
        self.assertFalse((self.disks_base / "disk02" / "media" / "clip.mp4").exists())

        # 5a & 6b: Track lock acquisition order (migrate -> pool -> vault) and TransferJob.non_posix
        lock_events: list[tuple[str, bool]] = []
        orig_filelock = mig_mod.FileLock

        class _SpyLock:
            def __init__(self, path: Path, *, exclusive: bool = True, blocking: bool = True) -> None:
                self._inner = orig_filelock(path, exclusive=exclusive, blocking=blocking)
                self._path = Path(path)
                self._blocking = blocking

            def acquire(self) -> _SpyLock:
                lock_events.append(("acquire:" + self._path.name, self._blocking))
                self._inner.acquire()
                return self

            def release(self) -> None:
                if self._inner.is_held:
                    lock_events.append(("release:" + self._path.name, self._blocking))
                    self._inner.release()

        observed_jobs: list[TransferJob] = []
        orig_run = mig_mod.SpindleScheduler.run

        def _spy_run(
            sched_self: object, jobs: list[TransferJob], *args: object, **kwargs: object
        ) -> object:
            observed_jobs.extend(jobs)
            return orig_run(sched_self, jobs, *args, **kwargs)  # type: ignore[arg-type]

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_MIRROR_FSTYPE": "vfat"}),
            mock.patch.object(mig_mod, "FileLock", _SpyLock),
            mock.patch.object(mig_mod.SpindleScheduler, "run", autospec=True, side_effect=_spy_run),
        ):
            rc_live, _ = migrate_vault(v_cfg, backend=plain_backend, simulate=False)

        self.assertEqual(rc_live, 0)
        self.assertEqual(
            lock_events,
            [
                ("acquire:pelago-migrate-media.lock", False),
                ("acquire:pelago-pool-main.lock", True),
                ("acquire:pelago-vault-media.lock", True),
                ("release:pelago-vault-media.lock", True),
                ("release:pelago-pool-main.lock", True),
                ("release:pelago-migrate-media.lock", False),
            ],
        )
        self.assertEqual(len(observed_jobs), 1)
        self.assertTrue(observed_jobs[0].non_posix)

        # 6a: _prepare_migrate_user_paths chowns migrate log & vault lock while euid==0 before as_user()
        v_nonroot = replace(v_cfg, user="nobody", group="nogroup")
        log_file = self.log_dir / "media-migrate.log"
        chowned: list[Path] = []
        with (
            mock.patch("pelago.migrate.os.geteuid", return_value=0),
            mock.patch("pelago.migrate._resolve_uid_gid", return_value=(65534, 65534)),
            mock.patch(
                "pelago.migrate.os.chown",
                side_effect=lambda p, _u, _g: chowned.append(Path(p)),
            ),
        ):
            fake_prod = mock.MagicMock()
            fake_prod.is_test_mode = False
            mig_mod._prepare_migrate_user_paths(v_nonroot, fake_prod, log_file)
        self.assertIn(log_file, chowned)
        self.assertIn(vault_lock_path("media"), chowned)
        self.assertTrue(log_file.is_file())


class TestSmokeRegressionFixes(_ReconcileTestBase):
    """Regression tests for end-to-end defects surfaced during smoke-test sweep."""

    def test_consolidate_split_unit_supersedes_older_duplicate_and_preserves_concurrent(
        self,
    ) -> None:
        disks = (
            self._make_disk("01", total_bytes=10_000, base_used=4_000),
            self._make_disk("02", total_bytes=10_000, base_used=0),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "media",
            colocate=ColocateConfig(depth=2),
            min_free_bytes=100,
            threshold_bytes=10_000_000,
        )
        d1 = self.disks_base / "disk01" / "media"
        d2 = self.disks_base / "disk02" / "media"

        ep1 = self._write_file(
            d1 / "series" / "What's [2024]" / "Season 01" / "S01E01.mkv", b"E1" * 500
        )
        self._write_file(
            d1 / "series" / "What's [2024]" / "tvshow.nfo",
            b"OLD" * 30,
            mtime_sec=1_700_000_000,
        )
        self._write_file(
            d2 / "series" / "What's [2024]" / "Season 02" / "S02E01.mkv", b"E2" * 500
        )
        self._write_file(
            d2 / "series" / "What's [2024]" / "tvshow.nfo",
            b"NEWNFO" * 40,
            mtime_sec=1_800_000_000,
        )

        with mock.patch.dict(os.environ, {"PELAGO_TEST_BRANCHES": f"{d1}=RW:{d2}=RW"}):
            rc = reconcile_vault("media", once=True)

        self.assertEqual(rc, 0)
        self.assertFalse((d1 / "series" / "What's [2024]").exists())
        self.assertTrue((d2 / "series" / "What's [2024]" / "Season 01" / "S01E01.mkv").is_file())
        self.assertTrue((d2 / "series" / "What's [2024]" / "Season 02" / "S02E01.mkv").is_file())
        self.assertEqual(
            (d2 / "series" / "What's [2024]" / "tvshow.nfo").read_bytes(),
            b"NEWNFO" * 40,
        )
        self.assertFalse(ep1.exists())

        # Concurrent modification of older source file mid-consolidation must be preserved.
        src_old = self._write_file(
            d1 / "series" / "LiveShow" / "tvshow.nfo",
            b"OLD_PRE",
            mtime_sec=1_700_000_000,
        )
        self._write_file(
            d2 / "series" / "LiveShow" / "tvshow.nfo",
            b"MID_DST_250" * 10,
            mtime_sec=1_800_000_000,
        )
        import pelago.reconcile as rec_mod

        orig_swap = rec_mod._atomic_swap_dirs

        def _mutating_swap(stage_dir: Path, dst_path: Path, backend: object) -> None:
            orig_swap(stage_dir, dst_path, backend)  # type: ignore[arg-type]
            # Simulate a live writer updating src_old right before fragment deletion.
            src_old.write_bytes(b"CONCURRENT_NEW_WRITE")
            os.utime(src_old, (1_900_000_000, 1_900_000_000))

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_BRANCHES": f"{d1}=RW:{d2}=RW"}),
            mock.patch.object(rec_mod, "_atomic_swap_dirs", side_effect=_mutating_swap),
        ):
            self.assertEqual(reconcile_vault("media", once=True), 0)

        self.assertTrue(src_old.is_file())
        self.assertEqual(src_old.read_bytes(), b"CONCURRENT_NEW_WRITE")

    def test_reclaim_pool_staging_evicts_oldest_sibling_first(self) -> None:
        stage_root = self.root / "pool_stage"
        stage_root.mkdir(parents=True)
        (stage_root / ".pelago-test-df").write_text(f"{100 * 1024} 0\n", encoding="utf-8")
        disks = (
            self._make_disk("01", total_bytes=500 * 1024),
            self._make_disk("02", total_bytes=500 * 1024),
        )
        self._make_pool(
            "main",
            disks=disks,
            staging=(
                StageSpec(
                    path=str(stage_root),
                    ttl_seconds=86400,
                    high_water_pct=75,
                    low_water_pct=60,
                    min_free_bytes=10 * 1024,
                    ttl_raw="24h",
                    min_free_raw="10K",
                ),
            ),
        )
        self._make_vault(
            "va",
            branch_subdir="va",
            priority=60,
            threshold_bytes=10 * 1024,
            min_free_bytes=5 * 1024,
            replication=1,
        )
        self._make_vault(
            "vb",
            branch_subdir="vb",
            priority=40,
            threshold_bytes=10 * 1024,
            min_free_bytes=5 * 1024,
            replication=1,
        )

        t0 = 1_700_000_000
        old1 = self._write_file(
            stage_root / "vb" / "vb_old1.bin", b"1" * (40 * 1024), mtime_sec=t0
        )
        old2 = self._write_file(
            stage_root / "vb" / "vb_old2.bin", b"2" * (30 * 1024), mtime_sec=t0 + 20
        )

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(t0 + 30)}):
            self.assertEqual(reconcile_vault("vb", once=True), 0)
        self.assertTrue(old1.is_file())
        self.assertTrue(old2.is_file())

        vanew = self._write_file(
            stage_root / "va" / "va_new.bin", b"N" * (20 * 1024), mtime_sec=t0 + 40
        )
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(t0 + 50)}):
            self.assertEqual(reconcile_vault("va", once=True), 0)

        self.assertFalse(old1.exists())
        self.assertTrue(old2.is_file())
        self.assertTrue(vanew.is_file())

    def test_preempt_unbacked_warm_post_pass_chaining_and_hold_pool_lock(self) -> None:
        stage_root = self.root / "preempt_stage"
        stage_root.mkdir(parents=True)
        (stage_root / ".pelago-test-df").write_text(f"{100 * 1024} 0\n", encoding="utf-8")
        mirror_dir = self.root / "usb_mir"
        mirror_dir.mkdir(parents=True)

        disks = (
            self._make_disk("01", total_bytes=50_000, base_used=1_000),
            self._make_disk("02", total_bytes=50_000, base_used=1_000),
        )
        self._make_pool(
            "main",
            disks=disks,
            staging=(StageSpec(path=str(stage_root), ttl_seconds=0, ttl_raw="0s"),),
        )
        self._make_vault(
            "img",
            branch_subdir="img",
            replication=2,
            min_free_bytes=100,
            priority=50,
            threshold_bytes=10,
            staging=StagingConfig(use_pool_staging=TriState.AUTO),
            mirrors=MirrorsConfig(paths=(MirrorSpec(path=str(mirror_dir)),)),
        )
        self._make_vault(
            "plt",
            branch_subdir="plt",
            replication=-1,
            min_free_bytes=100,
            priority=20,
            threshold_bytes=10,
        )

        # 1. Post-pass sibling chaining: repl=2 img pass chains repl=-1 plt staging flush
        p2 = self._write_file(stage_root / "plt" / "p2.plot", b"P2" * 50)
        with mock.patch.dict(os.environ, {"PELAGO_TEST_PREEMPT": "1"}):
            self.assertEqual(reconcile_vault("img"), 0)
        self.assertFalse(p2.exists())
        self.assertEqual(len(list(self.disks_base.glob("disk*/plt/p2.plot"))), 1)

        # 2. PELAGO_HOLD_POOL_LOCK=1 skips pool lock and mirror sync
        f_mir = self._write_file(self.disks_base / "disk01" / "img" / "a.jpg", b"IMG")
        self._write_file(self.disks_base / "disk02" / "img" / "a.jpg", b"IMG")
        with (
            FileLock(pool_lock_path("main"), exclusive=True),
            mock.patch.dict(os.environ, {"PELAGO_HOLD_POOL_LOCK": "1"}),
        ):
            self.assertEqual(reconcile_vault("img", once=True), 0)
        self.assertFalse((mirror_dir / "a.jpg").exists())
        self.assertTrue(f_mir.is_file())

        # 3. Un-backed warm staging file triggers preemption from lower-priority sibling
        warm_stage = self.root / "warm_stage"
        warm_stage.mkdir(parents=True)
        (warm_stage / ".pelago-test-df").write_text(f"{100 * 1024} 0\n", encoding="utf-8")
        wdisks_base = self.root / "wdisks"
        for slot in ("01", "02"):
            d = wdisks_base / f"disk{slot}"
            (d / "va").mkdir(parents=True, exist_ok=True)
            (d / "vb").mkdir(parents=True, exist_ok=True)
            (d / ".pelago-test-df").write_text(f"{500 * 1024} 0\n", encoding="utf-8")
        save_pool_config(
            PoolConfig(
                name="warmpool",
                disk_mount_base=str(wdisks_base),
                disk_label_prefix="w-",
                disks=(
                    DiskSpec(slot="01", device="/dev/disk/by-id/ata-W1"),
                    DiskSpec(slot="02", device="/dev/disk/by-id/ata-W2"),
                ),
                staging=(StageSpec(path=str(warm_stage), ttl_seconds=86400, ttl_raw="24h"),),
                conf_path=str(self.pool_dir / "warmpool.toml"),
            )
        )
        w_pool = load_pool_config("warmpool")
        save_vault_config(
            VaultConfig(
                name="w_va",
                pool="warmpool",
                pool_config=w_pool,
                mount=str(self.mounts_base / "w_va"),
                branch_subdir="va",
                storage=StorageConfig(replication=1, min_free_bytes=1024),
                rebalance=RebalanceConfig(priority=60, threshold_bytes=1024),
                conf_path=str(self.conf_dir / "w_va.toml"),
            )
        )
        save_vault_config(
            VaultConfig(
                name="w_vb",
                pool="warmpool",
                pool_config=w_pool,
                mount=str(self.mounts_base / "w_vb"),
                branch_subdir="vb",
                storage=StorageConfig(replication=1, min_free_bytes=1024),
                rebalance=RebalanceConfig(priority=40, threshold_bytes=1024),
                conf_path=str(self.conf_dir / "w_vb.toml"),
            )
        )
        t0 = 1_700_000_000
        unbacked = self._write_file(
            warm_stage / "va" / "va_unbacked.bin", b"U" * 4096, mtime_sec=t0 + 75
        )
        with mock.patch.dict(
            os.environ,
            {"PELAGO_TEST_PREEMPT": "1", "PELAGO_TEST_NOW": str(t0 + 80)},
        ):
            self.assertEqual(reconcile_vault("w_vb"), 0)
        self.assertTrue(unbacked.is_file())
        self.assertEqual(len(list(wdisks_base.glob("disk*/va/va_unbacked.bin"))), 1)


if __name__ == "__main__":
    unittest.main()
