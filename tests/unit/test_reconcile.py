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

import pelago.reconcile as pelago_reconcile
from pelago import get_state_dir
from pelago.conf import (
    load_pool_config,
    load_vault_config,
    save_pool_config,
    save_vault_config,
)
from pelago.copier import CONFLICT_DIR_NAME, compute_file_blake2b
from pelago.migrate import migrate_vault, run_migrate_cli
from pelago.models import (
    BalanceStrategy,
    ColocateConfig,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    MigrationSource,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    PoolConfig,
    RebalanceConfig,
    ReplicaManifestEntry,
    ScrubReport,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TransferJob,
    TransferKind,
    TriState,
    VaultConfig,
)
from pelago.reconcile import (
    reconcile_pool,
    reconcile_vault,
    run_rebalance_cli,
    run_scrub_cli,
    scrub_vault,
)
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
        integrity: IntegrityConfig | None = None,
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
            integrity=integrity if integrity is not None else IntegrityConfig(),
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
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            confs = db.list_replica_conflicts(unit_rel="dup.mkv")
            self.assertEqual(len(confs), 1)
            self.assertEqual(confs[0].reason, "content-conflict")
            self.assertEqual(confs[0].winner_disk, "disk02")
            self.assertEqual(confs[0].loser_disk, "disk01")
            arch_p = self.disks_base / "disk01" / "media" / confs[0].archive_rel
            self.assertEqual(arch_p.read_bytes(), b"old")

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

        # 1.1.0 file-level 3-way sync: newer e01 wins while OLD loser is archived in .pelago-conflicts/,
        # unmanifested extra.mkv on disk02 is preserved & union-merged onto disk01, and e02 keeps inode!
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Series" / "e01.mkv").read_bytes(),
            b"NEW" * 100,
        )
        self.assertEqual(d2_extra.read_bytes(), b"DEL" * 40)
        self.assertEqual(
            (self.disks_base / "disk01" / "docs" / "Series" / "extra.mkv").read_bytes(),
            b"DEL" * 40,
        )
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Series" / "e02.mkv").stat().st_ino,
            d2_same_ino,
        )
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            conflicts = db.list_replica_conflicts(unit_rel="Series")
            self.assertEqual(len(conflicts), 1)
            self.assertEqual(conflicts[0].file_rel, "e01.mkv")
            self.assertEqual(conflicts[0].reason, "content-conflict")
            self.assertEqual((self.disks_base / "disk01" / "docs" / conflicts[0].archive_rel).read_bytes(), b"OLD" * 50)
            self.assertEqual((self.disks_base / "disk02" / "docs" / conflicts[0].archive_rel).read_bytes(), b"OLD" * 50)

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


class TestReplicaConsistency110(_ReconcileTestBase):
    """Comprehensive tests for Pelago 1.1.0 file-level 3-way replica sync & conflict engine."""

    def test_171745_important_repro_union_merge_and_tmp_exclusion(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=200_000),
            self._make_disk("02", total_bytes=200_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        now_s = 1_700_000_000.0
        # disk01 holds older small partial copy + unique disk01 file
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Important" / "tiny.docx",
            b"SMALL",
            mtime_sec=now_s - 200,
        )
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Important" / "only_d1.txt",
            b"FROM_D1",
            mtime_sec=now_s - 50,
        )

        # disk02 holds newer larger copy + many nested files + excluded .tmp files + tmp-only dir
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Important" / "tiny.docx",
            b"SMALL",
            mtime_sec=now_s - 200,
        )
        for idx in range(25):
            self._write_file(
                self.disks_base / "disk02" / "docs" / "Important" / "nested" / f"doc_{idx:02d}.bin",
                f"DOC-{idx:02d}-".encode() * 40,
                mtime_sec=now_s,
            )
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Important" / "only_d2" / "keep.txt",
            b"KEEP_D2",
            mtime_sec=now_s,
        )
        tmp_root = self._write_file(
            self.disks_base / "disk02" / "docs" / "Important" / "~WRL1471.tmp",
            b"TEMP_WORD_LOCK",
            mtime_sec=now_s - 400,
        )
        tmp_nested = self._write_file(
            self.disks_base / "disk02" / "docs" / "Important" / "nested" / "sub.tmp",
            b"NESTED_TMP",
            mtime_sec=now_s - 300,
        )
        tmp_only = self._write_file(
            self.disks_base / "disk02" / "docs" / "TmpOnlyUnit" / "only.tmp",
            b"ONLY_TMP_DIR",
            mtime_sec=now_s - 100,
        )

        self.assertEqual(reconcile_vault("docs"), 0)

        # Zero data loss: disk01 + disk02 real files union-merged bidirectionally!
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Important" / "only_d1.txt").read_bytes(),
            b"FROM_D1",
        )
        self.assertEqual(
            (self.disks_base / "disk01" / "docs" / "Important" / "only_d2" / "keep.txt").read_bytes(),
            b"KEEP_D2",
        )
        for idx in range(25):
            self.assertEqual(
                (
                    self.disks_base / "disk01" / "docs" / "Important" / "nested" / f"doc_{idx:02d}.bin"
                ).read_bytes(),
                f"DOC-{idx:02d}-".encode() * 40,
            )
        # Excluded .tmp files remain untouched on disk02 and were NOT replicated to disk01!
        self.assertEqual(tmp_root.read_bytes(), b"TEMP_WORD_LOCK")
        self.assertEqual(tmp_nested.read_bytes(), b"NESTED_TMP")
        self.assertEqual(tmp_only.read_bytes(), b"ONLY_TMP_DIR")
        self.assertFalse((self.disks_base / "disk01" / "docs" / "Important" / "~WRL1471.tmp").exists())
        self.assertFalse(
            (self.disks_base / "disk01" / "docs" / "Important" / "nested" / "sub.tmp").exists()
        )
        self.assertFalse((self.disks_base / "disk01" / "docs" / "TmpOnlyUnit").exists())

        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.list_replica_conflicts(), [])

    def test_three_way_fast_forward_and_split_creates(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        # a.txt replicated from disk01 -> disk02 (inline blake2b capture);
        # b.txt pre-existing identical on both disks (auto-baselined in decoupled Phase 1).
        d1_a = self._write_file(
            self.disks_base / "disk01" / "docs" / "Project" / "a.txt", b"V1_BASE", mtime_sec=t0
        )
        d1_b = self._write_file(
            self.disks_base / "disk01" / "docs" / "Project" / "b.txt", b"UNSEEDED_V1", mtime_sec=t0
        )
        d2_b = self._write_file(
            self.disks_base / "disk02" / "docs" / "Project" / "b.txt", b"UNSEEDED_V1", mtime_sec=t0
        )
        self.assertEqual(reconcile_vault("docs"), 0)

        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            ent = db.get_replica_manifest("Project", "a.txt")
            self.assertIsNotNone(ent)
            assert ent is not None
            self.assertEqual(ent.blake2b, compute_file_blake2b(d1_a))
            ent_b = db.get_replica_manifest("Project", "b.txt")
            self.assertIsNotNone(ent_b)
            assert ent_b is not None
            self.assertEqual(ent_b.blake2b, compute_file_blake2b(d1_b))
            self.assertGreater(ent_b.verified_at, 0.0)

        # Single-side edit on disk02 (even with older mtime rollback!) fast-forwards vs manifest
        # for BOTH seeded (a.txt) and unseeded (b.txt) baselines, while split creates union-merge!
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Project" / "a.txt",
            b"V2_FAST_FORWARD",
            mtime_sec=t0 - 10,
        )
        self._write_file(
            d2_b,
            b"UNSEEDED_V2",
            mtime_sec=t0 - 10,
        )
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Project" / "from_d1.txt", b"SPLIT1", mtime_sec=t0 + 5
        )
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Project" / "from_d2.txt", b"SPLIT2", mtime_sec=t0 + 6
        )

        self.assertEqual(reconcile_vault("docs"), 0)

        self.assertEqual(d1_a.read_bytes(), b"V2_FAST_FORWARD")
        self.assertEqual(d1_b.read_bytes(), b"UNSEEDED_V2")
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Project" / "from_d1.txt").read_bytes(), b"SPLIT1"
        )
        self.assertEqual(
            (self.disks_base / "disk01" / "docs" / "Project" / "from_d2.txt").read_bytes(), b"SPLIT2"
        )
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 0)
            ent2 = db.get_replica_manifest("Project", "a.txt")
            self.assertIsNotNone(ent2)
            assert ent2 is not None
            self.assertEqual(ent2.blake2b, compute_file_blake2b(d1_a))
            ent_b2 = db.get_replica_manifest("Project", "b.txt")
            self.assertIsNotNone(ent_b2)
            assert ent_b2 is not None
            self.assertEqual(ent_b2.blake2b, compute_file_blake2b(d1_b))

    def test_true_conflict_sim_safe_multi_disk_archive_and_reap(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=5_000),
            self._make_disk("02", total_bytes=5_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "docs",
            replication=2,
            priority=80,
            min_free_bytes=1_000,
            colocate=ColocateConfig(depth=1),
        )
        self._make_vault(
            "plots",
            replication=-1,
            priority=10,
            min_free_bytes=100,
            colocate=ColocateConfig(depth=1),
        )

        t0 = 1_700_000_000.0
        # Establish baseline V1 manifest for Shared/doc.bin
        d1_doc = self._write_file(
            self.disks_base / "disk01" / "docs" / "Shared" / "doc.bin", b"BASE_V1" * 10, mtime_sec=t0
        )
        d2_doc = self._write_file(
            self.disks_base / "disk02" / "docs" / "Shared" / "doc.bin", b"BASE_V1" * 10, mtime_sec=t0
        )
        self.assertEqual(reconcile_vault("docs"), 0)

        # Both sides diverge from baseline V1: disk01 is newer V2, disk02 is older V3
        self._write_file(d1_doc, b"WIN_V2" * 12, mtime_sec=t0 + 200)
        self._write_file(d2_doc, b"LOSE_V3" * 8, mtime_sec=t0 + 100)
        # Also place large new unit on disk01 and -1 plots on disk02 so wave reap runs
        self._write_file(
            self.disks_base / "disk01" / "docs" / "BigUnit" / "big.dat", b"B" * 2_000, mtime_sec=t0 + 50
        )
        d2_plot = self._write_file(
            self.disks_base / "disk02" / "plots" / "reap_me.plot", b"P" * 2_500, mtime_sec=t0
        )

        # Simulate mode MUST NOT touch files, conflict archives, plots, or DB
        self.assertEqual(reconcile_vault("docs", simulate=True), 0)
        self.assertEqual(d1_doc.read_bytes(), b"WIN_V2" * 12)
        self.assertEqual(d2_doc.read_bytes(), b"LOSE_V3" * 8)
        self.assertTrue(d2_plot.is_file())
        self.assertFalse((self.disks_base / "disk01" / "docs" / CONFLICT_DIR_NAME).exists())
        self.assertFalse((self.disks_base / "disk02" / "docs" / CONFLICT_DIR_NAME).exists())
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 0)

        # Live reconcile resolves conflict, archives loser to BOTH disks, and reaps plots on disk02
        self.assertEqual(reconcile_vault("docs", simulate=False), 0)
        self.assertEqual(d1_doc.read_bytes(), b"WIN_V2" * 12)
        self.assertEqual(d2_doc.read_bytes(), b"WIN_V2" * 12)
        self.assertFalse(d2_plot.exists())
        self.assertTrue((self.disks_base / "disk02" / "docs" / "BigUnit" / "big.dat").is_file())

        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            confs = db.list_replica_conflicts(unit_rel="Shared")
            self.assertEqual(len(confs), 1)
            c = confs[0]
            self.assertEqual(c.reason, "content-conflict")
            self.assertEqual(c.winner_disk, "disk01")
            self.assertEqual(c.loser_disk, "disk02")
            self.assertEqual(set(c.archive_disks), {"disk01", "disk02"})
            self.assertEqual(
                (self.disks_base / "disk01" / "docs" / c.archive_rel).read_bytes(), b"LOSE_V3" * 8
            )
            self.assertEqual(
                (self.disks_base / "disk02" / "docs" / c.archive_rel).read_bytes(), b"LOSE_V3" * 8
            )

        # Re-run is clean & idempotent
        self.assertEqual(reconcile_vault("docs"), 0)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 1)

    def test_identical_blake2b_mtime_drift_zero_conflict(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        d1_f = self._write_file(
            self.disks_base / "disk01" / "docs" / "Asset" / "logo.png", b"PNGDATA" * 30, mtime_sec=t0
        )
        d2_f = self._write_file(
            self.disks_base / "disk02" / "docs" / "Asset" / "logo.png",
            b"PNGDATA" * 30,
            mtime_sec=t0 - 500,
        )
        d1_ino = d1_f.stat().st_ino
        d2_ino = d2_f.stat().st_ino

        self.assertEqual(reconcile_vault("docs"), 0)

        self.assertEqual(d1_f.stat().st_ino, d1_ino)
        self.assertEqual(d2_f.stat().st_ino, d2_ino)
        self.assertEqual(d1_f.stat().st_mtime_ns, d2_f.stat().st_mtime_ns)
        self.assertEqual(d1_f.stat().st_mtime_ns, int(t0 * 1_000_000_000))
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 0)

    def test_type_collisions_file_vs_dir_in_unit_and_root(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        # 1) Nested inside dir unit: regular file on disk01 (newer) vs subdir on disk02 (older)
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Mix" / "entry", b"NEW_FILE", mtime_sec=t0 + 200
        )
        d2_nested = self._write_file(
            self.disks_base / "disk02" / "docs" / "Mix" / "entry" / "inside.txt",
            b"OLD_DIR_ITEM",
            mtime_sec=t0,
        )
        os.utime(d2_nested.parent, (t0, t0))

        # 2) At unit root: file ColUnit on disk01 (newer) vs directory ColUnit/sub.txt on disk02 (older)
        self._write_file(
            self.disks_base / "disk01" / "docs" / "ColUnit", b"ROOT_WIN_FILE", mtime_sec=t0 + 300
        )
        d2_root_sub = self._write_file(
            self.disks_base / "disk02" / "docs" / "ColUnit" / "sub.txt", b"ROOT_LOSE_DIR", mtime_sec=t0
        )
        os.utime(d2_root_sub.parent, (t0, t0))

        # 3) Inverse root collision: dir DirWins/k.txt newer on disk02 vs file DirWins older on disk01
        self._write_file(
            self.disks_base / "disk01" / "docs" / "DirWins", b"OLD_ROOT_FILE", mtime_sec=t0 - 100
        )
        self._write_file(
            self.disks_base / "disk02" / "docs" / "DirWins" / "k.txt", b"DIR_WINNER", mtime_sec=t0 + 500
        )

        self.assertEqual(reconcile_vault("docs"), 0)

        self.assertTrue((self.disks_base / "disk02" / "docs" / "Mix" / "entry").is_file())
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Mix" / "entry").read_bytes(), b"NEW_FILE"
        )
        self.assertTrue((self.disks_base / "disk02" / "docs" / "ColUnit").is_file())
        self.assertEqual((self.disks_base / "disk02" / "docs" / "ColUnit").read_bytes(), b"ROOT_WIN_FILE")
        self.assertTrue((self.disks_base / "disk01" / "docs" / "DirWins" / "k.txt").is_file())
        self.assertEqual(
            (self.disks_base / "disk01" / "docs" / "DirWins" / "k.txt").read_bytes(), b"DIR_WINNER"
        )

        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            type_confs = [c for c in db.list_replica_conflicts() if c.reason == "type-conflict"]
            self.assertGreaterEqual(len(type_confs), 3)
            units = {c.unit_rel for c in type_confs}
            self.assertEqual(units, {"Mix", "ColUnit", "DirWins"})
            for conf in type_confs:
                self.assertEqual(set(conf.archive_disks), {"disk01", "disk02"})
                self.assertTrue((self.disks_base / "disk01" / "docs" / conf.archive_rel).exists())
                self.assertTrue((self.disks_base / "disk02" / "docs" / conf.archive_rel).exists())

    def test_single_branch_wipe_heals_epall_delete_prunes_and_phase_c(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
            self._make_disk("03", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        d1_f1 = self._write_file(
            self.disks_base / "disk01" / "docs" / "Keep" / "f1.bin", b"F1" * 50, mtime_sec=t0
        )
        d2_f1 = self._write_file(
            self.disks_base / "disk02" / "docs" / "Keep" / "f1.bin", b"F1" * 50, mtime_sec=t0
        )
        d1_f2 = self._write_file(
            self.disks_base / "disk01" / "docs" / "Keep" / "f2.bin", b"F2" * 50, mtime_sec=t0
        )
        d2_f2 = self._write_file(
            self.disks_base / "disk02" / "docs" / "Keep" / "f2.bin", b"F2" * 50, mtime_sec=t0
        )
        # Standalone symlink + empty dir with preserved mtime
        d1_link = self.disks_base / "disk01" / "docs" / "link_u"
        os.symlink("Keep/f1.bin", d1_link)
        empty_d = self.disks_base / "disk01" / "docs" / "Keep" / "empty_sub"
        empty_d.mkdir(parents=True)
        os.utime(empty_d, (t0 - 123, t0 - 123))

        self.assertEqual(reconcile_vault("docs"), 0)

        # Single-branch wipe of disk01/Keep/f1.bin heals from disk02!
        d1_f1.unlink()
        self.assertEqual(reconcile_vault("docs"), 0)
        self.assertEqual(d1_f1.read_bytes(), b"F1" * 50)
        self.assertEqual(d2_f1.read_bytes(), b"F1" * 50)
        # Confirmed epall delete (removed on all present copies) prunes replica_manifest entry
        d1_f2.unlink()
        d2_f2.unlink()
        self.assertEqual(reconcile_vault("docs"), 0)

        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertIsNotNone(db.get_replica_manifest("Keep", "f1.bin"))
            self.assertIsNone(db.get_replica_manifest("Keep", "f2.bin"))
            self.assertIsNotNone(db.get_replica_manifest("link_u", "."))

        # Symlink & empty subdir replicated across 2 target branches
        links_present = [
            p for p in self.disks_base.glob("disk*/docs/link_u") if os.path.islink(p)
        ]
        self.assertEqual(len(links_present), 2)
        empty_dirs_present = list(self.disks_base.glob("disk*/docs/Keep/empty_sub"))
        self.assertEqual(len(empty_dirs_present), 2)
        self.assertEqual(empty_dirs_present[0].stat().st_mtime_ns, int((t0 - 123) * 1_000_000_000))

        # Extra 3rd replica placed on disk03 -> Phase C prunes Keep back down to 2 verified replicas
        self._write_file(
            self.disks_base / "disk03" / "docs" / "Keep" / "f1.bin", b"F1" * 50, mtime_sec=t0
        )
        self.assertEqual(reconcile_vault("docs"), 0)
        keep_copies = list(self.disks_base.glob("disk*/docs/Keep/f1.bin"))
        self.assertEqual(len(keep_copies), 2)

    def test_active_open_writer_fsetlease_per_file_skip(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        self._write_file(
            self.disks_base / "disk01" / "docs" / "ActiveDir" / "done.bin", b"READY" * 20, mtime_sec=t0
        )
        writing_p = self._write_file(
            self.disks_base / "disk01" / "docs" / "ActiveDir" / "writing.bin",
            b"IN_FLIGHT",
            mtime_sec=t0,
        )

        fd = os.open(writing_p, os.O_RDWR)
        try:
            self.assertEqual(reconcile_vault("docs"), 0)
            # Sibling file replicated cleanly; open writer skipped per-file
            self.assertEqual(
                (self.disks_base / "disk02" / "docs" / "ActiveDir" / "done.bin").read_bytes(),
                b"READY" * 20,
            )
            self.assertFalse((self.disks_base / "disk02" / "docs" / "ActiveDir" / "writing.bin").exists())
        finally:
            os.close(fd)

        # Once writer closes, next reconcile replicates writing.bin cleanly
        self.assertEqual(reconcile_vault("docs"), 0)
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "ActiveDir" / "writing.bin").read_bytes(),
            b"IN_FLIGHT",
        )


class TestScrubAndNeverClobber(_ReconcileTestBase):
    """Tests for 1.1.0 scrub engine, CLI modes, and never-clobber hardening across pelago."""

    def test_scrub_bitrot_detect_repair_seed_missing_and_cli(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("docs", replication=2, colocate=ColocateConfig(depth=1))

        t0 = 1_700_000_000.0
        # Put a.bin & b.bin on disk01 -> reconcile replicates to disk02 and populates blake2b in manifest
        d1_a = self._write_file(
            self.disks_base / "disk01" / "docs" / "Archive" / "a.bin", b"A" * 256, mtime_sec=t0
        )
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Archive" / "b.bin", b"B" * 256, mtime_sec=t0
        )
        self.assertEqual(reconcile_vault("docs"), 0)
        d2_a = self.disks_base / "disk02" / "docs" / "Archive" / "a.bin"
        d2_b = self.disks_base / "disk02" / "docs" / "Archive" / "b.bin"

        # Silent 1-byte bit-rot on disk02 a.bin with EXACT same size & mtime_ns, plus missing b.bin
        d2_a_st = d2_a.stat()
        d2_a.write_bytes(b"X" + (b"A" * 255))
        os.utime(d2_a, ns=(d2_a_st.st_atime_ns, d2_a_st.st_mtime_ns))
        d2_b.unlink()

        # Invalid option combination rejected with exit code 1 (usage/operational error)
        self.assertEqual(run_scrub_cli(["--all"], vault_name="docs"), 1)

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc_detect = run_scrub_cli(["docs", "--json"])
        self.assertEqual(rc_detect, 2)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["corrupt_count"], 1)
        missing_issues = [i for i in payload["issues"] if i["issue_type"] == "missing"]
        self.assertEqual(len(missing_issues), 1)
        self.assertEqual(payload["repaired_count"], 0)

        # Simulate repair leaves bit-rot & missing untouched and returns 2
        buf_sim = io.StringIO()
        with contextlib.redirect_stdout(buf_sim):
            rc_sim = run_scrub_cli(["docs", "--simulate", "--repair", "--json"])
        self.assertEqual(rc_sim, 2)
        self.assertEqual(d2_a.read_bytes()[:1], b"X")
        self.assertFalse(d2_b.exists())
        self.assertFalse((self.disks_base / "disk01" / "docs" / CONFLICT_DIR_NAME).exists())

        # Live repair restores a.bin (discarding corrupt bytes without archiving) and heals b.bin
        buf_rep = io.StringIO()
        with contextlib.redirect_stdout(buf_rep):
            rc_rep = run_scrub_cli(["docs", "--repair", "--json"])
        self.assertEqual(rc_rep, 0)
        rep_data = json.loads(buf_rep.getvalue())
        self.assertEqual(rep_data["repaired_count"], 2)
        self.assertEqual(d2_a.read_bytes(), b"A" * 256)
        self.assertEqual(d2_b.read_bytes(), b"B" * 256)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            scrub_confs = [c for c in db.list_replica_conflicts() if c.reason == "scrub-corrupt"]
            self.assertEqual(len(scrub_confs), 1)
            self.assertEqual(scrub_confs[0].archive_rel, "")
            self.assertEqual(scrub_confs[0].archive_disks, ())
            self.assertEqual(scrub_confs[0].winner_disk, "disk01")
            self.assertEqual(scrub_confs[0].loser_disk, "disk02")
            self.assertIn("corrupt copy discarded", scrub_confs[0].note)
            self.assertFalse((self.disks_base / "disk01" / "docs" / CONFLICT_DIR_NAME).exists())
            self.assertFalse((self.disks_base / "disk02" / "docs" / CONFLICT_DIR_NAME).exists())

        # Clean run via --all returns 0
        self.assertEqual(run_scrub_cli(["--all"]), 0)

        # --seed-missing populates empty blake2b digests in replica_manifest
        c1 = self._write_file(
            self.disks_base / "disk01" / "docs" / "Archive" / "c.bin", b"C" * 128, mtime_sec=t0
        )
        self._write_file(
            self.disks_base / "disk02" / "docs" / "Archive" / "c.bin", b"C" * 128, mtime_sec=t0
        )
        c_st = c1.stat()
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=False) as db:
            db.upsert_replica_manifest(
                ReplicaManifestEntry(
                    unit_rel="Archive",
                    file_rel="c.bin",
                    entry_type="file",
                    size_bytes=c_st.st_size,
                    mtime_ns=c_st.st_mtime_ns,
                    blake2b="",
                    symlink_target="",
                    disks_csv="disk01,disk02",
                    synced_at=t0,
                )
            )
        seed_rep: ScrubReport = scrub_vault("docs", seed_missing=True)
        self.assertEqual(seed_rep.corrupt_count, 0)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            c_ent = db.get_replica_manifest("Archive", "c.bin")
            self.assertIsNotNone(c_ent)
            assert c_ent is not None
            self.assertEqual(c_ent.blake2b, compute_file_blake2b(c1))

        # Both copies corrupted: no healthy peer exists -> mismatch_count == 1, exit 2 without guessing
        d1_a.write_bytes(b"Y" * 256)
        d2_a.write_bytes(b"Z" * 256)
        unhealed = scrub_vault("docs", repair=True)
        self.assertEqual(unhealed.corrupt_count, 2)
        self.assertEqual(unhealed.mismatch_count, 1)
        self.assertEqual(run_scrub_cli(["docs"]), 2)

    def test_never_clobber_consolidate_equalize_drain_and_migrate(self) -> None:
        # 1) REPLICATION == 1 Consolidate + Excluded skip + Equalize excluded skip
        disks = (
            self._make_disk("01", total_bytes=20_000),
            self._make_disk("02", total_bytes=20_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "media",
            replication=1,
            threshold_bytes=500,
            hysteresis_bytes=100,
            colocate=ColocateConfig(depth=1),
        )

        t0 = 1_700_000_000.0
        # Split ShowX: identical file plus conflicting c.mkv (disk01 newer vs disk02 older)
        self._write_file(
            self.disks_base / "disk01" / "media" / "ShowX" / "e1.mkv", b"E1" * 100, mtime_sec=t0
        )
        self._write_file(
            self.disks_base / "disk01" / "media" / "ShowX" / "c.mkv", b"WIN_C" * 50, mtime_sec=t0 + 200
        )
        d2_c = self._write_file(
            self.disks_base / "disk02" / "media" / "ShowX" / "c.mkv", b"LOSE_C" * 40, mtime_sec=t0 - 100
        )
        # Dir containing excluded *.tmp on disk01 should NEVER be broken/consolidated/moved
        tmp_keep = self._write_file(
            self.disks_base / "disk01" / "media" / "TmpWork" / "part.tmp", b"TMP_KEEP", mtime_sec=t0
        )
        self._write_file(
            self.disks_base / "disk01" / "media" / "TmpWork" / "big.mkv", b"K" * 5_000, mtime_sec=t0
        )
        # Extra clean unit so equalizer still balances disk01 -> disk02
        self._write_file(
            self.disks_base / "disk01" / "media" / "Movable" / "m.mkv", b"M" * 4_000, mtime_sec=t0
        )

        self.assertEqual(reconcile_vault("media"), 0)

        # ShowX split consolidated onto single disk (disk02, more free space) without losing older c.mkv
        self.assertTrue(tmp_keep.is_file())
        self.assertTrue((self.disks_base / "disk01" / "media" / "TmpWork" / "big.mkv").is_file())
        self.assertFalse((self.disks_base / "disk02" / "media" / "TmpWork").exists())
        self.assertFalse((self.disks_base / "disk01" / "media" / "ShowX").exists())
        self.assertEqual(d2_c.read_bytes(), b"WIN_C" * 50)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            confs = db.list_replica_conflicts(unit_rel="ShowX")
            self.assertEqual(len(confs), 1)
            self.assertEqual(
                (self.disks_base / "disk02" / "media" / confs[0].archive_rel).read_bytes(),
                b"LOSE_C" * 40,
            )

        # 2) Draining disk collision archival: both src-wins and dst-wins (file & dir)
        pool_now = load_pool_config("main")
        pool_drain = replace(
            pool_now,
            disks=(
                self._make_disk("01", total_bytes=20_000, state=DiskState.CORDONED),
                self._make_disk("02", total_bytes=20_000),
                self._make_disk("03", total_bytes=20_000, state=DiskState.DRAINED),
            ),
        )
        save_pool_config(pool_drain)
        (self.disks_base / "disk03" / "media").mkdir(parents=True, exist_ok=True)
        d3_evac = self._write_file(
            self.disks_base / "disk03" / "media" / "evac.mkv", b"NEW_EVAC", mtime_sec=t0 + 300
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "evac.mkv", b"OLD_EVAC", mtime_sec=t0 - 300
        )
        # dst-wins single file on drain (disk02 newer vs disk03 older)
        d3_dst_wins_f = self._write_file(
            self.disks_base / "disk03" / "media" / "dst_wins_evac.mkv",
            b"LOSE_SRC_F",
            mtime_sec=t0 - 400,
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "dst_wins_evac.mkv",
            b"WIN_DST_F",
            mtime_sec=t0 + 400,
        )
        # dst-wins dir on drain (disk02 newer item.bin vs disk03 older item.bin + new_from_src.bin)
        d3_dir_lose = self._write_file(
            self.disks_base / "disk03" / "media" / "DstWinsDir" / "item.bin",
            b"LOSE_SRC_D",
            mtime_sec=t0 - 400,
        )
        d3_dir_new = self._write_file(
            self.disks_base / "disk03" / "media" / "DstWinsDir" / "new_from_src.bin",
            b"NEW_D3",
            mtime_sec=t0 + 100,
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "DstWinsDir" / "item.bin",
            b"WIN_DST_D",
            mtime_sec=t0 + 400,
        )
        # Drain must skip directory holding excluded *.tmp instead of risking tmp deletion
        d3_tmp = self._write_file(
            self.disks_base / "disk03" / "media" / "DrainTmp" / "lock.tmp", b"T", mtime_sec=t0
        )

        self.assertEqual(reconcile_vault("media"), 0)

        self.assertFalse(d3_evac.exists())
        self.assertFalse(d3_dst_wins_f.exists())
        self.assertFalse(d3_dir_lose.exists())
        self.assertFalse(d3_dir_new.exists())
        self.assertFalse((self.disks_base / "disk03" / "media" / "DstWinsDir").exists())
        self.assertEqual((self.disks_base / "disk02" / "media" / "evac.mkv").read_bytes(), b"NEW_EVAC")
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "dst_wins_evac.mkv").read_bytes(), b"WIN_DST_F"
        )
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "DstWinsDir" / "item.bin").read_bytes(),
            b"WIN_DST_D",
        )
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "DstWinsDir" / "new_from_src.bin").read_bytes(),
            b"NEW_D3",
        )
        self.assertTrue(d3_tmp.is_file())
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            ev_confs = db.list_replica_conflicts(unit_rel="evac.mkv")
            self.assertEqual(len(ev_confs), 1)
            self.assertEqual(
                (self.disks_base / "disk02" / "media" / ev_confs[0].archive_rel).read_bytes(),
                b"OLD_EVAC",
            )
            dw_f_confs = db.list_replica_conflicts(unit_rel="dst_wins_evac.mkv")
            self.assertEqual(len(dw_f_confs), 1)
            self.assertEqual(dw_f_confs[0].winner_disk, "disk02")
            self.assertEqual(dw_f_confs[0].loser_disk, "disk03")
            self.assertEqual(
                (self.disks_base / "disk02" / "media" / dw_f_confs[0].archive_rel).read_bytes(),
                b"LOSE_SRC_F",
            )
            dw_d_confs = db.list_replica_conflicts(unit_rel="DstWinsDir")
            self.assertEqual(len(dw_d_confs), 1)
            self.assertEqual(dw_d_confs[0].winner_disk, "disk02")
            self.assertEqual(dw_d_confs[0].loser_disk, "disk03")
            self.assertEqual(
                (self.disks_base / "disk02" / "media" / dw_d_confs[0].archive_rel).read_bytes(),
                b"LOSE_SRC_D",
            )

        # 3) Migrate collision fallback: src-wins + dst-wins (file & dir), plus simulate non-mutation
        ext_src = self.root / "usb_src"
        self._write_file(ext_src / "dup.mkv", b"NEW_MIG", mtime_sec=t0 + 400)
        self._write_file(ext_src / "SubMig" / "part.mkv", b"NEW_SUB", mtime_sec=t0 + 400)
        self._write_file(ext_src / "dst_wins_mig.mkv", b"OLD_MIG_F", mtime_sec=t0 - 400)
        self._write_file(ext_src / "MigDstWins" / "part.mkv", b"OLD_MIG_D", mtime_sec=t0 - 400)
        self._write_file(ext_src / "MigDstWins" / "extra.mkv", b"MIG_EXTRA", mtime_sec=t0 + 100)
        # Restore disk01 RW & remove disk03 from pool; put dup.mkv & dst_wins_mig.mkv on both disks
        pool_mig = replace(
            pool_now,
            disks=(
                self._make_disk("01", total_bytes=20_000),
                self._make_disk("02", total_bytes=20_000),
            ),
        )
        save_pool_config(pool_mig)
        self._write_file(self.disks_base / "disk01" / "media" / "dup.mkv", b"OLD_D1", mtime_sec=t0 - 10)
        self._write_file(self.disks_base / "disk02" / "media" / "dup.mkv", b"OLD_D2", mtime_sec=t0 - 10)
        self._write_file(
            self.disks_base / "disk01" / "media" / "dst_wins_mig.mkv", b"WIN_MIG_D1", mtime_sec=t0 + 500
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "dst_wins_mig.mkv", b"WIN_MIG_D2", mtime_sec=t0 + 500
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "SubMig" / "part.mkv",
            b"OLD_SUB",
            mtime_sec=t0 - 10,
        )
        self._write_file(
            self.disks_base / "disk02" / "media" / "MigDstWins" / "part.mkv",
            b"WIN_MIG_SUB",
            mtime_sec=t0 + 500,
        )
        v_mig = replace(
            load_vault_config("media"),
            migration_sources=(MigrationSource(path=str(ext_src), streams=1),),
        )
        save_vault_config(v_mig)

        # Simulate migration leaves all external source files & DB count untouched
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            open_before = db.count_open_conflicts()
        rc_mig_sim, _ = migrate_vault(v_mig, simulate=True, skip_hooks=True)
        self.assertEqual(rc_mig_sim, 0)
        self.assertTrue((ext_src / "dst_wins_mig.mkv").is_file())
        self.assertTrue((ext_src / "MigDstWins" / "part.mkv").is_file())
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), open_before)

        rc_mig, _payload = migrate_vault(v_mig, skip_hooks=True)
        self.assertEqual(rc_mig, 0)
        self.assertFalse((ext_src / "dup.mkv").exists())
        self.assertFalse((ext_src / "dst_wins_mig.mkv").exists())
        self.assertFalse((ext_src / "SubMig" / "part.mkv").exists())
        self.assertFalse((ext_src / "MigDstWins" / "part.mkv").exists())
        self.assertFalse((ext_src / "MigDstWins" / "extra.mkv").exists())
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "SubMig" / "part.mkv").read_bytes(), b"NEW_SUB"
        )
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "MigDstWins" / "part.mkv").read_bytes(),
            b"WIN_MIG_SUB",
        )
        self.assertEqual(
            (self.disks_base / "disk02" / "media" / "MigDstWins" / "extra.mkv").read_bytes(),
            b"MIG_EXTRA",
        )
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            mig_confs = [
                c
                for c in db.list_replica_conflicts()
                if c.unit_rel in {"dup.mkv", "SubMig", "dst_wins_mig.mkv", "MigDstWins"}
            ]
            self.assertEqual(len(mig_confs), 4)
            by_unit = {c.unit_rel: c for c in mig_confs}
            self.assertEqual(by_unit["dst_wins_mig.mkv"].loser_disk, "usb_src")
            self.assertEqual(by_unit["MigDstWins"].loser_disk, "usb_src")
            expected_open = db.count_open_conflicts()
            self.assertGreaterEqual(expected_open, 8)

        # 4) Plan / pool-plan / status (--plan, --plan --json, --status --json) surface open_conflicts
        out_plan_txt = io.StringIO()
        with contextlib.redirect_stdout(out_plan_txt):
            self.assertEqual(run_rebalance_cli(["media", "--plan"]), 0)
        self.assertIn(
            f"[CONFLICTS] {expected_open} open conflict(s) in .pelago-conflicts/ "
            "(run 'pelago conflicts list media')",
            out_plan_txt.getvalue(),
        )

        out_plan_json = io.StringIO()
        with contextlib.redirect_stdout(out_plan_json):
            self.assertEqual(run_rebalance_cli(["media", "--plan", "--json"]), 0)
        self.assertEqual(json.loads(out_plan_json.getvalue())["open_conflicts"], expected_open)

        out_pool_json = io.StringIO()
        with contextlib.redirect_stdout(out_pool_json):
            self.assertEqual(run_rebalance_cli(["--pool", "main", "--plan", "--json"]), 0)
        pool_vaults_json = json.loads(out_pool_json.getvalue())["vaults"]
        self.assertEqual(pool_vaults_json[0]["open_conflicts"], expected_open)

        out_status_json = io.StringIO()
        with contextlib.redirect_stdout(out_status_json):
            self.assertEqual(run_rebalance_cli(["media", "--status", "--json"]), 0)
        st_payload = json.loads(out_status_json.getvalue())
        self.assertEqual(st_payload["open_conflicts"], expected_open)
        self.assertEqual(st_payload["plan"]["open_conflicts"], expected_open)


class TestSingleCopyCrashRecoveryHardening(_ReconcileTestBase):
    """Tests for replication <= 1 crash-recovery deduplication and conflict safety."""

    def test_crash_recovery_single_copy_identical_dedup_across_replication_modes(self) -> None:
        now_s = 1_700_000_000.0
        for idx, rep in enumerate((-1, 0, 1)):
            vname = f"sc_ident_{idx}"
            pool_name = f"p_ident_{idx}"
            disks = (
                self._make_disk(f"0{idx * 2 + 1}", total_bytes=100_000, base_used=20_000),
                self._make_disk(f"0{idx * 2 + 2}", total_bytes=100_000, base_used=0),
            )
            self._make_pool(pool_name, disks=disks)
            self._make_vault(
                vname,
                pool=pool_name,
                replication=rep,
                colocate=ColocateConfig(depth=0),
                threshold_bytes=90_000,
                min_free_bytes=100,
            )
            vcfg = load_vault_config(vname)
            b1 = self.disks_base / f"disk0{idx * 2 + 1}" / vname
            b2 = self.disks_base / f"disk0{idx * 2 + 2}" / vname

            # Equal mtime + identical content -> freer disk (disk02) wins
            f1 = self._write_file(b1 / "same.plot", b"IDENTICAL" * 50, mtime_sec=now_s - 100)
            f2 = self._write_file(b2 / "same.plot", b"IDENTICAL" * 50, mtime_sec=now_s - 100)

            # Strictly newer mtime on fuller disk01 -> disk01 wins
            n1 = self._write_file(b1 / "newer_d1.plot", b"SAME_NEW" * 20, mtime_sec=now_s - 20)
            n2 = self._write_file(b2 / "newer_d1.plot", b"SAME_NEW" * 20, mtime_sec=now_s - 80)

            # Simulate mode must leave all files untouched and record 0 conflicts
            with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
                self.assertEqual(reconcile_vault(vname, simulate=True), 0)
            self.assertTrue(f1.is_file() and f2.is_file())
            self.assertTrue(n1.is_file() and n2.is_file())

            with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
                self.assertEqual(reconcile_vault(vname), 0)

            self.assertFalse(os.path.lexists(f1))
            self.assertTrue(f2.is_file())
            self.assertTrue(n1.is_file())
            self.assertFalse(os.path.lexists(n2))
            self.assertFalse((b1 / CONFLICT_DIR_NAME).exists())
            self.assertFalse((b2 / CONFLICT_DIR_NAME).exists())
            with VaultStateDB(vname, state_dir=get_state_dir(), readonly=True) as db:
                self.assertEqual(db.count_open_conflicts(), 0)

            # Identical symlink deduplication & virtual-only simulate check in _run_crash_recovery
            if rep == -1:
                from pelago.models import UnitInfo
                from pelago.reconcile import (
                    _run_crash_recovery,
                    _SimCounters,
                    _VaultLogger,
                )
                from pelago.scanner import scan_pool_snapshot
                from pelago.sys_ops import SimulateOverlayBackend

                l1 = b1 / "same.link"
                l2 = b2 / "same.link"
                os.symlink("target/sub.bin", l1)
                os.symlink("target/sub.bin", l2)
                ns_t = int((now_s - 100) * 1e9)
                os.utime(l1, ns=(ns_t, ns_t), follow_symlinks=False)
                os.utime(l2, ns=(ns_t, ns_t), follow_symlinks=False)
                snap_lnk = scan_pool_snapshot(vcfg.pool_config, vaults=[vcfg], backend=get_backend())  # type: ignore[arg-type]
                snap_lnk.branch_units[(vname, str(b1))]["same.link"] = UnitInfo(
                    unit_type="file",
                    rel_path="same.link",
                    size_bytes=0,
                    max_mtime_ns=ns_t,
                    branch_path=str(b1),
                    disk_name=f"disk0{idx * 2 + 1}",
                )
                snap_lnk.branch_units[(vname, str(b2))]["same.link"] = UnitInfo(
                    unit_type="file",
                    rel_path="same.link",
                    size_bytes=0,
                    max_mtime_ns=ns_t,
                    branch_path=str(b2),
                    disk_name=f"disk0{idx * 2 + 2}",
                )
                rec_logger = _VaultLogger(
                    vcfg, get_backend(), None, simulate=False, quiet_stdout=True
                )
                with VaultStateDB(vname, state_dir=get_state_dir()) as db_rw:
                    _run_crash_recovery(
                        vcfg,
                        snap_lnk,
                        get_backend(),
                        db_rw,
                        rec_logger,
                        _SimCounters(),
                        simulate=False,
                    )
                self.assertFalse(os.path.lexists(l1))
                self.assertTrue(l2.is_symlink())
                self.assertFalse((b1 / CONFLICT_DIR_NAME).exists())

                virt = b1 / "virt_only.plot"
                self._write_file(b2 / "virt_only.plot", b"V" * 100, mtime_sec=now_s - 50)
                sim_be = SimulateOverlayBackend(get_backend())
                sim_be.simulate_copy(b2 / "virt_only.plot", virt, 100, dst_root=str(b1.parent))
                snap = scan_pool_snapshot(
                    vcfg.pool_config,  # type: ignore[arg-type]
                    vaults=[vcfg],
                    backend=sim_be,
                )
                sim_counters = _SimCounters()
                sim_logger = _VaultLogger(
                    vcfg, sim_be, None, simulate=True, quiet_stdout=True
                )
                _run_crash_recovery(
                    vcfg,
                    snap,
                    sim_be,
                    None,
                    sim_logger,
                    sim_counters,
                    simulate=True,
                )
                self.assertGreaterEqual(sim_counters.delete_count, 1)

    def test_crash_recovery_single_copy_conflicts_and_error_safety(self) -> None:
        now_s = 1_700_000_000.0
        disks = (
            self._make_disk("01", total_bytes=100_000, base_used=20_000),
            self._make_disk("02", total_bytes=100_000, base_used=0),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "plots",
            replication=-1,
            colocate=ColocateConfig(depth=0),
            threshold_bytes=90_000,
            min_free_bytes=100,
        )
        b1 = self.disks_base / "disk01" / "plots"
        b2 = self.disks_base / "disk02" / "plots"

        # 1) Same size, equal mtime, different BLAKE2b -> disk01 wins (lexicographical tie-break)
        s1 = self._write_file(b1 / "same_sz.plot", b"AAAA", mtime_sec=now_s - 50)
        s2 = self._write_file(b2 / "same_sz.plot", b"BBBB", mtime_sec=now_s - 50)
        s1_hash = compute_file_blake2b(s1)
        s2_hash = compute_file_blake2b(s2)

        # 2) Different size & equal mtime -> larger size wins (disk02)
        big1 = self._write_file(b1 / "diff_sz.plot", b"SMALL", mtime_sec=now_s - 50)
        big2 = self._write_file(b2 / "diff_sz.plot", b"MUCH_LARGER_DATA", mtime_sec=now_s - 50)
        big1_hash = compute_file_blake2b(big1)
        big2_hash = compute_file_blake2b(big2)

        # Simulate mode must NOT write archives or DB conflicts
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            self.assertEqual(reconcile_vault("plots", simulate=True), 0)
        self.assertTrue(s1.is_file() and s2.is_file())
        self.assertTrue(big1.is_file() and big2.is_file())
        self.assertFalse((b1 / CONFLICT_DIR_NAME).exists())
        self.assertFalse((b2 / CONFLICT_DIR_NAME).exists())
        with VaultStateDB("plots", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 0)

        # Archival OSError safety: failing archive_to_conflicts must leave victim untouched & 0 DB rows
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}),
            mock.patch(
                "pelago.reconcile.archive_to_conflicts",
                side_effect=OSError(28, "No space left on device"),
            ),
        ):
            self.assertEqual(reconcile_vault("plots"), 0)
        self.assertTrue(s1.is_file() and s2.is_file())
        self.assertTrue(big1.is_file() and big2.is_file())
        with VaultStateDB("plots", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 0)

        # Live pass resolves regular-file conflicts cleanly and preserves every loser
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            self.assertEqual(reconcile_vault("plots"), 0)

        self.assertTrue(s1.is_file())
        self.assertFalse(os.path.lexists(s2))
        self.assertFalse(os.path.lexists(big1))
        self.assertTrue(big2.is_file())

        # 3) Type-conflict cases (regular vs symlink, symlink vs regular) via _run_crash_recovery
        from pelago.models import UnitInfo
        from pelago.reconcile import _run_crash_recovery, _SimCounters, _VaultLogger
        from pelago.scanner import scan_pool_snapshot

        vcfg = load_vault_config("plots")
        t_reg = self._write_file(b1 / "type_mix.plot", b"REG_DATA", mtime_sec=now_s - 200)
        t_reg_hash = compute_file_blake2b(t_reg)
        t_lnk = b2 / "type_mix.plot"
        os.symlink("dest/link_target", t_lnk)
        os.utime(t_lnk, ns=(int((now_s - 10) * 1e9), int((now_s - 10) * 1e9)), follow_symlinks=False)

        k_lnk = b1 / "lnk_lose.plot"
        os.symlink("old/target", k_lnk)
        os.utime(k_lnk, ns=(int((now_s - 200) * 1e9), int((now_s - 200) * 1e9)), follow_symlinks=False)
        k_reg = self._write_file(b2 / "lnk_lose.plot", b"NEW_REG", mtime_sec=now_s - 10)
        k_reg_hash = compute_file_blake2b(k_reg)

        snap_type = scan_pool_snapshot(vcfg.pool_config, vaults=[vcfg], backend=get_backend())  # type: ignore[arg-type]
        snap_type.branch_units[(vcfg.name, str(b2))]["type_mix.plot"] = UnitInfo(
            unit_type="file",
            rel_path="type_mix.plot",
            size_bytes=0,
            max_mtime_ns=int((now_s - 10) * 1e9),
            branch_path=str(b2),
            disk_name="disk02",
        )
        snap_type.branch_units[(vcfg.name, str(b1))]["lnk_lose.plot"] = UnitInfo(
            unit_type="file",
            rel_path="lnk_lose.plot",
            size_bytes=0,
            max_mtime_ns=int((now_s - 200) * 1e9),
            branch_path=str(b1),
            disk_name="disk01",
        )
        type_logger = _VaultLogger(vcfg, get_backend(), None, simulate=False, quiet_stdout=True)
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}),
            VaultStateDB("plots", state_dir=get_state_dir()) as db_rw,
        ):
            _run_crash_recovery(
                vcfg,
                snap_type,
                get_backend(),
                db_rw,
                type_logger,
                _SimCounters(),
                simulate=False,
            )

        self.assertFalse(os.path.lexists(t_reg))
        self.assertTrue(t_lnk.is_symlink())
        self.assertFalse(os.path.lexists(k_lnk))
        self.assertTrue(k_reg.is_file())

        with VaultStateDB("plots", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 4)
            by_unit = {c.unit_rel: c for c in db.list_replica_conflicts()}

            c_same = by_unit["same_sz.plot"]
            self.assertEqual(c_same.file_rel, ".")
            self.assertEqual(c_same.reason, "content-conflict")
            self.assertEqual(c_same.winner_disk, "disk01")
            self.assertEqual(c_same.loser_disk, "disk02")
            self.assertEqual(c_same.winner_blake2b, s1_hash)
            self.assertEqual(c_same.loser_blake2b, s2_hash)
            self.assertEqual(c_same.archive_disks, ("disk02",))
            self.assertEqual((b2 / c_same.archive_rel).read_bytes(), b"BBBB")

            c_big = by_unit["diff_sz.plot"]
            self.assertEqual(c_big.reason, "content-conflict")
            self.assertEqual(c_big.winner_disk, "disk02")
            self.assertEqual(c_big.loser_disk, "disk01")
            self.assertEqual(c_big.winner_blake2b, big2_hash)
            self.assertEqual(c_big.loser_blake2b, big1_hash)
            self.assertEqual((b1 / c_big.archive_rel).read_bytes(), b"SMALL")

            c_type1 = by_unit["type_mix.plot"]
            self.assertEqual(c_type1.reason, "type-conflict")
            self.assertEqual(c_type1.winner_disk, "disk02")
            self.assertEqual(c_type1.winner_blake2b, "")
            self.assertEqual(c_type1.loser_disk, "disk01")
            self.assertEqual(c_type1.loser_blake2b, t_reg_hash)
            self.assertEqual((b1 / c_type1.archive_rel).read_bytes(), b"REG_DATA")

            c_type2 = by_unit["lnk_lose.plot"]
            self.assertEqual(c_type2.reason, "type-conflict")
            self.assertEqual(c_type2.winner_disk, "disk02")
            self.assertEqual(c_type2.winner_blake2b, k_reg_hash)
            self.assertEqual(c_type2.loser_disk, "disk01")
            self.assertEqual(c_type2.loser_blake2b, "")
            self.assertTrue((b1 / c_type2.archive_rel).is_symlink())
            self.assertEqual(os.readlink(b1 / c_type2.archive_rel), "old/target")

    def test_crash_recovery_single_copy_open_writer_guard(self) -> None:
        now_s = 1_700_000_000.0
        disks = (
            self._make_disk("01", total_bytes=100_000, base_used=20_000),
            self._make_disk("02", total_bytes=100_000, base_used=0),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "plots",
            replication=-1,
            colocate=ColocateConfig(depth=0),
            threshold_bytes=90_000,
            min_free_bytes=100,
        )
        b1 = self.disks_base / "disk01" / "plots"
        b2 = self.disks_base / "disk02" / "plots"

        s1 = self._write_file(b1 / "same_open.plot", b"SAME" * 20, mtime_sec=now_s - 50)
        s2 = self._write_file(b2 / "same_open.plot", b"SAME" * 20, mtime_sec=now_s - 50)
        d1 = self._write_file(b1 / "diff_open.plot", b"OLD_OPEN", mtime_sec=now_s - 100)
        d2 = self._write_file(b2 / "diff_open.plot", b"NEW_OPEN", mtime_sec=now_s - 10)

        wfd1 = os.open(s1, os.O_WRONLY | os.O_APPEND)
        wfd2 = os.open(d2, os.O_WRONLY | os.O_APPEND)
        try:
            with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
                self.assertEqual(reconcile_vault("plots"), 0)
            self.assertTrue(s1.is_file() and s2.is_file())
            self.assertTrue(d1.is_file() and d2.is_file())
            with VaultStateDB("plots", state_dir=get_state_dir(), readonly=True) as db:
                self.assertEqual(db.count_open_conflicts(), 0)
        finally:
            os.close(wfd1)
            os.close(wfd2)

        # Once writers close, next pass deduplicates identical & conflict-archives differing copy
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(now_s))}):
            self.assertEqual(reconcile_vault("plots"), 0)
        self.assertFalse(os.path.lexists(s1))
        self.assertTrue(s2.is_file())
        self.assertFalse(os.path.lexists(d1))
        self.assertTrue(d2.is_file())
        with VaultStateDB("plots", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.count_open_conflicts(), 1)


class TestIntegrityAndScaling120(_ReconcileTestBase):
    """Comprehensive tests for Pelago 1.2.0 scaling, inline BLAKE2b, integrity & DB isolation."""

    def test_dir_cache_fast_skip_zero_idle_walks_streaming_and_full_scan(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=1_000_000),
            self._make_disk("02", total_bytes=1_000_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "docs",
            replication=2,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(verify_deadline_seconds=86400),
        )
        t0 = 1_700_000_000.0
        for idx in range(25):
            self._write_file(
                self.disks_base / "disk01" / "docs" / f"Unit{idx:02d}" / "f.txt",
                f"data-{idx:02d}".encode() * 4,
                mtime_sec=t0,
            )

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}),
            mock.patch.object(
                VaultStateDB,
                "list_replica_manifest",
                side_effect=AssertionError("list_replica_manifest must not be called"),
            ),
        ):
            self.assertEqual(reconcile_vault("docs"), 0)
            # Second pass converges dir_cache for newly replicated disk02 copies
            self.assertEqual(reconcile_vault("docs"), 0)

        # Steady-state idle pass with dir_cache must perform ZERO scan_unit_entries & ZERO _recompute_branch_unit_info!
        orig_scan = pelago_reconcile.scan_unit_entries
        orig_recomp = pelago_reconcile._recompute_branch_unit_info
        scanned_units: list[str] = []
        recomp_units: list[str] = []

        def _count_scan(*args: object, **kwargs: object) -> object:
            u_rel = kwargs.get("unit_rel")
            if isinstance(u_rel, str):
                scanned_units.append(u_rel)
            return orig_scan(*args, **kwargs)  # type: ignore[arg-type]

        def _count_recomp(
            vault: VaultConfig,
            br: object,
            unit_rel: str,
            *args: object,
            **kwargs: object,
        ) -> object:
            recomp_units.append(unit_rel)
            return orig_recomp(vault, br, unit_rel, *args, **kwargs)  # type: ignore[arg-type]

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}),
            mock.patch("pelago.reconcile.scan_unit_entries", side_effect=_count_scan),
            mock.patch("pelago.reconcile._recompute_branch_unit_info", side_effect=_count_recomp),
            mock.patch.object(
                VaultStateDB,
                "list_replica_manifest",
                side_effect=AssertionError("list_replica_manifest must not be called"),
            ),
        ):
            self.assertEqual(reconcile_vault("docs"), 0)
        self.assertEqual(scanned_units, [])
        self.assertEqual(recomp_units, [])

        # Create new file inside Unit05 (updates Unit05 dir mtime_ns/ctime_ns) -> ONLY Unit05 is scanned and recomputed!
        self._write_file(
            self.disks_base / "disk01" / "docs" / "Unit05" / "g.txt",
            b"added-05" * 4,
            mtime_sec=t0 + 10,
        )
        scanned_units.clear()
        recomp_units.clear()
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 10))}),
            mock.patch("pelago.reconcile.scan_unit_entries", side_effect=_count_scan),
            mock.patch("pelago.reconcile._recompute_branch_unit_info", side_effect=_count_recomp),
        ):
            self.assertEqual(reconcile_vault("docs"), 0)
        self.assertTrue(all(u == "Unit05" for u in scanned_units))
        self.assertGreaterEqual(len(scanned_units), 1)
        self.assertEqual(set(recomp_units), {"Unit05"})
        self.assertEqual(
            (self.disks_base / "disk02" / "docs" / "Unit05" / "g.txt").read_bytes(),
            b"added-05" * 4,
        )

        # Converge dir_cache for Unit05 on disk02, then verify --full-scan scans all 25 units
        # while doing ZERO _recompute_branch_unit_info calls on unmodified units!
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 15))}):
            self.assertEqual(reconcile_vault("docs"), 0)

        scanned_units.clear()
        recomp_units.clear()
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 20))}),
            mock.patch("pelago.reconcile.scan_unit_entries", side_effect=_count_scan),
            mock.patch("pelago.reconcile._recompute_branch_unit_info", side_effect=_count_recomp),
        ):
            self.assertEqual(run_rebalance_cli(["docs", "--full-scan"]), 0)
        self.assertEqual(len(set(scanned_units)), 25)
        self.assertEqual(recomp_units, [])

        # Scaling / chunked-flush test (> 2000 units flushed without holding all plans)
        for idx in range(25, 2100):
            u_dir = self.disks_base / "disk01" / "docs" / f"Bulk{idx:04d}"
            u_dir.mkdir(parents=True, exist_ok=True)
            f_p = u_dir / "x.bin"
            f_p.write_bytes(b"Z" * 16)
            ns = int(t0 * 1_000_000_000)
            os.utime(f_p, ns=(ns, ns))
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 30))}):
            self.assertEqual(reconcile_vault("docs"), 0)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(len(db.list_manifest_unit_rels()), 2100)

    def test_inline_blake2b_capture_staging_equalize_drain_and_migrate(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=100_000),
            self._make_disk("02", total_bytes=100_000),
        )
        nvme_dir = self.root / "nvme_inline"
        nvme_dir.mkdir(parents=True, exist_ok=True)
        (nvme_dir / ".pelago-test-df").write_text("50000 0\n", encoding="utf-8")
        self._make_pool(
            "main",
            disks=disks,
            staging=(StageSpec(path=str(nvme_dir), root_path=str(nvme_dir)),),
        )
        self._make_vault(
            "media",
            replication=1,
            threshold_bytes=100,
            hysteresis_bytes=20,
            colocate=ColocateConfig(depth=1),
            staging=StagingConfig(ttl_seconds=0, sync_delay_seconds=0),
            integrity=IntegrityConfig(enabled=TriState.TRUE, verify_deadline_seconds=86400),
        )
        t0 = 1_700_000_000.0
        staged = self._write_file(nvme_dir / "media" / "ShowA" / "ep1.bin", b"STAGED1" * 200, mtime_sec=t0 - 10)
        exp_stage_b2 = compute_file_blake2b(staged)

        # Fail if _run_integrity_pass has to re-hash already-inline-baselined files in Phase 1
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}),
            mock.patch(
                "pelago.reconcile.compute_file_blake2b",
                side_effect=AssertionError("Phase 1 should not re-hash inline-baselined file"),
            ),
        ):
            self.assertEqual(reconcile_vault("media"), 0)

        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            row = db.get_replica_manifest("ShowA", "ep1.bin")
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row.blake2b, exp_stage_b2)
            self.assertAlmostEqual(row.verified_at, t0, places=2)
            orig_disks = row.disks_csv

        # Force equalize move onto the other disk and confirm inline BLAKE2b & disks_csv update
        other_slot = "02" if orig_disks == "disk01" else "01"
        keep_slot = "01" if other_slot == "02" else "02"
        d1_fill = self._write_file(
            self.disks_base / f"disk{keep_slot}" / "media" / "BigUnit" / "blob.bin",
            b"B" * 4000,
            mtime_sec=t0 + 5,
        )
        exp_big_b2 = compute_file_blake2b(d1_fill)
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 10))}):
            self.assertEqual(reconcile_vault("media"), 0)

        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            big_row = db.get_replica_manifest("BigUnit", "blob.bin")
            self.assertIsNotNone(big_row)
            assert big_row is not None
            self.assertEqual(big_row.blake2b, exp_big_b2)
            self.assertGreater(big_row.verified_at, 0.0)

        # Drain disk01 -> remaining unit moves to disk02 keeping inline blake2b
        cfg_pool = load_pool_config("main")
        save_pool_config(
            replace(
                cfg_pool,
                disks=tuple(
                    replace(d, state=DiskState.DRAINED) if d.slot == "01" else d
                    for d in cfg_pool.disks
                ),
            )
        )
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 20))}):
            self.assertEqual(reconcile_vault("media"), 0)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            for u in ("ShowA", "BigUnit"):
                umap = db.get_replica_manifest_for_unit(u)
                for m_row in umap.values():
                    self.assertEqual(m_row.disks, ("disk02",))
                    self.assertTrue(bool(m_row.blake2b))

        # Restore disk01 & verify migrate_vault inline BLAKE2b capture
        save_pool_config(cfg_pool)
        mig_src = self.root / "legacy_src"
        m_file = self._write_file(mig_src / "Album" / "track1.flac", b"FLACDATA" * 50, mtime_sec=t0 + 30)
        exp_mig_b2 = compute_file_blake2b(m_file)
        v_cfg = load_vault_config("media")
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 30))}):
            mrc, _ = migrate_vault(
                v_cfg,
                sources=(MigrationSource(path=str(mig_src), streams=1),),
                skip_hooks=True,
            )
            self.assertEqual(mrc, 0)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            mig_row = db.get_replica_manifest("Album", "track1.flac")
            self.assertIsNotNone(mig_row)
            assert mig_row is not None
            self.assertEqual(mig_row.blake2b, exp_mig_b2)
            self.assertGreater(mig_row.verified_at, 0.0)

    def test_single_copy_manifest_sync_and_edit_vs_bitrot(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=50_000),
            self._make_disk("02", total_bytes=50_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "media",
            replication=1,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(
                enabled=TriState.TRUE,
                verify_deadline_seconds=100,
                verify_deadline_raw="100s",
            ),
        )
        t0 = 1_700_000_000.0
        fa = self._write_file(self.disks_base / "disk01" / "media" / "UnitA" / "a.bin", b"AAA" * 40, mtime_sec=t0)
        fb = self._write_file(self.disks_base / "disk02" / "media" / "UnitB" / "b.bin", b"BBB" * 40, mtime_sec=t0)
        fc = self._write_file(self.disks_base / "disk01" / "media" / "Trash" / "c.bin", b"CCC" * 40, mtime_sec=t0)

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}):
            self.assertEqual(reconcile_vault("media"), 0)

        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            self.assertEqual(db.get_replica_manifest("UnitA", "a.bin").blake2b, compute_file_blake2b(fa))  # type: ignore[union-attr]
            self.assertEqual(db.get_replica_manifest("UnitB", "b.bin").blake2b, compute_file_blake2b(fb))  # type: ignore[union-attr]
            self.assertEqual(db.count_open_conflicts(), 0)

        # Delete Trash/c.bin -> removed cleanly from replica_manifest
        fc.unlink()
        (self.disks_base / "disk01" / "media" / "Trash").rmdir()
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 10))}):
            self.assertEqual(reconcile_vault("media"), 0)
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            self.assertIsNone(db.get_replica_manifest("Trash", "c.bin"))

        # Advance past deadline * 0.8:
        # 1) Legitimate edit on a.bin (mtime changed) -> silent re-baseline (ZERO conflicts!)
        # 2) Silent bit-rot on b.bin (same size + mtime_ns!) -> untouched on disk + open scrub-corrupt conflict!
        self._write_file(fa, b"AAA_EDITED" * 12, mtime_sec=t0 + 85)
        fb_st = fb.stat()
        fb.write_bytes(b"X" + (b"B" * (fb_st.st_size - 1)))
        os.utime(fb, ns=(fb_st.st_atime_ns, fb_st.st_mtime_ns))

        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 90))}):
            self.assertEqual(reconcile_vault("media"), 0)

        self.assertEqual(fb.read_bytes()[:1], b"X")  # left untouched for single-copy
        with VaultStateDB("media", state_dir=get_state_dir(), readonly=True) as db:
            row_a = db.get_replica_manifest("UnitA", "a.bin")
            assert row_a is not None
            self.assertEqual(row_a.blake2b, compute_file_blake2b(fa))
            confs = db.list_replica_conflicts(status="open")
            self.assertEqual(len(confs), 1)
            self.assertEqual(confs[0].reason, "scrub-corrupt")
            self.assertEqual(confs[0].archive_rel, "")
            self.assertIn("single-copy bit-rot", confs[0].note)

    def test_integrity_pass_decoupled_pacing_oversized_budget_alerts_and_heal(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=200_000),
            self._make_disk("02", total_bytes=200_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "docs",
            replication=2,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(
                enabled=TriState.TRUE,
                verify_deadline_seconds=100,
                verify_deadline_raw="100s",
                budget_seconds=30,
                budget_bytes=0,
                budget_bytes_raw="0",
                auto_repair=True,
                io_yield_busy=True,
            ),
        )
        t0 = 1_700_000_000.0
        big = self._write_file(self.disks_base / "disk01" / "docs" / "U_big" / "big.bin", b"H" * 8000, mtime_sec=t0)
        small = self._write_file(self.disks_base / "disk01" / "docs" / "U_small" / "small.bin", b"S" * 500, mtime_sec=t0)

        # Verify pool_lock is released BEFORE _run_integrity_pass and _run_integrity_pass skips non-eligible modes
        orig_integrity = pelago_reconcile._run_integrity_pass
        pass_calls: list[tuple[str, bool, bool]] = []

        def _spy_integrity(
            v: VaultConfig,
            snap: object,
            b: object,
            db: VaultStateDB | None,
            lgr: object,
        ) -> None:
            p_locked = FileLock(pool_lock_path("main"), blocking=False)
            p_acquired = False
            try:
                p_locked.acquire()
                p_acquired = True
            except BlockingIOError:
                p_acquired = False
            finally:
                if p_acquired:
                    p_locked.release()
            v_locked = FileLock(vault_lock_path(v.name), blocking=False)
            v_acquired = False
            try:
                v_locked.acquire()
                v_acquired = True
            except BlockingIOError:
                v_acquired = False
            finally:
                if v_acquired:
                    v_locked.release()
            pass_calls.append((v.name, p_acquired, not v_acquired))
            orig_integrity(v, snap, b, db, lgr)  # type: ignore[arg-type]

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}),
            mock.patch("pelago.reconcile._run_integrity_pass", side_effect=_spy_integrity),
            mock.patch("pelago.reconcile.set_io_priority_idle", return_value=True) as mock_ioprio,
            mock.patch(
                "pelago.reconcile.make_disk_busy_yield_cb",
                wraps=pelago_reconcile.make_disk_busy_yield_cb,
            ) as mock_yield,
        ):
            # Skipped on plan/simulate/sync-dirs/mirrors-only
            self.assertEqual(reconcile_pool("main", plan_only=True), 0)
            self.assertEqual(reconcile_pool("main", simulate=True), 0)
            self.assertEqual(reconcile_vault("docs", sync_dirs_only=True), 0)
            self.assertEqual(reconcile_vault("docs", mirrors_only=True), 0)
            self.assertEqual(pass_calls, [])

            # Run full pool pass: must call _run_integrity_pass with pool_lock=FREE, vault_lock=HELD
            # Inline BLAKE2b capture already baselined copied files, so zero extra Phase 1 hashes needed!
            self.assertEqual(reconcile_pool("main"), 0)
            self.assertEqual(pass_calls, [("docs", True, True)])
            self.assertGreaterEqual(mock_ioprio.call_count, 1)
            self.assertEqual(mock_yield.call_count, 0)

        # Test oversized single-file carry-over credit:
        # Mark big.bin old enough for 0.8 * deadline overdue (>= 80s), small.bin only 40s old,
        # and initialize small positive credit (500B). Verifying 8000B big.bin deducts 8000B -> credit < 0!
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=False) as db:
            mb = db.get_replica_manifest("U_big", "big.bin")
            ms = db.get_replica_manifest("U_small", "small.bin")
            assert mb is not None and ms is not None
            db.upsert_replica_manifest_batch(
                [
                    replace(mb, verified_at=t0 - 85),
                    replace(ms, verified_at=t0 - 40),
                ]
            )
            db.set_integrity_pacing_state({"last_ts": str(t0), "credit_bytes": "500"})

        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0))}),
            mock.patch(
                "pelago.reconcile.make_disk_busy_yield_cb",
                wraps=pelago_reconcile.make_disk_busy_yield_cb,
            ) as mock_yield_p2,
        ):
            self.assertEqual(reconcile_vault("docs"), 0)
            self.assertGreaterEqual(mock_yield_p2.call_count, 1)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            pacing = db.get_integrity_pacing_state()
            self.assertLess(int(pacing["credit_bytes"]), 0)
            ms_after = db.get_replica_manifest("U_small", "small.bin")
            assert ms_after is not None
            # small.bin must wait until debt is repaid rather than resetting credit
            self.assertEqual(ms_after.verified_at, t0 - 40)

        # Test 3 consecutive budget-stopped passes -> [INTEGRITY-BUDGET] & [INTEGRITY-OVERDUE], then clear!
        cfg_docs = load_vault_config("docs")
        save_vault_config(
            replace(
                cfg_docs,
                integrity=replace(
                    cfg_docs.integrity,
                    verify_deadline_seconds=100,
                    verify_deadline_raw="100s",
                    budget_bytes=100,
                    budget_bytes_raw="100",
                ),
            )
        )
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=False) as db:
            mb = db.get_replica_manifest("U_big", "big.bin")
            ms = db.get_replica_manifest("U_small", "small.bin")
            assert mb is not None and ms is not None
            db.upsert_replica_manifest_batch(
                [
                    replace(mb, verified_at=t0),
                    replace(ms, verified_at=t0),
                ]
            )
            db.set_integrity_pacing_state({"last_ts": str(t0 + 100), "credit_bytes": "10000"})

        # Advance >= 120s past verified_at so both files are overdue (> 100s), budget_bytes=100 stops after 1st file!
        for step in (1, 2, 3):
            with VaultStateDB("docs", state_dir=get_state_dir(), readonly=False) as db:
                mb = db.get_replica_manifest("U_big", "big.bin")
                ms = db.get_replica_manifest("U_small", "small.bin")
                assert mb is not None and ms is not None
                db.upsert_replica_manifest_batch(
                    [
                        replace(mb, verified_at=t0),
                        replace(ms, verified_at=t0),
                    ]
                )
            with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 120 + step))}):
                self.assertEqual(reconcile_vault("docs"), 0)

        # Surface [INTEGRITY-OVERDUE] & [INTEGRITY-BUDGET] in --plan --json and human plan
        buf_plan_j = io.StringIO()
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 123))}),
            contextlib.redirect_stdout(buf_plan_j),
        ):
            self.assertEqual(reconcile_vault("docs", plan_only=True, json_output=True), 0)
        pjson = json.loads(buf_plan_j.getvalue())
        self.assertTrue(pjson["integrity"]["budget_deficit"])
        self.assertEqual(pjson["integrity"]["budget_deficit_streak"], 3)
        self.assertGreater(pjson["integrity"]["overdue_files"], 0)
        self.assertTrue(any("[INTEGRITY-BUDGET]" in w for w in pjson["warnings"]))
        self.assertTrue(any("[INTEGRITY-OVERDUE]" in w for w in pjson["warnings"]))

        buf_plan_h = io.StringIO()
        with (
            mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 123))}),
            contextlib.redirect_stdout(buf_plan_h),
        ):
            self.assertEqual(reconcile_vault("docs", plan_only=True), 0)
        ptext = buf_plan_h.getvalue()
        self.assertIn("[INTEGRITY-BUDGET]", ptext)
        self.assertIn("[INTEGRITY-OVERDUE]", ptext)

        # Raise budget_bytes=0 -> catches up cleanly and clears deficit + overdue!
        save_vault_config(
            replace(
                cfg_docs,
                integrity=replace(
                    cfg_docs.integrity,
                    verify_deadline_seconds=100,
                    verify_deadline_raw="100s",
                    budget_bytes=0,
                    budget_bytes_raw="0",
                ),
            )
        )
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 125))}):
            self.assertEqual(reconcile_vault("docs"), 0)
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            summ = db.get_integrity_metrics(now_ts=t0 + 125, verify_deadline_seconds=100)
            self.assertFalse(summ.budget_deficit)
            self.assertEqual(summ.budget_deficit_streak, 0)
            self.assertEqual(summ.overdue_files, 0)

        # Test replication=2 auto_repair=False vs auto_repair=True discard-corrupt heal
        d2_small = self.disks_base / "disk02" / "docs" / "U_small" / "small.bin"
        d2_st = d2_small.stat()
        d2_small.write_bytes(b"X" * 500)
        os.utime(d2_small, ns=(d2_st.st_atime_ns, d2_st.st_mtime_ns))

        save_vault_config(
            replace(
                cfg_docs,
                integrity=replace(
                    cfg_docs.integrity,
                    verify_deadline_seconds=100,
                    verify_deadline_raw="100s",
                    auto_repair=False,
                ),
            )
        )
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 230))}):
            self.assertEqual(reconcile_vault("docs"), 0)
        self.assertEqual(d2_small.read_bytes()[:1], b"X")  # left untouched when auto_repair=False
        self.assertFalse((self.disks_base / "disk02" / "docs" / CONFLICT_DIR_NAME).exists())
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=False) as db:
            confs = db.list_replica_conflicts(status="open")
            self.assertEqual(len(confs), 1)
            self.assertEqual(confs[0].reason, "scrub-corrupt")
            db.update_conflict_status(confs[0].conflict_id, "dismissed")

        # Now auto_repair=True -> atomically overwrites from disk01, discards corrupt bytes, NO .pelago-conflicts/!
        save_vault_config(
            replace(
                cfg_docs,
                integrity=replace(
                    cfg_docs.integrity,
                    verify_deadline_seconds=100,
                    verify_deadline_raw="100s",
                    auto_repair=True,
                ),
            )
        )
        with mock.patch.dict(os.environ, {"PELAGO_TEST_NOW": str(int(t0 + 240))}):
            self.assertEqual(reconcile_vault("docs"), 0)
        self.assertEqual(d2_small.read_bytes(), small.read_bytes())
        self.assertFalse((self.disks_base / "disk01" / "docs" / CONFLICT_DIR_NAME).exists())
        self.assertFalse((self.disks_base / "disk02" / "docs" / CONFLICT_DIR_NAME).exists())
        with VaultStateDB("docs", state_dir=get_state_dir(), readonly=True) as db:
            confs = db.list_replica_conflicts(status="open")
            self.assertEqual(len(confs), 1)
            self.assertEqual(confs[0].reason, "scrub-corrupt")
            self.assertEqual(confs[0].archive_rel, "")
            self.assertEqual(confs[0].archive_disks, ())
            self.assertEqual(confs[0].note, "auto-healed from disk01; corrupt copy discarded")
        self.assertEqual(big.read_bytes(), b"H" * 8000)

    def test_streaming_scrub_single_copy_and_all_skips_disabled(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=100_000),
            self._make_disk("02", total_bytes=100_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "docs",
            replication=2,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(enabled=TriState.AUTO),
        )
        self._make_vault(
            "media",
            replication=1,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(enabled=TriState.AUTO),
        )
        self._make_vault(
            "plots",
            replication=-1,
            colocate=ColocateConfig(depth=0),
            integrity=IntegrityConfig(enabled=TriState.FALSE),
        )
        t0 = 1_700_000_000.0
        self._write_file(self.disks_base / "disk01" / "docs" / "D1" / "a.txt", b"DOCS_A" * 10, mtime_sec=t0)
        m1 = self._write_file(self.disks_base / "disk01" / "media" / "M1" / "v.mkv", b"MEDIA_V" * 10, mtime_sec=t0)
        self._write_file(self.disks_base / "disk01" / "plots" / "p1.plot", b"PLOT_P" * 10, mtime_sec=t0)

        self.assertEqual(reconcile_pool("main"), 0)

        # Streaming scrub must never load all manifest rows via list_replica_manifest()
        buf_all = io.StringIO()
        with (
            mock.patch.object(
                VaultStateDB,
                "list_replica_manifest",
                side_effect=AssertionError("scrub must stream unit-by-unit"),
            ),
            mock.patch("pelago.reconcile.set_io_priority_idle", return_value=True) as mock_ioprio,
            contextlib.redirect_stdout(buf_all),
        ):
            self.assertEqual(run_scrub_cli(["--all", "--json"]), 0)

        self.assertGreaterEqual(mock_ioprio.call_count, 2)
        all_payload = json.loads(buf_all.getvalue())
        scrubbed_vaults = {r["vault"] for r in all_payload["vaults"]}
        self.assertEqual(scrubbed_vaults, {"docs", "media"})
        self.assertNotIn("plots", scrubbed_vaults)

        # Corrupt replication=1 file -> detected cleanly by scrub_vault("media") with exit 2
        m1_st = m1.stat()
        m1.write_bytes(b"X" + m1.read_bytes()[1:])
        os.utime(m1, ns=(m1_st.st_atime_ns, m1_st.st_mtime_ns))
        self.assertEqual(run_scrub_cli(["media", "--json"]), 2)

    def test_corrupt_db_pool_isolation_and_plan_surface(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=100_000),
            self._make_disk("02", total_bytes=100_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault("images", replication=2, colocate=ColocateConfig(depth=1))
        self._make_vault("media", replication=1, colocate=ColocateConfig(depth=1), threshold_bytes=50)
        self._make_vault("plots", replication=-1, colocate=ColocateConfig(depth=0))

        t0 = 1_700_000_000.0
        self._write_file(self.disks_base / "disk01" / "images" / "Album" / "pic.jpg", b"IMG", mtime_sec=t0)
        self._write_file(self.disks_base / "disk01" / "media" / "MovieA" / "a.mkv", b"M" * 4000, mtime_sec=t0)
        self._write_file(self.disks_base / "disk01" / "plots" / "p1.plot", b"P" * 100, mtime_sec=t0)

        # Corrupt images.db (0-byte first, then B-tree page corruption)
        img_db = self.state_dir / "vaults" / "images.db"
        img_db.parent.mkdir(parents=True, exist_ok=True)
        img_db.write_bytes(b"")  # 0-byte corrupt DB

        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = reconcile_pool("main")
        self.assertEqual(rc, 1)
        self.assertIn("[DB-ERROR]", err_buf.getvalue())
        self.assertIn("pelago db repair images", err_buf.getvalue())
        # Sibling media STILL reconciled despite corrupt images DB!
        self.assertTrue((self.disks_base / "disk02" / "media" / "MovieA" / "a.mkv").is_file())
        # images was skipped cleanly
        self.assertFalse((self.disks_base / "disk02" / "images" / "Album" / "pic.jpg").exists())
        self.assertIn("[DB-ERROR]", (self.log_dir / "images.log").read_text(encoding="utf-8"))

        # Now test real B-tree page corruption on images.db + --plan --json and human output
        with VaultStateDB("images", state_dir=get_state_dir(), readonly=False):
            pass
        raw = bytearray(img_db.read_bytes())
        for off in range(min(len(raw), 64)):
            raw[off] = 0xFF
        img_db.write_bytes(bytes(raw))

        err_buf2 = io.StringIO()
        with contextlib.redirect_stderr(err_buf2):
            self.assertEqual(reconcile_vault("images"), 1)
        self.assertIn("[DB-ERROR]", err_buf2.getvalue())

        plan_j_buf = io.StringIO()
        with contextlib.redirect_stdout(plan_j_buf):
            self.assertEqual(reconcile_pool("main", plan_only=True, json_output=True), 0)
        plan_payload = json.loads(plan_j_buf.getvalue())
        img_plan = next(v for v in plan_payload["vaults"] if v["vault"] == "images")
        self.assertEqual(img_plan["db_health"]["status"], "corrupt")
        self.assertTrue(any("[DB-ERROR]" in w for w in img_plan["warnings"]))

        plan_t_buf = io.StringIO()
        with contextlib.redirect_stdout(plan_t_buf):
            self.assertEqual(reconcile_pool("main", plan_only=True), 0)
        self.assertIn("[DB-ERROR]", plan_t_buf.getvalue())

    def test_phase1_unbaselined_mismatch_majority_and_tie(self) -> None:
        disks = (
            self._make_disk("01", total_bytes=50_000),
            self._make_disk("02", total_bytes=50_000),
            self._make_disk("03", total_bytes=50_000),
        )
        self._make_pool("main", disks=disks)
        self._make_vault(
            "docs3",
            replication=3,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(enabled=TriState.TRUE, verify_deadline_seconds=86400),
        )
        t0 = 1_700_000_000.0
        f1 = self._write_file(self.disks_base / "disk01" / "docs3" / "Maj" / "m.bin", b"GOOD_MAJ", mtime_sec=t0)
        self._write_file(self.disks_base / "disk02" / "docs3" / "Maj" / "m.bin", b"GOOD_MAJ", mtime_sec=t0)
        self._write_file(self.disks_base / "disk03" / "docs3" / "Maj" / "m.bin", b"BAD_MIN_", mtime_sec=t0)

        with VaultStateDB("docs3", state_dir=get_state_dir(), readonly=False) as db:
            db.upsert_replica_manifest_batch(
                [
                    ReplicaManifestEntry(
                        unit_rel="Maj",
                        file_rel="m.bin",
                        entry_type="file",
                        size_bytes=8,
                        mtime_ns=f1.stat().st_mtime_ns,
                        blake2b="",
                        symlink_target="",
                        disks_csv="disk01,disk02,disk03",
                        synced_at=t0,
                    ),
                ]
            )
        self.assertEqual(reconcile_vault("docs3"), 0)
        with VaultStateDB("docs3", state_dir=get_state_dir(), readonly=True) as db:
            maj_row = db.get_replica_manifest("Maj", "m.bin")
            assert maj_row is not None
            self.assertEqual(maj_row.blake2b, compute_file_blake2b(f1))
            mm = [c for c in db.list_replica_conflicts(status="open") if c.reason == "scrub-mismatch"]
            self.assertEqual(len(mm), 1)
            self.assertEqual(mm[0].loser_disk, "disk03")
            self.assertEqual(mm[0].archive_rel, "")

        # Now verify 2-replica unbaselined tie stays unbaselined and records scrub-mismatch
        self._make_vault(
            "docs2",
            replication=2,
            colocate=ColocateConfig(depth=1),
            integrity=IntegrityConfig(enabled=TriState.TRUE, verify_deadline_seconds=86400),
        )
        self._write_file(self.disks_base / "disk01" / "docs2" / "Tie2" / "t.bin", b"TIE_AAAA", mtime_sec=t0)
        self._write_file(self.disks_base / "disk02" / "docs2" / "Tie2" / "t.bin", b"TIE_BBBB", mtime_sec=t0)
        # Reconcile populates unbaselined row because same size+mtime, then Phase 1 hashes and sees 1v1 tie!
        self.assertEqual(reconcile_vault("docs2"), 0)
        with VaultStateDB("docs2", state_dir=get_state_dir(), readonly=True) as db:
            tie_row = db.get_replica_manifest("Tie2", "t.bin")
            assert tie_row is not None
            self.assertEqual(tie_row.blake2b, "")
            mm2 = [c for c in db.list_replica_conflicts(status="open") if c.reason == "scrub-mismatch"]
            self.assertEqual(len(mm2), 1)


if __name__ == "__main__":
    unittest.main()
