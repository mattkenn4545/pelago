"""Unit tests for pelago.planner and pelago.scheduler."""

from __future__ import annotations

import os
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path

from pelago.models import (
    BalanceStrategy,
    BranchInfo,
    ColocateConfig,
    FsStats,
    PoolSnapshot,
    RebalanceConfig,
    RebalanceScope,
    StageSpec,
    StorageConfig,
    TransferJob,
    TransferKind,
    TransferResult,
    UnitInfo,
    VaultConfig,
)
from pelago.planner import (
    analyze_replicas,
    build_plan_dict,
    check_preemption,
    compute_balance_plan,
    compute_reapable_headroom,
    effective_priority,
    find_split_units,
    pick_destination_branch_for_size,
    plan_equalizer_moves,
    plan_reap_candidates,
    resolve_pool_roles,
    resolve_vault_role,
)
from pelago.scheduler import SpindleScheduler
from pelago.sys_ops import PrivilegeManager, SimulateOverlayBackend, TestBackend


def _make_vault(
    name: str = "media",
    *,
    pool: str = "main",
    strategy: BalanceStrategy = BalanceStrategy.EQUAL_FREE,
    priority: int = 50,
    scope: RebalanceScope = RebalanceScope.AUTO,
    allow_mixed: bool = False,
    enabled: bool = True,
    replication: int = 1,
    min_free_bytes: int = 100,
    threshold_bytes: int = 50,
    hysteresis_bytes: int = 10,
    parallel: int | None = 4,
    resolved_staging: tuple[StageSpec, ...] = (),
) -> VaultConfig:
    return VaultConfig(
        name=name,
        pool=pool,
        mount=f"/mnt/{name}",
        branch_subdir=name,
        storage=StorageConfig(
            balance_strategy=strategy,
            min_free_bytes=min_free_bytes,
            replication=replication,
        ),
        colocate=ColocateConfig(depth=1),
        rebalance=RebalanceConfig(
            enabled=enabled,
            threshold_bytes=threshold_bytes,
            hysteresis_bytes=hysteresis_bytes,
            priority=priority,
            scope=scope,
            allow_mixed_strategies=allow_mixed,
            parallel=parallel,
        ),
        resolved_staging=resolved_staging,
    )


class TestPlannerRolesAndWaterFilling(unittest.TestCase):
    """Test role election and water-filling math across all 4 BalanceStrategy modes."""

    def test_resolve_pool_roles_and_conflicts(self) -> None:
        v_hi = _make_vault("media", priority=80, strategy=BalanceStrategy.EQUAL_USED_PCT)
        v_same = _make_vault("photos", priority=50, strategy=BalanceStrategy.EQUAL_USED_PCT)
        v_eu = _make_vault("backups", priority=40, strategy=BalanceStrategy.EQUAL_USED)
        v_ef_demote = _make_vault(
            "scratch",
            priority=30,
            strategy=BalanceStrategy.EQUAL_FREE,
            scope=RebalanceScope.POOL,
        )
        v_pack = _make_vault("archive", priority=99, strategy=BalanceStrategy.PACK)
        v_off = _make_vault("disabled", priority=99, enabled=False)
        v_yield = _make_vault(
            "temp",
            priority=70,
            strategy=BalanceStrategy.EQUAL_USED_PCT,
            scope=RebalanceScope.YIELD,
        )
        v_vault = _make_vault(
            "docs",
            priority=70,
            strategy=BalanceStrategy.EQUAL_USED_PCT,
            scope=RebalanceScope.VAULT,
        )
        v_mixed = _make_vault(
            "mixed",
            priority=20,
            strategy=BalanceStrategy.EQUAL_FREE,
            scope=RebalanceScope.POOL,
            allow_mixed=True,
        )

        roles = resolve_pool_roles(
            [v_hi, v_same, v_eu, v_ef_demote, v_pack, v_off, v_yield, v_vault, v_mixed]
        )
        self.assertEqual(roles["media"].effective_scope, "pool")
        self.assertEqual(roles["media"].primary_vault, "media")
        self.assertEqual(roles["photos"].effective_scope, "pool")
        self.assertEqual(roles["backups"].effective_scope, "vault")
        self.assertEqual(roles["scratch"].effective_scope, "yield")
        self.assertTrue(roles["scratch"].demoted_from_pool)
        self.assertEqual(roles["archive"].effective_scope, "pack")
        self.assertEqual(roles["disabled"].effective_scope, "disabled")
        self.assertEqual(roles["temp"].effective_scope, "yield")
        self.assertEqual(roles["docs"].effective_scope, "vault")
        self.assertEqual(roles["mixed"].effective_scope, "pool")

        # Tie-break on equal priority picks lexicographically smaller name.
        va = _make_vault("alpha", priority=60, strategy=BalanceStrategy.EQUAL_FREE)
        vb = _make_vault("beta", priority=60, strategy=BalanceStrategy.EQUAL_USED_PCT)
        ra = resolve_vault_role(vb, [va, vb])
        self.assertEqual(ra.primary_vault, "alpha")
        self.assertEqual(ra.primary_strategy, BalanceStrategy.EQUAL_FREE)

    def test_water_filling_all_four_strategies_and_branch_filters(self) -> None:
        # Branch 1 (1000 cap, 200 avail), Branch 2 (500 cap, 450 avail), Branch 3 (1000 cap, 850 avail)
        # Plus cordoned, drained, removing, staging branches that MUST be ignored.
        branches = [
            BranchInfo("/d1/media", "/d1", "disk01", "RW", "01", 1000, 200, 200, 500, 1),
            BranchInfo("/d2/media", "/d2", "disk02", "RW", "02", 500, 450, 450, 50, 1),
            BranchInfo("/d3/media", "/d3", "disk03", "RW", "03", 1000, 850, 850, 100, 1),
            BranchInfo("/d4/media", "/d4", "disk04", "NC", "04", 1000, 999, 999, 1, 1, is_cordoned=True),
            BranchInfo("/d5/media", "/d5", "disk05", "RO", "05", 1000, 100, 100, 800, 1, is_drained=True),
            BranchInfo("/d6/media", "/d6", "disk06", "RW", "06", 1000, 900, 900, 0, 0, is_removing=True),
            BranchInfo("/stage/media", "/stage", "stage", "RW", "", 500, 10, 10, 0, 0, is_staging=True),
        ]
        disk_stats = {
            "/d1": FsStats(1000, 200, 200, "ext4"),
            "/d2": FsStats(500, 450, 450, "ext4"),
            "/d3": FsStats(1000, 850, 850, "ext4"),
            "/d4": FsStats(1000, 999, 999, "ext4"),
            "/d5": FsStats(1000, 100, 100, "ext4"),
            "/d6": FsStats(1000, 900, 900, "ext4"),
            "/stage": FsStats(500, 10, 10, "ext4"),
        }
        snap = PoolSnapshot(
            pool_name="main",
            disk_stats=disk_stats,
            vault_branches={"media": branches},
            branch_units={
                ("media", "/d1/media"): {"u1": UnitInfo("file", "u1", 100, 1, 10, False, "/d1/media", "disk01")},
                ("media", "/d2/media"): {"u2": UnitInfo("file", "u2", 50, 1, 10, False, "/d2/media", "disk02")},
                ("media", "/d3/media"): {"u3": UnitInfo("file", "u3", 100, 1, 10, False, "/d3/media", "disk03")},
            },
        )

        # 1. equal-free: sum_free = 1500. Naive 500 = cap of d2 (500), un-capped = 500 each!
        # Test smaller total on d2=400 (avail=350): sum_free = 200+350+850 = 1400 -> naive=466, d2 caps at 400!
        # Remaining free = 1000 across d1,d3 -> target_free = 500 each!
        snap_ef = snap.clone()
        snap_ef.disk_stats["/d2"] = FsStats(400, 350, 350, "ext4")
        v_ef = _make_vault(strategy=BalanceStrategy.EQUAL_FREE, min_free_bytes=100)
        p_ef = compute_balance_plan(v_ef, snap_ef)
        self.assertEqual(len(p_ef.targets), 3)
        self.assertEqual([t.target_avail_bytes for t in p_ef.targets], [500, 400, 500])
        # d1 surplus = 200 - 500 = -300 (donor), d3 surplus = 850 - 500 = +350 (receiver)
        self.assertEqual([t.free_surplus_bytes for t in p_ef.targets], [-300, -50, 350])
        self.assertEqual(p_ef.spread_bytes, 650)

        # 2. equal-used: used = [800, 50, 150], sum_used = 1000, min_free = 300 -> d2 max_usable = 200!
        # Water-fill 1000 / 3 = 333 -> d2 caps at 200 (target_avail = 300)!
        # Remaining used = 800 / 2 = 400 -> d1 & d3 target_used = 400 (target_avail = 600 each)!
        v_eu = _make_vault(strategy=BalanceStrategy.EQUAL_USED, min_free_bytes=300)
        p_eu = compute_balance_plan(v_eu, snap)
        self.assertEqual([t.target_avail_bytes for t in p_eu.targets], [600, 300, 600])
        self.assertEqual([t.free_surplus_bytes for t in p_eu.targets], [-400, 150, 250])
        self.assertEqual(p_eu.spread_bytes, 650)

        # 3. equal-used-pct: sum_free = 1500, sum_total = 2500 (60% free each)
        # Targets: d1=600, d2=300, d3=600.
        v_pct = _make_vault(strategy=BalanceStrategy.EQUAL_USED_PCT, min_free_bytes=100)
        p_pct = compute_balance_plan(v_pct, snap)
        self.assertEqual([t.target_avail_bytes for t in p_pct.targets], [600, 300, 600])
        self.assertEqual(p_pct.spread_bytes, 650)

        # 4. pack: zero equalization moves, spread_bytes=0
        v_pack = _make_vault(strategy=BalanceStrategy.PACK)
        p_pack = compute_balance_plan(v_pack, snap)
        self.assertEqual(p_pack.spread_bytes, 0)
        self.assertTrue(all(t.action == "pack" for t in p_pack.targets))

        # 5. vault scope: equalizes vault_file_bytes (500 + 50 + 100 = 650 -> 216 each)
        v_scope = _make_vault(scope=RebalanceScope.VAULT)
        p_vs = compute_balance_plan(v_scope, snap)
        self.assertEqual(p_vs.effective_scope, "vault")
        # d1 own=500 -> surplus = 216 - 500 = -284; d2 own=50 -> surplus = +166
        self.assertEqual(p_vs.targets[0].free_surplus_bytes, -284)
        self.assertEqual(p_vs.targets[1].free_surplus_bytes, 166)


class TestPlannerWavePreemptionAndHelpers(unittest.TestCase):
    """Test disjoint spindle waves, preemption, replica/split/reap helpers, and --plan."""

    def test_disjoint_spindle_wave_selection_and_non_posix(self) -> None:
        # 4 drives: d1 & d3 over-full donors; d2 & d4 under-full receivers; d4 is exfat (non_posix).
        branches = [
            BranchInfo("/d1/media", "/d1", "disk01", "RW", "01", 1000, 100, 100, 900, 2),
            BranchInfo("/d2/media", "/d2", "disk02", "RW", "02", 1000, 900, 900, 100, 0),
            BranchInfo("/d3/media", "/d3", "disk03", "RW", "03", 1000, 150, 150, 850, 2),
            BranchInfo("/d4/media", "/d4", "disk04", "RW", "04", 1000, 850, 850, 150, 0),
        ]
        snap = PoolSnapshot(
            pool_name="main",
            disk_stats={
                "/d1": FsStats(1000, 100, 100, "ext4"),
                "/d2": FsStats(1000, 900, 900, "ext4"),
                "/d3": FsStats(1000, 150, 150, "ext4"),
                "/d4": FsStats(1000, 850, 850, "exfat"),
            },
            vault_branches={"media": branches},
            branch_units={
                ("media", "/d1/media"): {
                    "oversized": UnitInfo("file", "oversized", 795, 1, 10, False, "/d1/media", "disk01"),
                    "good1": UnitInfo("dir", "good1", 300, 3, 10, False, "/d1/media", "disk01"),
                    "excluded": UnitInfo("dir", "excluded", 200, 1, 10, True, "/d1/media", "disk01"),
                },
                ("media", "/d3/media"): {
                    "good3": UnitInfo("file", "good3", 250, 1, 10, False, "/d3/media", "disk03"),
                },
            },
        )
        vault = _make_vault(
            min_free_bytes=100,
            threshold_bytes=50,
            hysteresis_bytes=20,
            parallel=4,
        )
        moves = plan_equalizer_moves(vault, snap)
        self.assertEqual(len(moves), 2)

        # Pair 1: d1 -> d2 (good1 = 300; oversized=795 fails 2*795+20 >= 2*800 overshoot!)
        self.assertEqual(moves[0].src_disk, "/d1")
        self.assertEqual(moves[0].dst_disk, "/d2")
        self.assertEqual(moves[0].rel_path, "good1")
        self.assertFalse(moves[0].non_posix)

        # Pair 2: d3 -> d4 (disjoint spindles from d1, d2, and non_posix=True because d4 is exfat!)
        self.assertEqual(moves[1].src_disk, "/d3")
        self.assertEqual(moves[1].dst_disk, "/d4")
        self.assertEqual(moves[1].rel_path, "good3")
        self.assertTrue(moves[1].non_posix)

        # REPLICATION > 1 refuses to move a unit onto a destination that already holds it:
        # good1 on d1 is skipped (already on d2), falling back to d3 -> d2 (good3),
        # and if good3 is also on d2 then no move is planned.
        v_rep = _make_vault(replication=2, min_free_bytes=100, threshold_bytes=50, hysteresis_bytes=20)
        snap_rep = snap.clone()
        snap_rep.branch_units[("media", "/d2/media")] = {
            "good1": UnitInfo("dir", "good1", 300, 3, 10, False, "/d2/media", "disk02")
        }
        moves_rep = plan_equalizer_moves(v_rep, snap_rep, max_moves=1)
        self.assertEqual(len(moves_rep), 1)
        self.assertEqual(moves_rep[0].src_disk, "/d3")
        self.assertEqual(moves_rep[0].rel_path, "good3")

        snap_rep.branch_units[("media", "/d2/media")]["good3"] = UnitInfo(
            "file", "good3", 250, 1, 10, False, "/d2/media", "disk02"
        )
        self.assertEqual(plan_equalizer_moves(v_rep, snap_rep, max_moves=1), [])

    def test_preemption_and_planning_helpers(self) -> None:
        v_low = _make_vault("plots", replication=-1, priority=50)
        v_mid = _make_vault("media", replication=1, priority=50, min_free_bytes=200)
        v_high = _make_vault(
            "critical",
            replication=2,
            priority=80,
            resolved_staging=(
                StageSpec(path="/stage/critical", high_water_pct=75, min_free_bytes=100, ttl_seconds=60),
            ),
        )
        self.assertGreater(effective_priority(v_high), effective_priority(v_mid))
        self.assertGreater(effective_priority(v_mid), effective_priority(v_low))

        snap = PoolSnapshot(
            pool_name="main",
            captured_at=1000.0,
            disk_stats={
                "/d1": FsStats(1000, 500, 500, "ext4"),
                "/d2": FsStats(1000, 500, 500, "ext4"),
                "/stage/critical": FsStats(1000, 500, 500, "ext4"),
            },
            vault_branches={
                "critical": [
                    BranchInfo("/d1/critical", "/d1", "disk01", "RW", "01", 1000, 500, 500, 100, 1),
                    BranchInfo("/d2/critical", "/d2", "disk02", "RW", "02", 1000, 500, 500, 0, 0),
                ],
                "media": [
                    BranchInfo("/d1/media", "/d1", "disk01", "RW", "01", 1000, 500, 500, 200, 1),
                    BranchInfo("/d2/media", "/d2", "disk02", "RW", "02", 1000, 500, 500, 200, 1),
                ],
                "plots": [
                    BranchInfo("/d1/plots", "/d1", "disk01", "RW", "01", 1000, 500, 500, 300, 2),
                ],
            },
            branch_units={
                ("critical", "/d1/critical"): {
                    "doc.pdf": UnitInfo("file", "doc.pdf", 100, 1, 100, False, "/d1/critical", "disk01")
                },
                ("plots", "/d1/plots"): {
                    "p_old.plot": UnitInfo("file", "p_old.plot", 150, 1, 10, False, "/d1/plots", "disk01"),
                    "p_new.plot": UnitInfo("file", "p_new.plot", 150, 1, 200, False, "/d1/plots", "disk01"),
                },
            },
            reapable_by_disk={"/d1": 300},
        )

        # Higher-priority v_high needs replica-sync (doc.pdf only on 1 of 2 branches).
        dec1 = check_preemption(v_mid, [v_low, v_mid, v_high], snap)
        self.assertTrue(dec1.preempt)
        self.assertEqual(dec1.target_vault, "critical")
        self.assertEqual(dec1.reason, "replica-sync")

        # Sync replica -> check min-free preemption on v_mid from v_low.
        snap_synced = snap.clone()
        snap_synced.branch_units[("critical", "/d2/critical")] = {
            "doc.pdf": UnitInfo("file", "doc.pdf", 100, 1, 100, False, "/d2/critical", "disk02")
        }
        snap_synced.disk_stats["/d1"] = FsStats(1000, 100, 100, "ext4")  # below v_mid min_free=200
        dec2 = check_preemption(v_low, [v_low, v_mid, v_high], snap_synced)
        self.assertTrue(dec2.preempt)
        self.assertEqual(dec2.target_vault, "media")
        self.assertEqual(dec2.reason, "min-free")

        # Clear min-free -> check branch-drain (on v_mid, repl=1) and stage-flush (on v_high).
        snap_drain = snap_synced.clone()
        snap_drain.vault_branches["media"].append(
            BranchInfo("/d3/media", "/d3", "disk03", "RO", "03", 1000, 500, 500, 50, 1, is_drained=True)
        )
        snap_drain.branch_units[("media", "/d3/media")] = {
            "evac.mkv": UnitInfo("file", "evac.mkv", 50, 1, 100, False, "/d3/media", "disk03")
        }
        dec_drain = check_preemption(v_low, [v_low, v_mid, v_high], snap_drain)
        self.assertTrue(dec_drain.preempt)
        self.assertEqual(dec_drain.target_vault, "media")
        self.assertEqual(dec_drain.reason, "branch-drain")

        snap_stage = snap_synced.clone()
        snap_stage.disk_stats["/d1"] = FsStats(1000, 500, 500, "ext4")
        # High-water/min-free with 0 files on staging must NOT trigger preemption.
        snap_stage.vault_branches["critical"].append(
            BranchInfo("/stage/critical", "/stage/critical", "stage", "RW", "", 1000, 100, 100, 0, 0, is_staging=True)
        )
        self.assertFalse(check_preemption(v_low, [v_low, v_mid, v_high], snap_stage, check_rebalance=False).preempt)

        # With >= 1 file on staging and high-water violation -> stage-flush preemption.
        snap_stage.vault_branches["critical"][-1] = BranchInfo(
            "/stage/critical", "/stage/critical", "stage", "RW", "", 1000, 100, 100, 900, 1, is_staging=True
        )
        dec_stage = check_preemption(v_low, [v_low, v_mid, v_high], snap_stage)
        self.assertTrue(dec_stage.preempt)
        self.assertEqual(dec_stage.reason, "stage-flush")

        # Immediate-offload tier (ttl_seconds=0) with file on staging -> stage-flush preemption even below hw.
        v_ttl0 = _make_vault(
            "chia",
            replication=2,
            priority=80,
            resolved_staging=(
                StageSpec(path="/stage/chia", high_water_pct=75, min_free_bytes=100, ttl_seconds=0),
            ),
        )
        snap_ttl0 = snap_synced.clone()
        snap_ttl0.disk_stats["/d1"] = FsStats(1000, 500, 500, "ext4")
        snap_ttl0.vault_branches["chia"] = [
            BranchInfo("/stage/chia", "/stage/chia", "stage", "RW", "", 1000, 800, 800, 100, 1, is_staging=True)
        ]
        dec_ttl0 = check_preemption(v_low, [v_low, v_mid, v_ttl0], snap_ttl0)
        self.assertTrue(dec_ttl0.preempt)
        self.assertEqual(dec_ttl0.target_vault, "chia")
        self.assertEqual(dec_ttl0.reason, "stage-flush")

        # Reapable headroom aggregates ALL REPLICATION < 0 vaults when snapshot.reapable_by_disk is empty.
        v_low2 = _make_vault("plots2", replication=-1, priority=40)
        snap_multi_reap = PoolSnapshot(
            pool_name="main",
            disk_stats={"/d1": FsStats(1000, 500, 500, "ext4")},
            vault_branches={
                "plots": [BranchInfo("/d1/plots", "/d1", "disk01", "RW", "01", 1000, 500, 500, 300, 2)],
                "plots2": [BranchInfo("/d1/plots2", "/d1", "disk01", "RW", "01", 1000, 500, 500, 150, 1)],
            },
            branch_units={
                ("plots", "/d1/plots"): {
                    "p1": UnitInfo("file", "p1", 300, 1, 10, False, "/d1/plots", "disk01")
                },
                ("plots2", "/d1/plots2"): {
                    "p2": UnitInfo("file", "p2", 150, 1, 10, False, "/d1/plots2", "disk01")
                },
            },
            reapable_by_disk={},
        )
        headroom = compute_reapable_headroom([v_low, v_low2, v_mid, v_high], snap_multi_reap)
        self.assertEqual(headroom.total_bytes, 450)
        self.assertEqual(headroom.by_disk["/d1"], 450)
        reap_cands = plan_reap_candidates("/d1", 100, [v_low, v_mid, v_high], snap)
        self.assertEqual(len(reap_cands), 1)
        self.assertEqual(reap_cands[0][2].rel_path, "p_old.plot")

        # Split unit detection, replica summary, destination picker, and --plan JSON dict.
        snap_split = snap.clone()
        snap_split.branch_units[("media", "/d1/media")] = {
            "series/ShowA": UnitInfo("dir", "series/ShowA", 100, 1, 10, False, "/d1/media", "disk01")
        }
        snap_split.branch_units[("media", "/d2/media")] = {
            "series/ShowA": UnitInfo("dir", "series/ShowA", 100, 1, 10, False, "/d2/media", "disk02")
        }
        self.assertEqual(find_split_units(v_mid, snap_split), ["series/ShowA"])
        self.assertTrue(analyze_replicas(v_high, snap).needs_sync)
        picked = pick_destination_branch_for_size(v_mid, snap, 100)
        self.assertIsNotNone(picked)
        plan_json = build_plan_dict(v_mid, snap_split, pool_vaults=[v_low, v_mid, v_high])
        self.assertEqual(plan_json["vault"], "media")
        self.assertEqual(plan_json["state"], "CONSOLIDATION_NEEDED")


class TestSpindleScheduler(unittest.TestCase):
    """Test parallel disjoint-spindle scheduling, PrivilegeManager guards, and cancellation."""

    def test_parallel_disjoint_spindles_rolling_refill_and_priv_guard(self) -> None:
        pm = PrivilegeManager(test_mode=False)
        sched = SpindleScheduler(max_workers=2, priv_mgr=pm, install_signal_handlers=False)

        # Jobs 1 (d1->d2) and 2 (d3->d4) are disjoint and should overlap via Barrier!
        # Job 3 (d1->d4) shares d1 & d4 and must wait until BOTH d1 and d4 finish.
        jobs = [
            TransferJob("j1", TransferKind.EQUALIZE, "media", "/s1", "/d2", "u1", "file", 100, "/d1", "/d2"),
            TransferJob("j2", TransferKind.EQUALIZE, "media", "/s3", "/d4", "u2", "file", 100, "/d3", "/d4"),
            TransferJob("j3", TransferKind.EQUALIZE, "media", "/s1b", "/d4b", "u3", "file", 100, "/d1", "/d4"),
        ]

        disjoint_barrier = threading.Barrier(2, timeout=2.0)
        timeline: list[tuple[str, str]] = []
        tl_lock = threading.Lock()
        priv_assertion_triggered = False

        def _worker(job: TransferJob, _cancel_ev: threading.Event) -> TransferResult:
            nonlocal priv_assertion_triggered
            # While inside worker thread, PrivilegeManager.active_worker_threads >= 1 -> as_root() forbids!
            try:
                with pm.as_root():
                    pass
            except AssertionError:
                priv_assertion_triggered = True

            with tl_lock:
                timeline.append((job.job_id, "start"))
            if job.job_id in ("j1", "j2"):
                disjoint_barrier.wait()
            with tl_lock:
                timeline.append((job.job_id, "end"))
            return TransferResult(job=job, success=True, bytes_copied=job.size_bytes, files_copied=1)

        results = sched.run(jobs, worker_fn=_worker)
        self.assertEqual(len(results), 3)
        self.assertTrue(all(r.success for r in results))
        self.assertTrue(priv_assertion_triggered)
        # After scheduler.run() completes, active_worker_threads MUST be 0 and as_root() succeeds.
        self.assertEqual(pm.active_worker_threads, 0)
        with pm.as_root():
            pass

        # j3 must not start until both j1 and j2 have finished.
        j3_start_idx = timeline.index(("j3", "start"))
        self.assertGreater(j3_start_idx, timeline.index(("j1", "end")))
        self.assertGreater(j3_start_idx, timeline.index(("j2", "end")))

        # Same (vault, rel_path) unit_key serializes even across completely disjoint disks!
        sched_unit = SpindleScheduler(max_workers=2, install_signal_handlers=False)
        dup_jobs = [
            TransferJob("u-a", TransferKind.REPLICATE, "media", "/s1", "/d2", "same/unit", "file", 10, "/d1", "/d2"),
            TransferJob("u-b", TransferKind.REPLICATE, "media", "/s3", "/d4", "same/unit", "file", 10, "/d3", "/d4"),
        ]
        active_cnt = 0
        max_active = 0
        cnt_lock = threading.Lock()

        def _unit_worker(job: TransferJob, _ev: threading.Event) -> TransferResult:
            nonlocal active_cnt, max_active
            with cnt_lock:
                active_cnt += 1
                max_active = max(max_active, active_cnt)
            time.sleep(0.02)
            with cnt_lock:
                active_cnt -= 1
            return TransferResult(job=job, success=True, bytes_copied=10, files_copied=1)

        dup_res = sched_unit.run(dup_jobs, worker_fn=_unit_worker)
        self.assertEqual(len(dup_res), 2)
        self.assertEqual(max_active, 1)

    def test_cancel_event_real_copier_and_sigterm_abort(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src1 = root / "d1" / "f1.bin"
            dst1 = root / "d2" / "f1.bin"
            src1.parent.mkdir()
            src1.write_bytes(b"M" * (4 * 1024 * 1024))

            sched = SpindleScheduler(max_workers=2)
            job1 = TransferJob(
                "j-abort",
                TransferKind.EQUALIZE,
                "media",
                str(src1),
                str(dst1),
                "f1.bin",
                "file",
                4 * 1024 * 1024,
                "/d1",
                "/d2",
            )
            job2 = TransferJob(
                "j-queued",
                TransferKind.EQUALIZE,
                "media",
                str(src1),
                str(root / "d3" / "f1.bin"),
                "f1.bin",
                "file",
                4 * 1024 * 1024,
                "/d1",
                "/d3",
            )

            # Trigger preemption callback to abort cleanly.
            t0 = time.monotonic()
            calls = 0

            def _preempt() -> bool:
                nonlocal calls
                calls += 1
                return calls >= 1

            # Trigger SIGTERM from helper thread right after run enters.
            def _send_sigterm() -> None:
                time.sleep(0.02)
                os.kill(os.getpid(), signal.SIGTERM)

            sig_thread = threading.Thread(target=_send_sigterm, daemon=True)
            sig_thread.start()
            res_sig = sched.run(
                [job1, job2],
                worker_fn=lambda j, ev: (
                    ev.wait(2.0),
                    TransferResult(job=j, success=not ev.is_set(), cancelled=ev.is_set()),
                )[1],
                install_signal_handlers=True,
            )
            elapsed = time.monotonic() - t0
            sig_thread.join(timeout=1.0)
            self.assertLess(elapsed, 1.0)
            self.assertTrue(all(r.cancelled for r in res_sig))

            # Reset and verify preempt_cb + real copier abort cleans partial temp files.
            sched.reset_cancel()
            from pelago.copier import copy_file_verified

            started = threading.Event()

            def _slow_copier_worker(job: TransferJob, cancel_ev: threading.Event) -> TransferResult:
                started.set()
                copy_file_verified(
                    job.src_path,
                    job.dst_path,
                    chunk_size=65536,
                    progress_interval=0.0,
                    progress_cb=lambda _d, _t: cancel_ev.wait(0.01),
                    cancel_event=cancel_ev,
                )
                return TransferResult(job=job, success=True)

            res_preempt = sched.run(
                [job1],
                worker_fn=_slow_copier_worker,
                preempt_cb=lambda: started.is_set(),
                poll_interval=0.005,
                install_signal_handlers=False,
            )
            self.assertEqual(len(res_preempt), 1)
            self.assertTrue(res_preempt[0].cancelled)
            self.assertFalse(dst1.exists())
            if dst1.parent.exists():
                self.assertEqual(list(dst1.parent.iterdir()), [])

    def test_check_preemption_unbacked_warm_vaults(self) -> None:
        va = _make_vault(
            "wq_va",
            priority=60,
            replication=1,
            resolved_staging=(StageSpec(path="/st/va", ttl_seconds=86400),),
        )
        vb = _make_vault("wq_vb", priority=40, replication=1)
        snap = PoolSnapshot(
            pool_name="main",
            captured_at=1000.0,
            disk_stats={
                "/d1": FsStats(1000, 900, 900),
                "/st": FsStats(1000, 900, 900),
            },
            vault_branches={
                "wq_va": [
                    BranchInfo(
                        path="/st/va",
                        disk_root="/st",
                        disk_name="stage",
                        total_bytes=1000,
                        avail_bytes=900,
                        free_bytes=900,
                        vault_file_bytes=10,
                        vault_file_count=1,
                        is_staging=True,
                    ),
                    BranchInfo(
                        path="/d1/va",
                        disk_root="/d1",
                        disk_name="disk01",
                        total_bytes=1000,
                        avail_bytes=900,
                        free_bytes=900,
                    ),
                ],
                "wq_vb": [
                    BranchInfo(
                        path="/d1/vb",
                        disk_root="/d1",
                        disk_name="disk01",
                        total_bytes=1000,
                        avail_bytes=900,
                        free_bytes=900,
                    ),
                ],
            },
            branch_units={
                ("wq_va", "/st/va"): {
                    "va_unbacked.bin": UnitInfo(
                        unit_type="file",
                        rel_path="va_unbacked.bin",
                        size_bytes=10,
                        max_mtime_ns=995_000_000_000,
                    )
                }
            },
        )
        # Without unbacked_warm_vaults, clean non-expired warm staging does not preempt.
        dec_clean = check_preemption(vb, [va, vb], snap, now_epoch=1000.0, check_rebalance=False)
        self.assertFalse(dec_clean.preempt)

        # With unbacked_warm_vaults={"wq_va"}, preemption triggers stage-flush immediately.
        dec_unbacked = check_preemption(
            vb,
            [va, vb],
            snap,
            now_epoch=1000.0,
            check_rebalance=False,
            unbacked_warm_vaults={"wq_va"},
        )
        self.assertTrue(dec_unbacked.preempt)
        self.assertEqual(dec_unbacked.target_vault, "wq_va")
        self.assertEqual(dec_unbacked.reason, "stage-flush")


class TestReplicaAndNeverClobberPlanner(unittest.TestCase):
    """Test 1.1.0 replica visibility for excluded dirs and never-overwrite destination checks."""

    def test_analyze_replicas_includes_excluded_dir_units_for_replication_gt_1(self) -> None:
        v_rep2 = _make_vault("images", replication=2, min_free_bytes=100, threshold_bytes=50)
        snap = PoolSnapshot(
            pool_name="main",
            disk_stats={
                "/d1": FsStats(10_000, 5_000, 5_000, "ext4"),
                "/d2": FsStats(10_000, 5_000, 5_000, "ext4"),
            },
            vault_branches={
                "images": [
                    BranchInfo("/d1/images", "/d1", "disk01", "RW", "01", 10_000, 5_000, 5_000, 500, 5),
                    BranchInfo("/d2/images", "/d2", "disk02", "RW", "02", 10_000, 5_000, 5_000, 5_000, 50),
                ]
            },
            branch_units={
                ("images", "/d1/images"): {
                    "Important": UnitInfo("dir", "Important", 500, 5, 100, False, "/d1/images", "disk01"),
                    "OnlyOnD1": UnitInfo("dir", "OnlyOnD1", 300, 2, 100, True, "/d1/images", "disk01"),
                    "scratch.tmp": UnitInfo("file", "scratch.tmp", 50, 1, 100, True, "/d1/images", "disk01"),
                },
                ("images", "/d2/images"): {
                    # dir has has_excluded=True (e.g. contains ~WRL1471.tmp) and larger divergent payload
                    "Important": UnitInfo("dir", "Important", 5_000, 50, 200, True, "/d2/images", "disk02"),
                },
            },
        )
        summary = analyze_replicas(v_rep2, snap)
        self.assertEqual(summary.target_replicas, 2)
        # Important exists on both branches -> NOT under-replicated, flagged stale for merge/sync
        self.assertEqual(summary.under_replicated, ("OnlyOnD1",))
        self.assertEqual(summary.over_replicated, ())
        self.assertEqual(summary.stale_units, ("Important",))
        self.assertTrue(summary.needs_sync)

        # If Important on both branches matches identically (even with has_excluded=True), no sync needed
        snap_synced = snap.clone()
        snap_synced.branch_units[("images", "/d1/images")].pop("OnlyOnD1")
        snap_synced.branch_units[("images", "/d1/images")]["Important"] = UnitInfo(
            "dir", "Important", 5_000, 50, 200, True, "/d1/images", "disk01"
        )
        summary_synced = analyze_replicas(v_rep2, snap_synced)
        self.assertFalse(summary_synced.needs_sync)

    def test_plan_equalizer_moves_and_pick_destination_never_clobber_on_disk(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            d1_root = root / "d1"
            d2_root = root / "d2"
            d3_root = root / "d3"
            b1 = d1_root / "images"
            b2 = d2_root / "images"
            b3 = d3_root / "images"
            for b in (b1, b2, b3):
                b.mkdir(parents=True)

            # Real on-disk collision on d2 (Important containing ~WRL1471.tmp, absent from branch_units!)
            (b1 / "Important").mkdir()
            (b1 / "Important" / "doc.docx").write_bytes(b"a" * 300)
            (b1 / "Clean").mkdir()
            (b1 / "Clean" / "pic.jpg").write_bytes(b"b" * 200)
            (b2 / "Important").mkdir()
            (b2 / "Important" / "~WRL1471.tmp").write_bytes(b"tmp")

            snap = PoolSnapshot(
                pool_name="main",
                disk_stats={
                    str(d1_root): FsStats(10_000, 1_000, 1_000, "ext4"),
                    str(d2_root): FsStats(10_000, 9_000, 9_000, "ext4"),
                    str(d3_root): FsStats(10_000, 8_000, 8_000, "ext4"),
                },
                vault_branches={
                    "images": [
                        BranchInfo(str(b1), str(d1_root), "disk01", "RW", "01", 10_000, 1_000, 1_000, 500, 2),
                        BranchInfo(str(b2), str(d2_root), "disk02", "RW", "02", 10_000, 9_000, 9_000, 0, 0),
                        BranchInfo(str(b3), str(d3_root), "disk03", "RW", "03", 10_000, 8_000, 8_000, 0, 0),
                    ]
                },
                branch_units={
                    ("images", str(b1)): {
                        "Important": UnitInfo("dir", "Important", 300, 1, 100, False, str(b1), "disk01"),
                        "Clean": UnitInfo("dir", "Clean", 200, 1, 100, False, str(b1), "disk01"),
                    },
                    ("images", str(b2)): {},
                    ("images", str(b3)): {},
                },
            )

            v_rep2 = _make_vault("images", replication=2, min_free_bytes=100, threshold_bytes=50, hysteresis_bytes=20)
            v_rep1 = _make_vault("images", replication=1, min_free_bytes=100, threshold_bytes=50, hysteresis_bytes=20)

            # 1. pick_destination_branch_for_size(..., rel_path="Important") skips b2 (on-disk Important/~WRL1471.tmp) and picks b3!
            picked = pick_destination_branch_for_size(v_rep2, snap, 300, rel_path="Important")
            self.assertIsNotNone(picked)
            assert picked is not None
            self.assertEqual(picked.path, str(b3))

            # File-level rel_path inside Important (Important/doc.docx) does NOT collide on b2 -> b2 allowed!
            picked_file = pick_destination_branch_for_size(v_rep2, snap, 300, rel_path="Important/doc.docx")
            self.assertIsNotNone(picked_file)
            assert picked_file is not None
            self.assertEqual(picked_file.path, str(b2))

            # SimulateOverlayBackend also blocks virtually-present paths on b3 -> returns None
            sim = SimulateOverlayBackend(TestBackend())
            sim.simulate_copy(b1 / "Important" / "doc.docx", b3 / "Important" / "doc.docx", 300)
            self.assertIsNone(
                pick_destination_branch_for_size(
                    v_rep2, snap, 300, rel_path="Important", backend=sim
                )
            )
            # And virtual file Important/doc.docx on b2 blocks file-level pick on b2 -> picks b3
            sim2 = SimulateOverlayBackend(TestBackend())
            sim2.simulate_copy(b1 / "Important" / "doc.docx", b2 / "Important" / "doc.docx", 300)
            picked_f_sim = pick_destination_branch_for_size(
                v_rep2, snap, 300, rel_path="Important/doc.docx", backend=sim2
            )
            self.assertIsNotNone(picked_f_sim)
            assert picked_f_sim is not None
            self.assertEqual(picked_f_sim.path, str(b3))

            # 2. plan_equalizer_moves skips Important on b2 (even when absent from branch_units!) for both replication=1 and replication=2
            for v_cfg in (v_rep1, v_rep2):
                moves = plan_equalizer_moves(v_cfg, snap, max_moves=1)
                self.assertEqual(len(moves), 1)
                self.assertEqual(moves[0].dst_branch, str(b2))
                self.assertEqual(moves[0].rel_path, "Clean")

            # If Important is the ONLY unit on b1, plan_equalizer_moves returns [] rather than overwriting b2/Important!
            snap_only_imp = snap.clone()
            snap_only_imp.branch_units[("images", str(b1))].pop("Clean")
            self.assertEqual(plan_equalizer_moves(v_rep1, snap_only_imp, max_moves=1), [])
            self.assertEqual(plan_equalizer_moves(v_rep2, snap_only_imp, max_moves=1), [])

            # SimulateOverlayBackend virtual path collision on Clean also prevents moving Clean onto b2
            sim_eq = SimulateOverlayBackend(TestBackend())
            sim_eq.simulate_copy(b1 / "Clean" / "pic.jpg", b2 / "Clean" / "pic.jpg", 200)
            self.assertEqual(plan_equalizer_moves(v_rep1, snap, max_moves=1, backend=sim_eq), [])

            # In-snapshot dst_units collision on REPLICATION=1 also prevents equalizer move overwrite
            snap_in_mem = snap.clone()
            snap_in_mem.branch_units[("images", str(b2))]["Clean"] = UnitInfo(
                "dir", "Clean", 200, 1, 100, False, str(b2), "disk02"
            )
            self.assertEqual(plan_equalizer_moves(v_rep1, snap_in_mem, max_moves=1), [])


if __name__ == "__main__":
    unittest.main()
