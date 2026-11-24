"""Pure-function water-filling planner, role election, preemption, and wave selection."""

from __future__ import annotations

import os
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from typing import Literal

from pelago.models import (
    BalanceStrategy,
    BranchInfo,
    PoolSnapshot,
    RebalanceScope,
    TransferJob,
    TransferKind,
    UnitInfo,
    VaultConfig,
)
from pelago.scanner import branch_unit_exists, normalize_relpath
from pelago.sys_ops import SystemBackend, fs_key, is_non_posix_fs

EffectiveScope = Literal["pool", "vault", "yield", "pack", "disabled"]
BranchAction = Literal["shed", "receive", "equilibrium", "pack"]


@dataclass(frozen=True, slots=True)
class PoolRoleResolution:
    """Resolved pool-wide primary strategy and effective scope for a vault."""

    vault_name: str
    effective_scope: EffectiveScope
    primary_vault: str
    primary_strategy: BalanceStrategy
    primary_priority: int
    conflict_reason: str = ""
    demoted_from_pool: bool = False


@dataclass(frozen=True, slots=True)
class PreemptionDecision:
    """Decision indicating whether a higher-priority pool sibling needs yielding."""

    preempt: bool
    target_vault: str = ""
    reason: str = ""
    target_priority: int = 0


@dataclass(frozen=True, slots=True)
class BranchBalanceTarget:
    """Water-filling balance target and surplus/deficit metrics for one RW branch."""

    branch_path: str
    disk_root: str
    disk_name: str
    total_bytes: int
    avail_bytes: int
    vault_file_bytes: int
    vault_file_count: int
    target_avail_bytes: int
    free_surplus_bytes: int
    action: BranchAction

    @property
    def delta_bytes(self) -> int:
        """Signed bytes needed to reach target_avail_bytes (>0 means shed, <0 means receive)."""
        return self.target_avail_bytes - self.avail_bytes


@dataclass(frozen=True, slots=True)
class BalancePlan:
    """Complete water-filling plan summary for a vault."""

    vault_name: str
    strategy: BalanceStrategy
    effective_scope: EffectiveScope
    threshold_bytes: int
    hysteresis_bytes: int
    min_free_bytes: int
    spread_bytes: int
    targets: tuple[BranchBalanceTarget, ...]
    donor_branch: str = ""
    receiver_branch: str = ""


@dataclass(frozen=True, slots=True)
class ReplicaPlanSummary:
    """Snapshot-derived replica health summary for REPLICATION > 1 vaults."""

    target_replicas: int
    under_replicated: tuple[str, ...]
    over_replicated: tuple[str, ...]
    stale_units: tuple[str, ...]

    @property
    def needs_sync(self) -> bool:
        """Return True if any under-, over-, or stale-replicated units exist."""
        return bool(self.under_replicated or self.over_replicated or self.stale_units)


@dataclass(frozen=True, slots=True)
class ReapableHeadroomSummary:
    """Summary of autonomous reap (-1) capacity available on each disk."""

    total_bytes: int
    by_disk: dict[str, int]
    reapable_vaults: tuple[str, ...]


def effective_priority(vault: VaultConfig) -> int:
    """Compute 0.5.5-compatible tiered priority: tier * 100000 + rebalance.priority."""
    repl = vault.storage.replication
    if repl > 1:
        tier = 2
    elif repl < 1:
        tier = 0
    else:
        tier = 1
    return tier * 100_000 + vault.rebalance.priority


def active_rw_branches(vault: VaultConfig, snapshot: PoolSnapshot) -> list[BranchInfo]:
    """Return active equalizable RW HDD branches for vault from snapshot."""
    out: list[BranchInfo] = []
    for br in snapshot.vault_branches.get(vault.name, ()):
        if (
            br.mode == "RW"
            and not br.is_staging
            and not br.is_seed
            and not br.is_cordoned
            and not br.is_drained
            and not br.is_removing
        ):
            out.append(br)
    return out


def _healthy_ro_branches(vault: VaultConfig, snapshot: PoolSnapshot) -> list[BranchInfo]:
    out: list[BranchInfo] = []
    for br in snapshot.vault_branches.get(vault.name, ()):
        if br.mode == "RO" and not br.is_drained and not br.is_removing and not br.is_staging:
            out.append(br)
    return out


def _drained_branches(vault: VaultConfig, snapshot: PoolSnapshot) -> list[BranchInfo]:
    out: list[BranchInfo] = []
    for br in snapshot.vault_branches.get(vault.name, ()):
        if (br.is_drained or br.is_removing) and not br.is_staging and not br.is_seed:
            out.append(br)
    return out


def resolve_vault_role(
    vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig] = (),
) -> PoolRoleResolution:
    """Resolve pool primary strategy and effective rebalance scope for one vault."""
    if not vault.rebalance.enabled:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="disabled",
            primary_vault=vault.name,
            primary_strategy=vault.storage.balance_strategy,
            primary_priority=vault.rebalance.priority,
        )

    if vault.storage.balance_strategy == BalanceStrategy.PACK:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="pack",
            primary_vault=vault.name,
            primary_strategy=vault.storage.balance_strategy,
            primary_priority=vault.rebalance.priority,
        )

    if not vault.pool:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="pool",
            primary_vault=vault.name,
            primary_strategy=vault.storage.balance_strategy,
            primary_priority=vault.rebalance.priority,
        )

    candidates: dict[str, VaultConfig] = {vault.name: vault}
    for sib in pool_vaults:
        if sib.pool == vault.pool:
            candidates[sib.name] = sib

    best_vault: VaultConfig | None = None
    for cand in candidates.values():
        if not cand.rebalance.enabled:
            continue
        if cand.storage.balance_strategy == BalanceStrategy.PACK:
            continue
        if best_vault is None or cand.rebalance.priority > best_vault.rebalance.priority or (
            cand.rebalance.priority == best_vault.rebalance.priority
            and cand.name < best_vault.name
        ):
            best_vault = cand

    primary = best_vault if best_vault is not None else vault

    if vault.rebalance.scope == RebalanceScope.YIELD:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="yield",
            primary_vault=primary.name,
            primary_strategy=primary.storage.balance_strategy,
            primary_priority=primary.rebalance.priority,
            conflict_reason="explicit REBALANCE_SCOPE=yield",
        )
    if vault.rebalance.scope == RebalanceScope.VAULT:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="vault",
            primary_vault=primary.name,
            primary_strategy=primary.storage.balance_strategy,
            primary_priority=primary.rebalance.priority,
            conflict_reason="explicit REBALANCE_SCOPE=vault",
        )

    if vault.storage.balance_strategy == primary.storage.balance_strategy:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="pool",
            primary_vault=primary.name,
            primary_strategy=primary.storage.balance_strategy,
            primary_priority=primary.rebalance.priority,
        )

    if vault.rebalance.scope == RebalanceScope.POOL and vault.rebalance.allow_mixed_strategies:
        return PoolRoleResolution(
            vault_name=vault.name,
            effective_scope="pool",
            primary_vault=primary.name,
            primary_strategy=primary.storage.balance_strategy,
            primary_priority=primary.rebalance.priority,
            conflict_reason="ALLOW_MIXED_STRATEGIES=1",
        )

    eff_scope: EffectiveScope = (
        "vault"
        if vault.storage.balance_strategy
        in (BalanceStrategy.EQUAL_USED, BalanceStrategy.EQUAL_USED_PCT)
        else "yield"
    )
    demoted = vault.rebalance.scope == RebalanceScope.POOL
    if demoted:
        reason = (
            f"demoted from explicit pool scope (conflict with '{primary.name}' "
            f"[{primary.storage.balance_strategy}, priority={primary.rebalance.priority}])"
        )
    else:
        reason = (
            f"conflict with '{primary.name}' "
            f"({primary.storage.balance_strategy}, priority={primary.rebalance.priority})"
        )
    return PoolRoleResolution(
        vault_name=vault.name,
        effective_scope=eff_scope,
        primary_vault=primary.name,
        primary_strategy=primary.storage.balance_strategy,
        primary_priority=primary.rebalance.priority,
        conflict_reason=reason,
        demoted_from_pool=demoted,
    )


def resolve_pool_roles(pool_vaults: Sequence[VaultConfig]) -> dict[str, PoolRoleResolution]:
    """Resolve effective rebalance scope and pool primary for every vault in pool_vaults."""
    return {v.name: resolve_vault_role(v, pool_vaults) for v in pool_vaults}


def _movable_unit_count(
    vault_name: str,
    branch_path: str,
    snapshot: PoolSnapshot,
) -> int:
    units = snapshot.branch_units.get((vault_name, branch_path))
    if units is None:
        for br in snapshot.vault_branches.get(vault_name, ()):
            if br.path == branch_path:
                return br.vault_file_count
        return 0
    return sum(1 for u in units.values() if not u.has_excluded and u.size_bytes > 0)


def _branch_disk_avail_and_total(
    br: BranchInfo,
    snapshot: PoolSnapshot,
) -> tuple[int, int]:
    st = snapshot.disk_stats.get(br.disk_root)
    if st is not None and st.total_bytes > 0:
        return st.avail_bytes, st.total_bytes
    return br.avail_bytes, br.total_bytes


def compute_balance_plan(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    *,
    role: PoolRoleResolution | None = None,
    pool_vaults: Sequence[VaultConfig] = (),
) -> BalancePlan:
    """Compute exact integer water-filling branch targets for a vault."""
    eff_role = role if role is not None else resolve_vault_role(vault, pool_vaults)
    rw = active_rw_branches(vault, snapshot)
    strategy = vault.storage.balance_strategy
    threshold = vault.effective_threshold_bytes
    hysteresis = vault.effective_hysteresis_bytes
    min_free = vault.effective_min_free_bytes

    n = len(rw)
    if n == 0:
        return BalancePlan(
            vault_name=vault.name,
            strategy=strategy,
            effective_scope=eff_role.effective_scope,
            threshold_bytes=threshold,
            hysteresis_bytes=hysteresis,
            min_free_bytes=min_free,
            spread_bytes=0,
            targets=(),
        )

    avails: list[int] = []
    totals: list[int] = []
    unit_counts: list[int] = []
    for br in rw:
        av, tot = _branch_disk_avail_and_total(br, snapshot)
        avails.append(av)
        totals.append(tot)
        unit_counts.append(_movable_unit_count(vault.name, br.path, snapshot))

    if eff_role.effective_scope in ("pack", "yield", "disabled") or strategy == BalanceStrategy.PACK:
        action: BranchAction = "pack" if strategy == BalanceStrategy.PACK else "equilibrium"
        targets = tuple(
            BranchBalanceTarget(
                branch_path=br.path,
                disk_root=br.disk_root,
                disk_name=br.disk_name,
                total_bytes=totals[i],
                avail_bytes=avails[i],
                vault_file_bytes=br.vault_file_bytes,
                vault_file_count=br.vault_file_count,
                target_avail_bytes=avails[i],
                free_surplus_bytes=0,
                action=action,
            )
            for i, br in enumerate(rw)
        )
        return BalancePlan(
            vault_name=vault.name,
            strategy=strategy,
            effective_scope=eff_role.effective_scope,
            threshold_bytes=threshold,
            hysteresis_bytes=hysteresis,
            min_free_bytes=min_free,
            spread_bytes=0,
            targets=targets,
        )

    target_avails: list[int] = [0] * n
    surpluses: list[int] = [0] * n

    if eff_role.effective_scope == "vault":
        sum_own = sum(br.vault_file_bytes for br in rw)
        sum_total = sum(totals)
        for i, br in enumerate(rw):
            if strategy == BalanceStrategy.EQUAL_USED_PCT and sum_total > 0:
                t_own = (totals[i] * sum_own + sum_total // 2) // sum_total
            else:
                t_own = sum_own // n
            surplus_i = t_own - br.vault_file_bytes
            surpluses[i] = surplus_i
            target_avails[i] = avails[i] - surplus_i

    elif strategy == BalanceStrategy.EQUAL_USED_PCT:
        sum_free = sum(avails)
        sum_total = sum(totals)
        for i in range(n):
            if sum_total > 0:
                t_avail = (totals[i] * sum_free + sum_total // 2) // sum_total
            else:
                t_avail = avails[i]
            target_avails[i] = t_avail
            surpluses[i] = avails[i] - t_avail

    elif strategy == BalanceStrategy.EQUAL_USED:
        used_vals = [max(0, totals[i] - avails[i]) for i in range(n)]
        max_usables = [max(0, totals[i] - min_free) for i in range(n)]
        active = [True] * n
        active_count = n
        remaining_used = sum(used_vals)
        target_used = 0
        while active_count > 0:
            target_used = remaining_used // active_count
            capped_any = False
            for i in range(n):
                if active[i] and max_usables[i] < target_used:
                    active[i] = False
                    remaining_used -= max_usables[i]
                    active_count -= 1
                    capped_any = True
            if not capped_any:
                break
        for i in range(n):
            t_used = min(max_usables[i], target_used) if active[i] else max_usables[i]
            t_avail = totals[i] - t_used
            target_avails[i] = t_avail
            surpluses[i] = avails[i] - t_avail

    else:
        # BalanceStrategy.EQUAL_FREE: exact integer water-filling on available bytes
        active = [True] * n
        active_count = n
        remaining_free = sum(avails)
        target_free = 0
        while active_count > 0:
            target_free = remaining_free // active_count
            capped_any = False
            for i in range(n):
                if active[i] and totals[i] < target_free:
                    active[i] = False
                    remaining_free -= totals[i]
                    active_count -= 1
                    capped_any = True
            if not capped_any:
                break
        for i in range(n):
            t_avail = min(totals[i], target_free) if active[i] else totals[i]
            target_avails[i] = t_avail
            surpluses[i] = avails[i] - t_avail

    max_idx = -1
    min_idx = -1
    for i in range(n):
        if max_idx == -1 or surpluses[i] > surpluses[max_idx]:
            max_idx = i
        if unit_counts[i] > 0 and (min_idx == -1 or surpluses[i] < surpluses[min_idx]):
            min_idx = i

    spread = 0
    if min_idx != -1 and max_idx != -1:
        spread = max(0, surpluses[max_idx] - surpluses[min_idx])

    half_thresh = threshold // 2
    built_targets: list[BranchBalanceTarget] = []
    for i, br in enumerate(rw):
        delta_b = target_avails[i] - avails[i]
        if delta_b > half_thresh:
            br_action: BranchAction = "shed"
        elif -delta_b > half_thresh:
            br_action = "receive"
        else:
            br_action = "equilibrium"
        built_targets.append(
            BranchBalanceTarget(
                branch_path=br.path,
                disk_root=br.disk_root,
                disk_name=br.disk_name,
                total_bytes=totals[i],
                avail_bytes=avails[i],
                vault_file_bytes=br.vault_file_bytes,
                vault_file_count=br.vault_file_count,
                target_avail_bytes=target_avails[i],
                free_surplus_bytes=surpluses[i],
                action=br_action,
            )
        )

    return BalancePlan(
        vault_name=vault.name,
        strategy=strategy,
        effective_scope=eff_role.effective_scope,
        threshold_bytes=threshold,
        hysteresis_bytes=hysteresis,
        min_free_bytes=min_free,
        spread_bytes=spread,
        targets=tuple(built_targets),
        donor_branch=rw[min_idx].path if min_idx != -1 else "",
        receiver_branch=rw[max_idx].path if max_idx != -1 else "",
    )


def _is_disk_non_posix(
    disk_root: str,
    snapshot: PoolSnapshot,
    non_posix_disks: Iterable[str],
) -> bool:
    if disk_root in non_posix_disks:
        return True
    st = snapshot.disk_stats.get(disk_root)
    return st is not None and is_non_posix_fs(st.fstype)


def plan_equalizer_moves(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    *,
    role: PoolRoleResolution | None = None,
    pool_vaults: Sequence[VaultConfig] = (),
    max_moves: int | None = None,
    excluded_units: Iterable[tuple[str, str]] = (),
    busy_disks: Iterable[str] = (),
    non_posix_disks: Iterable[str] = (),
    backend: SystemBackend | None = None,
) -> list[TransferJob]:
    """Plan a disjoint-spindle equalizer wave directly from PoolSnapshot (no FUSE probe)."""
    eff_role = role if role is not None else resolve_vault_role(vault, pool_vaults)
    if eff_role.effective_scope in ("pack", "yield", "disabled"):
        return []

    plan = compute_balance_plan(vault, snapshot, role=eff_role, pool_vaults=pool_vaults)
    if len(plan.targets) < 2 or plan.spread_bytes <= plan.threshold_bytes:
        return []

    if max_moves is None:
        par = (
            vault.rebalance.parallel
            if vault.rebalance.parallel is not None
            else max(1, min(8, len(plan.targets)))
        )
        wave_cap = 1 if (par <= 1 or len(plan.targets) < 4) else max(2, par // 2)
    else:
        wave_cap = max(0, max_moves)

    if wave_cap == 0:
        return []

    sim_busy: set[str] = set(busy_disks)
    skipped: set[tuple[str, str]] = set(excluded_units)
    np_set: set[str] = set(non_posix_disks)
    jobs: list[TransferJob] = []

    while len(jobs) < wave_cap:
        dst_cand: BranchBalanceTarget | None = None
        for tgt in plan.targets:
            if tgt.disk_root in sim_busy:
                continue
            if dst_cand is None or tgt.free_surplus_bytes > dst_cand.free_surplus_bytes:
                dst_cand = tgt
        if dst_cand is None:
            break

        src_candidates = [
            tgt
            for tgt in plan.targets
            if tgt.branch_path != dst_cand.branch_path
            and tgt.disk_root not in sim_busy
            and _movable_unit_count(vault.name, tgt.branch_path, snapshot) > 0
        ]
        src_candidates.sort(key=lambda t: (t.free_surplus_bytes, t.branch_path))

        dst_units = snapshot.branch_units.get((vault.name, dst_cand.branch_path), {})
        chosen_src: BranchBalanceTarget | None = None
        chosen_unit: UnitInfo | None = None

        for src_cand in src_candidates:
            pair_spread = dst_cand.free_surplus_bytes - src_cand.free_surplus_bytes
            if pair_spread <= plan.threshold_bytes:
                break

            src_units = snapshot.branch_units.get((vault.name, src_cand.branch_path), {})
            best_unit: UnitInfo | None = None
            for unit in src_units.values():
                if unit.has_excluded or unit.size_bytes <= 0:
                    continue
                if (src_cand.branch_path, unit.rel_path) in skipped:
                    continue
                if unit.rel_path in dst_units:
                    continue
                if branch_unit_exists(dst_cand.branch_path, unit.rel_path, backend=backend):
                    continue
                if 2 * unit.size_bytes + plan.hysteresis_bytes >= 2 * pair_spread:
                    continue
                if dst_cand.avail_bytes < unit.size_bytes + plan.min_free_bytes:
                    continue
                if best_unit is None or (
                    unit.size_bytes > best_unit.size_bytes
                    or (
                        unit.size_bytes == best_unit.size_bytes
                        and fs_key(unit.rel_path) < fs_key(best_unit.rel_path)
                    )
                ):
                    best_unit = unit

            if best_unit is not None:
                chosen_src = src_cand
                chosen_unit = best_unit
                break

        if chosen_src is None or chosen_unit is None:
            break

        src_np = _is_disk_non_posix(chosen_src.disk_root, snapshot, np_set)
        dst_np = _is_disk_non_posix(dst_cand.disk_root, snapshot, np_set)
        jobs.append(
            TransferJob(
                job_id=f"eq-{vault.name}-{len(jobs) + 1}-{chosen_src.disk_name}-{dst_cand.disk_name}",
                kind=TransferKind.EQUALIZE,
                vault=vault.name,
                src_path=os.path.join(chosen_src.branch_path, chosen_unit.rel_path),
                dst_path=os.path.join(dst_cand.branch_path, chosen_unit.rel_path),
                rel_path=chosen_unit.rel_path,
                unit_type=chosen_unit.unit_type,
                size_bytes=chosen_unit.size_bytes,
                src_disk=chosen_src.disk_root,
                dst_disk=dst_cand.disk_root,
                src_branch=chosen_src.branch_path,
                dst_branch=dst_cand.branch_path,
                verify_checksum=vault.rebalance.verify_checksum,
                non_posix=src_np or dst_np,
                atomic_swap=True,
                update_only=(chosen_unit.unit_type == "dir"),
                remove_source=True,
            )
        )
        sim_busy.add(chosen_src.disk_root)
        sim_busy.add(dst_cand.disk_root)

    return jobs


def pick_destination_branch_for_size(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    size_bytes: int,
    *,
    rel_path: str = "",
    excluded_branches: Iterable[str] = (),
    busy_disks: Iterable[str] = (),
    role: PoolRoleResolution | None = None,
    pool_vaults: Sequence[VaultConfig] = (),
    backend: SystemBackend | None = None,
) -> BranchInfo | None:
    """Select the optimal RW branch for writing/syncing a file/unit of size_bytes."""
    eff_role = role if role is not None else resolve_vault_role(vault, pool_vaults)
    plan = compute_balance_plan(vault, snapshot, role=eff_role, pool_vaults=pool_vaults)
    target_by_path = {t.branch_path: t for t in plan.targets}
    excluded = set(excluded_branches)
    busy = set(busy_disks)
    norm_rel = normalize_relpath(rel_path) if rel_path else ""
    min_free = vault.effective_min_free_bytes
    use_avail_score = (
        vault.storage.balance_strategy == BalanceStrategy.PACK
        or eff_role.effective_scope in ("yield", "disabled")
    )

    best_branch: BranchInfo | None = None
    best_score: int | None = None
    for br in active_rw_branches(vault, snapshot):
        if br.path in excluded or br.disk_root in busy:
            continue
        if norm_rel:
            dst_units = snapshot.branch_units.get((vault.name, br.path), {})
            if norm_rel in dst_units:
                continue
            if branch_unit_exists(br.path, norm_rel, backend=backend):
                continue
        avail, _ = _branch_disk_avail_and_total(br, snapshot)
        if avail < size_bytes + min_free:
            continue
        tgt = target_by_path.get(br.path)
        score = avail if (use_avail_score or tgt is None) else tgt.free_surplus_bytes
        if best_branch is None or best_score is None or score > best_score:
            best_branch = br
            best_score = score
    return best_branch


def find_split_units(vault: VaultConfig, snapshot: PoolSnapshot) -> list[str]:
    """Return sorted relative paths of directory units present on >= 2 RW branches."""
    if vault.storage.replication > 1:
        return []
    if vault.colocate.depth == 0 and not vault.colocate.rules:
        return []

    counts: dict[str, int] = {}
    for br in active_rw_branches(vault, snapshot):
        for unit in snapshot.branch_units.get((vault.name, br.path), {}).values():
            if unit.unit_type == "dir":
                counts[unit.rel_path] = counts.get(unit.rel_path, 0) + 1
    split = [rel for rel, cnt in counts.items() if cnt >= 2]
    split.sort(key=fs_key)
    return split


def analyze_replicas(vault: VaultConfig, snapshot: PoolSnapshot) -> ReplicaPlanSummary:
    """Analyze replica counts and staleness for REPLICATION > 1 vaults from snapshot."""
    rw = active_rw_branches(vault, snapshot)
    ro = _healthy_ro_branches(vault, snapshot)
    total_healthy = len(rw) + len(ro)
    target_replicas = min(vault.storage.replication, total_healthy)

    healthy_branches = rw + ro
    healthy_paths = {br.path for br in healthy_branches}

    unit_healthy_branches: dict[str, list[str]] = {}
    unit_sigs: dict[str, tuple[int, int, int]] = {}
    stale_set: set[str] = set()

    for br in snapshot.vault_branches.get(vault.name, ()):
        if br.is_staging:
            continue
        units = snapshot.branch_units.get((vault.name, br.path), {})
        is_healthy = br.path in healthy_paths
        for rel, u in units.items():
            if u.has_excluded and (vault.storage.replication <= 1 or u.unit_type == "file"):
                continue
            if is_healthy:
                unit_healthy_branches.setdefault(rel, []).append(br.path)
            else:
                unit_healthy_branches.setdefault(rel, [])
            sig = (u.size_bytes, u.max_mtime_ns, u.file_count)
            prev = unit_sigs.get(rel)
            if prev is None:
                unit_sigs[rel] = sig
            elif prev != sig:
                stale_set.add(rel)

    under: list[str] = []
    over: list[str] = []
    stale: list[str] = []
    for rel in sorted(unit_healthy_branches.keys(), key=fs_key):
        cnt = len(unit_healthy_branches[rel])
        if cnt < target_replicas:
            under.append(rel)
        elif cnt > target_replicas:
            over.append(rel)
        if rel in stale_set:
            stale.append(rel)

    return ReplicaPlanSummary(
        target_replicas=target_replicas,
        under_replicated=tuple(under),
        over_replicated=tuple(over),
        stale_units=tuple(stale),
    )


def compute_reapable_headroom(
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
) -> ReapableHeadroomSummary:
    """Compute per-disk and pool-total reapable space across REPLICATION < 0 vaults."""
    by_disk: dict[str, int] = dict(snapshot.reapable_by_disk)
    use_snapshot_fallback = not by_disk
    reap_vaults: list[str] = []

    for v in pool_vaults:
        if v.storage.replication >= 0:
            continue
        reap_vaults.append(v.name)
        if use_snapshot_fallback:
            for br in active_rw_branches(v, snapshot):
                units = snapshot.branch_units.get((v.name, br.path), {})
                bytes_on_disk = sum(
                    u.size_bytes for u in units.values() if not u.has_excluded
                )
                if bytes_on_disk > 0:
                    by_disk[br.disk_root] = by_disk.get(br.disk_root, 0) + bytes_on_disk

    total = sum(by_disk.values())
    return ReapableHeadroomSummary(
        total_bytes=total,
        by_disk=by_disk,
        reapable_vaults=tuple(sorted(reap_vaults)),
    )


def plan_reap_candidates(
    disk_root: str,
    deficit_bytes: int,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
) -> list[tuple[str, BranchInfo, UnitInfo]]:
    """Select oldest REPLICATION < 0 units on disk_root ordered by (priority, name, mtime_ns)."""
    if deficit_bytes <= 0:
        return []
    reap_vaults = sorted(
        (v for v in pool_vaults if v.storage.replication < 0),
        key=lambda v: (v.rebalance.priority, v.name),
    )
    selected: list[tuple[str, BranchInfo, UnitInfo]] = []
    freed = 0

    for rv in reap_vaults:
        for br in snapshot.vault_branches.get(rv.name, ()):
            if br.disk_root != disk_root or br.is_staging or br.is_seed:
                continue
            units = list(snapshot.branch_units.get((rv.name, br.path), {}).values())
            units = [u for u in units if not u.has_excluded and u.size_bytes > 0]
            units.sort(key=lambda u: (u.max_mtime_ns, fs_key(u.rel_path)))
            for unit in units:
                selected.append((rv.name, br, unit))
                freed += unit.size_bytes
                if freed >= deficit_bytes:
                    return selected
    return selected


def _sibling_staging_urgent(
    sib: VaultConfig,
    snapshot: PoolSnapshot,
    now_epoch: float,
    *,
    unbacked_warm_vaults: Collection[str] | None = None,
) -> bool:
    if unbacked_warm_vaults is not None and sib.name in unbacked_warm_vaults:
        return True
    for br in snapshot.vault_branches.get(sib.name, ()):
        if not br.is_staging:
            continue
        stage_spec = next(
            (s for s in sib.resolved_staging if s.path.rstrip("/") == br.path.rstrip("/")),
            None,
        )
        if stage_spec is None:
            continue
        units = snapshot.branch_units.get((sib.name, br.path), {})
        has_files = bool(units) or br.vault_file_count > 0
        if not has_files:
            continue

        tot = br.total_bytes
        av = br.avail_bytes
        if tot > 0:
            used_pct = ((tot - av) * 100) // tot
            hw = (
                stage_spec.high_water_pct
                if stage_spec.high_water_pct is not None
                else sib.staging.high_water_pct
            )
            mf = (
                stage_spec.min_free_bytes
                if stage_spec.min_free_bytes is not None
                else (
                    sib.staging.min_free_bytes
                    if sib.staging.min_free_bytes is not None
                    else sib.effective_min_free_bytes
                )
            )
            if used_pct >= hw or av < mf:
                return True

        eff_ttl = stage_spec.ttl_seconds
        if stage_spec.scope == "pool" and sib.staging.ttl_seconds is not None:
            eff_ttl = sib.staging.ttl_seconds
        if eff_ttl < 0:
            continue
        if eff_ttl == 0:
            return True
        for u in units.values():
            if u.max_mtime_ns > 0:
                age = max(0.0, now_epoch - (u.max_mtime_ns / 1_000_000_000))
                if age >= eff_ttl:
                    return True
    return False


def check_preemption(
    current_vault: VaultConfig,
    pool_vaults: Sequence[VaultConfig],
    snapshot: PoolSnapshot,
    *,
    now_epoch: float | None = None,
    check_rebalance: bool = True,
    unbacked_warm_vaults: Collection[str] | None = None,
) -> PreemptionDecision:
    """Check whether any higher-priority sibling in the pool needs rebalance or space."""
    if not current_vault.pool:
        return PreemptionDecision(preempt=False)

    cur_prio = effective_priority(current_vault)
    now_ts = snapshot.captured_at if now_epoch is None else now_epoch

    siblings = [
        sib
        for sib in pool_vaults
        if sib.name != current_vault.name
        and sib.pool == current_vault.pool
        and sib.rebalance.enabled
        and effective_priority(sib) > cur_prio
    ]
    siblings.sort(key=lambda s: (-effective_priority(s), s.name))

    roles = resolve_pool_roles([current_vault, *pool_vaults])

    for sib in siblings:
        sib_prio = effective_priority(sib)

        if sib.storage.replication > 1:
            rep_sum = analyze_replicas(sib, snapshot)
            if rep_sum.needs_sync:
                return PreemptionDecision(
                    preempt=True,
                    target_vault=sib.name,
                    reason="replica-sync",
                    target_priority=sib_prio,
                )

        if sib.storage.replication >= 1:
            for dbr in _drained_branches(sib, snapshot):
                if _movable_unit_count(sib.name, dbr.path, snapshot) > 0:
                    return PreemptionDecision(
                        preempt=True,
                        target_vault=sib.name,
                        reason="branch-drain",
                        target_priority=sib_prio,
                    )

        sib_min_free = sib.effective_min_free_bytes
        for br in active_rw_branches(sib, snapshot):
            av, _ = _branch_disk_avail_and_total(br, snapshot)
            if av < sib_min_free:
                return PreemptionDecision(
                    preempt=True,
                    target_vault=sib.name,
                    reason="min-free",
                    target_priority=sib_prio,
                )

        if sib.resolved_staging and _sibling_staging_urgent(
            sib,
            snapshot,
            now_ts,
            unbacked_warm_vaults=unbacked_warm_vaults,
        ):
            return PreemptionDecision(
                preempt=True,
                target_vault=sib.name,
                reason="stage-flush",
                target_priority=sib_prio,
            )

        if check_rebalance:
            sib_role = roles.get(sib.name)
            moves = plan_equalizer_moves(
                sib,
                snapshot,
                role=sib_role,
                pool_vaults=pool_vaults,
                max_moves=1,
            )
            if moves:
                return PreemptionDecision(
                    preempt=True,
                    target_vault=sib.name,
                    reason="rebalance",
                    target_priority=sib_prio,
                )

    return PreemptionDecision(preempt=False)


def build_plan_dict(
    vault: VaultConfig,
    snapshot: PoolSnapshot,
    *,
    pool_vaults: Sequence[VaultConfig] = (),
) -> dict[str, object]:
    """Build structured JSON-serializable plan data for `pelago rebalance --plan --json`."""
    role = resolve_vault_role(vault, pool_vaults)
    plan = compute_balance_plan(vault, snapshot, role=role, pool_vaults=pool_vaults)
    splits = find_split_units(vault, snapshot)
    moves = plan_equalizer_moves(vault, snapshot, role=role, pool_vaults=pool_vaults)
    rep_summary = (
        analyze_replicas(vault, snapshot) if vault.storage.replication > 1 else None
    )

    if rep_summary is not None and rep_summary.needs_sync:
        state_str = "REPLICATION_SYNC_NEEDED"
    elif vault.storage.balance_strategy == BalanceStrategy.PACK:
        state_str = "CONSOLIDATION_NEEDED" if splits else "PACKING"
    elif plan.spread_bytes > plan.threshold_bytes:
        state_str = "IMBALANCED"
    elif splits:
        state_str = "CONSOLIDATION_NEEDED"
    else:
        state_str = "BALANCED"

    return {
        "vault": vault.name,
        "pool": vault.pool,
        "mount": vault.mount,
        "strategy": str(vault.storage.balance_strategy),
        "cache_mode": str(vault.storage.cache_mode),
        "priority": vault.rebalance.priority,
        "effective_priority": effective_priority(vault),
        "configured_scope": str(vault.rebalance.scope),
        "effective_scope": role.effective_scope,
        "primary_vault": role.primary_vault,
        "primary_strategy": str(role.primary_strategy),
        "conflict_reason": role.conflict_reason,
        "replication": vault.storage.replication,
        "threshold_bytes": plan.threshold_bytes,
        "hysteresis_bytes": plan.hysteresis_bytes,
        "min_free_bytes": plan.min_free_bytes,
        "spread_bytes": plan.spread_bytes,
        "state": state_str,
        "branches": [
            {
                "branch_path": t.branch_path,
                "disk_root": t.disk_root,
                "disk_name": t.disk_name,
                "total_bytes": t.total_bytes,
                "avail_bytes": t.avail_bytes,
                "used_pct": (
                    round(((t.total_bytes - t.avail_bytes) * 100.0) / t.total_bytes, 2)
                    if t.total_bytes > 0
                    else 0.0
                ),
                "vault_file_bytes": t.vault_file_bytes,
                "vault_file_count": t.vault_file_count,
                "target_avail_bytes": t.target_avail_bytes,
                "free_surplus_bytes": t.free_surplus_bytes,
                "delta_bytes": t.delta_bytes,
                "action": t.action,
            }
            for t in plan.targets
        ],
        "split_units": splits,
        "replica_status": (
            {
                "target_replicas": rep_summary.target_replicas,
                "under_replicated": list(rep_summary.under_replicated),
                "over_replicated": list(rep_summary.over_replicated),
                "stale_units": list(rep_summary.stale_units),
            }
            if rep_summary is not None
            else None
        ),
        "proposed_moves": [
            {
                "job_id": m.job_id,
                "rel_path": m.rel_path,
                "unit_type": m.unit_type,
                "size_bytes": m.size_bytes,
                "src_disk": m.src_disk,
                "dst_disk": m.dst_disk,
                "src_branch": m.src_branch,
                "dst_branch": m.dst_branch,
                "non_posix": m.non_posix,
            }
            for m in moves
        ],
    }


__all__ = [
    "BalancePlan",
    "BranchAction",
    "BranchBalanceTarget",
    "EffectiveScope",
    "PoolRoleResolution",
    "PreemptionDecision",
    "ReapableHeadroomSummary",
    "ReplicaPlanSummary",
    "active_rw_branches",
    "analyze_replicas",
    "build_plan_dict",
    "check_preemption",
    "compute_balance_plan",
    "compute_reapable_headroom",
    "effective_priority",
    "find_split_units",
    "pick_destination_branch_for_size",
    "plan_equalizer_moves",
    "plan_reap_candidates",
    "resolve_pool_roles",
    "resolve_vault_role",
]
