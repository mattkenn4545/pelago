"""Unit tests for pelago.conf."""

from __future__ import annotations

import os
import stat
import tempfile
import tomllib
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from pelago.conf import (
    ConfigError,
    atomic_write_text,
    build_mergerfs_options,
    derive_create_policy,
    format_size_compact,
    list_pools,
    list_presets,
    list_vaults,
    load_pool_config,
    load_vault_config,
    merge_stage_spec,
    normalize_abs_path,
    normalize_relpath,
    path_depth,
    render_pool_toml,
    render_vault_toml,
    resolve_disk_filesystem,
    resolve_disk_mkfs_args,
    resolve_disk_mount_path,
    resolve_vault_config,
    save_pool_config,
    save_vault_config,
    update_pool_config,
    update_vault_config,
    validate_pool_config,
    validate_vault_config,
    vaults_in_pool,
)
from pelago.models import (
    GIB,
    MIB,
    TIB,
    BalanceStrategy,
    CacheMode,
    ColocateConfig,
    DiskFilesystem,
    DiskSpec,
    DiskState,
    IntegrityConfig,
    MirrorMode,
    MirrorsConfig,
    MirrorSpec,
    PoolConfig,
    RebalanceConfig,
    RebalanceScope,
    SeedSpec,
    StageSpec,
    StagingConfig,
    StorageConfig,
    TriState,
    VaultConfig,
)


def _make_sample_pool(tmp: Path, name: str = "mainpool") -> PoolConfig:
    return PoolConfig(
        name=name,
        disk_mount_base=str(tmp / "disks"),
        disk_label_prefix="pelago-main-",
        ext4_mkfs_args=("-m", "0", "-T", "largefile4"),
        disks=(
            DiskSpec(slot="d01", device="/dev/disk/by-id/ata-DISK1", state=DiskState.NORMAL),
            DiskSpec(slot="d02", device="/dev/disk/by-id/ata-DISK2", state=DiskState.CORDONED),
        ),
        staging=(
            StageSpec(
                path=str(tmp / "nvme-stage"),
                ttl_seconds=12 * 3600,
                ttl_raw="12h",
                min_free_bytes=20 * GIB,
                min_free_raw="20G",
                high_water_pct=82,
                low_water_pct=70,
                backfill_age_seconds=3600,
                backfill_age_raw="1h",
                backfill_max_pct=35,
                scope="pool",
            ),
        ),
        mirrors=(
            MirrorSpec(
                path=str(tmp / "pool-mirror"),
                mode=MirrorMode.ADDITIVE,
                transient=True,
                mirror_id="nas1",
                min_free_bytes=10 * GIB,
                min_free_raw="10G",
                max_delete_pct=15,
                stale_after_seconds=7 * 86400,
                stale_after_raw="7d",
                require_mount=True,
                include=("movies", "tv"),
                scope="pool",
            ),
        ),
    )


def _make_standalone_vault(tmp: Path, name: str = "media") -> VaultConfig:
    return VaultConfig(
        name=name,
        mount=str(tmp / "mnt" / name),
        branch_subdir="data",
        user="alice",
        group="users",
        disk_mount_base=str(tmp / f"{name}-disks"),
        disk_label_prefix=f"pelago-{name}-",
        ext4_mkfs_args=("-m", "0"),
        disks=(
            DiskSpec(slot="d01", device="/dev/disk/by-id/ata-A", state=DiskState.NORMAL),
            DiskSpec(slot="d02", device="/dev/disk/by-id/ata-B", state=DiskState.DRAINED),
        ),
        storage=StorageConfig(
            balance_strategy=BalanceStrategy.EQUAL_FREE,
            cache_mode=CacheMode.AUTO_FULL,
            drop_cache_on_close=True,
            min_free_gib=100,
            replication=1,
        ),
        colocate=ColocateConfig(
            depth=2,
            rules=(("tv", 2), ("movies", 1), ("scratch", 0)),
            include_glob=("*",),
            exclude_glob=("*.tmp", "*.part"),
        ),
        rebalance=RebalanceConfig(
            enabled=True,
            threshold_gib=15,
            priority=50,
            scope=RebalanceScope.VAULT,
            allow_mixed_strategies=False,
            parallel=4,
            log_quiet_after_seconds=300,
            log_quiet_after_raw="5m",
            verify_checksum=True,
        ),
        staging=StagingConfig(
            use_pool_staging=TriState.AUTO,
            warm_retention=TriState.AUTO,
            ttl_seconds=6 * 3600,
            ttl_raw="6h",
            scratch_ttl_seconds=86400,
            scratch_ttl_raw="1d",
            sync_delay_seconds=300,
            sync_delay_raw="5m",
            min_free_bytes=50 * GIB,
            min_free_raw="50G",
            high_water_pct=80,
            low_water_pct=60,
            high_water_explicit=True,
            low_water_explicit=True,
            backfill_max_pct=45,
            backfill_max_pct_explicit=True,
            backfill_max_file_size_bytes=8 * GIB,
            backfill_max_file_size_raw="8G",
            backfill_per_pass_bytes=64 * GIB,
            backfill_per_pass_raw="64G",
            paths=(
                StageSpec(
                    path=str(tmp / "vault-stage"),
                    ttl_seconds=1800,
                    ttl_raw="30m",
                    scope="vault",
                ),
            ),
        ),
        mirrors=MirrorsConfig(
            use_pool_mirror=TriState.AUTO,
            seeds=(SeedSpec(path=str(tmp / "seed-ro")),),
            paths=(
                MirrorSpec(
                    path=str(tmp / "vault-mirror"),
                    mode=MirrorMode.MIRROR,
                    stale_after_seconds=3600,
                    stale_after_raw="1h",
                    max_delete_pct=20,
                    scope="vault",
                ),
            ),
        ),
    )


class TestPathAndUtilityHelpers(unittest.TestCase):
    def test_normalize_relpath_and_depth(self) -> None:
        self.assertEqual(normalize_relpath("./movies//2024/film/"), "movies/2024/film")
        self.assertEqual(normalize_relpath("/movies//2024/film/"), "movies/2024/film")
        self.assertEqual(normalize_relpath("."), "")
        self.assertEqual(path_depth(""), 0)
        self.assertEqual(path_depth("/tv/show/s01/"), 3)
        # Interior '..' is preserved by normalize_relpath and rejected by _validate_colocate_relpath
        self.assertIn("..", normalize_relpath("tv/../etc"))

    def test_normalize_abs_path(self) -> None:
        self.assertEqual(normalize_abs_path("/mnt//pool/disks/"), "/mnt/pool/disks")
        with self.assertRaises(ConfigError):
            normalize_abs_path("/mnt//pool/../disks/", label="mount")
        with self.assertRaises(ConfigError):
            normalize_abs_path("relative/path", label="mount")
        with self.assertRaises(ConfigError):
            normalize_abs_path("", label="mount")
        with self.assertRaises(ConfigError):
            normalize_abs_path("/mnt/bad:colon", label="mount")

    def test_format_size_compact(self) -> None:
        self.assertEqual(format_size_compact(100 * GIB), "100G")
        self.assertEqual(format_size_compact(2 * TIB), "2T")
        self.assertEqual(format_size_compact(512 * MIB), "512M")


class TestPoolAndVaultRoundTrip(unittest.TestCase):
    def test_pool_save_load_list_and_partial_update(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool_dir = tmp / "pools.d"
            pool = _make_sample_pool(tmp, name="mainpool")

            saved = save_pool_config(pool, pool_dir=pool_dir)
            self.assertEqual(saved, pool_dir / "mainpool.toml")
            mode = stat.S_IMODE(saved.stat().st_mode)
            self.assertEqual(mode, 0o644)
            text = saved.read_text(encoding="utf-8")
            self.assertFalse(text.startswith("#!"))

            with patch.dict(os.environ, {"PELAGO_POOL_DIR": str(pool_dir)}):
                self.assertEqual(list_pools(), ["mainpool"])
                loaded_by_name = load_pool_config("mainpool")
            loaded_by_path = load_pool_config(saved)

            for loaded in (loaded_by_name, loaded_by_path):
                self.assertEqual(loaded.name, "mainpool")
                self.assertEqual(loaded.disk_mount_base, str(tmp / "disks"))
                self.assertEqual(loaded.disk_label_prefix, "pelago-main-")
                self.assertEqual(loaded.ext4_mkfs_args, ("-m", "0", "-T", "largefile4"))
                self.assertEqual(len(loaded.disks), 2)
                self.assertEqual(loaded.disks[1].state, DiskState.CORDONED)
                self.assertEqual(len(loaded.staging), 1)
                self.assertEqual(loaded.staging[0].ttl_seconds, 12 * 3600)
                self.assertEqual(len(loaded.mirrors), 1)
                self.assertEqual(loaded.mirrors[0].include, ("movies", "tv"))
                self.assertEqual(loaded.mirrors[0].mirror_id, "nas1")

            updated = update_pool_config(
                "mainpool",
                {"disk_label_prefix": "pelago-updated-"},
                pool_dir=pool_dir,
            )
            self.assertEqual(updated.disk_label_prefix, "pelago-updated-")
            self.assertEqual(len(updated.disks), 2)
            self.assertEqual(load_pool_config(saved).disk_label_prefix, "pelago-updated-")

    def test_standalone_vault_roundtrip_and_extensions_preserved(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            conf_dir = tmp / "vaults.d"
            vault = _make_standalone_vault(tmp, name="media")
            raw_toml = render_vault_toml(
                vault,
                extra_extensions={"custom": {"owner": "ops", "tags": ["a", "b"]}},
            )
            target = conf_dir / "media.toml"
            atomic_write_text(target, raw_toml, mode=0o644)

            loaded = load_vault_config(target)
            self.assertEqual(loaded.name, "media")
            self.assertEqual(loaded.pool, "")
            self.assertEqual(len(loaded.disks), 2)
            self.assertEqual(loaded.effective_min_free_bytes, 100 * GIB)
            self.assertEqual(loaded.colocate.rules, (("tv", 2), ("movies", 1), ("scratch", 0)))
            self.assertEqual(loaded.rebalance.parallel, 4)
            self.assertEqual(loaded.rebalance.log_quiet_after_seconds, 300)
            self.assertEqual(loaded.resolved_staging[0].ttl_seconds, 1800)
            self.assertEqual(loaded.resolved_staging[0].min_free_bytes, 50 * GIB)
            self.assertEqual(loaded.resolved_staging[0].high_water_pct, 80)
            self.assertEqual(loaded.resolved_staging[0].low_water_pct, 60)
            self.assertEqual(loaded.resolved_mirrors[0].mode, MirrorMode.MIRROR)

            updated = update_vault_config(
                "media",
                {"storage": {"min_free_gib": 250}, "rebalance": {"enabled": False}},
                conf_dir=conf_dir,
            )
            self.assertEqual(updated.storage.min_free_gib, 250)
            self.assertFalse(updated.rebalance.enabled)
            self.assertEqual(updated.effective_min_free_bytes, 250 * GIB)
            reparsed = tomllib.loads((conf_dir / "media.toml").read_text(encoding="utf-8"))
            self.assertEqual(reparsed["extensions"]["custom"]["owner"], "ops")
            self.assertEqual(reparsed["extensions"]["custom"]["tags"], ["a", "b"])

    def test_pooled_vault_inherits_pool_omits_disks_and_lists_siblings(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool_dir = tmp / "pools.d"
            conf_dir = tmp / "vaults.d"
            pool = _make_sample_pool(tmp, name="mainpool")
            save_pool_config(pool, pool_dir=pool_dir)

            v1 = VaultConfig(
                name="movies",
                pool="mainpool",
                mount=str(tmp / "mnt" / "movies"),
                branch_subdir="movies",
                user="alice",
                group="users",
                rebalance=RebalanceConfig(priority=30),
            )
            v2 = VaultConfig(
                name="music",
                pool="mainpool",
                mount=str(tmp / "mnt" / "music"),
                branch_subdir="music",
                user="alice",
                group="users",
                rebalance=RebalanceConfig(priority=70),
            )
            p1 = save_vault_config(v1, conf_dir=conf_dir)
            save_vault_config(v2, conf_dir=conf_dir)

            toml_doc = tomllib.loads(p1.read_text(encoding="utf-8"))
            self.assertNotIn("disks", toml_doc)
            self.assertNotIn("disk_mount_base", toml_doc)

            loaded = load_vault_config("movies", conf_dir=conf_dir, pool_dir=pool_dir)
            self.assertIsNotNone(loaded.pool_config)
            self.assertEqual(loaded.disk_mount_base, str(tmp / "disks"))
            self.assertEqual(len(loaded.disks), 2)
            self.assertEqual(loaded.disks[1].state, DiskState.CORDONED)
            self.assertEqual(vaults_in_pool("mainpool", conf_dir=conf_dir), ["movies", "music"])
            self.assertEqual(list_vaults(conf_dir=conf_dir), ["movies", "music"])

            with patch.dict(os.environ, {"PELAGO_CONF": str(p1), "PELAGO_POOL_DIR": str(pool_dir)}):
                from_env = load_vault_config()
                self.assertEqual(from_env.name, "movies")

    def test_list_presets_and_merge_stage_spec(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            share_dir = tmp / "share"
            (share_dir / "presets").mkdir(parents=True)
            (share_dir / "presets" / "chia.toml").write_text("# preset\n", encoding="utf-8")
            (share_dir / "presets" / "media.toml").write_text("# preset\n", encoding="utf-8")
            (share_dir / "presets" / "ignored.conf").write_text("# ignored\n", encoding="utf-8")
            self.assertEqual(list_presets(share_dir=share_dir), ["chia", "media"])

            base = merge_stage_spec(
                str(tmp / "fast"),
                ttl="6h",
                min_free="40G",
                high_water_pct=85,
                low_water_pct=70,
                scope="pool",
            )
            merged = merge_stage_spec(str(tmp / "fast"), existing=base, ttl="2h", scope="vault")
            self.assertEqual(merged.ttl_seconds, 7200)
            self.assertEqual(merged.min_free_bytes, 40 * GIB)
            self.assertEqual(merged.high_water_pct, 85)
            self.assertEqual(merged.low_water_pct, 70)
            self.assertEqual(merged.scope, "vault")


class TestThreeTierPrecedenceAndMirrors(unittest.TestCase):
    def test_three_tier_staging_precedence_and_low_water_clamp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool = PoolConfig(
                name="p1",
                disk_mount_base=str(tmp / "disks"),
                disk_label_prefix="pelago-p1-",
                disks=(DiskSpec(slot="d01", device="/dev/sda1"),),
                staging=(
                    StageSpec(
                        path=str(tmp / "poolstage"),
                        ttl_seconds=12 * 3600,
                        ttl_raw="12h",
                        min_free_bytes=30 * GIB,
                        min_free_raw="30G",
                        high_water_pct=82,
                        low_water_pct=72,
                        backfill_age_seconds=7200,
                        backfill_age_raw="2h",
                        backfill_max_pct=35,
                        scope="pool",
                    ),
                ),
            )
            vault = VaultConfig(
                name="v1",
                pool="p1",
                mount=str(tmp / "mnt" / "v1"),
                branch_subdir="v1",
                staging=StagingConfig(
                    high_water_pct=75,
                    high_water_explicit=False,
                    low_water_pct=60,
                    low_water_explicit=True,
                    backfill_max_pct=55,
                    backfill_max_pct_explicit=True,
                ),
            )
            res = resolve_vault_config(vault, pool, check_siblings=False)
            self.assertEqual(len(res.resolved_staging), 1)
            st = res.resolved_staging[0]
            self.assertEqual(st.scope, "pool")
            self.assertEqual(st.root_path, str(tmp / "poolstage"))
            self.assertEqual(st.path, str(tmp / "poolstage" / "v1"))
            self.assertEqual(st.ttl_seconds, 12 * 3600)
            self.assertEqual(st.min_free_bytes, 30 * GIB)
            self.assertEqual(st.high_water_pct, 82)
            self.assertEqual(st.low_water_pct, 60)
            self.assertEqual(st.backfill_age_seconds, 7200)
            self.assertEqual(st.backfill_max_pct, 55)

            # Implicit low_water_pct clamps down to high_water_pct when high < default 65
            vault_clamp = VaultConfig(
                name="v2",
                pool="p1",
                mount=str(tmp / "mnt" / "v2"),
                branch_subdir="v2",
                staging=StagingConfig(
                    high_water_pct=50,
                    high_water_explicit=True,
                    low_water_pct=65,
                    low_water_explicit=False,
                ),
            )
            res_clamp = resolve_vault_config(vault_clamp, pool, check_siblings=False)
            self.assertEqual(res_clamp.resolved_staging[0].high_water_pct, 50)
            self.assertEqual(res_clamp.resolved_staging[0].low_water_pct, 50)

            pool_hi_40 = replace(
                pool,
                staging=(
                    StageSpec(
                        path=str(tmp / "poolstage"),
                        ttl_seconds=3600,
                        high_water_pct=40,
                        low_water_pct=40,
                        scope="pool",
                    ),
                ),
            )
            vault_imp = VaultConfig(
                name="v3",
                pool="p1",
                mount=str(tmp / "mnt" / "v3"),
                branch_subdir="v3",
                staging=StagingConfig(high_water_pct=75, low_water_pct=65),
            )
            res_imp = resolve_vault_config(vault_imp, pool_hi_40, check_siblings=False)
            self.assertEqual(res_imp.resolved_staging[0].high_water_pct, 40)
            self.assertEqual(res_imp.resolved_staging[0].low_water_pct, 40)

    def test_replication_staging_auto_gating_and_mirror_override(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool = _make_sample_pool(tmp, name="p1")
            v_rep2_auto = VaultConfig(
                name="v_rep",
                pool="p1",
                mount=str(tmp / "mnt" / "v_rep"),
                branch_subdir="v_rep",
                storage=StorageConfig(replication=2),
                staging=StagingConfig(use_pool_staging=TriState.AUTO),
                mirrors=MirrorsConfig(use_pool_mirror=TriState.AUTO),
            )
            res_auto = resolve_vault_config(v_rep2_auto, pool, check_siblings=False)
            self.assertEqual(res_auto.resolved_staging, ())
            self.assertEqual(len(res_auto.resolved_mirrors), 1)
            self.assertEqual(res_auto.resolved_mirrors[0].path, str(tmp / "pool-mirror" / "v_rep"))
            self.assertEqual(res_auto.resolved_mirrors[0].scope, "pool")

            # Vault explicit mirror at same target path overrides pool mirror
            v_override = VaultConfig(
                name="v_ovr",
                pool="p1",
                mount=str(tmp / "mnt" / "v_ovr"),
                branch_subdir="v_ovr",
                mirrors=MirrorsConfig(
                    use_pool_mirror=TriState.TRUE,
                    paths=(
                        MirrorSpec(
                            path=str(tmp / "pool-mirror" / "v_ovr"),
                            mode=MirrorMode.MIRROR,
                            stale_after_seconds=600,
                            scope="vault",
                        ),
                    ),
                ),
            )
            res_ovr = resolve_vault_config(v_override, pool, check_siblings=False)
            self.assertEqual(len(res_ovr.resolved_mirrors), 1)
            self.assertEqual(res_ovr.resolved_mirrors[0].scope, "vault")
            self.assertEqual(res_ovr.resolved_mirrors[0].stale_after_seconds, 600)

            v_nomir = VaultConfig(
                name="v_nm",
                pool="p1",
                mount=str(tmp / "mnt" / "v_nm"),
                branch_subdir="v_nm",
                mirrors=MirrorsConfig(use_pool_mirror=TriState.FALSE),
            )
            res_nm = resolve_vault_config(v_nomir, pool, check_siblings=False)
            self.assertEqual(res_nm.resolved_mirrors, ())


class TestConfigValidation(unittest.TestCase):
    def test_name_and_branch_subdir_and_sibling_uniqueness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            with self.assertRaises(ConfigError):
                validate_pool_config(
                    PoolConfig(
                        name="Bad Name",
                        disk_mount_base=str(tmp / "d"),
                        disk_label_prefix="pelago-",
                    )
                )
            with self.assertRaises(ConfigError):
                validate_pool_config(
                    PoolConfig(
                        name="../etc",
                        disk_mount_base=str(tmp / "d"),
                        disk_label_prefix="pelago-",
                    )
                )

            pool_dir = tmp / "pools.d"
            conf_dir = tmp / "vaults.d"
            save_pool_config(_make_sample_pool(tmp, "p1"), pool_dir=pool_dir)
            save_vault_config(
                VaultConfig(
                    name="v1",
                    pool="p1",
                    mount=str(tmp / "mnt" / "v1"),
                    branch_subdir="shared",
                ),
                conf_dir=conf_dir,
            )
            with self.assertRaises(ConfigError):
                save_vault_config(
                    VaultConfig(
                        name="v2",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v2"),
                        branch_subdir="shared",
                    ),
                    conf_dir=conf_dir,
                )
            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v2",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v2"),
                        branch_subdir="shared",
                    ),
                    load_pool_config("p1", pool_dir=pool_dir),
                    conf_dir=conf_dir,
                    check_siblings=True,
                )

    def test_pooled_vs_standalone_disk_rules_and_replication(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            # Standalone duplicate disk slots fail validation; 0-disk draft allowed
            validate_vault_config(
                VaultConfig(name="v0", mount=str(tmp / "mnt" / "v0")),
                check_siblings=False,
                require_pool_config=False,
            )
            with self.assertRaises(ConfigError):
                validate_vault_config(
                    VaultConfig(
                        name="vdup",
                        mount=str(tmp / "mnt" / "vdup"),
                        disks=(
                            DiskSpec(slot="d01", device="/dev/sda1"),
                            DiskSpec(slot="d01", device="/dev/sdb1"),
                        ),
                    ),
                    check_siblings=False,
                    require_pool_config=False,
                )

            # Pooled vault defining disks or disk_mount_base rejected
            pool = _make_sample_pool(tmp, "p1")
            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        disks=(DiskSpec(slot="d01", device="/dev/sda1"),),
                    ),
                    pool,
                    check_siblings=False,
                )
            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        disk_mount_base=str(tmp / "custom"),
                    ),
                    pool,
                    check_siblings=False,
                )
            # Replication bounds: -1, 0, >=1 valid; -2 invalid
            for valid_rep in (-1, 0, 1, 3):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        storage=StorageConfig(replication=valid_rep),
                    ),
                    pool,
                    check_siblings=False,
                )
            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        storage=StorageConfig(replication=-2),
                    ),
                    pool,
                    check_siblings=False,
                )

    def test_colocate_rules_parallel_watermarks_and_path_collisions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool = _make_sample_pool(tmp, "p1")
            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        colocate=ColocateConfig(rules=(("tv/shows", 1),)),
                    ),
                    pool,
                    check_siblings=False,
                )
            res0 = resolve_vault_config(
                VaultConfig(
                    name="v1",
                    pool="p1",
                    mount=str(tmp / "mnt" / "v1"),
                    colocate=ColocateConfig(rules=(("tv/shows", 0),)),
                ),
                pool,
                check_siblings=False,
            )
            self.assertEqual(res0.colocate.rules, (("tv/shows", 0),))

            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        colocate=ColocateConfig(rules=(("tv", 1), ("tv/", 2))),
                    ),
                    pool,
                    check_siblings=False,
                )

            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        rebalance=RebalanceConfig(parallel=33),
                    ),
                    pool,
                    check_siblings=False,
                )

            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        staging=StagingConfig(
                            high_water_pct=60,
                            high_water_explicit=True,
                            low_water_pct=70,
                            low_water_explicit=True,
                        ),
                    ),
                    pool,
                    check_siblings=False,
                )

            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "disks" / "sub"),
                    ),
                    pool,
                    check_siblings=False,
                )

            with self.assertRaises(ConfigError):
                resolve_vault_config(
                    VaultConfig(
                        name="v1",
                        pool="p1",
                        mount=str(tmp / "mnt" / "v1"),
                        branch_subdir="v1",
                        mirrors=MirrorsConfig(seeds=(SeedSpec(path=str(tmp / "nvme-stage" / "v1")),)),
                    ),
                    pool,
                    check_siblings=False,
                )

            with self.assertRaises(ConfigError):
                validate_pool_config(
                    PoolConfig(
                        name="badpool",
                        disk_mount_base=str(tmp / "disks"),
                        disk_label_prefix="pelago-bad-",
                        staging=(StageSpec(path=str(tmp / "shared"), ttl_seconds=3600),),
                        mirrors=(MirrorSpec(path=str(tmp / "shared" / "mir")),),
                    )
                )


class TestMergerfsOptionsAndCreatePolicy(unittest.TestCase):
    def test_create_policy_across_strategies_colocate_and_staging(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            base_kw = {
                "name": "v1",
                "mount": str(tmp / "mnt" / "v1"),
                "disks": (DiskSpec(slot="d01", device="/dev/sda1"),),
            }
            cases = [
                (BalanceStrategy.EQUAL_FREE, 0, "mfs"),
                (BalanceStrategy.EQUAL_FREE, 2, "mspmfs"),
                (BalanceStrategy.EQUAL_USED_PCT, 0, "pfrd"),
                (BalanceStrategy.EQUAL_USED_PCT, 1, "msppfrd"),
                (BalanceStrategy.EQUAL_USED, 0, "lus"),
                (BalanceStrategy.EQUAL_USED, 2, "msplus"),
                (BalanceStrategy.PACK, 0, "lfs"),
                (BalanceStrategy.PACK, 1, "msplfs"),
            ]
            for strat, depth, expected in cases:
                v = VaultConfig(
                    **base_kw,  # type: ignore[arg-type]
                    storage=StorageConfig(balance_strategy=strat, min_free_gib=100),
                    colocate=ColocateConfig(depth=depth),
                )
                self.assertEqual(derive_create_policy(v, staging_active=False), expected)
                self.assertEqual(derive_create_policy(v, staging_active=True), "ff")

            v_std = VaultConfig(**base_kw, colocate=ColocateConfig(depth=0))  # type: ignore[arg-type]
            self.assertEqual(
                derive_create_policy(v_std, staging_active=True, staging_write_gate_mode="NC"),
                "mfs",
            )

    def test_build_mergerfs_options(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            vault = resolve_vault_config(
                VaultConfig(
                    name="media",
                    mount=str(tmp / "mnt" / "media"),
                    disks=(DiskSpec(slot="d01", device="/dev/sda1"),),
                    colocate=ColocateConfig(depth=0),
                    storage=StorageConfig(
                        balance_strategy=BalanceStrategy.EQUAL_FREE,
                        cache_mode=CacheMode.PARTIAL,
                        drop_cache_on_close=True,
                        min_free_gib=120,
                        extra_mount_options="allow_other,fsname=custom-@VAULT_NAME@",
                    ),
                ),
                check_siblings=False,
                require_pool_config=False,
            )
            opts = build_mergerfs_options(vault, staging_active=False)
            self.assertIn("cache.files=partial", opts)
            self.assertIn("dropcacheonclose=true", opts)
            self.assertIn("category.create=mfs", opts)
            self.assertIn("ignorepponrename=true", opts)
            self.assertIn("minfreespace=120G", opts)
            self.assertIn("moveonenospc=true", opts)
            self.assertIn("parallel-direct-writes=true", opts)
            self.assertIn("fsname=pelago-media", opts)
            self.assertIn("allow_other,fsname=custom-media", opts)

            v2 = replace(
                vault,
                storage=replace(vault.storage, drop_cache_on_close=False, extra_mount_options=""),
            )
            opts2 = build_mergerfs_options(v2, staging_active=True)
            self.assertIn("dropcacheonclose=false", opts2)
            self.assertIn("category.create=ff", opts2)


class TestVaultEdgeCasesAndAudits(unittest.TestCase):
    def test_audit_regressions_branch_subdir_and_clamped_low_water(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pool_dir = tmp / "pools.d"
            conf_dir = tmp / "vaults.d"
            pool = _make_sample_pool(tmp, "p1")
            save_pool_config(pool, pool_dir=pool_dir)

            # Multi-segment and dotted branch_subdir supported in TOML
            for sub in ("team/media", "v1.data"):
                vc = VaultConfig(
                    name=f"v_{sub.replace('/', '_').replace('.', '_')}",
                    pool="p1",
                    mount=str(tmp / "mnt" / sub),
                    branch_subdir=sub,
                )
                p = save_vault_config(vc, conf_dir=conf_dir)
                loaded = load_vault_config(p, pool_dir=pool_dir)
                self.assertEqual(loaded.branch_subdir, sub)

            # Sibling with branch_subdir="" defaults to "data" and collides with another "data" vault
            (conf_dir / "v_empty_sub.toml").write_text(
                f'name = "v_empty_sub"\npool = "p1"\nmount = "{tmp}/mnt/es"\nbranch_subdir = ""\n',
                encoding="utf-8",
            )
            with self.assertRaises(ConfigError):
                save_vault_config(
                    VaultConfig(
                        name="v_data_dup",
                        pool="p1",
                        mount=str(tmp / "mnt" / "dup"),
                        branch_subdir="data",
                    ),
                    conf_dir=conf_dir,
                )

            # Implicit low_water_pct clamped <= high_water_pct stays non-sticky across save/reload/update
            (conf_dir / "v_clamp.toml").write_text(
                f'name = "v_clamp"\npool = "p1"\nmount = "{tmp}/mnt/clamp"\n'
                'branch_subdir = "clamp"\n[staging]\nhigh_water_pct = 50\n',
                encoding="utf-8",
            )
            loaded_clamp = load_vault_config("v_clamp", conf_dir=conf_dir, pool_dir=pool_dir)
            self.assertFalse(loaded_clamp.staging.low_water_explicit)
            self.assertEqual(loaded_clamp.resolved_staging[0].low_water_pct, 50)

            save_vault_config(loaded_clamp, conf_dir=conf_dir)
            reloaded = load_vault_config("v_clamp", conf_dir=conf_dir, pool_dir=pool_dir)
            self.assertFalse(reloaded.staging.low_water_explicit)

            updated = update_vault_config(
                "v_clamp",
                {"staging": {"high_water_pct": 40}},
                conf_dir=conf_dir,
                pool_dir=pool_dir,
            )
            self.assertFalse(updated.staging.low_water_explicit)
            self.assertEqual(updated.resolved_staging[0].high_water_pct, 40)
            self.assertEqual(updated.resolved_staging[0].low_water_pct, 40)


class TestIntegrityConfigAndPresets(unittest.TestCase):
    def test_integrity_defaults_backward_compat_and_properties(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            conf_dir = tmp / "vaults.d"
            conf_dir.mkdir()
            legacy_toml = conf_dir / "legacy.toml"
            legacy_toml.write_text(
                f'name = "legacy"\nmount = "{tmp}/mnt/legacy"\n'
                "[storage]\nreplication = 1\n",
                encoding="utf-8",
            )
            loaded = load_vault_config(legacy_toml)
            self.assertEqual(loaded.integrity.enabled, TriState.AUTO)
            self.assertEqual(loaded.integrity.verify_deadline_seconds, 30 * 86400)
            self.assertEqual(loaded.integrity.verify_deadline_raw, "30d")
            self.assertEqual(loaded.integrity.full_scan_interval_seconds, 86400)
            self.assertEqual(loaded.integrity.full_scan_interval_raw, "24h")
            self.assertEqual(loaded.integrity.budget_seconds, 30)
            self.assertEqual(loaded.integrity.budget_bytes, 0)
            self.assertEqual(loaded.integrity.budget_bytes_raw, "0")
            self.assertTrue(loaded.integrity.auto_repair)
            self.assertTrue(loaded.integrity.io_yield_busy)
            self.assertTrue(loaded.integrity_active)
            self.assertTrue(loaded.dir_cache_active)

            v_reap_auto = VaultConfig(
                name="plots",
                mount=str(tmp / "mnt" / "plots"),
                storage=StorageConfig(replication=-1),
            )
            self.assertFalse(v_reap_auto.integrity_active)
            self.assertFalse(v_reap_auto.dir_cache_active)

            v_reap_on = replace(
                v_reap_auto, integrity=IntegrityConfig(enabled=TriState.TRUE)
            )
            self.assertTrue(v_reap_on.integrity_active)
            self.assertFalse(v_reap_on.dir_cache_active)

            v_zero_rep = VaultConfig(
                name="zero",
                mount=str(tmp / "mnt" / "zero"),
                storage=StorageConfig(replication=0),
            )
            self.assertTrue(v_zero_rep.integrity_active)
            self.assertFalse(v_zero_rep.dir_cache_active)

            v_rep1_off = VaultConfig(
                name="off",
                mount=str(tmp / "mnt" / "off"),
                storage=StorageConfig(replication=1),
                integrity=IntegrityConfig(enabled=TriState.FALSE),
            )
            self.assertFalse(v_rep1_off.integrity_active)
            self.assertTrue(v_rep1_off.dir_cache_active)

    def test_integrity_roundtrip_update_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            conf_dir = tmp / "vaults.d"
            vault = VaultConfig(
                name="images",
                mount=str(tmp / "mnt" / "images"),
                storage=StorageConfig(replication=2),
                integrity=IntegrityConfig(
                    enabled=TriState.TRUE,
                    verify_deadline_seconds=14 * 86400,
                    verify_deadline_raw="14d",
                    full_scan_interval_seconds=12 * 3600,
                    full_scan_interval_raw="12h",
                    budget_seconds=45,
                    budget_bytes=512 * MIB,
                    budget_bytes_raw="512M",
                    auto_repair=False,
                    io_yield_busy=False,
                ),
            )
            saved = save_vault_config(vault, conf_dir=conf_dir)
            doc = tomllib.loads(saved.read_text(encoding="utf-8"))
            self.assertIs(doc["integrity"]["enabled"], True)
            self.assertEqual(doc["integrity"]["verify_deadline"], "14d")
            self.assertEqual(doc["integrity"]["full_scan_interval"], "12h")
            self.assertEqual(doc["integrity"]["budget_seconds"], 45)
            self.assertEqual(doc["integrity"]["budget_bytes"], "512M")
            self.assertIs(doc["integrity"]["auto_repair"], False)
            self.assertIs(doc["integrity"]["io_yield_busy"], False)

            reloaded = load_vault_config(saved)
            self.assertEqual(reloaded.integrity, vault.integrity)

            # Unlimited budget_bytes = "0", manual deadline = "0", enabled = "auto" / false
            updated = update_vault_config(
                "images",
                {
                    "integrity": {
                        "enabled": "auto",
                        "verify_deadline": "0",
                        "full_scan_interval": 0,
                        "budget_bytes": "0",
                    }
                },
                conf_dir=conf_dir,
            )
            self.assertEqual(updated.integrity.enabled, TriState.AUTO)
            self.assertEqual(updated.integrity.verify_deadline_seconds, 0)
            self.assertEqual(updated.integrity.full_scan_interval_seconds, 0)
            self.assertEqual(updated.integrity.budget_bytes, 0)
            self.assertEqual(updated.integrity.budget_bytes_raw, "0")

            # Raw string fallback when seconds changed directly in Python
            py_modified = replace(
                vault,
                integrity=IntegrityConfig(
                    enabled=TriState.FALSE,
                    verify_deadline_seconds=7 * 86400,
                    budget_bytes=2 * GIB,
                ),
            )
            rendered = render_vault_toml(py_modified)
            reparsed = tomllib.loads(rendered)
            self.assertIs(reparsed["integrity"]["enabled"], False)
            self.assertEqual(reparsed["integrity"]["verify_deadline"], "7d")
            self.assertEqual(reparsed["integrity"]["budget_bytes"], "2G")

            # Invalid configurations raise ConfigError
            bad_snippets = [
                'integrity = "not-a-table"\n',
                '[integrity]\nenabled = "maybe"\n',
                '[integrity]\nverify_deadline = "bogus"\n',
                '[integrity]\nverify_deadline = ""\n',
                '[integrity]\nfull_scan_interval = -1\n',
                "[integrity]\nbudget_seconds = 0\n",
                "[integrity]\nbudget_seconds = true\n",
                '[integrity]\nbudget_bytes = "-5M"\n',
                "[integrity]\nbudget_bytes = -1\n",
                "[integrity]\nbudget_bytes = false\n",
                '[integrity]\nauto_repair = "yes"\n',
                '[integrity]\nio_yield_busy = "no"\n',
            ]
            bad_path = conf_dir / "bad.toml"
            for snippet in bad_snippets:
                bad_path.write_text(
                    f'name = "bad"\nmount = "{tmp}/mnt/bad"\n{snippet}',
                    encoding="utf-8",
                )
                with self.subTest(snippet=snippet), self.assertRaises(ConfigError):
                    load_vault_config(bad_path)

            with self.assertRaises(ConfigError):
                validate_vault_config(
                    VaultConfig(
                        name="bad_py",
                        mount=str(tmp / "mnt" / "bad_py"),
                        integrity=IntegrityConfig(budget_seconds=0),
                    ),
                    check_siblings=False,
                    require_pool_config=False,
                )

    def test_shipped_presets_include_expected_integrity_blocks(self) -> None:
        presets_dir = Path(__file__).resolve().parent.parent.parent / "share" / "presets"
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            for name in ("general", "media", "largefile"):
                raw = (presets_dir / f"{name}.toml").read_text(encoding="utf-8")
                rendered = (
                    raw.replace("@VAULT_NAME@", name)
                    .replace("@VAULT_MOUNT@", str(tmp / "mnt" / name))
                    .replace("@VAULT_USER@", "root")
                    .replace("@VAULT_GROUP@", "root")
                    .replace("@DISK_MOUNT_BASE@", str(tmp / "disks" / name))
                )
                p = tmp / f"{name}.toml"
                p.write_text(rendered, encoding="utf-8")
                cfg = load_vault_config(p)
                self.assertEqual(cfg.integrity.enabled, TriState.TRUE)
                self.assertEqual(cfg.integrity.verify_deadline_seconds, 30 * 86400)
                self.assertEqual(cfg.integrity.verify_deadline_raw, "30d")
                self.assertEqual(cfg.integrity.full_scan_interval_seconds, 86400)
                self.assertEqual(cfg.integrity.full_scan_interval_raw, "24h")
                self.assertEqual(cfg.integrity.budget_seconds, 30)
                self.assertEqual(cfg.integrity.budget_bytes, 0)
                self.assertEqual(cfg.integrity.budget_bytes_raw, "0")
                self.assertTrue(cfg.integrity.auto_repair)
                self.assertTrue(cfg.integrity.io_yield_busy)
                self.assertTrue(cfg.integrity_active)
                self.assertTrue(cfg.dir_cache_active)

            chia_raw = (presets_dir / "chia-plots.toml").read_text(encoding="utf-8")
            chia_rendered = (
                chia_raw.replace("@VAULT_NAME@", "plots")
                .replace("@VAULT_MOUNT@", str(tmp / "mnt" / "plots"))
                .replace("@VAULT_USER@", "root")
                .replace("@VAULT_GROUP@", "root")
                .replace("@DISK_MOUNT_BASE@", str(tmp / "disks" / "plots"))
            )
            chia_p = tmp / "chia-plots.toml"
            chia_p.write_text(chia_rendered, encoding="utf-8")
            chia_cfg = load_vault_config(chia_p)
            self.assertEqual(chia_cfg.integrity.enabled, TriState.FALSE)
            self.assertFalse(chia_cfg.integrity_active)
            self.assertFalse(chia_cfg.dir_cache_active)


class TestDiskFilesystemAndUnmanagedDisks(unittest.TestCase):
    def test_xfs_mkfs_args_isolation_and_round_trip(self) -> None:
        self.assertEqual(
            resolve_disk_mkfs_args(
                DiskFilesystem.EXT4, mkfs_args=(), ext4_mkfs_args=("-m", "0", "-T", "largefile4")
            ),
            ("-m", "0", "-T", "largefile4"),
        )
        self.assertEqual(
            resolve_disk_mkfs_args(
                DiskFilesystem.XFS, mkfs_args=(), ext4_mkfs_args=("-m", "0", "-T", "largefile4")
            ),
            (),
        )
        self.assertEqual(
            resolve_disk_mkfs_args(
                DiskFilesystem.XFS, mkfs_args=("-m", "crc=1"), ext4_mkfs_args=("-m", "0")
            ),
            ("-m", "crc=1"),
        )

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pdir = tmp / "pools"
            cdir = tmp / "vaults"
            pdir.mkdir()
            cdir.mkdir()
            p_path = pdir / "xpool.toml"
            p_path.write_text(
                f'name = "xpool"\n'
                f'disk_mount_base = "{tmp}/xpool-disks"\n'
                f'disk_label_prefix = "pelago-xpool-"\n'
                f'filesystem = "xfs"\n'
                f'mkfs_args = ["-m", "crc=1"]\n\n'
                f'[[disks]]\nslot = "01"\ndevice = "/dev/disk/by-id/ata-X1"\nstate = "normal"\n',
                encoding="utf-8",
            )
            pcfg = load_pool_config("xpool", pool_dir=pdir)
            self.assertEqual(pcfg.filesystem, DiskFilesystem.XFS)
            self.assertEqual(pcfg.mkfs_args, ("-m", "crc=1"))
            rendered_p = render_pool_toml(pcfg)
            self.assertIn('filesystem = "xfs"', rendered_p)
            self.assertIn('mkfs_args = ["-m", "crc=1"]', rendered_p)
            self.assertNotIn("ext4_mkfs_args", rendered_p)

            # Pooled vault inherits filesystem & mkfs_args and rejects overrides
            v_path = cdir / "media.toml"
            v_path.write_text(
                f'name = "media"\npool = "xpool"\nmount = "{tmp}/mnt/media"\n',
                encoding="utf-8",
            )
            vcfg = load_vault_config("media", conf_dir=cdir, pool_dir=pdir)
            self.assertEqual(vcfg.filesystem, DiskFilesystem.XFS)
            self.assertEqual(vcfg.mkfs_args, ("-m", "crc=1"))

            for bad_key in ('filesystem = "ext4"', 'mkfs_args = ["-f"]', 'ext4_mkfs_args = ["-m", "0"]'):
                bad_v = cdir / "badv.toml"
                bad_v.write_text(
                    f'name = "badv"\npool = "xpool"\nmount = "{tmp}/mnt/badv"\n{bad_key}\n',
                    encoding="utf-8",
                )
                with self.subTest(bad_key=bad_key), self.assertRaises(ConfigError):
                    load_vault_config("badv", conf_dir=cdir, pool_dir=pdir)

    def test_unmanaged_and_mixed_per_disk_filesystem_validation_and_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            pdir = tmp / "pools"
            cdir = tmp / "vaults"
            pdir.mkdir()
            cdir.mkdir()
            p_path = pdir / "mix.toml"
            p_path.write_text(
                f'name = "mix"\n'
                f'disk_mount_base = "{tmp}/mix-disks"\n'
                f'disk_label_prefix = "pelago-mix-"\n\n'
                f'[[disks]]\nslot = "01"\ndevice = "/dev/disk/by-id/ata-1"\nfilesystem = "xfs"\nstate = "normal"\n\n'
                f'[[disks]]\nslot = "02"\nmanaged = false\nmount_path = "{tmp}/external/btrfs1"\nstate = "normal"\n\n'
                f'[[disks]]\nslot = "03"\nmanaged = false\nstate = "normal"\n',
                encoding="utf-8",
            )
            pcfg = load_pool_config("mix", pool_dir=pdir)
            self.assertEqual(pcfg.filesystem, DiskFilesystem.EXT4)
            self.assertEqual(resolve_disk_filesystem(pcfg.disks[0], pcfg.filesystem), DiskFilesystem.XFS)
            self.assertEqual(resolve_disk_mount_path(pcfg.disks[0], pcfg.disk_mount_base), f"{tmp}/mix-disks/disk01")
            self.assertFalse(pcfg.disks[1].managed)
            self.assertEqual(resolve_disk_mount_path(pcfg.disks[1], pcfg.disk_mount_base), f"{tmp}/external/btrfs1")
            self.assertEqual(resolve_disk_mount_path(pcfg.disks[2], pcfg.disk_mount_base), f"{tmp}/mix-disks/disk03")
            rendered = render_pool_toml(pcfg)
            self.assertIn("managed = false", rendered)
            self.assertIn(f'mount_path = "{tmp}/external/btrfs1"', rendered)
            self.assertIn('filesystem = "xfs"', rendered)
            save_pool_config(pcfg, path=p_path)
            self.assertEqual(load_pool_config("mix", pool_dir=pdir).disks, pcfg.disks)

            # Invalid combinations
            bad_pools = [
                '[[disks]]\nslot = "01"\ndevice = "/dev/sda"\nmount_path = "/mnt/x"\n',
                '[[disks]]\nslot = "01"\nmanaged = false\nfilesystem = "xfs"\n',
                '[[disks]]\nslot = "01"\nmanaged = false\nmount_path = "/"\n',
                '[[disks]]\nslot = "01"\ndevice = "/dev/sda"\nfilesystem = "btrfs"\n',
                f'[[disks]]\nslot = "01"\ndevice = "/dev/sda"\n[[disks]]\nslot = "02"\nmanaged = false\nmount_path = "{tmp}/bad-disks/disk01"\n',
            ]
            for idx, snippet in enumerate(bad_pools):
                bad_p = pdir / f"bad{idx}.toml"
                bad_p.write_text(
                    f'name = "bad{idx}"\ndisk_mount_base = "{tmp}/bad-disks"\ndisk_label_prefix = "pelago-"\n{snippet}',
                    encoding="utf-8",
                )
                with self.subTest(idx=idx), self.assertRaises(ConfigError):
                    load_pool_config(f"bad{idx}", pool_dir=pdir)

            # Collision between unmanaged disk mount_path and vault mount / staging / mirror / seed
            bad_v = cdir / "vcol.toml"
            for bad_field in (
                f'mount = "{tmp}/external/btrfs1"',
                f'mount = "{tmp}/mnt/vcol"\n[staging]\npaths = [{{ path = "{tmp}/external/btrfs1/sub" }}]',
                f'mount = "{tmp}/mnt/vcol"\n[mirrors]\nseeds = ["{tmp}/external/btrfs1/seed"]',
                f'mount = "{tmp}/mnt/vcol"\n[mirrors]\npaths = [{{ path = "{tmp}/external/btrfs1/mir" }}]',
            ):
                bad_v.write_text(f'name = "vcol"\npool = "mix"\n{bad_field}\n', encoding="utf-8")
                with self.subTest(bad_field=bad_field), self.assertRaises(ConfigError):
                    load_vault_config("vcol", conf_dir=cdir, pool_dir=pdir)


if __name__ == "__main__":
    unittest.main()
