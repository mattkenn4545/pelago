"""Unit tests for pelago.state_db."""

from __future__ import annotations

import os
import sqlite3
import stat
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from pelago.models import ActiveTransfer, ReapEvent, TransferKind
from pelago.state_db import (
    CatalogEntry,
    LogSilenceState,
    MirrorStateRecord,
    PoolStateDB,
    VaultStateDB,
    catalog_entry_matches,
    decode_fs_text,
    encode_fs_text,
    list_staged_relpaths_across_pool,
)


class TestSurrogateEscapeCodec(unittest.TestCase):
    def test_utf8_passthrough_and_non_utf8_roundtrip(self) -> None:
        clean = "movies/2024/Film Title (4K).mkv"
        self.assertEqual(encode_fs_text(clean), clean)
        self.assertEqual(decode_fs_text(clean), clean)

        raw_bytes = b"bad_\xff\xfe_name/\x80file.bin"
        surrogate_str = os.fsdecode(raw_bytes)
        encoded = encode_fs_text(surrogate_str)
        self.assertTrue(encoded.startswith("pelago-b64:"))
        decoded = decode_fs_text(encoded)
        self.assertEqual(decoded, surrogate_str)
        self.assertEqual(os.fsencode(decoded), raw_bytes)

        # Literal collision safety for paths beginning with pelago-b64:
        literal = "pelago-b64:not-actually-encoded"
        enc_lit = encode_fs_text(literal)
        self.assertNotEqual(enc_lit, literal)
        self.assertEqual(decode_fs_text(enc_lit), literal)


class TestSQLiteModePermissionsAndReadonly(unittest.TestCase):
    def test_truncate_mode_permissions_and_readonly_access(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            # Missing DB opened readonly returns empty results without creating any file
            with VaultStateDB("missing_vault", state_dir=state_dir, readonly=True) as ro_miss:
                self.assertFalse(ro_miss.exists)
                self.assertEqual(ro_miss.journal_mode, "")
                self.assertEqual(ro_miss.list_catalog_entries(), [])
                self.assertEqual(ro_miss.get_mirror_states(), [])
                self.assertEqual(ro_miss.get_log_silence_states(), [])
                self.assertEqual(ro_miss.get_active_transfers(), [])
                self.assertFalse((state_dir / "vaults" / "missing_vault.db").exists())
                with self.assertRaises(sqlite3.OperationalError):
                    ro_miss.delete_catalog_entry("/mnt/s", "a")

            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as db:
                self.assertTrue(db.exists)
                self.assertEqual(db.journal_mode, "TRUNCATE")
                self.assertEqual(stat.S_IMODE(db.db_path.stat().st_mode), 0o644)
                self.assertFalse((db.db_path.parent / "media.db-wal").exists())
                self.assertFalse((db.db_path.parent / "media.db-shm").exists())

                db.record_verified_replicas(
                    "/mnt/nvme/media",
                    "shows/ep01.mkv",
                    4096,
                    1_700_000_000_123_456_789,
                    ["d01", "d02"],
                )
                db.set_mirror_state(
                    MirrorStateRecord(dest_path="/mnt/backup/media", status="ok", last_ok=1234.0)
                )
                db.set_log_silence(
                    LogSilenceState(channel="reconcile", sig="sig1", tag="mirror", silenced=True)
                )
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id="xfer-1",
                        kind=TransferKind.STAGE_SYNC,
                        vault="media",
                        src_label="stage:nvme",
                        dst_label="d01",
                        unit_type="file",
                        rel_path="shows/ep01.mkv",
                        total_bytes=4096,
                        bytes_done=2048,
                        pid=os.getpid(),
                    )
                )

            with VaultStateDB("media", state_dir=state_dir, readonly=True) as ro_db:
                self.assertTrue(ro_db.exists)
                self.assertEqual(len(ro_db.list_catalog_entries()), 1)
                self.assertEqual(len(ro_db.get_mirror_states()), 1)
                self.assertIsNotNone(ro_db.get_log_silence("reconcile"))
                xfers = ro_db.get_active_transfers()
                self.assertEqual(len(xfers), 1)
                self.assertEqual(xfers[0].bytes_done, 2048)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.upsert_catalog_entry(
                        CatalogEntry(stage_root="/mnt/nvme/media", rel_path="x", size_bytes=1, mtime_ns=1)
                    )


class TestVaultStateOperations(unittest.TestCase):
    def test_staging_catalog_non_utf8_and_catalog_wipe_zero_recopy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            stage_root = "/mnt/nvme/chia"
            bad_rel = os.fsdecode(b"plots/\xff\x81plot-k32.plot")

            with VaultStateDB("chia", state_dir=state_dir, auto_import=False) as db:
                db.upsert_catalog_entries(
                    [
                        CatalogEntry(
                            stage_root=stage_root,
                            rel_path=bad_rel,
                            size_bytes=1024,
                            mtime_ns=1_700_000_000_500_000_000,
                            disks_csv="d01,d02",
                            synced_at=100.0,
                        ),
                        CatalogEntry(
                            stage_root=stage_root,
                            rel_path="plots/ok.plot",
                            size_bytes=2048,
                            mtime_ns=1_700_000_001_000_000_000,
                            disks_csv="d01",
                            synced_at=101.0,
                        ),
                    ]
                )

                got_bad = db.get_catalog_entry(stage_root, bad_rel)
                self.assertIsNotNone(got_bad)
                assert got_bad is not None
                self.assertEqual(os.fsencode(got_bad.rel_path), b"plots/\xff\x81plot-k32.plot")
                self.assertEqual(got_bad.disks, ("d01", "d02"))

                # Simulate catalog wipe -> zero-recopy verification rebuild
                wiped = db.delete_catalog_entries_for_root(stage_root)
                self.assertEqual(wiped, 2)
                self.assertEqual(db.list_catalog_entries(stage_root), [])

                # Verifier confirms replicas on disk and records without copying
                db.record_verified_replicas(
                    stage_root,
                    bad_rel,
                    1024,
                    1_700_000_000_500_000_000,
                    ["d02", "d01", "d02"],
                    blake2b="deadbeef",
                    origin="verify",
                )
                matched = db.verify_catalog_entry_matches(
                    stage_root,
                    bad_rel,
                    1024,
                    1_700_000_000_500_000_000,
                    required_replicas=2,
                )
                self.assertIsNotNone(matched)
                assert matched is not None
                self.assertEqual(matched.disks, ("d02", "d01"))
                self.assertEqual(matched.origin, "verify")

                # Insufficient replicas or mismatched mtime returns None
                self.assertIsNone(
                    db.verify_catalog_entry_matches(
                        stage_root,
                        bad_rel,
                        1024,
                        1_700_000_000_500_000_000,
                        required_replicas=3,
                    )
                )
                self.assertIsNone(
                    db.verify_catalog_entry_matches(
                        stage_root,
                        bad_rel,
                        1024,
                        1_700_000_000_999_999_999,
                        required_replicas=1,
                    )
                )

                pruned = db.prune_missing_catalog_entries(stage_root, set())
                self.assertEqual(pruned, 1)

    def test_cross_vault_pool_staging_queries(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            with VaultStateDB("movies", state_dir=state_dir, auto_import=False) as db1:
                db1.upsert_catalog_entry(
                    CatalogEntry("/mnt/nvme/movies", "a.mkv", 10, 100, disks_csv="d01")
                )
                db1.upsert_catalog_entry(
                    CatalogEntry("/mnt/nvme2/movies", "other.mkv", 10, 100, disks_csv="d01")
                )
            with VaultStateDB("tv", state_dir=state_dir, auto_import=False) as db2:
                db2.upsert_catalog_entry(
                    CatalogEntry("/mnt/nvme/tv", "b.mkv", 20, 200, disks_csv="d02")
                )

            with VaultStateDB("movies", state_dir=state_dir, readonly=True) as ro:
                pooled = ro.list_staged_relpaths_across_pool(
                    ["movies", "tv"], stage_root="/mnt/nvme"
                )
                self.assertEqual([e.rel_path for e in pooled["movies"]], ["a.mkv"])
                self.assertEqual([e.rel_path for e in pooled["tv"]], ["b.mkv"])

                siblings_only = ro.list_staged_relpaths_across_pool(
                    stage_root="/mnt/nvme", include_self=False
                )
                self.assertNotIn("movies", siblings_only)
                self.assertEqual([e.rel_path for e in siblings_only["tv"]], ["b.mkv"])

            all_pooled = list_staged_relpaths_across_pool(stage_root="/mnt/nvme", state_dir=state_dir)
            self.assertEqual(set(all_pooled.keys()), {"movies", "tv"})

    def test_mirror_log_silence_active_transfers_and_thread_safety(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            with VaultStateDB("v1", state_dir=state_dir, auto_import=False) as db:
                # Mirror state
                db.set_mirror_state(MirrorStateRecord("/mnt/m1", status="ok", copied_units=5))
                self.assertEqual(db.get_mirror_state("/mnt/m1").copied_units, 5)  # type: ignore[union-attr]
                self.assertTrue(db.delete_mirror_state("/mnt/m1"))
                self.assertIsNone(db.get_mirror_state("/mnt/m1"))

                # Log silence across two channels
                db.set_log_silence(LogSilenceState("reconcile", "s1", "reconcile", 100.0, True, 3))
                db.set_log_silence(LogSilenceState("busy", "s2", "busy", 200.0, False, 1))
                self.assertEqual(len(db.get_log_silence_states()), 2)
                self.assertTrue(db.clear_log_silence("busy"))
                self.assertIsNone(db.get_log_silence("busy"))

                # Active transfers + stale filtering + cleanup
                now = time.time()
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id="live",
                        kind=TransferKind.EQUALIZE,
                        vault="v1",
                        src_label="d01",
                        dst_label="d02",
                        unit_type="file",
                        rel_path="a.bin",
                        total_bytes=100,
                        bytes_done=10,
                        started_at=now - 10,
                        updated_at=now,
                        pid=os.getpid(),
                    )
                )
                db.update_transfer_progress("live", 50)
                db.upsert_active_transfer(
                    ActiveTransfer(
                        transfer_id="old",
                        kind=TransferKind.EQUALIZE,
                        vault="v1",
                        src_label="d01",
                        dst_label="d02",
                        unit_type="file",
                        rel_path="old.bin",
                        total_bytes=100,
                        bytes_done=0,
                        started_at=now - 9000,
                        updated_at=now - 8000,
                        pid=999_999_991,
                    )
                )
                fresh = db.get_active_transfers(include_stale=False, stale_after_seconds=3600.0)
                self.assertEqual([x.transfer_id for x in fresh], ["live"])
                self.assertEqual(fresh[0].bytes_done, 50)
                removed = db.clear_stale_transfers(max_age_seconds=3600.0, check_dead_pid=True)
                self.assertEqual(removed, 1)
                self.assertTrue(db.delete_active_transfer("live"))

                # Concurrent threaded updates via RLock + BEGIN IMMEDIATE
                def worker(idx: int) -> None:
                    tid = f"t-{idx}"
                    db.upsert_active_transfer(
                        ActiveTransfer(
                            transfer_id=tid,
                            kind=TransferKind.MIGRATE,
                            vault="v1",
                            src_label="ext",
                            dst_label="d01",
                            unit_type="file",
                            rel_path=f"f{idx}.bin",
                            total_bytes=100,
                            bytes_done=0,
                            pid=os.getpid(),
                        )
                    )
                    db.update_transfer_progress(tid, 100)

                with ThreadPoolExecutor(max_workers=6) as pool:
                    futures = [pool.submit(worker, i) for i in range(6)]
                    for fut in futures:
                        fut.result()
                self.assertEqual(len(db.get_active_transfers()), 6)


class TestPoolStateAndLegacyImporter(unittest.TestCase):
    def test_pool_state_db_crud_and_legacy_reap_import(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            state_dir = tmp / "state"
            legacy_dir = tmp / "legacy"
            legacy_dir.mkdir()
            reap_log = legacy_dir / "pool-main-reap.log"
            bad_rel = os.fsdecode(b"movies/\xfelegacy.mkv")
            reap_log.write_text(
                f"2026-01-15 12:30:00\tchia\tmovies\td01\tfile\t{bad_rel}\t1048576\n"
                "1768480210.5\tchia\ttv\td02\tunit\tshows/s01\t2097152\n",
                encoding="utf-8",
                errors="surrogateescape",
            )

            with PoolStateDB("main", state_dir=state_dir, legacy_dir=legacy_dir) as pdb:
                self.assertEqual(pdb.journal_mode, "TRUNCATE")
                self.assertEqual(stat.S_IMODE(pdb.db_path.stat().st_mode), 0o644)
                self.assertTrue(pdb.is_legacy_imported())
                self.assertEqual(pdb.count_reap_events(), 2)
                self.assertEqual(pdb.total_reaped_bytes(), 1048576 + 2097152)

                # Idempotent re-import does not duplicate events
                again = pdb.import_legacy(legacy_dir=legacy_dir)
                self.assertFalse(again.performed)
                self.assertEqual(pdb.count_reap_events(), 2)

                pdb.record_reap(
                    ReapEvent(
                        timestamp=2_000_000_000.0,
                        pool_name="main",
                        src_vault="tv",
                        target_vault="movies",
                        disk="d01",
                        unit_type="file",
                        rel_path="new.mkv",
                        size_bytes=512,
                    )
                )
                d01_events = pdb.list_reap_events(disk="d01")
                self.assertEqual(len(d01_events), 2)
                self.assertEqual(os.fsencode(d01_events[0].rel_path), b"movies/\xfelegacy.mkv")
                self.assertEqual(d01_events[1].rel_path, "new.mkv")
                self.assertEqual(pdb.last_reap_event().rel_path, "new.mkv")  # type: ignore[union-attr]

            with PoolStateDB("main", state_dir=state_dir, readonly=True) as ro_pdb:
                self.assertEqual(ro_pdb.total_reaped_bytes(), 1048576 + 2097152 + 512)
                self.assertEqual(len(ro_pdb.list_reap_events(limit=1)), 1)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_pdb.record_reap(
                        ReapEvent(1.0, "main", "a", "b", "d01", "file", "x", 1)
                    )

    def test_vault_legacy_importer_catalog_sec_only_state_and_log(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            state_dir = tmp / "state"
            legacy_root = tmp / "legacy" / "media"
            (legacy_root / "staging").mkdir(parents=True)
            (legacy_root / "mirrors").mkdir(parents=True)

            (legacy_root / "staging" / "nvme.catalog").write_text(
                "# pelago-stage-catalog v1 dir=/mnt/nvme/media\n"
                "movies/film.mkv\t500000\t1700000000\td01,d02\t1700000050\twrite\n",
                encoding="utf-8",
            )
            (legacy_root / "mirrors" / "m1.state").write_text(
                "ok\t1700000100\t1700000110\t12\t99999\t1\t0\t0\t\t/mnt/backup/media\n",
                encoding="utf-8",
            )
            (legacy_root / "reconcile-log.state").write_text(
                "sig_abc\treconcile\t1700000200\t1\t7\n",
                encoding="utf-8",
            )
            (legacy_root / "reconcile-busy.state").write_text(
                "sig_busy\tbusy\t1700000300\t0\t2\n",
                encoding="utf-8",
            )
            (legacy_root / "rebalance.log").write_text(
                "2026-01-01 00:00:00 moved movies/film.mkv\n",
                encoding="utf-8",
            )

            with VaultStateDB("media", state_dir=state_dir, legacy_dir=legacy_root) as db:
                self.assertTrue(db.is_legacy_imported())
                entry = db.get_catalog_entry("/mnt/nvme/media", "movies/film.mkv")
                self.assertIsNotNone(entry)
                assert entry is not None
                self.assertTrue(entry.legacy_sec_only)
                self.assertEqual(entry.mtime_ns, 1_700_000_000 * 1_000_000_000)

                # Legacy integer-second mtime matches real sub-second file mtime within the same second
                self.assertTrue(
                    catalog_entry_matches(entry, 500000, 1_700_000_000_987_654_321)
                )
                self.assertFalse(
                    catalog_entry_matches(entry, 500000, 1_700_000_001_000_000_000)
                )

                mir = db.get_mirror_state("/mnt/backup/media")
                self.assertIsNotNone(mir)
                assert mir is not None
                self.assertEqual(mir.status, "ok")
                self.assertEqual(mir.copied_units, 12)
                self.assertEqual(mir.copied_bytes, 99999)

                sil = db.get_log_silence("reconcile")
                self.assertIsNotNone(sil)
                assert sil is not None
                self.assertTrue(sil.silenced)
                self.assertEqual(sil.suppressed_count, 7)

                busy = db.get_log_silence("busy")
                self.assertIsNotNone(busy)
                assert busy is not None
                self.assertFalse(busy.silenced)
                self.assertEqual(busy.suppressed_count, 2)

                migrated_log = state_dir / "log" / "media.log"
                self.assertTrue(migrated_log.is_file())
                self.assertIn("moved movies/film.mkv", migrated_log.read_text(encoding="utf-8"))

                # Idempotency check
                second = db.import_legacy(legacy_dir=legacy_root)
                self.assertFalse(second.performed)

            # Without legacy_dir and without explicit PELAGO_STATE_DIR override check: make sure
            # PELAGO_TEST_MODE=1 prevents probing real user home dir
            with (
                patch.dict(os.environ, {"PELAGO_TEST_MODE": "1"}),
                VaultStateDB("never_real_home_vault", state_dir=tmp / "state2") as db2,
            ):
                self.assertFalse(db2.is_legacy_imported())

    def test_audit_regressions_state_dir_log_precedence_last_err_and_force_import(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            env_state = tmp / "env_state"
            explicit_state = tmp / "explicit_state"
            legacy_root = tmp / "legacy" / "auditv"
            (legacy_root / "staging").mkdir(parents=True)
            (legacy_root / "mirrors").mkdir(parents=True)

            # Duplicate catalog rel_path lines -> last line wins on import
            (legacy_root / "staging" / "nvme.catalog").write_text(
                "# pelago-stage-catalog v1 dir=/mnt/nvme/auditv\n"
                "dup.bin\t100\t1700000000\td01\t1700000010\twrite\n"
                "dup.bin\t200\t1700000001\td01,d02\t1700000020\twrite\n",
                encoding="utf-8",
            )
            # Non-UTF-8 bytes in legacy mirror state last_err must not crash SQLite UTF-8 binding
            (legacy_root / "mirrors" / "m1.state").write_bytes(
                b"err\t100\t200\t0\t0\t0\t1\t50\tbad_\xff_err\t/mnt/mir/auditv\n"
            )
            (legacy_root / "rebalance.log").write_text("line1\n", encoding="utf-8")

            # Explicit state_dir takes precedence over PELAGO_STATE_DIR env var for imported log dir
            with (
                patch.dict(os.environ, {"PELAGO_STATE_DIR": str(env_state)}),
                VaultStateDB("auditv", state_dir=explicit_state, legacy_dir=legacy_root) as db,
            ):
                self.assertTrue((explicit_state / "log" / "auditv.log").is_file())
                self.assertFalse((env_state / "log" / "auditv.log").exists())

                ent = db.get_catalog_entry("/mnt/nvme/auditv", "dup.bin")
                self.assertIsNotNone(ent)
                assert ent is not None
                self.assertEqual(ent.size_bytes, 200)
                self.assertEqual(ent.disks, ("d01", "d02"))

                mir = db.get_mirror_state("/mnt/mir/auditv")
                self.assertIsNotNone(mir)
                assert mir is not None
                self.assertIn("bad_\ufffd_err", mir.last_err)

                # force=True clears stale imported rows and re-imports updated catalog
                (legacy_root / "staging" / "nvme.catalog").write_text(
                    "# pelago-stage-catalog v1 dir=/mnt/nvme/auditv\n"
                    "fresh.bin\t300\t1700000002\td02\t1700000030\twrite\n",
                    encoding="utf-8",
                )
                rep = db.import_legacy(legacy_dir=legacy_root, force=True)
                self.assertTrue(rep.performed)
                self.assertIsNone(db.get_catalog_entry("/mnt/nvme/auditv", "dup.bin"))
                self.assertIsNotNone(db.get_catalog_entry("/mnt/nvme/auditv", "fresh.bin"))

    def test_empty_target_log_is_populated_by_legacy_import(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            state_dir = tmp / "state"
            log_dir = state_dir / "log"
            log_dir.mkdir(parents=True)
            empty_log = log_dir / "logv.log"
            empty_log.write_text("", encoding="utf-8")

            legacy_root = tmp / "legacy" / "logv"
            legacy_root.mkdir(parents=True)
            (legacy_root / "rebalance.log").write_text("legacy line 1\nlegacy line 2\n", encoding="utf-8")

            with (
                patch.dict(os.environ, {"PELAGO_TEST_MODE": "1"}),
                VaultStateDB("logv", state_dir=state_dir, legacy_dir=legacy_root) as db,
            ):
                self.assertTrue(db.is_legacy_imported())
                self.assertEqual(empty_log.read_text(encoding="utf-8"), "legacy line 1\nlegacy line 2\n")


if __name__ == "__main__":
    unittest.main()
