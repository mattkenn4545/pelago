"""Unit tests for pelago.state_db."""

from __future__ import annotations

import os
import sqlite3
import stat
import tempfile
import time
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from pelago.models import (
    ActiveTransfer,
    DirCacheEntry,
    IntegrityHealthSummary,
    ReapEvent,
    ReplicaConflict,
    ReplicaManifestEntry,
    TransferKind,
)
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


class TestReplicaManifestAndConflictsV2(unittest.TestCase):
    def test_v1_readonly_fallback_and_inplace_upgrade_to_v2(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            db_path = state_dir / "vaults" / "images.db"
            db_path.parent.mkdir(parents=True)

            # Build an authentic 1.0.0 (schema_version=1) DB lacking replica_* tables.
            raw_conn = sqlite3.connect(str(db_path))
            try:
                raw_conn.executescript(
                    """
                    PRAGMA journal_mode = TRUNCATE;
                    CREATE TABLE staging_catalog (
                        stage_root TEXT NOT NULL,
                        rel_path TEXT NOT NULL,
                        size_bytes INTEGER NOT NULL,
                        mtime_ns INTEGER NOT NULL,
                        ctime_ns INTEGER NOT NULL DEFAULT 0,
                        ino INTEGER NOT NULL DEFAULT 0,
                        blake2b TEXT NOT NULL DEFAULT '',
                        legacy_sec_only INTEGER NOT NULL DEFAULT 0,
                        disks_csv TEXT NOT NULL DEFAULT '',
                        synced_at REAL NOT NULL DEFAULT 0.0,
                        origin TEXT NOT NULL DEFAULT 'write',
                        PRIMARY KEY (stage_root, rel_path)
                    );
                    CREATE TABLE mirror_state (
                        dest_path TEXT PRIMARY KEY,
                        status TEXT NOT NULL DEFAULT '',
                        last_ok REAL NOT NULL DEFAULT 0.0,
                        last_attempt REAL NOT NULL DEFAULT 0.0,
                        copied_units INTEGER NOT NULL DEFAULT 0,
                        copied_bytes INTEGER NOT NULL DEFAULT 0,
                        deleted_units INTEGER NOT NULL DEFAULT 0,
                        pending_units INTEGER NOT NULL DEFAULT 0,
                        pending_bytes INTEGER NOT NULL DEFAULT 0,
                        last_err TEXT NOT NULL DEFAULT '',
                        updated_at REAL NOT NULL DEFAULT 0.0
                    );
                    CREATE TABLE log_silence (
                        channel TEXT PRIMARY KEY,
                        sig TEXT NOT NULL DEFAULT '',
                        tag TEXT NOT NULL DEFAULT '',
                        first_ts REAL NOT NULL DEFAULT 0.0,
                        silenced INTEGER NOT NULL DEFAULT 0,
                        suppressed_count INTEGER NOT NULL DEFAULT 0,
                        updated_at REAL NOT NULL DEFAULT 0.0
                    );
                    CREATE TABLE active_transfers (
                        transfer_id TEXT PRIMARY KEY,
                        kind TEXT NOT NULL,
                        vault TEXT NOT NULL,
                        src_label TEXT NOT NULL,
                        dst_label TEXT NOT NULL,
                        unit_type TEXT NOT NULL,
                        rel_path TEXT NOT NULL,
                        total_bytes INTEGER NOT NULL,
                        bytes_done INTEGER NOT NULL DEFAULT 0,
                        started_at REAL NOT NULL DEFAULT 0.0,
                        updated_at REAL NOT NULL DEFAULT 0.0,
                        pid INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE TABLE db_meta (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    INSERT INTO db_meta(key, value) VALUES ('schema_version', '1');
                    INSERT INTO staging_catalog(
                        stage_root, rel_path, size_bytes, mtime_ns, disks_csv
                    ) VALUES ('/mnt/nvme/images', 'albums/a.jpg', 4096, 1700000000, 'disk01,disk02');
                    INSERT INTO mirror_state(dest_path, status, copied_units)
                    VALUES ('/mnt/backup/images', 'ok', 3);
                    """
                )
                raw_conn.commit()
            finally:
                raw_conn.close()

            # Unprivileged ?mode=ro reader on older v1 DB returns safe empty defaults.
            with VaultStateDB("images", state_dir=state_dir, readonly=True) as ro_v1:
                self.assertEqual(ro_v1.schema_version, "1")
                self.assertEqual(len(ro_v1.list_catalog_entries()), 1)
                self.assertEqual(len(ro_v1.get_mirror_states()), 1)
                self.assertIsNone(ro_v1.get_replica_manifest("albums", "a.jpg"))
                self.assertEqual(ro_v1.get_replica_manifest_for_unit("albums"), {})
                self.assertEqual(ro_v1.list_replica_manifest(), [])
                self.assertEqual(ro_v1.list_manifest_unit_rels(), [])
                self.assertEqual(ro_v1.fetch_unbaselined_files(10), [])
                self.assertEqual(ro_v1.fetch_oldest_verified_files(10), [])
                self.assertEqual(ro_v1.get_dir_cache_for_branch("/mnt/d1/images"), {})
                self.assertEqual(ro_v1.count_dir_cache_rows(), 0)
                self.assertEqual(ro_v1.count_manifest_rows(), 0)
                self.assertEqual(ro_v1.get_integrity_pacing_state(), {})
                self.assertEqual(
                    ro_v1.get_integrity_metrics(1000.0, 86400),
                    IntegrityHealthSummary(),
                )
                self.assertIsNone(ro_v1.get_replica_conflict("c1"))
                self.assertEqual(ro_v1.list_replica_conflicts(), [])
                self.assertEqual(
                    ro_v1.list_replica_conflicts(status="open", unit_rel="albums"), []
                )
                self.assertEqual(ro_v1.count_open_conflicts(), 0)

            # RW open auto-upgrades v1 -> v3 idempotently while preserving all v1 rows.
            with VaultStateDB("images", state_dir=state_dir, auto_import=False) as rw_db:
                self.assertEqual(rw_db.schema_version, "3")
                self.assertEqual(rw_db.sync_mode, "FULL")
                self.assertEqual(stat.S_IMODE(rw_db.db_path.stat().st_mode), 0o644)
                cat = rw_db.get_catalog_entry("/mnt/nvme/images", "albums/a.jpg")
                self.assertIsNotNone(cat)
                assert cat is not None
                self.assertEqual(cat.disks, ("disk01", "disk02"))
                mir = rw_db.get_mirror_state("/mnt/backup/images")
                self.assertIsNotNone(mir)
                assert mir is not None
                self.assertEqual(mir.copied_units, 3)

                # Verify new tables and indexes exist (and idx_replica_manifest_unit is absent).
                assert rw_db._conn is not None
                objs = {
                    (str(r["type"]), str(r["name"]))
                    for r in rw_db._conn.execute(
                        "SELECT type, name FROM sqlite_master;"
                    ).fetchall()
                }
                self.assertIn(("table", "replica_manifest"), objs)
                self.assertNotIn(("index", "idx_replica_manifest_unit"), objs)
                self.assertIn(("index", "idx_replica_manifest_verified_at"), objs)
                self.assertIn(("index", "idx_replica_manifest_unbaselined"), objs)
                self.assertIn(("table", "replica_conflicts"), objs)
                self.assertIn(("index", "idx_replica_conflicts_status"), objs)
                self.assertIn(("table", "dir_cache"), objs)
                self.assertIn(("index", "idx_dir_cache_full_scan"), objs)

            # Reopening again stays at schema_version=3 cleanly.
            with VaultStateDB("images", state_dir=state_dir, auto_import=False) as rw_again:
                self.assertEqual(rw_again.schema_version, "3")

            # PoolStateDB remains at schema_version=1 and uses synchronous=FULL.
            with PoolStateDB("main", state_dir=state_dir, auto_import=False) as pdb:
                self.assertEqual(pdb.schema_version, "1")
                self.assertEqual(pdb.sync_mode, "FULL")

    def test_replica_manifest_crud_and_surrogateescape(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            bad_unit = os.fsdecode(b"albums/\xfftrip")
            bad_file = os.fsdecode(b"sub/\xfeimg.jpg")
            bad_target = os.fsdecode(b"../raw/\x80target.jpg")

            with VaultStateDB("images", state_dir=state_dir, auto_import=False) as db:
                self.assertEqual(db.schema_version, "3")
                self.assertEqual(db.delete_replica_manifest_entries([]), 0)
                db.upsert_replica_manifest_batch([])

                e1 = ReplicaManifestEntry(
                    unit_rel=bad_unit,
                    file_rel=bad_file,
                    entry_type="file",
                    size_bytes=2048,
                    mtime_ns=1_700_000_000_111_222_333,
                    blake2b="aa" * 32,
                    disks_csv="disk01,disk02",
                    synced_at=100.5,
                )
                e2 = ReplicaManifestEntry(
                    unit_rel=bad_unit,
                    file_rel="sub/link.jpg",
                    entry_type="symlink",
                    size_bytes=0,
                    mtime_ns=1_700_000_001_000_000_000,
                    symlink_target=bad_target,
                    disks_csv="disk01,disk02",
                    synced_at=101.0,
                )
                e3 = ReplicaManifestEntry(
                    unit_rel="albums/clean",
                    file_rel="a.jpg",
                    entry_type="file",
                    size_bytes=512,
                    mtime_ns=1_700_000_002_000_000_000,
                    blake2b="bb" * 32,
                    disks_csv="disk02,disk03",
                    synced_at=102.0,
                )

                db.upsert_replica_manifest(e1)
                db.upsert_replica_manifest_batch([e2, e3])

                got1 = db.get_replica_manifest(bad_unit, bad_file)
                self.assertEqual(got1, e1)
                assert got1 is not None
                self.assertEqual(os.fsencode(got1.unit_rel), b"albums/\xfftrip")
                self.assertEqual(os.fsencode(got1.file_rel), b"sub/\xfeimg.jpg")
                self.assertEqual(got1.disks, ("disk01", "disk02"))

                # Upsert updates existing row without duplicating.
                e1_updated = ReplicaManifestEntry(
                    unit_rel=bad_unit,
                    file_rel=bad_file,
                    entry_type="file",
                    size_bytes=4096,
                    mtime_ns=1_700_000_005_000_000_000,
                    blake2b="cc" * 32,
                    disks_csv="disk01,disk02,disk03",
                    synced_at=200.0,
                )
                db.upsert_replica_manifest(e1_updated)
                self.assertEqual(db.get_replica_manifest(bad_unit, bad_file), e1_updated)

                unit_map = db.get_replica_manifest_for_unit(bad_unit)
                self.assertEqual(set(unit_map.keys()), {bad_file, "sub/link.jpg"})
                self.assertEqual(unit_map["sub/link.jpg"], e2)
                self.assertEqual(
                    os.fsencode(unit_map["sub/link.jpg"].symlink_target),
                    b"../raw/\x80target.jpg",
                )

                all_entries = db.list_replica_manifest()
                self.assertEqual(len(all_entries), 3)
                self.assertIn(e3, all_entries)

                # Delete with missing + duplicate pairs returns exact deleted row count.
                deleted = db.delete_replica_manifest_entries(
                    [
                        (bad_unit, bad_file),
                        (bad_unit, bad_file),
                        (bad_unit, "nonexistent.jpg"),
                    ]
                )
                self.assertEqual(deleted, 1)
                self.assertIsNone(db.get_replica_manifest(bad_unit, bad_file))
                self.assertEqual(len(db.list_replica_manifest()), 2)

            # Readonly enforcement & missing DB graceful returns.
            with VaultStateDB("images", state_dir=state_dir, readonly=True) as ro_db:
                self.assertEqual(len(ro_db.list_replica_manifest()), 2)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.upsert_replica_manifest(e3)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.delete_replica_manifest_entries([("albums/clean", "a.jpg")])

            with VaultStateDB("absent", state_dir=state_dir, readonly=True) as miss:
                self.assertIsNone(miss.get_replica_manifest("u", "f"))
                self.assertEqual(miss.get_replica_manifest_for_unit("u"), {})
                self.assertEqual(miss.list_replica_manifest(), [])

    def test_replica_conflicts_crud_filters_counts_and_status(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            bad_unit = os.fsdecode(b"unit/\xffone")
            bad_file = os.fsdecode(b"dir/\xfeconflict.bin")
            bad_archive = os.fsdecode(
                b".pelago-conflicts/20261124-000000/disk02/unit/\xffone/dir/\xfeconflict.bin"
            )
            bad_reason = os.fsdecode(b"hash-mismatch: \xffdetail")
            bad_note = os.fsdecode(b"note-\xfe-text")

            with VaultStateDB("images", state_dir=state_dir, auto_import=False) as db:
                self.assertEqual(db.count_open_conflicts(), 0)
                self.assertIsNone(db.get_replica_conflict("missing"))
                self.assertFalse(db.delete_replica_conflict("missing"))

                c1 = ReplicaConflict(
                    conflict_id="conf-1",
                    unit_rel=bad_unit,
                    file_rel=bad_file,
                    reason=bad_reason,
                    winner_disk="disk01",
                    winner_size=1000,
                    winner_mtime_ns=200,
                    winner_blake2b="11" * 32,
                    loser_disk="disk02",
                    loser_size=900,
                    loser_mtime_ns=150,
                    loser_blake2b="22" * 32,
                    archive_rel=bad_archive,
                    archive_disks_csv="disk01,disk02",
                    detected_at=1000.0,
                    status="open",
                    resolved_at=0.0,
                    note=bad_note,
                )
                c2 = ReplicaConflict(
                    conflict_id="conf-2",
                    unit_rel="unit/two",
                    file_rel="photo.jpg",
                    reason="type-collision",
                    winner_disk="disk02",
                    winner_size=500,
                    winner_mtime_ns=300,
                    winner_blake2b="33" * 32,
                    loser_disk="disk03",
                    archive_rel=".pelago-conflicts/20261124-000001/disk03/unit/two/photo.jpg",
                    archive_disks_csv="disk02,disk03",
                    detected_at=1005.0,
                    status="open",
                )
                db.record_replica_conflict(c1)
                db.record_replica_conflict(c2)

                got1 = db.get_replica_conflict("conf-1")
                self.assertIsNotNone(got1)
                assert got1 is not None
                self.assertEqual(os.fsencode(got1.unit_rel), b"unit/\xffone")
                self.assertEqual(os.fsencode(got1.file_rel), b"dir/\xfeconflict.bin")
                self.assertEqual(os.fsencode(got1.archive_rel), os.fsencode(bad_archive))
                self.assertIn("\ufffd", got1.reason)
                self.assertIn("\ufffd", got1.note)
                self.assertEqual(got1.archive_disks, ("disk01", "disk02"))

                self.assertEqual(db.count_open_conflicts(), 2)
                self.assertEqual(
                    [c.conflict_id for c in db.list_replica_conflicts()],
                    ["conf-1", "conf-2"],
                )
                self.assertEqual(
                    [c.conflict_id for c in db.list_replica_conflicts(unit_rel=bad_unit)],
                    ["conf-1"],
                )
                self.assertEqual(
                    [c.conflict_id for c in db.list_replica_conflicts(status="open")],
                    ["conf-1", "conf-2"],
                )

                # Resolve conf-1 with updated note; archive_disks_csv stays intact.
                self.assertTrue(
                    db.update_conflict_status("conf-1", "resolved", note="restored to canonical")
                )
                got1_res = db.get_replica_conflict("conf-1")
                assert got1_res is not None
                self.assertEqual(got1_res.status, "resolved")
                self.assertGreater(got1_res.resolved_at, 0.0)
                self.assertEqual(got1_res.note, "restored to canonical")
                self.assertEqual(got1_res.archive_disks, ("disk01", "disk02"))
                self.assertEqual(db.count_open_conflicts(), 1)

                # Dismiss conf-2 clearing archive_disks_csv without touching note.
                self.assertTrue(
                    db.update_conflict_status("conf-2", "dismissed", archive_disks_csv="")
                )
                got2_dis = db.get_replica_conflict("conf-2")
                assert got2_dis is not None
                self.assertEqual(got2_dis.status, "dismissed")
                self.assertGreater(got2_dis.resolved_at, 0.0)
                self.assertEqual(got2_dis.archive_disks, ())
                self.assertEqual(db.count_open_conflicts(), 0)

                self.assertEqual(
                    [c.conflict_id for c in db.list_replica_conflicts(status="resolved")],
                    ["conf-1"],
                )
                self.assertEqual(
                    [
                        c.conflict_id
                        for c in db.list_replica_conflicts(
                            status="dismissed", unit_rel="unit/two"
                        )
                    ],
                    ["conf-2"],
                )

                # Re-open conf-1 resets resolved_at to 0.0 while keeping note if omitted.
                self.assertTrue(db.update_conflict_status("conf-1", "open"))
                got1_reopen = db.get_replica_conflict("conf-1")
                assert got1_reopen is not None
                self.assertEqual(got1_reopen.status, "open")
                self.assertEqual(got1_reopen.resolved_at, 0.0)
                self.assertEqual(got1_reopen.note, "restored to canonical")
                self.assertEqual(db.count_open_conflicts(), 1)

                self.assertFalse(db.update_conflict_status("no-such-id", "resolved"))
                with self.assertRaises(ValueError):
                    db.update_conflict_status("conf-1", "bogus")  # type: ignore[arg-type]

                self.assertTrue(db.delete_replica_conflict("conf-2"))
                self.assertIsNone(db.get_replica_conflict("conf-2"))

            with VaultStateDB("images", state_dir=state_dir, readonly=True) as ro_db:
                self.assertEqual(ro_db.count_open_conflicts(), 1)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.record_replica_conflict(c2)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.update_conflict_status("conf-1", "resolved")
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.delete_replica_conflict("conf-1")

            with VaultStateDB("absent", state_dir=state_dir, readonly=True) as miss:
                self.assertIsNone(miss.get_replica_conflict("c1"))
                self.assertEqual(miss.list_replica_conflicts(), [])
                self.assertEqual(miss.count_open_conflicts(), 0)


class TestSchemaV3IntegrityAndDirCache(unittest.TestCase):
    def test_v2_readonly_fallback_and_idempotent_v2_to_v3_migration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            db_path = state_dir / "vaults" / "media.db"
            db_path.parent.mkdir(parents=True)

            # Build an authentic 1.1.0 (schema_version=2) DB lacking verified_at and dir_cache.
            raw_conn = sqlite3.connect(str(db_path))
            try:
                raw_conn.executescript(
                    """
                    PRAGMA journal_mode = TRUNCATE;
                    CREATE TABLE staging_catalog (
                        stage_root TEXT NOT NULL, rel_path TEXT NOT NULL,
                        size_bytes INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
                        ctime_ns INTEGER NOT NULL DEFAULT 0, ino INTEGER NOT NULL DEFAULT 0,
                        blake2b TEXT NOT NULL DEFAULT '', legacy_sec_only INTEGER NOT NULL DEFAULT 0,
                        disks_csv TEXT NOT NULL DEFAULT '', synced_at REAL NOT NULL DEFAULT 0.0,
                        origin TEXT NOT NULL DEFAULT 'write',
                        PRIMARY KEY (stage_root, rel_path)
                    );
                    CREATE TABLE mirror_state (
                        dest_path TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT '',
                        last_ok REAL NOT NULL DEFAULT 0.0, last_attempt REAL NOT NULL DEFAULT 0.0,
                        copied_units INTEGER NOT NULL DEFAULT 0, copied_bytes INTEGER NOT NULL DEFAULT 0,
                        deleted_units INTEGER NOT NULL DEFAULT 0, pending_units INTEGER NOT NULL DEFAULT 0,
                        pending_bytes INTEGER NOT NULL DEFAULT 0, last_err TEXT NOT NULL DEFAULT '',
                        updated_at REAL NOT NULL DEFAULT 0.0
                    );
                    CREATE TABLE log_silence (
                        channel TEXT PRIMARY KEY, sig TEXT NOT NULL DEFAULT '',
                        tag TEXT NOT NULL DEFAULT '', first_ts REAL NOT NULL DEFAULT 0.0,
                        silenced INTEGER NOT NULL DEFAULT 0, suppressed_count INTEGER NOT NULL DEFAULT 0,
                        updated_at REAL NOT NULL DEFAULT 0.0
                    );
                    CREATE TABLE active_transfers (
                        transfer_id TEXT PRIMARY KEY, kind TEXT NOT NULL, vault TEXT NOT NULL,
                        src_label TEXT NOT NULL, dst_label TEXT NOT NULL, unit_type TEXT NOT NULL,
                        rel_path TEXT NOT NULL, total_bytes INTEGER NOT NULL,
                        bytes_done INTEGER NOT NULL DEFAULT 0, started_at REAL NOT NULL DEFAULT 0.0,
                        updated_at REAL NOT NULL DEFAULT 0.0, pid INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE TABLE replica_manifest (
                        unit_rel TEXT NOT NULL, file_rel TEXT NOT NULL,
                        entry_type TEXT NOT NULL DEFAULT 'file', size_bytes INTEGER NOT NULL DEFAULT 0,
                        mtime_ns INTEGER NOT NULL DEFAULT 0, blake2b TEXT NOT NULL DEFAULT '',
                        symlink_target TEXT NOT NULL DEFAULT '', disks_csv TEXT NOT NULL DEFAULT '',
                        synced_at REAL NOT NULL DEFAULT 0.0,
                        PRIMARY KEY (unit_rel, file_rel)
                    );
                    CREATE INDEX idx_replica_manifest_unit ON replica_manifest(unit_rel);
                    CREATE TABLE replica_conflicts (
                        conflict_id TEXT PRIMARY KEY, unit_rel TEXT NOT NULL, file_rel TEXT NOT NULL,
                        reason TEXT NOT NULL DEFAULT '', winner_disk TEXT NOT NULL DEFAULT '',
                        winner_size INTEGER NOT NULL DEFAULT 0, winner_mtime_ns INTEGER NOT NULL DEFAULT 0,
                        winner_blake2b TEXT NOT NULL DEFAULT '', loser_disk TEXT NOT NULL DEFAULT '',
                        loser_size INTEGER NOT NULL DEFAULT 0, loser_mtime_ns INTEGER NOT NULL DEFAULT 0,
                        loser_blake2b TEXT NOT NULL DEFAULT '', archive_rel TEXT NOT NULL DEFAULT '',
                        archive_disks_csv TEXT NOT NULL DEFAULT '', detected_at REAL NOT NULL DEFAULT 0.0,
                        status TEXT NOT NULL DEFAULT 'open', resolved_at REAL NOT NULL DEFAULT 0.0,
                        note TEXT NOT NULL DEFAULT ''
                    );
                    CREATE INDEX idx_replica_conflicts_status ON replica_conflicts(status);
                    CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                    INSERT INTO db_meta(key, value) VALUES ('schema_version', '2');
                    INSERT INTO replica_manifest(
                        unit_rel, file_rel, entry_type, size_bytes, mtime_ns, blake2b, disks_csv, synced_at
                    ) VALUES
                        ('movies/a', 'film.mkv', 'file', 1000, 100, 'aa', 'd01', 500.0),
                        ('movies/b', 'new.mkv', 'file', 2000, 200, '', 'd01', 600.0),
                        ('movies/b', 'link.mkv', 'symlink', 0, 300, '', 'd01', 700.0);
                    """
                )
                raw_conn.commit()
            finally:
                raw_conn.close()

            # Read-only ?mode=ro on v2 DB handles missing verified_at & dir_cache cleanly.
            with VaultStateDB("media", state_dir=state_dir, readonly=True) as ro_v2:
                self.assertEqual(ro_v2.schema_version, "2")
                self.assertEqual(ro_v2.list_manifest_unit_rels(), ["movies/a", "movies/b"])
                base_ent = ro_v2.get_replica_manifest("movies/a", "film.mkv")
                assert base_ent is not None
                self.assertEqual(base_ent.verified_at, 500.0)
                unbase_ent = ro_v2.get_replica_manifest("movies/b", "new.mkv")
                assert unbase_ent is not None
                self.assertEqual(unbase_ent.verified_at, 0.0)
                self.assertEqual(
                    [e.file_rel for e in ro_v2.fetch_unbaselined_files(10)],
                    ["new.mkv"],
                )
                self.assertEqual(
                    [e.file_rel for e in ro_v2.fetch_oldest_verified_files(10)],
                    ["film.mkv"],
                )
                self.assertEqual(
                    ro_v2.fetch_oldest_verified_files(10, max_verified_at=400.0),
                    [],
                )
                self.assertEqual(ro_v2.get_dir_cache_for_branch("/mnt/d1/media"), {})
                self.assertEqual(ro_v2.count_dir_cache_rows(), 0)
                metrics_ro = ro_v2.get_integrity_metrics(1000.0, 400)
                self.assertEqual(metrics_ro.tracked_files, 2)
                self.assertEqual(metrics_ro.baselined_files, 1)
                self.assertEqual(metrics_ro.unbaselined_files, 1)
                self.assertEqual(metrics_ro.overdue_files, 1)
                self.assertEqual(metrics_ro.oldest_verified_at, 500.0)
                health_v2 = VaultStateDB.inspect_db_health("media", state_dir=state_dir)
                self.assertEqual(health_v2.status, "ok")
                self.assertEqual(health_v2.schema_version, "2")
                self.assertEqual(health_v2.manifest_rows, 3)
                self.assertEqual(health_v2.dir_cache_rows, 0)

            # RW open migrates v2 -> v3 atomically and idempotently.
            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as rw_db:
                self.assertEqual(rw_db.schema_version, "3")
                self.assertEqual(rw_db.sync_mode, "FULL")
                self.assertEqual(rw_db.journal_mode, "TRUNCATE")
                assert rw_db._conn is not None
                cols = {
                    str(r["name"])
                    for r in rw_db._conn.execute("PRAGMA table_info(replica_manifest);").fetchall()
                }
                self.assertIn("verified_at", cols)
                idxs = {
                    str(r["name"])
                    for r in rw_db._conn.execute(
                        "SELECT name FROM sqlite_master WHERE type = 'index';"
                    ).fetchall()
                }
                self.assertNotIn("idx_replica_manifest_unit", idxs)
                self.assertIn("idx_replica_manifest_verified_at", idxs)
                self.assertIn("idx_replica_manifest_unbaselined", idxs)
                self.assertIn("idx_dir_cache_full_scan", idxs)

                migrated_base = rw_db.get_replica_manifest("movies/a", "film.mkv")
                assert migrated_base is not None
                self.assertEqual(migrated_base.verified_at, 500.0)
                migrated_unbase = rw_db.get_replica_manifest("movies/b", "new.mkv")
                assert migrated_unbase is not None
                self.assertEqual(migrated_unbase.verified_at, 0.0)
                migrated_link = rw_db.get_replica_manifest("movies/b", "link.mkv")
                assert migrated_link is not None
                self.assertEqual(migrated_link.verified_at, 0.0)

                # Explicit v3 row with verified_at=0.0 is NOT overwritten on subsequent reopen.
                rw_db.upsert_replica_manifest(
                    ReplicaManifestEntry(
                        unit_rel="movies/c",
                        file_rel="manual.mkv",
                        blake2b="bb" * 32,
                        synced_at=900.0,
                        verified_at=0.0,
                    )
                )

            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as rw_again:
                self.assertEqual(rw_again.schema_version, "3")
                manual_ent = rw_again.get_replica_manifest("movies/c", "manual.mkv")
                assert manual_ent is not None
                self.assertEqual(manual_ent.verified_at, 0.0)

    def test_chunked_ops_index_queries_and_dir_cache_crud(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            bad_branch = os.fsdecode(b"/mnt/d1/\xffmedia")
            bad_unit = os.fsdecode(b"shows/\xfeS01")
            bad_dir = os.fsdecode(b"ep/\x80dir")

            with VaultStateDB("media", state_dir=state_dir, auto_import=False) as db:
                with self.assertRaises(ValueError):
                    db.upsert_replica_manifest_batch([], chunk_size=0)
                with self.assertRaises(ValueError):
                    db.delete_replica_manifest_entries([], chunk_size=0)
                with self.assertRaises(ValueError):
                    db.upsert_dir_cache_batch([], chunk_size=0)
                with self.assertRaises(ValueError):
                    db.delete_dir_cache_entries(bad_branch, [], chunk_size=0)

                # Insert > 2000 rows via small explicit chunk_size to verify chunked commits.
                entries: list[ReplicaManifestEntry] = []
                for idx in range(15):
                    is_unbase = idx % 3 == 0
                    entries.append(
                        ReplicaManifestEntry(
                            unit_rel=f"unit/{idx // 2:02d}" if idx > 0 else bad_unit,
                            file_rel=f"file_{idx:02d}.mkv",
                            entry_type="file",
                            size_bytes=100 + idx,
                            mtime_ns=1000 + idx,
                            blake2b="" if is_unbase else f"{idx:02x}" * 32,
                            disks_csv="d01",
                            synced_at=100.0 + idx,
                            verified_at=0.0 if is_unbase else float(200 - idx),
                        )
                    )
                entries.append(
                    ReplicaManifestEntry(
                        unit_rel="unit/99",
                        file_rel="sym.mkv",
                        entry_type="symlink",
                        symlink_target="../target.mkv",
                        synced_at=300.0,
                        verified_at=0.0,
                    )
                )
                db.upsert_replica_manifest_batch(entries, chunk_size=4)
                self.assertEqual(db.count_manifest_rows(), 16)

                units = db.list_manifest_unit_rels()
                self.assertEqual(len(units), 10)
                self.assertIn(bad_unit, units)
                self.assertIn("unit/99", units)

                unbase = db.fetch_unbaselined_files(3)
                self.assertEqual(len(unbase), 3)
                self.assertTrue(all(e.blake2b == "" and e.entry_type == "file" for e in unbase))
                self.assertEqual(len(db.fetch_unbaselined_files(50)), 5)
                self.assertEqual(db.fetch_unbaselined_files(0), [])

                oldest = db.fetch_oldest_verified_files(4)
                self.assertEqual(
                    [e.verified_at for e in oldest],
                    [186.0, 187.0, 189.0, 190.0],
                )
                bounded = db.fetch_oldest_verified_files(10, max_verified_at=188.0)
                self.assertEqual([e.verified_at for e in bounded], [186.0, 187.0])
                self.assertEqual(db.fetch_oldest_verified_files(10, max_verified_at=0.0), [])

                # Verify SQLite uses dedicated indexes (no full table scan + temp sort).
                assert db._conn is not None
                plan_unbase = " ".join(
                    str(r["detail"])
                    for r in db._conn.execute(
                        "EXPLAIN QUERY PLAN "
                        "SELECT * FROM replica_manifest "
                        "WHERE entry_type = 'file' AND blake2b = '' "
                        "ORDER BY unit_rel ASC, file_rel ASC LIMIT 10;"
                    ).fetchall()
                )
                self.assertIn("idx_replica_manifest_unbaselined", plan_unbase)

                plan_oldest = " ".join(
                    str(r["detail"])
                    for r in db._conn.execute(
                        "EXPLAIN QUERY PLAN "
                        "SELECT * FROM replica_manifest "
                        "WHERE entry_type = 'file' AND blake2b != '' "
                        "ORDER BY verified_at ASC LIMIT 10;"
                    ).fetchall()
                )
                self.assertIn("idx_replica_manifest_verified_at", plan_oldest)
                self.assertNotIn("TEMP B-TREE", plan_oldest)

                deleted = db.delete_replica_manifest_entries(
                    [(e.unit_rel, e.file_rel) for e in entries[:7]],
                    chunk_size=3,
                )
                self.assertEqual(deleted, 7)
                self.assertEqual(db.count_manifest_rows(), 9)

                # dir_cache CRUD across two branches
                dc_entries = [
                    DirCacheEntry(
                        branch_path=bad_branch,
                        unit_rel=bad_unit,
                        dir_rel=bad_dir,
                        mtime_ns=111,
                        ctime_ns=222,
                        file_count=5,
                        total_bytes=5000,
                        max_mtime_ns=333,
                        has_excluded=True,
                        last_full_scan_at=1000.0,
                    ),
                    DirCacheEntry(
                        branch_path=bad_branch,
                        unit_rel="u2",
                        dir_rel="",
                        mtime_ns=444,
                        ctime_ns=555,
                        file_count=2,
                        total_bytes=200,
                        max_mtime_ns=666,
                        has_excluded=False,
                        last_full_scan_at=1005.0,
                    ),
                    DirCacheEntry(
                        branch_path="/mnt/d2/media",
                        unit_rel="u3",
                        dir_rel="",
                        mtime_ns=777,
                        ctime_ns=888,
                        file_count=1,
                        total_bytes=100,
                        max_mtime_ns=999,
                        has_excluded=False,
                        last_full_scan_at=1010.0,
                    ),
                ]
                db.upsert_dir_cache_batch(dc_entries, chunk_size=2)
                self.assertEqual(db.count_dir_cache_rows(), 3)

                b1_map = db.get_dir_cache_for_branch(bad_branch)
                self.assertEqual(set(b1_map.keys()), {(bad_unit, bad_dir), ("u2", "")})
                self.assertEqual(b1_map[(bad_unit, bad_dir)], dc_entries[0])
                self.assertEqual(os.fsencode(b1_map[(bad_unit, bad_dir)].branch_path), os.fsencode(bad_branch))

                dc_del = db.delete_dir_cache_entries(
                    bad_branch,
                    [(bad_unit, bad_dir), ("missing", "")],
                    chunk_size=1,
                )
                self.assertEqual(dc_del, 1)
                self.assertEqual(db.count_dir_cache_rows(), 2)

                cleared = db.clear_dir_cache_for_branch(bad_branch)
                self.assertEqual(cleared, 1)
                self.assertEqual(db.count_dir_cache_rows(), 1)
                self.assertEqual(set(db.get_dir_cache_for_branch("/mnt/d2/media").keys()), {("u3", "")})

            with VaultStateDB("media", state_dir=state_dir, readonly=True) as ro_db:
                self.assertEqual(ro_db.count_dir_cache_rows(), 1)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.upsert_dir_cache_batch(dc_entries)
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.delete_dir_cache_entries("/mnt/d2/media", [("u3", "")])
                with self.assertRaises(sqlite3.OperationalError):
                    ro_db.clear_dir_cache_for_branch("/mnt/d2/media")

            # Verify default chunk_size=2000 handles > 2000 rows cleanly across multiple commits.
            with VaultStateDB("scale_chunk", state_dir=state_dir, auto_import=False) as sdb:
                bulk_manifest = [
                    ReplicaManifestEntry(
                        unit_rel=f"u/{i // 100:02d}",
                        file_rel=f"f_{i:04d}.bin",
                        size_bytes=64,
                        mtime_ns=i,
                        blake2b="aa" * 32,
                        synced_at=10.0,
                        verified_at=float(i + 1),
                    )
                    for i in range(4500)
                ]
                sdb.upsert_replica_manifest_batch(bulk_manifest)
                self.assertEqual(sdb.count_manifest_rows(), 4500)
                removed = sdb.delete_replica_manifest_entries(
                    [(e.unit_rel, e.file_rel) for e in bulk_manifest]
                )
                self.assertEqual(removed, 4500)
                self.assertEqual(sdb.count_manifest_rows(), 0)

                bulk_dirs = [
                    DirCacheEntry(
                        branch_path="/mnt/d1/scale",
                        unit_rel=f"u/{i // 100:02d}",
                        dir_rel=f"d_{i:04d}",
                        last_full_scan_at=float(i),
                    )
                    for i in range(2500)
                ]
                sdb.upsert_dir_cache_batch(bulk_dirs)
                self.assertEqual(sdb.count_dir_cache_rows(), 2500)
                dc_removed = sdb.delete_dir_cache_entries(
                    "/mnt/d1/scale", [(d.unit_rel, d.dir_rel) for d in bulk_dirs]
                )
                self.assertEqual(dc_removed, 2500)
                self.assertEqual(sdb.count_dir_cache_rows(), 0)

    def test_integrity_metrics_pacing_and_db_health_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"

            # Missing DB health and quarantine
            miss_health = VaultStateDB.inspect_db_health("images", state_dir=state_dir)
            self.assertEqual(miss_health.status, "missing")
            self.assertEqual(miss_health.size_bytes, 0)
            self.assertIsNone(
                VaultStateDB.quarantine_corrupt_db("images", state_dir=state_dir)
            )

            with VaultStateDB("images", state_dir=state_dir, auto_import=False) as db:
                db.upsert_replica_manifest_batch(
                    [
                        ReplicaManifestEntry(
                            unit_rel="u1",
                            file_rel="fresh.bin",
                            size_bytes=1000,
                            blake2b="11" * 32,
                            synced_at=900.0,
                            verified_at=900.0,
                        ),
                        ReplicaManifestEntry(
                            unit_rel="u1",
                            file_rel="overdue.bin",
                            size_bytes=2000,
                            blake2b="22" * 32,
                            synced_at=100.0,
                            verified_at=100.0,
                        ),
                        ReplicaManifestEntry(
                            unit_rel="u1",
                            file_rel="never_verified.bin",
                            size_bytes=500,
                            blake2b="33" * 32,
                            synced_at=200.0,
                            verified_at=0.0,
                        ),
                        ReplicaManifestEntry(
                            unit_rel="u1",
                            file_rel="unbaselined.bin",
                            size_bytes=400,
                            blake2b="",
                            synced_at=800.0,
                            verified_at=0.0,
                        ),
                        ReplicaManifestEntry(
                            unit_rel="u1",
                            file_rel="symlink.bin",
                            entry_type="symlink",
                            symlink_target="fresh.bin",
                            synced_at=800.0,
                            verified_at=0.0,
                        ),
                    ]
                )
                db.upsert_dir_cache_batch(
                    [DirCacheEntry(branch_path="/mnt/d1/images", unit_rel="u1", dir_rel="")]
                )
                db.record_replica_conflict(
                    ReplicaConflict(
                        conflict_id="c1",
                        unit_rel="u1",
                        file_rel="fresh.bin",
                        reason="scrub-healed",
                        winner_disk="d01",
                    )
                )

                pacing_payload = {
                    "budget_deficit": "1",
                    "budget_deficit_streak": "4",
                    "required_bytes_per_pass": "1048576",
                    "achieved_bytes_per_pass": "524288",
                    "last_pass_at": "1000.5",
                    "carry_credit_bytes": "4096",
                }
                db.set_integrity_pacing_state(pacing_payload)
                self.assertEqual(db.get_integrity_pacing_state(), pacing_payload)

                # Overwrite with smaller dict removes old keys cleanly.
                db.set_integrity_pacing_state(
                    {
                        "budget_deficit": "true",
                        "budget_deficit_streak": "3",
                        "required_bytes_per_pass": "2048",
                        "achieved_bytes_per_pass": "1024",
                        "last_pass_at": "1050.0",
                    }
                )
                self.assertNotIn("carry_credit_bytes", db.get_integrity_pacing_state())

                summary = db.get_integrity_metrics(now_ts=1100.0, verify_deadline_seconds=500)
                self.assertEqual(summary.tracked_files, 4)
                self.assertEqual(summary.baselined_files, 3)
                self.assertEqual(summary.unbaselined_files, 1)
                self.assertEqual(summary.total_bytes, 3900)
                self.assertEqual(summary.baselined_bytes, 3500)
                self.assertEqual(summary.verified_within_deadline, 1)
                self.assertEqual(summary.overdue_files, 2)
                self.assertEqual(summary.oldest_verified_at, 100.0)
                self.assertEqual(summary.oldest_unverified_age_seconds, 1000.0)
                self.assertTrue(summary.budget_deficit)
                self.assertEqual(summary.budget_deficit_streak, 3)
                self.assertEqual(summary.required_bytes_per_pass, 2048)
                self.assertEqual(summary.achieved_bytes_per_pass, 1024)
                self.assertEqual(summary.last_pass_at, 1050.0)

                # Manual-only deadline (0) reports zero overdue files.
                manual_summary = db.get_integrity_metrics(now_ts=1100.0, verify_deadline_seconds=0)
                self.assertEqual(manual_summary.overdue_files, 0)
                self.assertEqual(manual_summary.verified_within_deadline, 2)

                self.assertEqual(db.quick_integrity_check(), (True, "ok"))

            ok_health = VaultStateDB.inspect_db_health("images", state_dir=state_dir)
            self.assertEqual(ok_health.status, "ok")
            self.assertGreater(ok_health.size_bytes, 0)
            self.assertEqual(ok_health.schema_version, "3")
            self.assertEqual(ok_health.sync_mode, "FULL")
            self.assertEqual(ok_health.manifest_rows, 5)
            self.assertEqual(ok_health.dir_cache_rows, 1)
            self.assertEqual(ok_health.conflict_rows, 1)
            self.assertEqual(ok_health.detail, "ok")

            # Corrupt B-tree page detection via PRAGMA quick_check(1)
            db_path = state_dir / "vaults" / "images.db"
            journal_path = state_dir / "vaults" / "images.db-journal"
            journal_path.write_bytes(b"stale-journal")
            raw = bytearray(db_path.read_bytes())
            # Corrupt page 2 header (offset 4096) to trigger B-tree page error
            for off in range(4096, min(len(raw), 4160)):
                raw[off] ^= 0xFF
            db_path.write_bytes(bytes(raw))

            corrupt_health = VaultStateDB.inspect_db_health("images", state_dir=state_dir)
            self.assertEqual(corrupt_health.status, "corrupt")
            self.assertTrue(corrupt_health.detail)

            # Quarantine moves both .db and .db-journal and recreates fresh schema-v3 DB
            pw_mock = types.SimpleNamespace(pw_uid=1001, pw_gid=1002)
            gr_mock = types.SimpleNamespace(gr_gid=1003)
            with (
                patch("pelago.state_db.os.geteuid", return_value=0),
                patch("pelago.state_db.pwd.getpwnam", return_value=pw_mock),
                patch("pelago.state_db.grp.getgrnam", return_value=gr_mock),
                patch("pelago.state_db.os.chown") as chown_mock,
            ):
                quarantined = VaultStateDB.quarantine_corrupt_db(
                    "images",
                    state_dir=state_dir,
                    vault_user="alice",
                    vault_group="media",
                )
            self.assertIsNotNone(quarantined)
            assert quarantined is not None
            self.assertTrue(quarantined.is_file())
            self.assertTrue(Path(f"{quarantined}-journal").is_file())
            self.assertEqual(Path(f"{quarantined}-journal").read_bytes(), b"stale-journal")
            self.assertEqual(chown_mock.call_count, 2)
            chown_mock.assert_any_call(db_path, 1001, 1003)
            chown_mock.assert_any_call(journal_path, 1001, 1003)
            self.assertEqual(stat.S_IMODE(db_path.stat().st_mode), 0o644)

            repaired_health = VaultStateDB.inspect_db_health("images", state_dir=state_dir)
            self.assertEqual(repaired_health.status, "ok")
            self.assertEqual(repaired_health.schema_version, "3")
            self.assertEqual(repaired_health.manifest_rows, 0)
            self.assertEqual(repaired_health.dir_cache_rows, 0)
            self.assertEqual(repaired_health.conflict_rows, 0)

            # 0-byte and garbage DB files also report corrupt and quarantine uniquely
            db_path.write_bytes(b"")
            self.assertEqual(
                VaultStateDB.inspect_db_health("images", state_dir=state_dir).status,
                "corrupt",
            )
            db_path.write_bytes(b"not-a-sqlite-file" * 30)
            self.assertEqual(
                VaultStateDB.inspect_db_health("images", state_dir=state_dir).status,
                "corrupt",
            )
            q2 = VaultStateDB.quarantine_corrupt_db("images", state_dir=state_dir)
            self.assertIsNotNone(q2)
            assert q2 is not None
            self.assertNotEqual(q2, quarantined)
            self.assertTrue(quarantined.is_file())
            self.assertTrue(q2.is_file())
            self.assertEqual(
                VaultStateDB.inspect_db_health("images", state_dir=state_dir).status,
                "ok",
            )


if __name__ == "__main__":
    unittest.main()
