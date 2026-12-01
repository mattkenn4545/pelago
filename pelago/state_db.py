"""SQLite (TRUNCATE, 0644) state persistence for Pelago."""

from __future__ import annotations

import base64
import errno
import grp
import math
import os
import pwd
import sqlite3
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Self, TypeVar

from pelago import get_state_dir
from pelago.models import (
    ActiveTransfer,
    DbHealthStatus,
    DirCacheEntry,
    IntegrityHealthSummary,
    ReapEvent,
    ReplicaConflict,
    ReplicaManifestEntry,
    TransferKind,
    validate_name,
)

__all__ = [
    "CatalogEntry",
    "LogSilenceState",
    "MirrorStateRecord",
    "PoolStateDB",
    "VaultStateDB",
    "catalog_entry_matches",
    "decode_fs_text",
    "encode_fs_text",
    "list_staged_relpaths_across_pool",
]

_SURROGATE_PREFIX = "pelago-b64:"
_INTEGRITY_PACING_PREFIX = "integrity_pacing:"
_INTEGRITY_PACING_PREFIX_END = "integrity_pacing;"
_T = TypeVar("_T")

_VAULT_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS staging_catalog (
    stage_root TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    ctime_ns INTEGER NOT NULL DEFAULT 0,
    ino INTEGER NOT NULL DEFAULT 0,
    blake2b TEXT NOT NULL DEFAULT '',
    disks_csv TEXT NOT NULL DEFAULT '',
    synced_at REAL NOT NULL DEFAULT 0.0,
    origin TEXT NOT NULL DEFAULT 'write',
    PRIMARY KEY (stage_root, rel_path)
);

CREATE TABLE IF NOT EXISTS mirror_state (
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

CREATE TABLE IF NOT EXISTS log_silence (
    channel TEXT PRIMARY KEY,
    sig TEXT NOT NULL DEFAULT '',
    tag TEXT NOT NULL DEFAULT '',
    first_ts REAL NOT NULL DEFAULT 0.0,
    silenced INTEGER NOT NULL DEFAULT 0,
    suppressed_count INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL DEFAULT 0.0
);

CREATE TABLE IF NOT EXISTS active_transfers (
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

CREATE TABLE IF NOT EXISTS replica_manifest (
    unit_rel TEXT NOT NULL,
    file_rel TEXT NOT NULL,
    entry_type TEXT NOT NULL DEFAULT 'file',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    mtime_ns INTEGER NOT NULL DEFAULT 0,
    blake2b TEXT NOT NULL DEFAULT '',
    symlink_target TEXT NOT NULL DEFAULT '',
    disks_csv TEXT NOT NULL DEFAULT '',
    synced_at REAL NOT NULL DEFAULT 0.0,
    verified_at REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (unit_rel, file_rel)
);

CREATE INDEX IF NOT EXISTS idx_replica_manifest_verified_at
    ON replica_manifest(verified_at ASC);

CREATE INDEX IF NOT EXISTS idx_replica_manifest_unbaselined
    ON replica_manifest(unit_rel, file_rel)
    WHERE entry_type = 'file' AND blake2b = '';

CREATE TABLE IF NOT EXISTS replica_conflicts (
    conflict_id TEXT PRIMARY KEY,
    unit_rel TEXT NOT NULL,
    file_rel TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    winner_disk TEXT NOT NULL DEFAULT '',
    winner_size INTEGER NOT NULL DEFAULT 0,
    winner_mtime_ns INTEGER NOT NULL DEFAULT 0,
    winner_blake2b TEXT NOT NULL DEFAULT '',
    loser_disk TEXT NOT NULL DEFAULT '',
    loser_size INTEGER NOT NULL DEFAULT 0,
    loser_mtime_ns INTEGER NOT NULL DEFAULT 0,
    loser_blake2b TEXT NOT NULL DEFAULT '',
    archive_rel TEXT NOT NULL DEFAULT '',
    archive_disks_csv TEXT NOT NULL DEFAULT '',
    detected_at REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL DEFAULT 'open',
    resolved_at REAL NOT NULL DEFAULT 0.0,
    note TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_replica_conflicts_status ON replica_conflicts(status);

CREATE TABLE IF NOT EXISTS dir_cache (
    branch_path TEXT NOT NULL,
    unit_rel TEXT NOT NULL,
    dir_rel TEXT NOT NULL,
    mtime_ns INTEGER NOT NULL DEFAULT 0,
    ctime_ns INTEGER NOT NULL DEFAULT 0,
    file_count INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0,
    max_mtime_ns INTEGER NOT NULL DEFAULT 0,
    has_excluded INTEGER NOT NULL DEFAULT 0,
    last_full_scan_at REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (branch_path, unit_rel, dir_rel)
);

CREATE INDEX IF NOT EXISTS idx_dir_cache_full_scan
    ON dir_cache(branch_path, last_full_scan_at ASC);

CREATE TABLE IF NOT EXISTS db_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

_POOL_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS reap_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp REAL NOT NULL,
    pool_name TEXT NOT NULL,
    src_vault TEXT NOT NULL,
    target_vault TEXT NOT NULL,
    disk TEXT NOT NULL,
    unit_type TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS db_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def encode_fs_text(value: str) -> str:
    """Encode a PEP 383 surrogateescape string losslessly into valid UTF-8 SQLite TEXT."""
    if not value.startswith(_SURROGATE_PREFIX):
        try:
            value.encode("utf-8", errors="strict")
            return value
        except UnicodeEncodeError:
            pass
    raw = os.fsencode(value)
    return _SURROGATE_PREFIX + base64.b64encode(raw).decode("ascii")


def decode_fs_text(stored: str) -> str:
    """Decode SQLite TEXT back into its exact PEP 383 surrogateescape string."""
    if stored.startswith(_SURROGATE_PREFIX):
        payload = stored[len(_SURROGATE_PREFIX) :].encode("ascii")
        return os.fsdecode(base64.b64decode(payload))
    return stored


def _sanitize_utf8_text(value: str) -> str:
    """Ensure human-readable log/status text binds cleanly as valid UTF-8 SQLite TEXT."""
    try:
        value.encode("utf-8")
        return value
    except UnicodeEncodeError:
        return value.encode("utf-8", errors="surrogateescape").decode("utf-8", errors="replace")


@dataclass(frozen=True, slots=True)
class CatalogEntry:
    """Persisted warm staging verification catalog entry."""

    stage_root: str
    rel_path: str
    size_bytes: int
    mtime_ns: int
    ctime_ns: int = 0
    ino: int = 0
    blake2b: str = ""
    disks_csv: str = ""
    synced_at: float = 0.0
    origin: str = "write"

    @property
    def disks(self) -> tuple[str, ...]:
        """Return backing disk labels as a tuple."""
        return tuple(d for d in self.disks_csv.split(",") if d)

    def matches_file(self, size_bytes: int, mtime_ns: int) -> bool:
        """Return True if size and nanosecond mtime match."""
        return catalog_entry_matches(self, size_bytes, mtime_ns)


def catalog_entry_matches(entry: CatalogEntry, size_bytes: int, mtime_ns: int) -> bool:
    """Compare a CatalogEntry against observed file size and nanosecond mtime."""
    return entry.size_bytes == size_bytes and entry.mtime_ns == mtime_ns


@dataclass(frozen=True, slots=True)
class MirrorStateRecord:
    """Persisted outbound mirror synchronization status."""

    dest_path: str
    status: str = ""
    last_ok: float = 0.0
    last_attempt: float = 0.0
    copied_units: int = 0
    copied_bytes: int = 0
    deleted_units: int = 0
    pending_units: int = 0
    pending_bytes: int = 0
    last_err: str = ""
    updated_at: float = 0.0


@dataclass(frozen=True, slots=True)
class LogSilenceState:
    """Persisted no-change reconciler log silencing state."""

    channel: str = "reconcile"
    sig: str = ""
    tag: str = ""
    first_ts: float = 0.0
    silenced: bool = False
    suppressed_count: int = 0
    updated_at: float = 0.0


def _pid_is_alive(pid: int) -> bool:
    """Return True if a process with pid appears alive."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _chunked(items: Sequence[_T], chunk_size: int) -> Iterator[Sequence[_T]]:
    """Yield bounded slices of items, enforcing chunk_size >= 1."""
    if chunk_size < 1:
        raise ValueError(f"Invalid chunk_size={chunk_size}: must be >= 1.")
    for start in range(0, len(items), chunk_size):
        yield items[start : start + chunk_size]


class _SQLiteBase:
    """Shared SQLite lifecycle using TRUNCATE journal mode, 0644 perms, and ?mode=ro."""

    def __init__(
        self,
        db_path: Path,
        *,
        schema_sql: str,
        readonly: bool,
        schema_version: str = "1",
    ) -> None:
        self._db_path = db_path
        self._readonly = readonly
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

        if readonly:
            if not db_path.is_file():
                return
            uri = f"{db_path.resolve().as_uri()}?mode=ro"
            conn = sqlite3.connect(
                uri,
                uri=True,
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            try:
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA busy_timeout = 5000;")
            except BaseException:
                conn.close()
                raise
            self._conn = conn
            return

        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout = 5000;")
            conn.execute("PRAGMA journal_mode = TRUNCATE;")
            conn.execute("PRAGMA synchronous = FULL;")
            conn.executescript(schema_sql)
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    "INSERT INTO db_meta(key, value) VALUES ('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value "
                    "WHERE CAST(db_meta.value AS INTEGER) < CAST(excluded.value AS INTEGER);",
                    (schema_version,),
                )
            except BaseException:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise
            else:
                conn.execute("COMMIT;")
            os.chmod(db_path, 0o644)
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    @property
    def schema_version(self) -> str:
        """Return persisted schema_version from db_meta (empty string if absent)."""
        return self._get_meta("schema_version") or ""

    @property
    def db_path(self) -> Path:
        """Return the SQLite database file path."""
        return self._db_path

    @property
    def readonly(self) -> bool:
        """Return True if opened in read-only (?mode=ro) mode."""
        return self._readonly

    @property
    def exists(self) -> bool:
        """Return True if the backing SQLite database exists on disk."""
        return self._conn is not None and self._db_path.is_file()

    @property
    def journal_mode(self) -> str:
        """Query the active SQLite journal_mode (empty string if DB absent)."""
        with self._lock:
            if self._conn is None:
                return ""
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).upper() if row is not None else ""

    @property
    def sync_mode(self) -> str:
        """Query the active SQLite synchronous mode (empty string if DB absent)."""
        with self._lock:
            if self._conn is None:
                return ""
            row = self._conn.execute("PRAGMA synchronous;").fetchone()
            if row is None:
                return ""
            raw = row[0]
            mapping = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}
            if isinstance(raw, int):
                return mapping.get(raw, str(raw))
            raw_str = str(raw).strip()
            if raw_str.isdigit():
                return mapping.get(int(raw_str), raw_str)
            return raw_str.upper()

    def quick_integrity_check(self) -> tuple[bool, str]:
        """Run PRAGMA quick_check(1) and return (is_ok, detail)."""
        with self._lock:
            if self._conn is None:
                if not self._db_path.is_file():
                    return False, "database missing"
                return False, "database not open"
            try:
                rows = self._conn.execute("PRAGMA quick_check(1);").fetchall()
            except sqlite3.DatabaseError as exc:
                return False, str(exc)
            if len(rows) == 1 and str(rows[0][0]).strip().lower() == "ok":
                return True, "ok"
            detail = "; ".join(str(r[0]) for r in rows) if rows else "quick_check returned no rows"
            return False, detail

    def close(self) -> None:
        """Close the SQLite connection if open."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    def _require_rw(self) -> sqlite3.Connection:
        if self._readonly:
            raise sqlite3.OperationalError("attempt to write a readonly database")
        if self._conn is None:
            raise sqlite3.OperationalError(f"Database connection is closed: {self._db_path}")
        return self._conn

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._require_rw()
            conn.execute("BEGIN IMMEDIATE;")
            try:
                yield conn
            except BaseException:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise
            else:
                conn.execute("COMMIT;")

    def _get_meta(self, key: str) -> str | None:
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT value FROM db_meta WHERE key = ?;", (key,)
            ).fetchone()
            return str(row["value"]) if row is not None else None

    def _set_meta(self, conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO db_meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value;",
            (key, value),
        )


class VaultStateDB(_SQLiteBase):
    """Per-vault SQLite state store under <state_dir>/vaults/<vault>.db."""

    def __init__(
        self,
        vault_name: str,
        state_dir: Path | str | None = None,
        *,
        readonly: bool = False,
    ) -> None:
        validate_name(vault_name)
        self._vault_name = vault_name
        self._state_dir = Path(state_dir) if state_dir is not None else get_state_dir()
        db_path = self._state_dir / "vaults" / f"{vault_name}.db"
        super().__init__(
            db_path,
            schema_sql=_VAULT_SCHEMA_SQL,
            readonly=readonly,
            schema_version="1",
        )

    @property
    def vault_name(self) -> str:
        """Return the vault name owning this state DB."""
        return self._vault_name

    @property
    def state_dir(self) -> Path:
        """Return the root Pelago state directory."""
        return self._state_dir

    # --- staging_catalog ---

    @staticmethod
    def _row_to_catalog_entry(row: sqlite3.Row) -> CatalogEntry:
        return CatalogEntry(
            stage_root=decode_fs_text(str(row["stage_root"])),
            rel_path=decode_fs_text(str(row["rel_path"])),
            size_bytes=int(row["size_bytes"]),
            mtime_ns=int(row["mtime_ns"]),
            ctime_ns=int(row["ctime_ns"]),
            ino=int(row["ino"]),
            blake2b=str(row["blake2b"]),
            disks_csv=str(row["disks_csv"]),
            synced_at=float(row["synced_at"]),
            origin=str(row["origin"]),
        )

    def upsert_catalog_entry(self, entry: CatalogEntry) -> None:
        """Insert or update a single staging_catalog entry."""
        self.upsert_catalog_entries([entry])

    def upsert_catalog_entries(self, entries: Sequence[CatalogEntry]) -> None:
        """Atomically insert or update a batch of staging_catalog entries."""
        if not entries:
            return
        with self._write_tx() as conn:
            conn.executemany(
                "INSERT INTO staging_catalog("
                "stage_root, rel_path, size_bytes, mtime_ns, ctime_ns, ino, "
                "blake2b, disks_csv, synced_at, origin"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(stage_root, rel_path) DO UPDATE SET "
                "size_bytes = excluded.size_bytes, "
                "mtime_ns = excluded.mtime_ns, "
                "ctime_ns = excluded.ctime_ns, "
                "ino = excluded.ino, "
                "blake2b = excluded.blake2b, "
                "disks_csv = excluded.disks_csv, "
                "synced_at = excluded.synced_at, "
                "origin = excluded.origin;",
                [
                    (
                        encode_fs_text(e.stage_root),
                        encode_fs_text(e.rel_path),
                        e.size_bytes,
                        e.mtime_ns,
                        e.ctime_ns,
                        e.ino,
                        e.blake2b,
                        e.disks_csv,
                        e.synced_at,
                        e.origin,
                    )
                    for e in entries
                ],
            )

    def record_verified_replicas(
        self,
        stage_root: str,
        rel_path: str,
        size_bytes: int,
        mtime_ns: int,
        disks: Sequence[str],
        *,
        ctime_ns: int = 0,
        ino: int = 0,
        blake2b: str = "",
        synced_at: float | None = None,
        origin: str = "write",
    ) -> CatalogEntry:
        """Record verified HDD replica disk locations for a staged file (sync or catalog recovery)."""
        clean_disks = ",".join(dict.fromkeys(d for d in disks if d))
        ts = time.time() if synced_at is None else synced_at
        entry = CatalogEntry(
            stage_root=stage_root,
            rel_path=rel_path,
            size_bytes=size_bytes,
            mtime_ns=mtime_ns,
            ctime_ns=ctime_ns,
            ino=ino,
            blake2b=blake2b,
            disks_csv=clean_disks,
            synced_at=ts,
            origin=origin,
        )
        self.upsert_catalog_entry(entry)
        return entry

    def get_catalog_entry(self, stage_root: str, rel_path: str) -> CatalogEntry | None:
        """Fetch a single staging_catalog entry by (stage_root, rel_path)."""
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT * FROM staging_catalog WHERE stage_root = ? AND rel_path = ?;",
                (encode_fs_text(stage_root), encode_fs_text(rel_path)),
            ).fetchone()
            return self._row_to_catalog_entry(row) if row is not None else None

    def verify_catalog_entry_matches(
        self,
        stage_root: str,
        rel_path: str,
        size_bytes: int,
        mtime_ns: int,
        *,
        required_replicas: int = 1,
    ) -> CatalogEntry | None:
        """Return matching CatalogEntry if file metadata and replica count satisfy requirements."""
        entry = self.get_catalog_entry(stage_root, rel_path)
        if entry is None:
            return None
        if not entry.matches_file(size_bytes, mtime_ns):
            return None
        if len(entry.disks) < required_replicas:
            return None
        return entry

    def list_catalog_entries(self, stage_root: str | None = None) -> list[CatalogEntry]:
        """List staging_catalog entries, optionally filtered to a stage_root."""
        with self._lock:
            if self._conn is None:
                return []
            if stage_root is None:
                rows = self._conn.execute(
                    "SELECT * FROM staging_catalog ORDER BY mtime_ns ASC, synced_at ASC, rel_path ASC;"
                ).fetchall()
                return [self._row_to_catalog_entry(r) for r in rows]

            rows = self._conn.execute(
                "SELECT * FROM staging_catalog WHERE stage_root = ? "
                "ORDER BY mtime_ns ASC, synced_at ASC, rel_path ASC;",
                (encode_fs_text(stage_root),),
            ).fetchall()
            return [self._row_to_catalog_entry(r) for r in rows]

    def delete_catalog_entry(self, stage_root: str, rel_path: str) -> bool:
        """Delete a single entry from staging_catalog."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM staging_catalog WHERE stage_root = ? AND rel_path = ?;",
                (encode_fs_text(stage_root), encode_fs_text(rel_path)),
            )
            return cur.rowcount > 0

    def delete_catalog_entries_for_root(self, stage_root: str) -> int:
        """Remove all staging_catalog entries for stage_root."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM staging_catalog WHERE stage_root = ?;",
                (encode_fs_text(stage_root),),
            )
            return cur.rowcount

    def prune_missing_catalog_entries(
        self, stage_root: str, present_relpaths: AbstractSet[str]
    ) -> int:
        """Delete catalog entries under stage_root that are no longer in present_relpaths."""
        existing = self.list_catalog_entries(stage_root)
        missing = [e.rel_path for e in existing if e.rel_path not in present_relpaths]
        if not missing:
            return 0
        enc_root = encode_fs_text(stage_root)
        with self._write_tx() as conn:
            conn.executemany(
                "DELETE FROM staging_catalog WHERE stage_root = ? AND rel_path = ?;",
                [(enc_root, encode_fs_text(rp)) for rp in missing],
            )
        return len(missing)

    def list_staged_relpaths_across_pool(
        self,
        sibling_vaults: Sequence[str] | None = None,
        stage_root: str | None = None,
        *,
        include_self: bool = True,
    ) -> dict[str, list[CatalogEntry]]:
        """Query staged catalog entries across sibling vault DBs in a pool."""
        if sibling_vaults is None:
            res = list_staged_relpaths_across_pool(
                None, stage_root=stage_root, state_dir=self._state_dir
            )
            if not include_self:
                res.pop(self._vault_name, None)
            return res
        vaults = [v for v in sibling_vaults if v != self._vault_name]
        if include_self:
            vaults = [self._vault_name, *vaults]
        return list_staged_relpaths_across_pool(
            vaults, stage_root=stage_root, state_dir=self._state_dir
        )

    # --- mirror_state ---

    @staticmethod
    def _row_to_mirror_state(row: sqlite3.Row) -> MirrorStateRecord:
        return MirrorStateRecord(
            dest_path=decode_fs_text(str(row["dest_path"])),
            status=str(row["status"]),
            last_ok=float(row["last_ok"]),
            last_attempt=float(row["last_attempt"]),
            copied_units=int(row["copied_units"]),
            copied_bytes=int(row["copied_bytes"]),
            deleted_units=int(row["deleted_units"]),
            pending_units=int(row["pending_units"]),
            pending_bytes=int(row["pending_bytes"]),
            last_err=str(row["last_err"]),
            updated_at=float(row["updated_at"]),
        )

    def set_mirror_state(self, record: MirrorStateRecord) -> None:
        """Insert or update outbound mirror status for record.dest_path."""
        updated = record.updated_at if record.updated_at > 0 else time.time()
        with self._write_tx() as conn:
            conn.execute(
                "INSERT INTO mirror_state("
                "dest_path, status, last_ok, last_attempt, copied_units, copied_bytes, "
                "deleted_units, pending_units, pending_bytes, last_err, updated_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(dest_path) DO UPDATE SET "
                "status = excluded.status, "
                "last_ok = excluded.last_ok, "
                "last_attempt = excluded.last_attempt, "
                "copied_units = excluded.copied_units, "
                "copied_bytes = excluded.copied_bytes, "
                "deleted_units = excluded.deleted_units, "
                "pending_units = excluded.pending_units, "
                "pending_bytes = excluded.pending_bytes, "
                "last_err = excluded.last_err, "
                "updated_at = excluded.updated_at;",
                (
                    encode_fs_text(record.dest_path),
                    _sanitize_utf8_text(record.status),
                    record.last_ok,
                    record.last_attempt,
                    record.copied_units,
                    record.copied_bytes,
                    record.deleted_units,
                    record.pending_units,
                    record.pending_bytes,
                    _sanitize_utf8_text(record.last_err),
                    updated,
                ),
            )

    def get_mirror_state(self, dest_path: str) -> MirrorStateRecord | None:
        """Fetch mirror_state for dest_path, or None if missing."""
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT * FROM mirror_state WHERE dest_path = ?;",
                (encode_fs_text(dest_path),),
            ).fetchone()
            return self._row_to_mirror_state(row) if row is not None else None

    def get_mirror_states(self) -> list[MirrorStateRecord]:
        """Return all persisted mirror_state rows ordered by dest_path."""
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT * FROM mirror_state ORDER BY dest_path ASC;"
            ).fetchall()
            return [self._row_to_mirror_state(r) for r in rows]

    def delete_mirror_state(self, dest_path: str) -> bool:
        """Delete mirror_state entry for dest_path."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM mirror_state WHERE dest_path = ?;",
                (encode_fs_text(dest_path),),
            )
            return cur.rowcount > 0

    # --- log_silence ---

    @staticmethod
    def _row_to_log_silence(row: sqlite3.Row) -> LogSilenceState:
        return LogSilenceState(
            channel=str(row["channel"]),
            sig=str(row["sig"]),
            tag=str(row["tag"]),
            first_ts=float(row["first_ts"]),
            silenced=bool(row["silenced"]),
            suppressed_count=int(row["suppressed_count"]),
            updated_at=float(row["updated_at"]),
        )

    def set_log_silence(self, state: LogSilenceState) -> None:
        """Persist or update log_silence state for state.channel."""
        updated = state.updated_at if state.updated_at > 0 else time.time()
        with self._write_tx() as conn:
            conn.execute(
                "INSERT INTO log_silence("
                "channel, sig, tag, first_ts, silenced, suppressed_count, updated_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(channel) DO UPDATE SET "
                "sig = excluded.sig, "
                "tag = excluded.tag, "
                "first_ts = excluded.first_ts, "
                "silenced = excluded.silenced, "
                "suppressed_count = excluded.suppressed_count, "
                "updated_at = excluded.updated_at;",
                (
                    state.channel,
                    state.sig,
                    state.tag,
                    state.first_ts,
                    1 if state.silenced else 0,
                    state.suppressed_count,
                    updated,
                ),
            )

    def get_log_silence(self, channel: str = "reconcile") -> LogSilenceState | None:
        """Fetch log_silence state for channel (default: 'reconcile')."""
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT * FROM log_silence WHERE channel = ?;", (channel,)
            ).fetchone()
            return self._row_to_log_silence(row) if row is not None else None

    def get_log_silence_states(self) -> list[LogSilenceState]:
        """Return all persisted log_silence channel states."""
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT * FROM log_silence ORDER BY channel ASC;"
            ).fetchall()
            return [self._row_to_log_silence(r) for r in rows]

    def clear_log_silence(self, channel: str = "reconcile") -> bool:
        """Remove persisted log_silence entry for channel."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM log_silence WHERE channel = ?;", (channel,)
            )
            return cur.rowcount > 0

    # --- active_transfers ---

    @staticmethod
    def _row_to_active_transfer(row: sqlite3.Row) -> ActiveTransfer:
        return ActiveTransfer(
            transfer_id=str(row["transfer_id"]),
            kind=TransferKind(str(row["kind"])),
            vault=str(row["vault"]),
            src_label=str(row["src_label"]),
            dst_label=str(row["dst_label"]),
            unit_type=str(row["unit_type"]),
            rel_path=decode_fs_text(str(row["rel_path"])),
            total_bytes=int(row["total_bytes"]),
            bytes_done=int(row["bytes_done"]),
            started_at=float(row["started_at"]),
            updated_at=float(row["updated_at"]),
            pid=int(row["pid"]),
        )

    def upsert_active_transfer(self, transfer: ActiveTransfer) -> None:
        """Insert or replace an in-flight transfer record."""
        now = time.time()
        started = transfer.started_at if transfer.started_at > 0 else now
        updated = transfer.updated_at if transfer.updated_at > 0 else now
        with self._write_tx() as conn:
            conn.execute(
                "INSERT INTO active_transfers("
                "transfer_id, kind, vault, src_label, dst_label, unit_type, rel_path, "
                "total_bytes, bytes_done, started_at, updated_at, pid"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(transfer_id) DO UPDATE SET "
                "kind = excluded.kind, "
                "vault = excluded.vault, "
                "src_label = excluded.src_label, "
                "dst_label = excluded.dst_label, "
                "unit_type = excluded.unit_type, "
                "rel_path = excluded.rel_path, "
                "total_bytes = excluded.total_bytes, "
                "bytes_done = excluded.bytes_done, "
                "started_at = excluded.started_at, "
                "updated_at = excluded.updated_at, "
                "pid = excluded.pid;",
                (
                    transfer.transfer_id,
                    transfer.kind.value,
                    transfer.vault,
                    transfer.src_label,
                    transfer.dst_label,
                    transfer.unit_type,
                    encode_fs_text(transfer.rel_path),
                    transfer.total_bytes,
                    transfer.bytes_done,
                    started,
                    updated,
                    transfer.pid,
                ),
            )

    def update_transfer_progress(
        self, transfer_id: str, bytes_done: int, *, updated_at: float | None = None
    ) -> None:
        """Update bytes_done and updated_at for an active transfer."""
        ts = time.time() if updated_at is None else updated_at
        with self._write_tx() as conn:
            conn.execute(
                "UPDATE active_transfers SET bytes_done = ?, updated_at = ? "
                "WHERE transfer_id = ?;",
                (bytes_done, ts, transfer_id),
            )

    def delete_active_transfer(self, transfer_id: str) -> bool:
        """Delete an active transfer record upon completion or abort."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM active_transfers WHERE transfer_id = ?;", (transfer_id,)
            )
            return cur.rowcount > 0

    def get_active_transfers(
        self,
        *,
        include_stale: bool = True,
        stale_after_seconds: float = 3600.0,
    ) -> list[ActiveTransfer]:
        """List active transfers from active_transfers table."""
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT * FROM active_transfers ORDER BY started_at ASC, transfer_id ASC;"
            ).fetchall()
            items = [self._row_to_active_transfer(r) for r in rows]
        if include_stale:
            return items
        cutoff = time.time() - stale_after_seconds
        return [
            item
            for item in items
            if item.updated_at >= cutoff and (item.pid <= 0 or _pid_is_alive(item.pid))
        ]

    def clear_stale_transfers(
        self,
        max_age_seconds: float = 3600.0,
        *,
        check_dead_pid: bool = True,
    ) -> int:
        """Remove active_transfers rows whose PID is dead or updated_at is older than max_age."""
        now = time.time()
        cutoff = now - max_age_seconds
        current = self.get_active_transfers(include_stale=True)
        stale_ids = [
            item.transfer_id
            for item in current
            if item.updated_at < cutoff
            or (check_dead_pid and item.pid > 0 and not _pid_is_alive(item.pid))
        ]
        if not stale_ids:
            return 0
        with self._write_tx() as conn:
            conn.executemany(
                "DELETE FROM active_transfers WHERE transfer_id = ?;",
                [(tid,) for tid in stale_ids],
            )
        return len(stale_ids)

    # --- replica_manifest ---

    @staticmethod
    def _row_to_replica_manifest(row: sqlite3.Row) -> ReplicaManifestEntry:
        raw_type = str(row["entry_type"])
        entry_type: Literal["file", "symlink"] = (
            "symlink" if raw_type == "symlink" else "file"
        )
        blake2b_val = str(row["blake2b"])
        synced_at = float(row["synced_at"])
        row_cols = set(row.keys())
        if "verified_at" in row_cols:
            verified_at = float(row["verified_at"])
        else:
            verified_at = synced_at if blake2b_val else 0.0
        return ReplicaManifestEntry(
            unit_rel=decode_fs_text(str(row["unit_rel"])),
            file_rel=decode_fs_text(str(row["file_rel"])),
            entry_type=entry_type,
            size_bytes=int(row["size_bytes"]),
            mtime_ns=int(row["mtime_ns"]),
            blake2b=blake2b_val,
            symlink_target=decode_fs_text(str(row["symlink_target"])),
            disks_csv=str(row["disks_csv"]),
            synced_at=synced_at,
            verified_at=verified_at,
        )

    def upsert_replica_manifest(self, entry: ReplicaManifestEntry) -> None:
        """Insert or update a single replica_manifest entry."""
        self.upsert_replica_manifest_batch([entry])

    def upsert_replica_manifest_batch(
        self,
        entries: Sequence[ReplicaManifestEntry],
        *,
        chunk_size: int = 2000,
    ) -> None:
        """Insert or update replica_manifest entries in bounded chunked transactions."""
        if chunk_size < 1:
            raise ValueError(f"Invalid chunk_size={chunk_size}: must be >= 1.")
        if not entries:
            return
        rows: list[tuple[object, ...]] = []
        for entry in entries:
            if entry.entry_type not in ("file", "symlink"):
                raise ValueError(
                    f"Invalid replica manifest entry_type {entry.entry_type!r}: "
                    "expected file or symlink"
                )
            rows.append(
                (
                    encode_fs_text(entry.unit_rel),
                    encode_fs_text(entry.file_rel),
                    entry.entry_type,
                    entry.size_bytes,
                    entry.mtime_ns,
                    _sanitize_utf8_text(entry.blake2b),
                    encode_fs_text(entry.symlink_target),
                    _sanitize_utf8_text(entry.disks_csv),
                    entry.synced_at,
                    entry.verified_at,
                )
            )
        sql = (
            "INSERT INTO replica_manifest("
            "unit_rel, file_rel, entry_type, size_bytes, mtime_ns, "
            "blake2b, symlink_target, disks_csv, synced_at, verified_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(unit_rel, file_rel) DO UPDATE SET "
            "entry_type = excluded.entry_type, "
            "size_bytes = excluded.size_bytes, "
            "mtime_ns = excluded.mtime_ns, "
            "blake2b = excluded.blake2b, "
            "symlink_target = excluded.symlink_target, "
            "disks_csv = excluded.disks_csv, "
            "synced_at = excluded.synced_at, "
            "verified_at = excluded.verified_at;"
        )
        for chunk in _chunked(rows, chunk_size):
            with self._write_tx() as conn:
                conn.executemany(sql, chunk)

    def get_replica_manifest(self, unit_rel: str, file_rel: str) -> ReplicaManifestEntry | None:
        """Fetch a single replica_manifest entry by (unit_rel, file_rel)."""
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT * FROM replica_manifest WHERE unit_rel = ? AND file_rel = ?;",
                (encode_fs_text(unit_rel), encode_fs_text(file_rel)),
            ).fetchone()
            return self._row_to_replica_manifest(row) if row is not None else None

    def get_replica_manifest_for_unit(self, unit_rel: str) -> dict[str, ReplicaManifestEntry]:
        """Return all replica_manifest entries for unit_rel keyed by file_rel."""
        with self._lock:
            if self._conn is None:
                return {}
            rows = self._conn.execute(
                "SELECT * FROM replica_manifest WHERE unit_rel = ? ORDER BY file_rel ASC;",
                (encode_fs_text(unit_rel),),
            ).fetchall()
            entries = [self._row_to_replica_manifest(r) for r in rows]
            return {e.file_rel: e for e in entries}

    def list_replica_manifest(self) -> list[ReplicaManifestEntry]:
        """Return all replica_manifest entries ordered by (unit_rel, file_rel)."""
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT * FROM replica_manifest ORDER BY unit_rel ASC, file_rel ASC;"
            ).fetchall()
            return [self._row_to_replica_manifest(r) for r in rows]

    def list_manifest_unit_rels(self) -> list[str]:
        """Return distinct unit_rel values present in replica_manifest ordered ascending."""
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT DISTINCT unit_rel FROM replica_manifest ORDER BY unit_rel ASC;"
            ).fetchall()
            return [decode_fs_text(str(r["unit_rel"])) for r in rows]

    def fetch_unbaselined_files(self, limit: int) -> list[ReplicaManifestEntry]:
        """Fetch up to limit regular-file manifest rows lacking a BLAKE2b digest."""
        if limit <= 0:
            return []
        with self._lock:
            if self._conn is None:
                return []
            rows = self._conn.execute(
                "SELECT * FROM replica_manifest "
                "WHERE entry_type = 'file' AND blake2b = '' "
                "ORDER BY unit_rel ASC, file_rel ASC "
                "LIMIT ?;",
                (limit,),
            ).fetchall()
            return [self._row_to_replica_manifest(r) for r in rows]

    def fetch_oldest_verified_files(
        self,
        limit: int,
        *,
        max_verified_at: float | None = None,
    ) -> list[ReplicaManifestEntry]:
        """Fetch up to limit baselined files ordered oldest-verified-first."""
        if limit <= 0:
            return []
        with self._lock:
            if self._conn is None:
                return []
            params: list[object] = []
            bound_clause = ""
            if max_verified_at is not None:
                bound_clause = "AND verified_at <= ? "
                params.append(max_verified_at)
            params.append(limit)
            sql = (
                "SELECT * FROM replica_manifest "
                f"WHERE entry_type = 'file' AND blake2b != '' {bound_clause}"
                "ORDER BY verified_at ASC "
                "LIMIT ?;"
            )
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_replica_manifest(r) for r in rows]

    def count_manifest_rows(self) -> int:
        """Return total row count in replica_manifest (0 if DB missing)."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM replica_manifest;").fetchone()
            return int(row["cnt"]) if row is not None else 0

    def delete_replica_manifest_entries(
        self,
        pairs: Sequence[tuple[str, str]],
        *,
        chunk_size: int = 2000,
    ) -> int:
        """Delete specified (unit_rel, file_rel) rows in bounded chunked transactions."""
        if chunk_size < 1:
            raise ValueError(f"Invalid chunk_size={chunk_size}: must be >= 1.")
        if not pairs:
            return 0
        encoded_pairs = [(encode_fs_text(u), encode_fs_text(f)) for u, f in pairs]
        deleted = 0
        for chunk in _chunked(encoded_pairs, chunk_size):
            with self._write_tx() as conn:
                cur = conn.executemany(
                    "DELETE FROM replica_manifest WHERE unit_rel = ? AND file_rel = ?;",
                    chunk,
                )
                if cur.rowcount > 0:
                    deleted += cur.rowcount
        return deleted

    # --- replica_conflicts ---

    @staticmethod
    def _row_to_replica_conflict(row: sqlite3.Row) -> ReplicaConflict:
        raw_status = str(row["status"])
        status: Literal["open", "resolved", "dismissed"]
        if raw_status == "resolved":
            status = "resolved"
        elif raw_status == "dismissed":
            status = "dismissed"
        else:
            status = "open"
        return ReplicaConflict(
            conflict_id=str(row["conflict_id"]),
            unit_rel=decode_fs_text(str(row["unit_rel"])),
            file_rel=decode_fs_text(str(row["file_rel"])),
            reason=str(row["reason"]),
            winner_disk=str(row["winner_disk"]),
            winner_size=int(row["winner_size"]),
            winner_mtime_ns=int(row["winner_mtime_ns"]),
            winner_blake2b=str(row["winner_blake2b"]),
            loser_disk=str(row["loser_disk"]),
            loser_size=int(row["loser_size"]),
            loser_mtime_ns=int(row["loser_mtime_ns"]),
            loser_blake2b=str(row["loser_blake2b"]),
            archive_rel=decode_fs_text(str(row["archive_rel"])),
            archive_disks_csv=str(row["archive_disks_csv"]),
            detected_at=float(row["detected_at"]),
            status=status,
            resolved_at=float(row["resolved_at"]),
            note=str(row["note"]),
        )

    def record_replica_conflict(self, conflict: ReplicaConflict) -> None:
        """Insert or update a replica_conflicts record."""
        if conflict.status not in ("open", "resolved", "dismissed"):
            raise ValueError(
                f"Invalid conflict status {conflict.status!r}: "
                "expected open, resolved, or dismissed"
            )
        with self._write_tx() as conn:
            conn.execute(
                "INSERT INTO replica_conflicts("
                "conflict_id, unit_rel, file_rel, reason, "
                "winner_disk, winner_size, winner_mtime_ns, winner_blake2b, "
                "loser_disk, loser_size, loser_mtime_ns, loser_blake2b, "
                "archive_rel, archive_disks_csv, detected_at, status, resolved_at, note"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(conflict_id) DO UPDATE SET "
                "unit_rel = excluded.unit_rel, "
                "file_rel = excluded.file_rel, "
                "reason = excluded.reason, "
                "winner_disk = excluded.winner_disk, "
                "winner_size = excluded.winner_size, "
                "winner_mtime_ns = excluded.winner_mtime_ns, "
                "winner_blake2b = excluded.winner_blake2b, "
                "loser_disk = excluded.loser_disk, "
                "loser_size = excluded.loser_size, "
                "loser_mtime_ns = excluded.loser_mtime_ns, "
                "loser_blake2b = excluded.loser_blake2b, "
                "archive_rel = excluded.archive_rel, "
                "archive_disks_csv = excluded.archive_disks_csv, "
                "detected_at = excluded.detected_at, "
                "status = excluded.status, "
                "resolved_at = excluded.resolved_at, "
                "note = excluded.note;",
                (
                    _sanitize_utf8_text(conflict.conflict_id),
                    encode_fs_text(conflict.unit_rel),
                    encode_fs_text(conflict.file_rel),
                    _sanitize_utf8_text(conflict.reason),
                    _sanitize_utf8_text(conflict.winner_disk),
                    conflict.winner_size,
                    conflict.winner_mtime_ns,
                    _sanitize_utf8_text(conflict.winner_blake2b),
                    _sanitize_utf8_text(conflict.loser_disk),
                    conflict.loser_size,
                    conflict.loser_mtime_ns,
                    _sanitize_utf8_text(conflict.loser_blake2b),
                    encode_fs_text(conflict.archive_rel),
                    _sanitize_utf8_text(conflict.archive_disks_csv),
                    conflict.detected_at,
                    conflict.status,
                    conflict.resolved_at,
                    _sanitize_utf8_text(conflict.note),
                ),
            )

    def get_replica_conflict(self, conflict_id: str) -> ReplicaConflict | None:
        """Fetch a single replica conflict record by conflict_id."""
        with self._lock:
            if self._conn is None:
                return None
            row = self._conn.execute(
                "SELECT * FROM replica_conflicts WHERE conflict_id = ?;",
                (_sanitize_utf8_text(conflict_id),),
            ).fetchone()
            return self._row_to_replica_conflict(row) if row is not None else None

    def list_replica_conflicts(
        self,
        *,
        status: str | None = None,
        unit_rel: str | None = None,
    ) -> list[ReplicaConflict]:
        """List replica conflict records, optionally filtered by status or unit_rel."""
        with self._lock:
            if self._conn is None:
                return []
            clauses: list[str] = []
            params: list[object] = []
            if status is not None:
                clauses.append("status = ?")
                params.append(_sanitize_utf8_text(status))
            if unit_rel is not None:
                clauses.append("unit_rel = ?")
                params.append(encode_fs_text(unit_rel))
            where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
            sql = (
                f"SELECT * FROM replica_conflicts{where_sql} "
                "ORDER BY detected_at ASC, conflict_id ASC;"
            )
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_replica_conflict(r) for r in rows]

    def update_conflict_status(
        self,
        conflict_id: str,
        status: Literal["open", "resolved", "dismissed"],
        *,
        note: str | None = None,
        archive_disks_csv: str | None = None,
    ) -> bool:
        """Update conflict status (and optionally note / archive_disks_csv)."""
        if status not in ("open", "resolved", "dismissed"):
            raise ValueError(
                f"Invalid conflict status {status!r}: expected open, resolved, or dismissed"
            )
        resolved_at = 0.0 if status == "open" else time.time()
        assignments = ["status = ?", "resolved_at = ?"]
        params: list[object] = [status, resolved_at]
        if note is not None:
            assignments.append("note = ?")
            params.append(_sanitize_utf8_text(note))
        if archive_disks_csv is not None:
            assignments.append("archive_disks_csv = ?")
            params.append(_sanitize_utf8_text(archive_disks_csv))
        params.append(_sanitize_utf8_text(conflict_id))
        sql = f"UPDATE replica_conflicts SET {', '.join(assignments)} WHERE conflict_id = ?;"
        with self._write_tx() as conn:
            cur = conn.execute(sql, params)
            return cur.rowcount > 0

    def delete_replica_conflict(self, conflict_id: str) -> bool:
        """Delete a single replica conflict record by conflict_id."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM replica_conflicts WHERE conflict_id = ?;",
                (_sanitize_utf8_text(conflict_id),),
            )
            return cur.rowcount > 0

    def count_open_conflicts(self) -> int:
        """Return the number of replica conflicts currently in 'open' status."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM replica_conflicts WHERE status = 'open';"
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def count_total_conflicts(self) -> int:
        """Return total number of rows in replica_conflicts (0 if DB missing)."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM replica_conflicts;"
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    # --- dir_cache ---

    @staticmethod
    def _row_to_dir_cache_entry(row: sqlite3.Row) -> DirCacheEntry:
        return DirCacheEntry(
            branch_path=decode_fs_text(str(row["branch_path"])),
            unit_rel=decode_fs_text(str(row["unit_rel"])),
            dir_rel=decode_fs_text(str(row["dir_rel"])),
            mtime_ns=int(row["mtime_ns"]),
            ctime_ns=int(row["ctime_ns"]),
            file_count=int(row["file_count"]),
            total_bytes=int(row["total_bytes"]),
            max_mtime_ns=int(row["max_mtime_ns"]),
            has_excluded=bool(row["has_excluded"]),
            last_full_scan_at=float(row["last_full_scan_at"]),
        )

    def get_dir_cache_for_branch(self, branch_path: str) -> dict[tuple[str, str], DirCacheEntry]:
        """Return all dir_cache entries for branch_path keyed by (unit_rel, dir_rel)."""
        with self._lock:
            if self._conn is None:
                return {}
            rows = self._conn.execute(
                "SELECT * FROM dir_cache WHERE branch_path = ? "
                "ORDER BY unit_rel ASC, dir_rel ASC;",
                (encode_fs_text(branch_path),),
            ).fetchall()
            entries = [self._row_to_dir_cache_entry(r) for r in rows]
            return {(e.unit_rel, e.dir_rel): e for e in entries}

    def upsert_dir_cache_batch(
        self,
        entries: Sequence[DirCacheEntry],
        *,
        chunk_size: int = 2000,
    ) -> None:
        """Insert or update dir_cache entries in bounded chunked transactions."""
        if chunk_size < 1:
            raise ValueError(f"Invalid chunk_size={chunk_size}: must be >= 1.")
        if not entries:
            return
        rows = [
            (
                encode_fs_text(e.branch_path),
                encode_fs_text(e.unit_rel),
                encode_fs_text(e.dir_rel),
                e.mtime_ns,
                e.ctime_ns,
                e.file_count,
                e.total_bytes,
                e.max_mtime_ns,
                1 if e.has_excluded else 0,
                e.last_full_scan_at,
            )
            for e in entries
        ]
        sql = (
            "INSERT INTO dir_cache("
            "branch_path, unit_rel, dir_rel, mtime_ns, ctime_ns, "
            "file_count, total_bytes, max_mtime_ns, has_excluded, last_full_scan_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(branch_path, unit_rel, dir_rel) DO UPDATE SET "
            "mtime_ns = excluded.mtime_ns, "
            "ctime_ns = excluded.ctime_ns, "
            "file_count = excluded.file_count, "
            "total_bytes = excluded.total_bytes, "
            "max_mtime_ns = excluded.max_mtime_ns, "
            "has_excluded = excluded.has_excluded, "
            "last_full_scan_at = excluded.last_full_scan_at;"
        )
        for chunk in _chunked(rows, chunk_size):
            with self._write_tx() as conn:
                conn.executemany(sql, chunk)

    def delete_dir_cache_entries(
        self,
        branch_path: str,
        pairs: Sequence[tuple[str, str]],
        *,
        chunk_size: int = 2000,
    ) -> int:
        """Delete specified (unit_rel, dir_rel) dir_cache rows for branch_path in chunks."""
        if chunk_size < 1:
            raise ValueError(f"Invalid chunk_size={chunk_size}: must be >= 1.")
        if not pairs:
            return 0
        enc_branch = encode_fs_text(branch_path)
        encoded = [(enc_branch, encode_fs_text(u), encode_fs_text(d)) for u, d in pairs]
        deleted = 0
        for chunk in _chunked(encoded, chunk_size):
            with self._write_tx() as conn:
                cur = conn.executemany(
                    "DELETE FROM dir_cache "
                    "WHERE branch_path = ? AND unit_rel = ? AND dir_rel = ?;",
                    chunk,
                )
                if cur.rowcount > 0:
                    deleted += cur.rowcount
        return deleted

    def clear_dir_cache_for_branch(self, branch_path: str) -> int:
        """Delete all dir_cache entries belonging to branch_path."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM dir_cache WHERE branch_path = ?;",
                (encode_fs_text(branch_path),),
            )
            return max(0, cur.rowcount)

    def count_dir_cache_rows(self) -> int:
        """Return total number of rows in dir_cache (0 if DB missing)."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM dir_cache;").fetchone()
            return int(row["cnt"]) if row is not None else 0

    # --- integrity pacing & health ---

    def get_integrity_pacing_state(self) -> dict[str, str]:
        """Read persisted integrity pacing metadata entries from db_meta."""
        with self._lock:
            if self._conn is None:
                return {}
            rows = self._conn.execute(
                "SELECT key, value FROM db_meta "
                "WHERE key >= ? AND key < ? ORDER BY key ASC;",
                (_INTEGRITY_PACING_PREFIX, _INTEGRITY_PACING_PREFIX_END),
            ).fetchall()
            prefix_len = len(_INTEGRITY_PACING_PREFIX)
            return {str(r["key"])[prefix_len:]: str(r["value"]) for r in rows}

    def set_integrity_pacing_state(self, state: Mapping[str, str]) -> None:
        """Atomically persist integrity pacing metadata entries in db_meta."""
        rows = [
            (
                _INTEGRITY_PACING_PREFIX + _sanitize_utf8_text(str(k)),
                _sanitize_utf8_text(str(v)),
            )
            for k, v in state.items()
        ]
        with self._write_tx() as conn:
            conn.execute(
                "DELETE FROM db_meta WHERE key >= ? AND key < ?;",
                (_INTEGRITY_PACING_PREFIX, _INTEGRITY_PACING_PREFIX_END),
            )
            if rows:
                conn.executemany(
                    "INSERT INTO db_meta(key, value) VALUES (?, ?);",
                    rows,
                )

    def get_integrity_metrics(
        self,
        now_ts: float | None = None,
        verify_deadline_seconds: int = 30 * 86400,
    ) -> IntegrityHealthSummary:
        """Compute aggregate baselining, deadline-verification, and pacing metrics."""
        eff_now = time.time() if now_ts is None else float(now_ts)
        deadline_sec = int(verify_deadline_seconds)
        pacing = self.get_integrity_pacing_state()

        def _parse_float(key: str) -> float:
            raw = pacing.get(key, "")
            if not raw:
                return 0.0
            try:
                val = float(raw)
            except ValueError:
                return 0.0
            if not math.isfinite(val):
                return 0.0
            return max(0.0, val)

        budget_deficit = pacing.get("budget_deficit", "").strip().lower() in (
            "1",
            "true",
            "yes",
        )
        budget_deficit_streak = int(_parse_float("budget_deficit_streak"))
        required_bytes_per_pass = int(_parse_float("required_bytes_per_pass"))
        achieved_bytes_per_pass = int(_parse_float("achieved_bytes_per_pass"))
        last_pass_at = _parse_float("last_pass_at")

        with self._lock:
            if self._conn is None:
                return IntegrityHealthSummary(
                    budget_deficit=budget_deficit,
                    budget_deficit_streak=budget_deficit_streak,
                    required_bytes_per_pass=required_bytes_per_pass,
                    achieved_bytes_per_pass=achieved_bytes_per_pass,
                    last_pass_at=last_pass_at,
                )

            cutoff = eff_now - float(deadline_sec)
            row = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS tracked_files,
                    COALESCE(SUM(CASE WHEN blake2b != '' THEN 1 ELSE 0 END), 0)
                        AS baselined_files,
                    COALESCE(SUM(CASE WHEN blake2b = '' THEN 1 ELSE 0 END), 0)
                        AS unbaselined_files,
                    COALESCE(SUM(size_bytes), 0) AS total_bytes,
                    COALESCE(SUM(CASE WHEN blake2b != '' THEN size_bytes ELSE 0 END), 0)
                        AS baselined_bytes,
                    COALESCE(
                        SUM(
                            CASE WHEN blake2b != '' AND verified_at > 0.0
                                AND (? <= 0 OR verified_at >= ?) THEN 1 ELSE 0 END
                        ),
                        0
                    ) AS verified_within_deadline,
                    COALESCE(
                        SUM(
                            CASE WHEN blake2b != '' AND ? > 0
                                AND (verified_at <= 0.0 OR verified_at < ?) THEN 1 ELSE 0 END
                        ),
                        0
                    ) AS overdue_files,
                    COALESCE(
                        MIN(CASE WHEN blake2b != '' AND verified_at > 0.0 THEN verified_at END),
                        0.0
                    ) AS oldest_verified_at
                FROM replica_manifest
                WHERE entry_type = 'file';
                """,
                (deadline_sec, cutoff, deadline_sec, cutoff),
            ).fetchone()

        if row is None:
            return IntegrityHealthSummary(
                budget_deficit=budget_deficit,
                budget_deficit_streak=budget_deficit_streak,
                required_bytes_per_pass=required_bytes_per_pass,
                achieved_bytes_per_pass=achieved_bytes_per_pass,
                last_pass_at=last_pass_at,
            )

        oldest_verified_at = float(row["oldest_verified_at"])
        oldest_age = max(0.0, eff_now - oldest_verified_at) if oldest_verified_at > 0.0 else 0.0
        return IntegrityHealthSummary(
            tracked_files=int(row["tracked_files"]),
            baselined_files=int(row["baselined_files"]),
            unbaselined_files=int(row["unbaselined_files"]),
            total_bytes=int(row["total_bytes"]),
            baselined_bytes=int(row["baselined_bytes"]),
            verified_within_deadline=int(row["verified_within_deadline"]),
            overdue_files=int(row["overdue_files"]),
            oldest_verified_at=oldest_verified_at,
            oldest_unverified_age_seconds=oldest_age,
            budget_deficit=budget_deficit,
            budget_deficit_streak=budget_deficit_streak,
            required_bytes_per_pass=required_bytes_per_pass,
            achieved_bytes_per_pass=achieved_bytes_per_pass,
            last_pass_at=last_pass_at,
        )

    @staticmethod
    def inspect_db_health(
        vault_name: str,
        state_dir: Path | str | None = None,
    ) -> DbHealthStatus:
        """Inspect a vault SQLite state DB read-only and return DbHealthStatus."""
        validate_name(vault_name)
        base_dir = Path(state_dir) if state_dir is not None else get_state_dir()
        db_path = base_dir / "vaults" / f"{vault_name}.db"
        if not db_path.exists() and not db_path.is_symlink():
            return DbHealthStatus(
                vault=vault_name,
                db_path=str(db_path),
                status="missing",
                detail="database file does not exist",
            )
        if not db_path.is_file():
            return DbHealthStatus(
                vault=vault_name,
                db_path=str(db_path),
                status="corrupt",
                detail="database path is not a regular file",
            )
        try:
            size_bytes = db_path.stat().st_size
        except OSError as exc:
            return DbHealthStatus(
                vault=vault_name,
                db_path=str(db_path),
                status="corrupt",
                detail=str(exc),
            )
        if size_bytes == 0:
            return DbHealthStatus(
                vault=vault_name,
                db_path=str(db_path),
                status="corrupt",
                size_bytes=0,
                detail="empty 0-byte database file",
            )

        try:
            with VaultStateDB(vault_name, state_dir=base_dir, readonly=True) as db:
                ok, qc_detail = db.quick_integrity_check()
                if not ok:
                    schema_ver = ""
                    jmode = ""
                    smode = ""
                    try:
                        schema_ver = db.schema_version
                        jmode = db.journal_mode
                        smode = db.sync_mode
                    except sqlite3.DatabaseError:
                        pass
                    return DbHealthStatus(
                        vault=vault_name,
                        db_path=str(db_path),
                        status="corrupt",
                        size_bytes=size_bytes,
                        schema_version=schema_ver,
                        journal_mode=jmode,
                        sync_mode=smode,
                        detail=qc_detail,
                    )
                return DbHealthStatus(
                    vault=vault_name,
                    db_path=str(db_path),
                    status="ok",
                    size_bytes=size_bytes,
                    schema_version=db.schema_version,
                    journal_mode=db.journal_mode,
                    sync_mode=db.sync_mode,
                    manifest_rows=db.count_manifest_rows(),
                    dir_cache_rows=db.count_dir_cache_rows(),
                    conflict_rows=db.count_total_conflicts(),
                    detail=qc_detail,
                )
        except (sqlite3.DatabaseError, OSError) as exc:
            return DbHealthStatus(
                vault=vault_name,
                db_path=str(db_path),
                status="corrupt",
                size_bytes=size_bytes,
                detail=str(exc),
            )

    @staticmethod
    def quarantine_corrupt_db(
        vault_name: str,
        state_dir: Path | str | None = None,
        *,
        vault_user: str = "",
        vault_group: str = "",
    ) -> Path | None:
        """Atomically quarantine <vault>.db* to .db.corrupt.<ts> and recreate a fresh v1 DB."""
        validate_name(vault_name)
        base_dir = Path(state_dir) if state_dir is not None else get_state_dir()
        vaults_dir = base_dir / "vaults"
        db_path = vaults_dir / f"{vault_name}.db"
        journal_path = vaults_dir / f"{vault_name}.db-journal"
        wal_path = vaults_dir / f"{vault_name}.db-wal"
        shm_path = vaults_dir / f"{vault_name}.db-shm"

        sidecars = (db_path, journal_path, wal_path, shm_path)
        if not any(p.exists() or p.is_symlink() for p in sidecars):
            return None

        ts = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
        quarantine_path = vaults_dir / f"{vault_name}.db.corrupt.{ts}"
        suffix = 1
        while (
            quarantine_path.exists()
            or quarantine_path.is_symlink()
            or Path(f"{quarantine_path}-journal").exists()
        ):
            quarantine_path = vaults_dir / f"{vault_name}.db.corrupt.{ts}.{suffix}"
            suffix += 1

        if db_path.exists() or db_path.is_symlink():
            os.replace(db_path, quarantine_path)
        if journal_path.exists() or journal_path.is_symlink():
            os.replace(journal_path, Path(f"{quarantine_path}-journal"))
        if wal_path.exists() or wal_path.is_symlink():
            os.replace(wal_path, Path(f"{quarantine_path}-wal"))
        if shm_path.exists() or shm_path.is_symlink():
            os.replace(shm_path, Path(f"{quarantine_path}-shm"))

        with VaultStateDB(
            vault_name,
            state_dir=base_dir,
            readonly=False,
        ) as fresh_db:
            new_db_path = fresh_db.db_path

        uid = -1
        gid = -1
        if os.geteuid() == 0 and (vault_user or vault_group):
            if vault_user:
                try:
                    pw = pwd.getpwnam(vault_user)
                    uid = pw.pw_uid
                    gid = pw.pw_gid
                except KeyError:
                    pass
            if vault_group:
                try:
                    gid = grp.getgrnam(vault_group).gr_gid
                except KeyError:
                    pass

        new_journal = Path(f"{new_db_path}-journal")
        for target_p in (new_db_path, new_journal):
            if target_p == new_journal and not target_p.exists():
                fd = os.open(target_p, os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o644)
                os.close(fd)
            if target_p.exists():
                os.chmod(target_p, 0o644)
                if uid != -1 or gid != -1:
                    os.chown(target_p, uid, gid)

        dir_fd = os.open(vaults_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.fsync(dir_fd)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.EBADF):
                raise
        finally:
            os.close(dir_fd)

        return quarantine_path


class PoolStateDB(_SQLiteBase):
    """Per-pool SQLite state store under <state_dir>/pools/<pool>.db."""

    def __init__(
        self,
        pool_name: str,
        state_dir: Path | str | None = None,
        *,
        readonly: bool = False,
    ) -> None:
        validate_name(pool_name)
        self._pool_name = pool_name
        self._state_dir = Path(state_dir) if state_dir is not None else get_state_dir()
        db_path = self._state_dir / "pools" / f"{pool_name}.db"
        super().__init__(db_path, schema_sql=_POOL_SCHEMA_SQL, readonly=readonly)

    @property
    def pool_name(self) -> str:
        """Return the pool name owning this state DB."""
        return self._pool_name

    @property
    def state_dir(self) -> Path:
        """Return the root Pelago state directory."""
        return self._state_dir

    @staticmethod
    def _row_to_reap_event(row: sqlite3.Row) -> ReapEvent:
        return ReapEvent(
            timestamp=float(row["timestamp"]),
            pool_name=str(row["pool_name"]),
            src_vault=str(row["src_vault"]),
            target_vault=str(row["target_vault"]),
            disk=str(row["disk"]),
            unit_type=str(row["unit_type"]),
            rel_path=decode_fs_text(str(row["rel_path"])),
            size_bytes=int(row["size_bytes"]),
        )

    def record_reap(self, event: ReapEvent) -> int:
        """Persist a ReapEvent and return its inserted row id."""
        with self._write_tx() as conn:
            cur = conn.execute(
                "INSERT INTO reap_events("
                "timestamp, pool_name, src_vault, target_vault, disk, unit_type, rel_path, size_bytes"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?);",
                (
                    event.timestamp,
                    event.pool_name or self._pool_name,
                    event.src_vault,
                    event.target_vault,
                    event.disk,
                    event.unit_type,
                    encode_fs_text(event.rel_path),
                    event.size_bytes,
                ),
            )
            assert cur.lastrowid is not None
            return int(cur.lastrowid)

    def list_reap_events(
        self,
        *,
        limit: int | None = None,
        since: float | None = None,
        disk: str | None = None,
    ) -> list[ReapEvent]:
        """Query persisted reap events in chronological order."""
        with self._lock:
            if self._conn is None:
                return []
            clauses: list[str] = []
            params: list[object] = []
            if since is not None:
                clauses.append("timestamp >= ?")
                params.append(since)
            if disk is not None:
                clauses.append("disk = ?")
                params.append(disk)
            where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
            if limit is not None:
                sql = (
                    f"SELECT * FROM (SELECT * FROM reap_events{where_sql} "
                    "ORDER BY timestamp DESC, id DESC LIMIT ?) ORDER BY timestamp ASC, id ASC;"
                )
                params.append(limit)
            else:
                sql = f"SELECT * FROM reap_events{where_sql} ORDER BY timestamp ASC, id ASC;"
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_reap_event(r) for r in rows]

    def total_reaped_bytes(self) -> int:
        """Return total bytes reaped across all recorded events in this pool."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute(
                "SELECT COALESCE(SUM(size_bytes), 0) AS total FROM reap_events;"
            ).fetchone()
            return int(row["total"]) if row is not None else 0

    def count_reap_events(self) -> int:
        """Return total number of recorded reap events."""
        with self._lock:
            if self._conn is None:
                return 0
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM reap_events;").fetchone()
            return int(row["cnt"]) if row is not None else 0

    def last_reap_event(self) -> ReapEvent | None:
        """Return the most recent ReapEvent, or None if none recorded."""
        events = self.list_reap_events(limit=1)
        return events[-1] if events else None


def list_staged_relpaths_across_pool(
    vault_names: Sequence[str] | None = None,
    stage_root: str | None = None,
    *,
    state_dir: Path | str | None = None,
) -> dict[str, list[CatalogEntry]]:
    """Query staging_catalog entries across sibling vault DBs using ?mode=ro readers."""
    base_dir = Path(state_dir) if state_dir is not None else get_state_dir()
    if vault_names is None:
        vaults_dir = base_dir / "vaults"
        if not vaults_dir.is_dir():
            return {}
        names = sorted(p.stem for p in vaults_dir.glob("*.db") if p.is_file())
    else:
        names = list(vault_names)

    root_clean: str | None = None
    if stage_root is not None:
        root_clean = (stage_root.rstrip("/") or "/") if stage_root else ""
    results: dict[str, list[CatalogEntry]] = {}
    for vname in names:
        with VaultStateDB(vname, state_dir=base_dir, readonly=True) as vdb:
            entries = vdb.list_catalog_entries()
            if root_clean is not None:
                if root_clean == "":
                    entries = [e for e in entries if e.stage_root == ""]
                else:
                    prefix = "/" if root_clean == "/" else root_clean + "/"
                    entries = [
                        e
                        for e in entries
                        if e.stage_root == root_clean
                        or e.stage_root.rstrip("/") == root_clean
                        or e.stage_root.startswith(prefix)
                    ]
            results[vname] = entries
    return results
