"""Direct-ANSI single-screen live monitor (`pelago top` / `pelago-top`) for Pelago."""

from __future__ import annotations

import json
import os
import re
import select
import signal
import socket
import sqlite3
import sys
import termios
import time
import tty
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import FrameType
from typing import Any

from pelago import __version__, get_conf_dir, get_log_dir, get_pool_dir, get_state_dir
from pelago.conf import (
    ConfigError,
    list_pools,
    list_vaults,
    load_pool_config,
    load_vault_config,
)
from pelago.ctl import (
    _aggregate_pool_integrity,
    _collect_vault_db_and_integrity,
    verify_mirror_target,
)
from pelago.models import (
    ActiveTransfer,
    DiskState,
    MountEntry,
    PoolConfig,
    TransferKind,
    VaultConfig,
    format_human_bytes,
    resolve_disk_mount_path,
)
from pelago.planner import compute_reapable_headroom
from pelago.scanner import (
    resolve_vault_branch_specs,
    scan_files_in_root,
    scan_pool_snapshot,
)
from pelago.state_db import CatalogEntry, MirrorStateRecord, VaultStateDB
from pelago.sys_ops import (
    FileLock,
    SystemBackend,
    find_mount_for_path,
    get_backend,
    mirror_lock_path,
    safe_display,
)

__all__ = [
    "ReapableCacheEntry",
    "char_display_width",
    "clip_ansi_line",
    "collect_top_snapshot",
    "compute_diskstats_deltas",
    "display_width",
    "fit_log_line",
    "middle_truncate",
    "parse_diskstats",
    "render_help_lines",
    "render_top_lines",
    "run_top_cli",
    "strip_ansi",
]

_ANSI_CSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_ANSI_SGR_TOKEN_RE = re.compile(r"(\x1b\[[0-9;]*m)")

_LOG_ARROW_RE = re.compile(
    r"^(.+\s)((?:/[^\s:]+|disk[0-9]+):)(.+?)(\s+(?:\([^()]*\)\s+)?->\s+.+)$"
)
_LOG_SIZE_RE = re.compile(
    r"^(.+\s)((?:/[^\s:]+|disk[0-9]+):)(.+)(\s+\([0-9]+(?:\.[0-9]+)?\s+(?:B|KiB|MiB|GiB|TiB|PiB)\).*)$"
)
_LOG_PAREN_RE = re.compile(
    r"^(.+\s)((?:/[^\s:]+|disk[0-9]+):)(.+)(\s+\([^()]*(?:\([^()]*\)[^()]*)*\).*)$"
)
_LOG_QUOTED_RE = re.compile(r"^(.+')([^']+)('.*)$")

_KIND_TAG_MAP: dict[TransferKind, str] = {
    TransferKind.EQUALIZE: "EQUALIZE",
    TransferKind.CONSOLIDATE: "CONSOLIDATE",
    TransferKind.REPLICATE: "REPLICATE",
    TransferKind.EVACUATE: "EVACUATE",
    TransferKind.STAGE_SYNC: "STAGE-SYNC",
    TransferKind.STAGE_BACKFILL: "STAGE-BACKFILL",
    TransferKind.MIRROR: "MIRROR-SYNC",
    TransferKind.MIGRATE: "MIGRATE",
    TransferKind.SCRUB_HEAL: "SCRUB-HEAL",
    TransferKind.CONFLICT_ARCHIVE: "CONFLICT-ARC",
}


@dataclass(slots=True)
class ReapableCacheEntry:
    """30-second TTL cache entry for pool reapable headroom."""

    captured_at: float
    total_bytes: int
    total_files: int
    by_disk: dict[str, int]
    reapable_vaults: tuple[str, ...]


@dataclass(slots=True)
class TopTrackerState:
    """Mutable per-frame delta state across live TUI ticks."""

    prev_xfer_bytes: dict[str, int] = field(default_factory=dict)
    prev_xfer_ts: dict[str, float] = field(default_factory=dict)
    prev_tmp_bytes: dict[str, int] = field(default_factory=dict)
    prev_tmp_ts: dict[str, float] = field(default_factory=dict)
    prev_diskstats: dict[str, tuple[int, int]] = field(default_factory=dict)
    prev_diskstats_ts: float = 0.0
    reap_cache: dict[str, ReapableCacheEntry] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Palette:
    rst: str = ""
    bold: str = ""
    dim: str = ""
    cyan: str = ""
    bcyan: str = ""
    green: str = ""
    yellow: str = ""
    red: str = ""
    bmagenta: str = ""

    @classmethod
    def for_color(cls, enabled: bool) -> _Palette:
        if not enabled:
            return cls()
        return cls(
            rst="\033[0m",
            bold="\033[1m",
            dim="\033[2m",
            cyan="\033[36m",
            bcyan="\033[1;36m",
            green="\033[32m",
            yellow="\033[33m",
            red="\033[31m",
            bmagenta="\033[1;35m",
        )


def strip_ansi(text: str) -> str:
    """Remove ANSI CSI/SGR escape sequences from text."""
    return _ANSI_CSI_RE.sub("", text)


def char_display_width(ch: str) -> int:
    """Return terminal column width of a single Unicode code point using east_asian_width."""
    if not ch:
        return 0
    code = ord(ch)
    if code < 32 or code == 0x7F:
        return 0
    if unicodedata.combining(ch) or unicodedata.category(ch).startswith("M"):
        return 0
    if unicodedata.east_asian_width(ch) in ("F", "W"):
        return 2
    return 1


def display_width(text: str) -> int:
    """Measure visible terminal column width of text ignoring ANSI CSI/SGR codes."""
    clean = strip_ansi(text.replace("\r", "").replace("\t", " "))
    return sum(char_display_width(ch) for ch in clean)


def _prefix_by_width(text: str, max_cols: int) -> tuple[str, int]:
    if max_cols <= 0:
        return "", 0
    out: list[str] = []
    cols = 0
    for ch in text:
        w = char_display_width(ch)
        if cols + w > max_cols:
            break
        out.append(ch)
        cols += w
    return "".join(out), cols


def _suffix_by_width(text: str, max_cols: int) -> tuple[str, int]:
    if max_cols <= 0:
        return "", 0
    out: list[str] = []
    cols = 0
    for ch in reversed(text):
        w = char_display_width(ch)
        if cols + w > max_cols:
            break
        out.append(ch)
        cols += w
    out.reverse()
    return "".join(out), cols


def middle_truncate(text: str, max_cols: int) -> str:
    """Middle-truncate text to max_cols visible columns (~55% front, ~45% end around '...')."""
    if max_cols <= 0:
        return ""
    if display_width(text) <= max_cols:
        return text
    if max_cols <= 3:
        pref, _ = _prefix_by_width(text, max_cols)
        return pref
    avail = max_cols - 3
    head_budget = max(1, (avail * 55 + 50) // 100)
    head_str, head_used = _prefix_by_width(text, head_budget)
    tail_budget = avail - head_used
    tail_str, _ = _suffix_by_width(text, tail_budget)
    if tail_str:
        return f"{head_str}...{tail_str}"
    return f"{head_str}..."


def clip_ansi_line(
    line: str,
    max_cols: int,
    *,
    reset_seq: str = "\033[0m",
) -> tuple[str, int]:
    """Clip an ANSI-styled line to max_cols visible columns without splitting wide chars."""
    clean = line.replace("\r", "").replace("\t", " ")
    vis = display_width(clean)
    if max_cols <= 0 or vis <= max_cols:
        return clean, vis

    ellipsis = "..." if max_cols > 3 else ""
    limit = max_cols - 3 if max_cols > 3 else max_cols

    out: list[str] = []
    rem = limit
    used = 0
    in_style = False

    tokens = _ANSI_SGR_TOKEN_RE.split(clean)
    for tok in tokens:
        if not tok:
            continue
        if tok.startswith("\x1b[") and tok.endswith("m"):
            out.append(tok)
            in_style = tok not in ("\033[0m", "\033[m")
            continue
        for ch in tok:
            w = char_display_width(ch)
            if used + w > rem:
                rem = 0
                break
            out.append(ch)
            used += w
        if rem == 0:
            break

    out.append(ellipsis)
    used += len(ellipsis)
    if in_style and reset_seq:
        out.append(reset_seq)
    return "".join(out), used


def fit_log_line(line: str, max_cols: int) -> str:
    """Fit a reconciler log line to max_cols, middle-truncating structured file/unit names."""
    clean = line.replace("\r", "").replace("\t", " ")
    if max_cols <= 0 or display_width(clean) <= max_cols:
        return clean

    for pat in (_LOG_ARROW_RE, _LOG_SIZE_RE, _LOG_PAREN_RE):
        m = pat.match(clean)
        if m is not None:
            p1, p2, p4, p5 = m.group(1), m.group(2), m.group(3), m.group(4)
            budget = max_cols - display_width(p1) - display_width(p2) - display_width(p5)
            if budget < 12 and len(p2) > 14:
                src_dir = p2[:-1]
                src_short = f".../{os.path.basename(src_dir)}"
                if len(src_short) + 1 < len(p2) and len(src_short) <= 13:
                    p2 = f"{src_short}:"
                else:
                    p2 = f"{middle_truncate(src_dir, 13)}:"
                budget = max_cols - display_width(p1) - display_width(p2) - display_width(p5)
            if budget >= 7:
                clean = f"{p1}{p2}{middle_truncate(p4, budget)}{p5}"
            break
    else:
        mq = _LOG_QUOTED_RE.match(clean)
        if mq is not None:
            p1, p2, p3 = mq.group(1), mq.group(2), mq.group(3)
            q_budget = max_cols - display_width(p1) - display_width(p3)
            if q_budget >= 7:
                clean = f"{p1}{middle_truncate(p2, q_budget)}{p3}"

    if display_width(clean) > max_cols:
        if max_cols <= 3:
            clean, _ = _prefix_by_width(clean, max_cols)
        else:
            pref, _ = _prefix_by_width(clean, max_cols - 3)
            clean = f"{pref}..."
    return clean


def parse_diskstats(content: str) -> dict[str, tuple[int, int]]:
    """Parse Linux /proc/diskstats text into {dev_name: (read_bytes, write_bytes)}."""
    out: dict[str, tuple[int, int]] = {}
    for line in content.splitlines():
        fields = line.split()
        if len(fields) < 10:
            continue
        dev = fields[2]
        try:
            sectors_read = int(fields[5])
            sectors_written = int(fields[9])
        except ValueError:
            continue
        out[dev] = (sectors_read * 512, sectors_written * 512)
    return out


def compute_diskstats_deltas(
    prev: Mapping[str, tuple[int, int]],
    curr: Mapping[str, tuple[int, int]],
    dt_seconds: float,
    *,
    noise_threshold_bps: int = 512 * 1024,
) -> dict[str, tuple[int, int]]:
    """Compute per-device (read_bps, write_bps) deltas across two diskstats snapshots."""
    if dt_seconds <= 0.0:
        return {}
    deltas: dict[str, tuple[int, int]] = {}
    for dev, (cr, cw) in curr.items():
        if dev not in prev:
            continue
        pr, pw = prev[dev]
        dr = max(0, cr - pr)
        dw = max(0, cw - pw)
        r_bps = int(dr / dt_seconds)
        w_bps = int(dw / dt_seconds)
        if r_bps < noise_threshold_bps:
            r_bps = 0
        if w_bps < noise_threshold_bps:
            w_bps = 0
        deltas[dev] = (r_bps, w_bps)
    return deltas


def _read_proc_diskstats(proc_diskstats_path: Path = Path("/proc/diskstats")) -> dict[str, tuple[int, int]]:
    if not proc_diskstats_path.is_file():
        return {}
    try:
        return parse_diskstats(proc_diskstats_path.read_text(encoding="utf-8", errors="replace"))
    except OSError:
        return {}


def _resolve_block_dev_for_path(
    mpath: str,
    mounts: Sequence[MountEntry],
    diskstats: Mapping[str, tuple[int, int]],
) -> str:
    if not diskstats:
        return ""
    entry = find_mount_for_path(mpath, mounts=mounts)
    if entry is None or not entry.source.startswith("/dev/"):
        return ""
    real_dev = os.path.realpath(entry.source)
    if not real_dev.startswith("/dev/"):
        return ""
    dev_name = real_dev[len("/dev/") :]
    if dev_name in diskstats:
        return dev_name
    stripped = dev_name.rstrip("0123456789")
    if stripped.endswith("p") and stripped[:-1] in diskstats:
        return stripped[:-1]
    if stripped in diskstats:
        return stripped
    return ""


def _fmt_duration_short(seconds: int) -> str:
    s = max(0, int(seconds))
    if s >= 3600:
        return f"{s // 3600}h{(s % 3600) // 60:02d}m"
    if s >= 60:
        return f"{s // 60}m{s % 60:02d}s"
    return f"{s}s"


def _fmt_rate(bps: int) -> str:
    if bps <= 0:
        return "--"
    if bps >= 1024**3:
        return f"{bps / (1024**3):.2f} GiB/s"
    if bps >= 1024**2:
        return f"{bps / (1024**2):.1f} MiB/s"
    if bps >= 1024:
        return f"{bps / 1024:.1f} KiB/s"
    return f"{bps} B/s"


def _io_color(r_bps: int, w_bps: int, pal: _Palette) -> str:
    hi = 150 * 1024 * 1024
    burst = 300 * 1024 * 1024
    if r_bps <= 0 and w_bps <= 0:
        return pal.dim
    if r_bps > 0 and w_bps > 0:
        return pal.bmagenta if (r_bps + w_bps >= hi) else pal.yellow
    if w_bps > 0:
        if w_bps > burst:
            return pal.bmagenta
        if w_bps >= hi:
            return pal.yellow
        return pal.green
    return pal.bcyan if r_bps >= hi else pal.cyan


def _pct_color(pct: int, pal: _Palette) -> str:
    if pct >= 90:
        return pal.red
    if pct >= 80:
        return pal.yellow
    return ""


def _render_bar(
    pct: int,
    width: int,
    *,
    use_ascii: bool,
    fill_col: str,
    pct_col: str,
    pal: _Palette,
) -> str:
    clamped = max(0, min(100, pct))
    filled = (clamped * width) // 100
    if clamped > 0 and filled == 0:
        filled = 1
    empty = width - filled
    fch = "#" if use_ascii else "▪"
    ech = "." if use_ascii else "·"
    fstr = fch * filled
    estr = ech * empty
    if not use_ascii and pal.rst:
        pct_s = f"{pct_col}{clamped:3d}%{pal.rst}" if pct_col else f"{clamped:3d}%"
        return f"[{fill_col}{fstr}{pal.rst}{pal.dim}{estr}{pal.rst}] {pct_s}"
    return f"[{fstr}{estr}] {clamped:3d}%"


def _resolve_term_size(snap_once: bool) -> tuple[int, int]:
    env_r = os.environ.get("PELAGO_TOP_ROWS", "").strip()
    env_c = os.environ.get("PELAGO_TOP_COLS", "").strip()
    rows = int(env_r) if env_r.isdigit() and int(env_r) > 0 else 0
    cols = int(env_c) if env_c.isdigit() and int(env_c) > 0 else 0

    if sys.stdout.isatty() and (rows == 0 or cols == 0):
        try:
            tsz = os.get_terminal_size(sys.stdout.fileno())
            if rows == 0:
                rows = tsz.lines
            if cols == 0:
                cols = tsz.columns
        except OSError:
            if rows == 0:
                rows = 24
            if cols == 0:
                cols = 100
        if snap_once and not (env_r.isdigit() and int(env_r) > 0) and rows > 3:
            rows -= 1
    return rows, cols


def _systemctl_is_active(unit_name: str, backend: SystemBackend) -> str:
    if backend.is_test_mode:
        return "inactive"
    try:
        res = backend.run_command(["systemctl", "is-active", unit_name], timeout=3.0)
    except OSError:
        return "inactive"
    return res.stdout.strip() or "inactive"


def _scan_legacy_meta_transfers(
    scan_roots: Sequence[str],
    now_ts: float,
) -> list[dict[str, Any]]:
    """Fallback scan for in-flight .rebalance.*/.pelago-backfill.* .pelago-meta directories."""
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for root_dir in scan_roots:
        if not root_dir or root_dir in seen or not os.path.isdir(root_dir):
            continue
        seen.add(root_dir)
        try:
            with os.scandir(root_dir) as it:
                entries = list(it)
        except OSError:
            continue
        for ent in entries:
            if not (ent.name.startswith(".rebalance.") or ent.name.startswith(".pelago-backfill.")):
                continue
            if not ent.is_dir(follow_symlinks=False):
                continue
            meta_file = os.path.join(ent.path, ".pelago-meta")
            op_tag = "COPY"
            mv_vault = ""
            src_l = "?"
            dst_l = os.path.basename(os.path.dirname(root_dir)) or "?"
            tot_b = 0
            start_ep = now_ts
            urel = ent.name
            if os.path.isfile(meta_file):
                try:
                    raw_line = Path(meta_file).read_text(
                        encoding="utf-8", errors="replace"
                    ).splitlines()[0]
                    parts = raw_line.split("\t")
                    if len(parts) >= 8:
                        op_tag = parts[0] or op_tag
                        mv_vault = parts[1]
                        src_l = parts[2] or src_l
                        dst_l = parts[3] or dst_l
                        tot_b = int(parts[5]) if parts[5].isdigit() else 0
                        start_ep = float(parts[6]) if parts[6] else now_ts
                        urel = parts[7] or urel
                except (OSError, IndexError, ValueError):
                    pass

            cur_b = 0
            for r, _d, files in os.walk(ent.path):
                for fn in files:
                    if fn == ".pelago-meta":
                        continue
                    try:
                        cur_b += os.lstat(os.path.join(r, fn)).st_size
                    except OSError:
                        pass
            found.append(
                {
                    "id": ent.path,
                    "op_tag": op_tag,
                    "vault": mv_vault,
                    "src_label": src_l,
                    "dst_label": dst_l,
                    "total_bytes": tot_b,
                    "bytes_done": cur_b,
                    "started_at": start_ep,
                    "rel_path": urel,
                }
            )
    return found


def _get_pool_reapable_cached(
    pcfg: PoolConfig,
    pool_vaults: Sequence[VaultConfig],
    backend: SystemBackend,
    state: TopTrackerState,
    now_ts: float,
    *,
    cache_ttl: float = 30.0,
) -> ReapableCacheEntry:
    cached = state.reap_cache.get(pcfg.name)
    if cached is not None and (now_ts - cached.captured_at) < cache_ttl:
        return cached

    reap_vaults = [v for v in pool_vaults if v.storage.replication < 0]
    if not reap_vaults:
        entry = ReapableCacheEntry(
            captured_at=now_ts,
            total_bytes=0,
            total_files=0,
            by_disk={},
            reapable_vaults=(),
        )
        state.reap_cache[pcfg.name] = entry
        return entry

    snap = scan_pool_snapshot(
        pcfg, backend, vaults=reap_vaults, pool_name=pcfg.name, scan_units=True
    )
    summary = compute_reapable_headroom(reap_vaults, snap)
    total_files = 0
    for v in reap_vaults:
        for br in snap.vault_branches.get(v.name, ()):
            if br.mode == "RW" and not br.is_staging and not br.is_seed:
                total_files += br.vault_file_count

    entry = ReapableCacheEntry(
        captured_at=now_ts,
        total_bytes=summary.total_bytes,
        total_files=total_files,
        by_disk=dict(summary.by_disk),
        reapable_vaults=summary.reapable_vaults,
    )
    state.reap_cache[pcfg.name] = entry
    return entry


def collect_top_snapshot(
    *,
    filter_vault: str = "",
    filter_pool: str = "",
    backend: SystemBackend | None = None,
    state: TopTrackerState | None = None,
    reap_cache_ttl: float = 30.0,
    conf_dir: Path | None = None,
    pool_dir: Path | None = None,
    state_dir: Path | None = None,
    log_dir: Path | None = None,
) -> dict[str, Any]:
    """Collect a structured monitoring snapshot for `pelago top` (TUI & --json)."""
    active_backend = backend if backend is not None else get_backend()
    tracker = state if state is not None else TopTrackerState()
    cdir = conf_dir if conf_dir is not None else get_conf_dir()
    pdir = pool_dir if pool_dir is not None else get_pool_dir()
    sdir = state_dir if state_dir is not None else get_state_dir()
    ldir = log_dir if log_dir is not None else get_log_dir()

    now_ts = active_backend.now()
    now_mono = time.monotonic()

    try:
        mounts = active_backend.list_mounts() if not active_backend.is_test_mode else []
    except OSError:
        mounts = []

    cur_diskstats = (
        {} if active_backend.is_test_mode else _read_proc_diskstats()
    )
    dt_dstat = (
        now_mono - tracker.prev_diskstats_ts
        if tracker.prev_diskstats_ts > 0.0
        else 0.0
    )
    dev_rates = (
        compute_diskstats_deltas(tracker.prev_diskstats, cur_diskstats, dt_dstat)
        if cur_diskstats and dt_dstat > 0.0
        else {}
    )
    has_dstat_delta = bool(tracker.prev_diskstats) and dt_dstat > 0.0
    if cur_diskstats:
        tracker.prev_diskstats = cur_diskstats
        tracker.prev_diskstats_ts = now_mono

    all_vault_names = list_vaults(cdir)
    loaded_vaults: dict[str, VaultConfig] = {}
    for vn in all_vault_names:
        try:
            loaded_vaults[vn] = load_vault_config(
                vn, conf_dir=cdir, pool_dir=pdir, check_siblings=False
            )
        except (ConfigError, FileNotFoundError):
            continue

    if filter_vault and filter_vault not in loaded_vaults:
        raise FileNotFoundError(f"Vault '{filter_vault}' not found.")

    sel_vaults: list[VaultConfig] = []
    for vn in sorted(loaded_vaults):
        vc = loaded_vaults[vn]
        if filter_vault and vc.name != filter_vault:
            continue
        if filter_pool and vc.pool != filter_pool:
            continue
        sel_vaults.append(vc)

    all_pool_names = list_pools(pdir)
    sel_pools: list[PoolConfig] = []
    for pn in all_pool_names:
        if filter_pool and pn != filter_pool:
            continue
        if filter_vault and loaded_vaults[filter_vault].pool != pn:
            continue
        try:
            sel_pools.append(load_pool_config(pn, pool_dir=pdir))
        except (ConfigError, FileNotFoundError):
            continue

    active_rows: list[dict[str, Any]] = []
    seen_xfer_ids: set[str] = set()
    disk_act_map: dict[str, str] = {}
    disk_act_rate: dict[str, int] = {}
    pool_stage_rec_r: dict[str, int] = {}
    pool_stage_rec_w: dict[str, int] = {}
    vault_active_cnt: dict[str, int] = {}
    vault_open_conflicts: dict[str, int] = {}
    vault_db_health: dict[str, dict[str, Any]] = {}
    vault_integrity: dict[str, dict[str, Any] | None] = {}
    log_candidates: list[Path] = []
    vault_rows: list[dict[str, Any]] = []

    def _record_xfer_item(
        xfer_id: str,
        op_tag: str,
        vname: str,
        pool_name: str,
        src_l: str,
        dst_l: str,
        tot_b: int,
        cur_b: int,
        started_at: float,
        rel_path: str,
    ) -> None:
        if xfer_id in seen_xfer_ids:
            return
        seen_xfer_ids.add(xfer_id)

        rate_bps = 0
        prev_ts = tracker.prev_xfer_ts.get(xfer_id, 0.0)
        if prev_ts > 0.0 and now_ts > prev_ts:
            dt = now_ts - prev_ts
            db = cur_b - tracker.prev_xfer_bytes.get(xfer_id, 0)
            if db >= 0 and dt > 0.0:
                rate_bps = int(db / dt)
        elif started_at > 0.0 and now_ts > started_at and cur_b > 0:
            rate_bps = int(cur_b / (now_ts - started_at))

        tracker.prev_xfer_bytes[xfer_id] = cur_b
        tracker.prev_xfer_ts[xfer_id] = now_ts

        pct = 0
        eta_str = "--"
        if tot_b > 0:
            pct = min(100, (cur_b * 100) // tot_b)
            if cur_b >= tot_b:
                eta_str = "verify"
            elif rate_bps > 0:
                eta_str = _fmt_duration_short((tot_b - cur_b) // rate_bps)

        active_rows.append(
            {
                "transfer_id": xfer_id,
                "op_tag": op_tag,
                "vault": vname,
                "src_label": src_l,
                "dst_label": dst_l,
                "pct": pct,
                "bytes_done": cur_b,
                "total_bytes": tot_b,
                "rate_bps": rate_bps,
                "eta": eta_str,
                "rel_path": safe_display(rel_path),
            }
        )
        vault_active_cnt[vname] = vault_active_cnt.get(vname, 0) + 1
        if dst_l.startswith("disk"):
            disk_act_map[dst_l] = f"<- {op_tag} ({vname} {pct}%)"
            disk_act_rate[dst_l] = disk_act_rate.get(dst_l, 0) + rate_bps
        elif op_tag == "STAGE-BACKFILL" and pool_name:
            pool_stage_rec_w[pool_name] = pool_stage_rec_w.get(pool_name, 0) + rate_bps

        if src_l.startswith("disk"):
            disk_act_map[src_l] = f"-> {op_tag} ({vname} {pct}%)"
            disk_act_rate[src_l] = disk_act_rate.get(src_l, 0) + rate_bps
        elif pool_name:
            pool_stage_rec_r[pool_name] = pool_stage_rec_r.get(pool_name, 0) + rate_bps

    for vc in sel_vaults:
        tmr_unit = (
            f"pelago-pool-reconcile@{vc.pool}.timer"
            if vc.pool
            else f"pelago-reconcile@{vc.name}.timer"
        )
        svc_unit = (
            f"pelago-pool-reconcile@{vc.pool}.service"
            if vc.pool
            else f"pelago-reconcile@{vc.name}.service"
        )
        reb_state = "idle"
        if not active_backend.is_test_mode:
            svc_act = _systemctl_is_active(svc_unit, active_backend)
            tmr_act = _systemctl_is_active(tmr_unit, active_backend)
            if svc_act in ("active", "activating"):
                reb_state = "RUNNING"
            elif tmr_act == "active":
                reb_state = "timer:active"
            else:
                reb_state = f"timer:{tmr_act}"

        vlog = ldir / f"{vc.name}.log"
        if vlog.is_file():
            log_candidates.append(vlog)
        else:
            legacy_vlog = sdir / vc.name / "rebalance.log"
            if legacy_vlog.is_file():
                log_candidates.append(legacy_vlog)

        db_health, integrity_summary = _collect_vault_db_and_integrity(
            vc,
            backend=active_backend,
            state_dir=state_dir,
            log_dir=log_dir,
        )
        db_xfers: list[ActiveTransfer] = []
        cat_entries: list[CatalogEntry] = []
        mir_states: dict[str, MirrorStateRecord] = {}
        open_conflicts = 0
        if db_health["status"] == "ok":
            try:
                with VaultStateDB(vc.name, state_dir=sdir, readonly=True, log_dir=ldir) as vdb:
                    db_xfers = vdb.get_active_transfers(include_stale=False)
                    cat_entries = vdb.list_catalog_entries()
                    mir_states = {m.dest_path: m for m in vdb.get_mirror_states()}
                    open_conflicts = vdb.count_open_conflicts()
            except sqlite3.DatabaseError as exc:
                db_health["status"] = "corrupt"
                db_health["detail"] = str(exc)
                integrity_summary = None
                db_xfers = []
                cat_entries = []
                mir_states = {}
                open_conflicts = 0
        vault_db_health[vc.name] = db_health
        vault_integrity[vc.name] = integrity_summary
        vault_open_conflicts[vc.name] = open_conflicts

        for x in db_xfers:
            op_tag = _KIND_TAG_MAP.get(x.kind, x.kind.value.upper())
            _record_xfer_item(
                x.transfer_id,
                op_tag,
                x.vault or vc.name,
                vc.pool,
                x.src_label or "?",
                x.dst_label or "?",
                x.total_bytes,
                x.bytes_done,
                x.started_at,
                x.rel_path,
            )

        specs = resolve_vault_branch_specs(vc, active_backend)
        scan_roots: list[str] = [bp for bp, md in specs if md == "RW" and os.path.isdir(bp)]
        if not scan_roots:
            base_d = Path(vc.disk_mount_base)
            if base_d.is_dir():
                for ch in sorted(base_d.iterdir(), key=lambda p: p.name):
                    sub = ch / vc.branch_subdir
                    if ch.is_dir() and ch.name.startswith("disk") and sub.is_dir():
                        scan_roots.append(str(sub))
        for ms in vc.resolved_mirrors:
            mroot = ms.root_path or ms.path
            if os.path.isdir(ms.path) and verify_mirror_target(
                mroot, ms.path, ms.mirror_id, ms.require_mount, backend=active_backend
            ) == "ONLINE":
                scan_roots.append(ms.path)
        for st_s in vc.resolved_staging:
            if os.path.isdir(st_s.path):
                scan_roots.append(st_s.path)

        for meta_x in _scan_legacy_meta_transfers(scan_roots, now_ts):
            _record_xfer_item(
                meta_x["id"],
                meta_x["op_tag"],
                meta_x["vault"] or vc.name,
                vc.pool,
                meta_x["src_label"],
                meta_x["dst_label"],
                int(meta_x["total_bytes"]),
                int(meta_x["bytes_done"]),
                float(meta_x["started_at"]),
                meta_x["rel_path"],
            )

        # Staging queues & incoming .tmp writers
        cat_by_root: dict[str, dict[str, Any]] = {}
        for ce in cat_entries:
            cat_by_root.setdefault(ce.stage_root.rstrip("/"), {})[ce.rel_path] = ce

        st_q_desc = "none"
        st_q_cnt = 0
        st_q_bytes = 0
        st_warm_cnt = 0
        st_warm_bytes = 0
        st_bf_cnt = 0
        tmp_cnt = 0
        tmp_bytes = 0
        tmp_rate_tot = 0
        st_has_warm = False

        if vc.resolved_staging:
            for st_spec in vc.resolved_staging:
                sd = st_spec.path
                if not os.path.isdir(sd):
                    continue
                if vc.warm_retention_active and st_spec.ttl_seconds > 0:
                    st_has_warm = True
                    rcat = cat_by_root.get(sd.rstrip("/"), {})
                    for fi in scan_files_in_root(sd, colocate=vc.colocate):
                        cat_entry = rcat.get(fi.rel_path)
                        if (
                            cat_entry is not None
                            and cat_entry.matches_file(fi.size_bytes, fi.mtime_ns)
                            and len(cat_entry.disks) > 0
                        ):
                            st_warm_cnt += 1
                            st_warm_bytes += fi.size_bytes
                            if cat_entry.origin == "backfill":
                                st_bf_cnt += 1
                        else:
                            st_q_cnt += 1
                            st_q_bytes += fi.size_bytes
                else:
                    for fi in scan_files_in_root(sd, colocate=vc.colocate):
                        st_q_cnt += 1
                        st_q_bytes += fi.size_bytes

                for r, dnames, fnames in os.walk(sd):
                    dnames[:] = [
                        dn
                        for dn in dnames
                        if dn not in (".scratch", ".temp")
                        and not dn.startswith(".pelago-")
                        and not dn.startswith(".rebalance.")
                    ]
                    for fn in fnames:
                        if not fn.endswith(".tmp"):
                            continue
                        fp = os.path.join(r, fn)
                        try:
                            fsz = os.lstat(fp).st_size
                        except OSError:
                            continue
                        tmp_cnt += 1
                        tmp_bytes += fsz
                        tr = 0
                        pts = tracker.prev_tmp_ts.get(fp, 0.0)
                        if pts > 0.0 and now_ts > pts:
                            dt = now_ts - pts
                            db = fsz - tracker.prev_tmp_bytes.get(fp, 0)
                            if db >= 0 and dt > 0.0:
                                tr = int(db / dt)
                        tracker.prev_tmp_bytes[fp] = fsz
                        tracker.prev_tmp_ts[fp] = now_ts
                        tmp_rate_tot += tr

            if vc.pool:
                pool_stage_rec_w[vc.pool] = pool_stage_rec_w.get(vc.pool, 0) + tmp_rate_tot

            if st_has_warm:
                st_q_desc = (
                    f"pending: {st_q_cnt} ({format_human_bytes(st_q_bytes)}) | "
                    f"warm: {st_warm_cnt} ({format_human_bytes(st_warm_bytes)})"
                )
                if st_bf_cnt > 0:
                    st_q_desc += f" [{st_bf_cnt} backfill]"
            else:
                st_q_desc = f"ready: {st_q_cnt} ({format_human_bytes(st_q_bytes)})"

            if tmp_cnt > 0:
                tr_s = f" @ {_fmt_rate(tmp_rate_tot)}" if tmp_rate_tot > 0 else ""
                st_q_desc += f" | writing: {tmp_cnt} .tmp ({format_human_bytes(tmp_bytes)}{tr_s})"
        elif vc.pool_config is not None and vc.pool_config.staging:
            st_q_desc = "pool-skipped (REPLICATION>1)"

        if vc.resolved_mirrors:
            m_sync = m_on = m_off = m_warn = 0
            for ms in vc.resolved_mirrors:
                if FileLock.is_path_locked(mirror_lock_path(ms.path)):
                    m_sync += 1
                    continue
                mroot = ms.root_path or ms.path
                mv = verify_mirror_target(
                    mroot, ms.path, ms.mirror_id, ms.require_mount, backend=active_backend
                )
                rec = mir_states.get(ms.path)
                if mv == "ONLINE":
                    if rec is not None and rec.status in ("DEGRADED-HOLD", "ERROR"):
                        m_warn += 1
                    else:
                        m_on += 1
                elif mv == "OFFLINE":
                    m_off += 1
                else:
                    m_warn += 1
            m_parts: list[str] = []
            if m_sync > 0:
                m_parts.append(f"{m_sync} SYNC")
            if m_on > 0:
                m_parts.append(f"{m_on} ON")
            if m_off > 0:
                m_parts.append(f"{m_off} OFF")
            if m_warn > 0:
                m_parts.append(f"{m_warn} WARN")
            m_str = f"mirrors: {'/'.join(m_parts)}"
            st_q_desc = m_str if st_q_desc == "none" else f"{st_q_desc} | {m_str}"

        act_cnt = vault_active_cnt.get(vc.name, 0)
        act_str = f"ACTIVE ({act_cnt} worker(s))" if act_cnt > 0 else reb_state
        vault_rows.append(
            {
                "vault": vc.name,
                "pool": vc.pool or "standalone",
                "replication": vc.storage.replication,
                "priority": vc.rebalance.priority,
                "strategy": vc.storage.balance_strategy.value,
                "reconciler": act_str,
                "staging_summary": st_q_desc,
                "pending_files": st_q_cnt,
                "pending_bytes": st_q_bytes,
                "warm_files": st_warm_cnt,
                "warm_bytes": st_warm_bytes,
                "backfill_files": st_bf_cnt,
                "writing_tmp_files": tmp_cnt,
                "writing_tmp_bytes": tmp_bytes,
                "open_conflicts": open_conflicts,
                "db_health": db_health,
                "integrity_active": vc.integrity_active,
                "integrity_summary": integrity_summary,
            }
        )

    pools_out: list[dict[str, Any]] = []
    for pcfg in sel_pools:
        p_vaults = [v for v in loaded_vaults.values() if v.pool == pcfg.name]
        reap_entry = _get_pool_reapable_cached(
            pcfg,
            p_vaults,
            active_backend,
            tracker,
            now_ts,
            cache_ttl=reap_cache_ttl,
        )

        pool_total = 0
        pool_raw_free = 0
        disks_out: list[dict[str, Any]] = []
        for d in pcfg.disks:
            dn = f"disk{d.slot}"
            mdir = resolve_disk_mount_path(d, pcfg.disk_mount_base)
            online = active_backend.is_mounted(mdir)
            act = disk_act_map.get(dn, "IDLE")
            rec_bps = disk_act_rate.get(dn, 0)
            if online:
                try:
                    dfs = active_backend.statvfs_info(mdir)
                    dtot, dfree = dfs.total_bytes, dfs.avail_bytes
                except OSError:
                    dtot, dfree = 0, 0
                pool_total += dtot
                pool_raw_free += dfree
                dpct = ((dtot - dfree) * 100 // dtot) if dtot > 0 else 0
                dev_name = _resolve_block_dev_for_path(mdir, mounts, cur_diskstats)
                r_bps, w_bps = dev_rates.get(dev_name, (0, 0)) if has_dstat_delta else (0, 0)
                d_reap = reap_entry.by_disk.get(mdir, 0)
                disks_out.append(
                    {
                        "name": dn,
                        "slot": d.slot,
                        "state": d.state.value,
                        "online": True,
                        "total_bytes": dtot,
                        "avail_bytes": dfree,
                        "used_pct": dpct,
                        "reapable_bytes": d_reap,
                        "sys_read_bps": r_bps,
                        "sys_write_bps": w_bps,
                        "activity": act,
                        "activity_bps": rec_bps,
                    }
                )
            else:
                disks_out.append(
                    {
                        "name": dn,
                        "slot": d.slot,
                        "state": d.state.value,
                        "online": False,
                        "activity": act,
                        "activity_bps": rec_bps,
                    }
                )

        stage_rows: list[dict[str, Any]] = []
        for ps in pcfg.staging:
            if not os.path.isdir(ps.path):
                continue
            try:
                dfs = active_backend.statvfs_info(ps.path, fallback_root=ps.path)
                st_t, st_f = dfs.total_bytes, dfs.avail_bytes
            except OSError:
                st_t, st_f = 0, 0
            st_pct = ((st_t - st_f) * 100 // st_t) if st_t > 0 else 0
            dev_name = _resolve_block_dev_for_path(ps.path, mounts, cur_diskstats)
            if dev_name and has_dstat_delta:
                st_r, st_w = dev_rates.get(dev_name, (0, 0))
            else:
                st_r = pool_stage_rec_r.get(pcfg.name, 0)
                st_w = pool_stage_rec_w.get(pcfg.name, 0)
            stage_rows.append(
                {
                    "path": safe_display(ps.path),
                    "total_bytes": st_t,
                    "avail_bytes": st_f,
                    "used_pct": st_pct,
                    "sys_read_bps": st_r,
                    "sys_write_bps": st_w,
                    "ttl": ps.ttl_raw,
                    "min_free": ps.min_free_raw,
                    "high_water_pct": ps.high_water_pct,
                    "low_water_pct": ps.low_water_pct,
                    "backfill_age": ps.backfill_age_raw,
                    "backfill_max_pct": ps.backfill_max_pct,
                }
            )

        mirror_rows: list[dict[str, Any]] = []
        for pm in pcfg.mirrors:
            pm_st = verify_mirror_target(
                pm.path, pm.path, pm.mirror_id, pm.require_mount, backend=active_backend
            )
            mt_t = mt_f = mt_pct = m_r = m_w = 0
            if pm_st == "ONLINE":
                try:
                    dfs = active_backend.statvfs_info(pm.path)
                    mt_t, mt_f = dfs.total_bytes, dfs.avail_bytes
                except OSError:
                    pass
                mt_pct = ((mt_t - mt_f) * 100 // mt_t) if mt_t > 0 else 0
                dev_name = _resolve_block_dev_for_path(pm.path, mounts, cur_diskstats)
                if dev_name and has_dstat_delta:
                    m_r, m_w = dev_rates.get(dev_name, (0, 0))
            mirror_rows.append(
                {
                    "path": safe_display(pm.path),
                    "state": pm_st,
                    "mode": pm.mode.value,
                    "transient": pm.transient,
                    "total_bytes": mt_t,
                    "avail_bytes": mt_f,
                    "used_pct": mt_pct,
                    "sys_read_bps": m_r,
                    "sys_write_bps": m_w,
                }
            )

        pool_open_conflicts = 0
        pool_db_health: dict[str, dict[str, Any]] = {}
        pool_db_errors: list[str] = []
        pool_ig_by_v: dict[str, dict[str, Any]] = {}
        pool_ig_active: list[str] = []
        for pv in p_vaults:
            if pv.integrity_active:
                pool_ig_active.append(pv.name)
            if pv.name not in vault_db_health:
                pv_health, pv_ig = _collect_vault_db_and_integrity(
                    pv,
                    backend=active_backend,
                    state_dir=state_dir,
                    log_dir=log_dir,
                )
                pv_conf = 0
                if pv_health["status"] == "ok":
                    try:
                        with VaultStateDB(pv.name, state_dir=sdir, readonly=True, log_dir=ldir) as vdb:
                            pv_conf = vdb.count_open_conflicts()
                    except sqlite3.DatabaseError as exc:
                        pv_health["status"] = "corrupt"
                        pv_health["detail"] = str(exc)
                        pv_ig = None
                        pv_conf = 0
                vault_db_health[pv.name] = pv_health
                vault_integrity[pv.name] = pv_ig
                vault_open_conflicts[pv.name] = pv_conf
            pv_health = vault_db_health[pv.name]
            pv_ig = vault_integrity.get(pv.name)
            pool_db_health[pv.name] = pv_health
            if pv_health["status"] == "corrupt":
                pool_db_errors.append(pv.name)
            if pv_ig is not None:
                pool_ig_by_v[pv.name] = pv_ig
            pool_open_conflicts += vault_open_conflicts[pv.name]

        pool_ig_summary = _aggregate_pool_integrity(pool_ig_by_v, pool_ig_active)
        pools_out.append(
            {
                "pool": pcfg.name,
                "disk_mount_base": safe_display(pcfg.disk_mount_base),
                "total_bytes": pool_total,
                "raw_free_bytes": pool_raw_free,
                "reapable_total_bytes": reap_entry.total_bytes,
                "reapable_total_files": reap_entry.total_files,
                "reapable_vaults": list(reap_entry.reapable_vaults),
                "effective_free_bytes": pool_raw_free + reap_entry.total_bytes,
                "open_conflicts": pool_open_conflicts,
                "db_health": pool_db_health,
                "db_errors": pool_db_errors,
                "integrity_by_vault": pool_ig_by_v,
                "integrity_summary": pool_ig_summary,
                "integrity_overdue_files": (
                    int(pool_ig_summary["overdue_files"]) if pool_ig_summary is not None else 0
                ),
                "integrity_budget_deficit": (
                    bool(pool_ig_summary["budget_deficit"]) if pool_ig_summary is not None else False
                ),
                "staging": stage_rows,
                "mirrors": mirror_rows,
                "disks": disks_out,
            }
        )

    recent_logs: list[str] = []
    seen_logs: set[Path] = set()
    all_log_lines: list[str] = []
    for lp in log_candidates:
        if lp in seen_logs or not lp.is_file():
            continue
        seen_logs.add(lp)
        try:
            lines = lp.read_text(encoding="utf-8", errors="replace").splitlines()
            for ln in lines[-32:]:
                if ln.startswith("[") and len(ln) >= 5 and ln[1:5].isdigit():
                    all_log_lines.append(ln)
        except OSError:
            continue
    all_log_lines.sort()
    recent_logs = all_log_lines[-32:]

    top_ig_by_v = {
        str(v["vault"]): v["integrity_summary"]
        for v in vault_rows
        if isinstance(v.get("integrity_summary"), dict)
    }
    top_ig_active = [str(v["vault"]) for v in vault_rows if v.get("integrity_active")]
    top_ig_summary = _aggregate_pool_integrity(top_ig_by_v, top_ig_active)
    top_db_errors = [
        str(v["vault"])
        for v in vault_rows
        if isinstance(v.get("db_health"), dict) and v["db_health"].get("status") == "corrupt"
    ]
    for p_row in pools_out:
        for vn in p_row.get("db_errors", ()):
            if vn not in top_db_errors:
                top_db_errors.append(vn)

    return {
        "version": __version__,
        "hostname": socket.gethostname(),
        "timestamp": now_ts,
        "timestamp_human": datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S"),
        "open_conflicts": sum(int(v["open_conflicts"]) for v in vault_rows),
        "db_errors": top_db_errors,
        "integrity_summary": top_ig_summary,
        "integrity_overdue_files": (
            int(top_ig_summary["overdue_files"]) if top_ig_summary is not None else 0
        ),
        "integrity_budget_deficit": (
            bool(top_ig_summary["budget_deficit"]) if top_ig_summary is not None else False
        ),
        "pools": pools_out,
        "vaults": vault_rows,
        "active_transfers": active_rows,
        "recent_logs": recent_logs,
        "has_log_files": bool(seen_logs),
    }


def render_help_lines(
    *,
    cols: int,
    use_color: bool,
    use_ascii: bool,
) -> list[str]:
    """Render the `h` interactive help & bar-color legend lines."""
    pal = _Palette.for_color(use_color)
    title = f"Pelago {__version__} Live Monitor — Help  [h/Esc/Enter: back | q: quit]"
    div_len = min(len(title), cols) if cols > 0 else len(title)
    return [
        f"{pal.bold}{pal.cyan}{title}{pal.rst}",
        "=" * div_len,
        "",
        f"{pal.bold}INTERACTIVE KEYS{pal.rst}",
        "  h / H / ?     Toggle this help & color legend screen",
        "  r / R         Force immediate refresh",
        "  q / Q         Quit pelago-top",
        "",
        f"{pal.bold}BAR COLOR LEGEND (Direction & Intensity){pal.rst}",
        f"  {_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.dim, pct_col='', pal=pal)}  Idle (< 0.5 MiB/s)",
        (
            f"  {_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.cyan, pct_col='', pal=pal)}  Reading (< 150 MiB/s)      "
            f"{_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.bcyan, pct_col='', pal=pal)}  Fast Read (>= 150 MiB/s)"
        ),
        (
            f"  {_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.green, pct_col='', pal=pal)}  Writing (< 150 MiB/s)      "
            f"{_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.yellow, pct_col='', pal=pal)}  Heavy Write (150-300 MiB/s)"
        ),
        f"  {_render_bar(50, 10, use_ascii=use_ascii, fill_col=pal.bmagenta, pct_col='', pal=pal)}  Burst Write (> 300 MiB/s) or heavy Read+Write (low Read+Write = yellow)",
        f"  Capacity % text: default (< 80%), {pal.yellow}yellow{pal.rst} (80-89%), {pal.red}red{pal.rst} (>= 90%)",
        "",
        f"{pal.bold}SYSTEM I/O VS. RECONCILER I/O{pal.rst}",
        "  USAGE (SYS I/O) bar color shows live kernel /proc/diskstats read/write load for each drive (all workloads).",
        "  RECONCILER ACTIVITY & ACTIVE RECONCILER TRANSFERS text rates reflect Pelago reconciler throughput only.",
        "  A colored disk bar while RECONCILER ACTIVITY shows IDLE means external (non-Pelago) disk I/O is active.",
        "",
        f"{pal.bold}LAYOUT{pal.rst}",
        "  Rows never wrap; long filenames are middle-truncated (front...end) and logs fit remaining screen height.",
    ]


def render_top_lines(
    snapshot: Mapping[str, Any],
    *,
    rows: int = 0,
    cols: int = 0,
    interval: float = 2.0,
    once: bool = True,
    use_color: bool = False,
    use_ascii: bool = True,
) -> list[str]:
    """Render a full frame of `pelago top` lines from a collected snapshot."""
    pal = _Palette.for_color(use_color)
    suffix = "[snapshot]" if once else f"[{interval:g}s | h:help r:refresh q:quit]"
    title = (
        f"Pelago {snapshot['version']} Live Monitor — {snapshot['hostname']} — "
        f"{snapshot['timestamp_human']} {suffix}"
    )
    div_len = min(len(title), cols) if cols > 0 else len(title)
    hdr_lines = [f"{pal.bold}{pal.cyan}{title}{pal.rst}", "=" * div_len]
    total_conflicts = sum(int(v.get("open_conflicts", 0)) for v in snapshot["vaults"])
    if total_conflicts > 0:
        conflict_vaults = [
            f"{v['vault']}:{int(v.get('open_conflicts', 0))}"
            for v in snapshot["vaults"]
            if int(v.get("open_conflicts", 0)) > 0
        ]
        hdr_lines.append(
            f"{pal.red}{pal.bold}[CONFLICTS]{pal.rst} "
            f"{pal.yellow}{total_conflicts} open conflict(s) ({', '.join(conflict_vaults)}) "
            f"— run 'pelago conflicts list'{pal.rst}"
        )
    db_err_vaults: list[str] = []
    for v in snapshot["vaults"]:
        dh = v.get("db_health")
        if isinstance(dh, dict) and dh.get("status") == "corrupt":
            db_err_vaults.append(str(v["vault"]))
    for vn in snapshot.get("db_errors") or ():
        if str(vn) not in db_err_vaults:
            db_err_vaults.append(str(vn))
    if db_err_vaults:
        hdr_lines.append(
            f"{pal.red}{pal.bold}[DB-ERROR]{pal.rst} "
            f"{pal.yellow}{len(db_err_vaults)} corrupt state DB(s) ({', '.join(db_err_vaults)}) "
            f"— run 'pelago db repair <vault>'{pal.rst}"
        )
    overdue_items: list[str] = []
    total_overdue = 0
    deficit_vaults: list[str] = []
    for v in snapshot["vaults"]:
        ig = v.get("integrity_summary")
        if not isinstance(ig, dict):
            continue
        ov = int(ig.get("overdue_files", 0))
        if ov > 0:
            total_overdue += ov
            overdue_items.append(f"{v['vault']}:{ov}")
        if ig.get("budget_deficit"):
            deficit_vaults.append(str(v["vault"]))
    if total_overdue > 0:
        hdr_lines.append(
            f"{pal.red}{pal.bold}[INTEGRITY-OVERDUE]{pal.rst} "
            f"{pal.yellow}{total_overdue} overdue file(s) ({', '.join(overdue_items)}) "
            f"— run 'pelago db status'{pal.rst}"
        )
    if deficit_vaults:
        hdr_lines.append(
            f"{pal.yellow}{pal.bold}[INTEGRITY-BUDGET]{pal.rst} "
            f"{pal.yellow}verification behind deadline budget ({', '.join(deficit_vaults)}){pal.rst}"
        )
    body_lines: list[str] = []

    for p in snapshot["pools"]:
        pool_hdr = (
            f"{pal.bold}POOL {p['pool']}{pal.rst} ({p['disk_mount_base']})  "
            f"raw free: {format_human_bytes(p['raw_free_bytes'])} / "
            f"{format_human_bytes(p['total_bytes'])}"
        )
        if p["reapable_total_bytes"] > 0:
            rv_str = " ".join(p["reapable_vaults"])
            pool_hdr += (
                f"  |  {pal.green}Eff. Free: {format_human_bytes(p['effective_free_bytes'])}{pal.rst} "
                f"(+{format_human_bytes(p['reapable_total_bytes'])} reapable, "
                f"{p['reapable_total_files']} files in {rv_str})"
            )
        p_conflicts = int(p.get("open_conflicts", 0))
        if p_conflicts > 0:
            c_word = "conflict" if p_conflicts == 1 else "conflicts"
            pool_hdr += f"  |  {pal.red}[{p_conflicts} {c_word}]{pal.rst}"
        p_db_errs = p.get("db_errors") or []
        if p_db_errs:
            pool_hdr += f"  |  {pal.red}[DB-ERROR: {', '.join(str(x) for x in p_db_errs)}]{pal.rst}"
        p_ov = int(p.get("integrity_overdue_files", 0))
        if p_ov > 0:
            pool_hdr += f"  |  {pal.red}[INTEGRITY-OVERDUE: {p_ov}]{pal.rst}"
        if p.get("integrity_budget_deficit"):
            pool_hdr += f"  |  {pal.yellow}[INTEGRITY-BUDGET]{pal.rst}"
        p_ig = p.get("integrity_summary")
        if isinstance(p_ig, dict) and int(p_ig.get("tracked_files", 0)) > 0:
            pool_hdr += (
                f"  |  Integrity: {int(p_ig.get('baselined_files', 0))}/"
                f"{int(p_ig.get('tracked_files', 0))} "
                f"({int(p_ig.get('verified_within_deadline', 0))} ok)"
            )
        body_lines.append("")
        body_lines.append(pool_hdr)

        for st in p["staging"]:
            fcol = _io_color(st["sys_read_bps"], st["sys_write_bps"], pal)
            pcol = _pct_color(st["used_pct"], pal)
            bar = _render_bar(
                st["used_pct"], 10, use_ascii=use_ascii, fill_col=fcol, pct_col=pcol, pal=pal
            )
            meta = [f"pool ttl={st['ttl'] or '1h'}"]
            if st["min_free"]:
                meta.append(f"min={st['min_free']}")
            if st["high_water_pct"] is not None:
                meta.append(f"hw={st['high_water_pct']}%")
            if st["low_water_pct"] is not None:
                meta.append(f"lw={st['low_water_pct']}%")
            if st["backfill_age"]:
                bf_s = f"bf={st['backfill_age']}"
                if st["backfill_max_pct"] is not None:
                    bf_s += f"@{st['backfill_max_pct']}%"
                meta.append(bf_s)
            body_lines.append(
                f"  Staging  {st['path']}  {bar}  {format_human_bytes(st['avail_bytes'])} free / "
                f"{format_human_bytes(st['total_bytes'])} total ({' '.join(meta)})"
            )

        for mr in p["mirrors"]:
            tags = [f"mode={mr['mode']}"]
            if mr["transient"]:
                tags.append("transient")
            tag_s = ", ".join(tags)
            if mr["state"] == "ONLINE":
                fcol = _io_color(mr["sys_read_bps"], mr["sys_write_bps"], pal)
                pcol = _pct_color(mr["used_pct"], pal)
                bar = _render_bar(
                    mr["used_pct"], 10, use_ascii=use_ascii, fill_col=fcol, pct_col=pcol, pal=pal
                )
                body_lines.append(
                    f"  Mirror   {mr['path']}  {bar}  {format_human_bytes(mr['avail_bytes'])} free / "
                    f"{format_human_bytes(mr['total_bytes'])} total ({tag_s})"
                )
            elif mr["state"] == "WRONG-TARGET":
                body_lines.append(
                    f"  Mirror   {mr['path']}  {pal.red}WRONG-TARGET{pal.rst} (sentinel mismatch; {tag_s})"
                )
            else:
                body_lines.append(f"  Mirror   {mr['path']}  {pal.dim}OFFLINE{pal.rst} ({tag_s})")

        body_lines.append(
            f"  {'DISK':<8}  {'STATE':<13}  {'USAGE (SYS I/O)':<17}  "
            f"{'RAW FREE / TOTAL':<23}  {'EFF. FREE (+REAPABLE)':<25}  RECONCILER ACTIVITY"
        )
        for d in p["disks"]:
            act = str(d["activity"])
            act_col = pal.dim
            if act != "IDLE":
                act_col = pal.yellow
                if d["activity_bps"] > 0:
                    act += f" {_fmt_rate(d['activity_bps'])}"
            if d["online"]:
                state_label, tag_col = {
                    DiskState.CORDONED.value: ("CORDON(=NC)", pal.red),
                    DiskState.DRAINED.value: ("DRAIN(=RO)", pal.yellow),
                    DiskState.REMOVING.value: ("REMOVE(=RO)", pal.yellow),
                }.get(d["state"], ("ONLINE(=RW)", pal.green))
                raw_col = (
                    f"{format_human_bytes(d['avail_bytes'])} / {format_human_bytes(d['total_bytes'])}"
                )
                eff_col = "-"
                if d["reapable_bytes"] > 0:
                    eff_col = (
                        f"{format_human_bytes(d['avail_bytes'] + d['reapable_bytes'])} "
                        f"(+{format_human_bytes(d['reapable_bytes'])})"
                    )
                fcol = _io_color(d["sys_read_bps"], d["sys_write_bps"], pal)
                pcol = _pct_color(d["used_pct"], pal)
                bar = _render_bar(
                    d["used_pct"], 10, use_ascii=use_ascii, fill_col=fcol, pct_col=pcol, pal=pal
                )
                body_lines.append(
                    f"  {d['name']:<8}  {tag_col}{state_label:<13}{pal.rst}  {bar}  "
                    f"{raw_col:<23}  {eff_col:<25}  {act_col}{act}{pal.rst}"
                )
            else:
                body_lines.append(
                    f"  {d['name']:<8}  {pal.red}{'OFFLINE':<13}{pal.rst}  "
                    f"{'-':<17}  {'-':<23}  {'-':<25}  {act_col}{act}{pal.rst}"
                )

    body_lines.append("")
    body_lines.append(f"{pal.bold}VAULTS & STAGING QUEUES{pal.rst}")
    if not snapshot["vaults"]:
        body_lines.append("  (no matching vaults configured)")
    else:
        body_lines.append(
            f"  {'VAULT':<10}  {'POOL':<8}  {'REPL':>4}  {'PRIO':>4}  "
            f"{'STRATEGY':<14}  {'RECONCILER':<22}  STAGING / INCOMING"
        )
        for v in snapshot["vaults"]:
            rec_col = pal.dim
            if v["reconciler"].startswith("ACTIVE") or v["reconciler"] == "RUNNING":
                rec_col = pal.yellow
            elif v["reconciler"] == "timer:active":
                rec_col = pal.green
            v_conflicts = int(v.get("open_conflicts", 0))
            st_summary = str(v["staging_summary"])
            v_badges: list[str] = []
            v_dh = v.get("db_health")
            if isinstance(v_dh, dict) and v_dh.get("status") == "corrupt":
                v_badges.append(f"{pal.red}[DB-ERROR]{pal.rst}")
            if v_conflicts > 0:
                c_word = "conflict" if v_conflicts == 1 else "conflicts"
                v_badges.append(f"{pal.red}[{v_conflicts} {c_word}]{pal.rst}")
            v_ig = v.get("integrity_summary")
            if isinstance(v_ig, dict):
                v_ov = int(v_ig.get("overdue_files", 0))
                if v_ov > 0:
                    v_badges.append(f"{pal.red}[INTEGRITY-OVERDUE:{v_ov}]{pal.rst}")
                if v_ig.get("budget_deficit"):
                    v_badges.append(f"{pal.yellow}[INTEGRITY-BUDGET]{pal.rst}")
                v_tracked = int(v_ig.get("tracked_files", 0))
                if v_tracked > 0:
                    v_badges.append(
                        f"Integrity: {int(v_ig.get('baselined_files', 0))}/{v_tracked} "
                        f"({int(v_ig.get('verified_within_deadline', 0))} ok)"
                    )
            if v_badges:
                badge_str = " | ".join(v_badges)
                st_summary = badge_str if st_summary == "none" else f"{badge_str} | {st_summary}"
            body_lines.append(
                f"  {v['vault']:<10}  {v['pool']:<8}  {v['replication']:>4}  "
                f"{v['priority']:>4}  {v['strategy']:<14}  "
                f"{rec_col}{v['reconciler']:<22}{pal.rst}  {st_summary}"
            )

    body_lines.append("")
    body_lines.append(f"{pal.bold}ACTIVE RECONCILER TRANSFERS{pal.rst}")
    xfers = snapshot["active_transfers"]
    if not xfers:
        body_lines.append(f"  {pal.dim}(no active reconciler transfers in flight){pal.rst}")
    else:
        op_w, v_w, s_w, d_w, cur_w, tot_w, rate_w, eta_w = 11, 5, 4, 6, 5, 5, 2, 6
        rendered_rows: list[tuple[dict[str, Any], str, str, str, str]] = []
        for x in xfers:
            cur_h = format_human_bytes(x["bytes_done"])
            tot_h = format_human_bytes(x["total_bytes"])
            rate_h = _fmt_rate(x["rate_bps"])
            disp_eta = "verify" if x["eta"] == "verifying" else str(x["eta"])
            op_w = max(op_w, len(x["op_tag"]) + 2)
            v_w = max(v_w, len(x["vault"]))
            s_w = max(s_w, len(x["src_label"]))
            d_w = max(d_w, len(x["dst_label"]))
            cur_w = max(cur_w, len(cur_h))
            tot_w = max(tot_w, len(tot_h))
            rate_w = max(rate_w, len(rate_h))
            eta_w = max(eta_w, len(disp_eta) + 4)
            rendered_rows.append((x, cur_h, tot_h, rate_h, disp_eta))

        for x, cur_h, tot_h, rate_h, disp_eta in rendered_rows:
            op_pad = f"[{x['op_tag']}]".ljust(op_w)
            bar_col = _io_color(0, x["rate_bps"], pal)
            bar_str = _render_bar(
                x["pct"], 12, use_ascii=use_ascii, fill_col=bar_col, pct_col="", pal=pal
            )
            prog_str = f"{cur_h:>{cur_w}} / {tot_h:<{tot_w}}"
            rate_str = f"{rate_h:>{rate_w}}"
            eta_str = f"ETA {disp_eta}".ljust(eta_w)
            row_prefix = (
                f"  {pal.yellow}{op_pad}{pal.rst} {x['vault']:<{v_w}} "
                f"{x['src_label']:<{s_w}} -> {x['dst_label']:<{d_w}} "
                f"{bar_str} {prog_str} {rate_str} {eta_str}  "
            )
            rel_u = str(x["rel_path"])
            if cols > 0:
                max_u = cols - display_width(row_prefix)
                if max_u >= 7:
                    body_lines.append(f"{row_prefix}{middle_truncate(rel_u, max_u)}")
                elif max_u >= 1:
                    pref, _ = _prefix_by_width(rel_u, max_u)
                    body_lines.append(f"{row_prefix}{pref}")
                else:
                    body_lines.append(row_prefix.rstrip())
            else:
                body_lines.append(f"{row_prefix}{rel_u}")

    max_logs = 6
    show_logs = True
    if rows > 0:
        used = len(hdr_lines) + len(body_lines)
        rem = rows - used
        if rem >= 3:
            max_logs = rem - 2
        else:
            show_logs = False

    log_lines: list[str] = []
    if show_logs:
        log_lines.append("")
        log_lines.append(f"{pal.bold}RECENT RECONCILER LOGS{pal.rst}")
        recent = snapshot["recent_logs"][-max_logs:]
        if recent:
            max_log_cols = (cols - 2) if cols > 2 else 0
            for rl in recent:
                fitted = fit_log_line(rl, max_log_cols) if max_log_cols > 0 else rl
                log_lines.append(f"  {pal.dim}{fitted}{pal.rst}")
        elif snapshot["has_log_files"]:
            log_lines.append(f"  {pal.dim}(no recent log events){pal.rst}")
        else:
            log_lines.append(f"  {pal.dim}(no reconcile logs found){pal.rst}")

    return hdr_lines + body_lines + log_lines


def _flush_frame(
    lines: Sequence[str],
    *,
    rows: int,
    cols: int,
    live_tty: bool,
    reset_seq: str,
) -> None:
    frame = list(lines)
    if rows > 0 and len(frame) > rows:
        hidden = len(frame) - rows + 1
        frame = frame[:rows]
        if rows >= 3:
            dim = "\033[2m" if reset_seq else ""
            frame[-1] = (
                f"  {dim}... (+{hidden} more line(s) hidden; enlarge terminal or filter with -v/-p)"
                f"{reset_seq}"
            )

    if live_tty:
        buf: list[str] = ["\033[?2026h"]
        for i, line in enumerate(frame):
            clipped, vis = clip_ansi_line(line, cols, reset_seq=reset_seq)
            buf.append(f"\033[{i + 1};1H{clipped}")
            if cols == 0 or vis < cols:
                buf.append("\033[K")
        if rows > 0 and len(frame) < rows:
            buf.append(f"\033[{len(frame) + 1};1H\033[J")
        buf.append("\033[?2026l")
        sys.stdout.write("".join(buf))
        sys.stdout.flush()
    else:
        for line in frame:
            if cols > 0:
                clipped, _ = clip_ansi_line(line, cols, reset_seq=reset_seq)
                sys.stdout.write(clipped + "\n")
            else:
                sys.stdout.write(line + "\n")
        sys.stdout.flush()


def _print_top_usage() -> None:
    print(
        """pelago top / pelago-top — Live single-screen monitor for Pelago pools, staging, and reconcilers

Usage:
  pelago-top [<vault>] [--pool <pool>] [--interval <sec>] [--once] [--json]
  pelago top [<vault>] [--pool <pool>] [--interval <sec>] [--once] [--json]

Options:
  -v, --vault <vault>      Monitor only <vault> (and its backing pool)
  -p, --pool <pool>        Monitor only <pool> and its member vaults
  -i, --interval <sec>     Refresh interval in seconds (default: 2)
  -1, --once, --no-loop    Print one frame and exit cleanly (auto when non-TTY)
  --json                   Print snapshot as JSON and exit
  -h, --help               Show this help text

Interactive keys:
  h / H / ?                Toggle help & color legend
  r                        Force immediate refresh
  q                        Quit"""
    )


def run_top_cli(
    argv: Sequence[str],
    *,
    vault_name: str | None = None,
    json_output: bool = False,
    backend: SystemBackend | None = None,
) -> int:
    """CLI entrypoint for `pelago top` and `pelago-top`."""
    filter_vault = vault_name or ""
    filter_pool = ""
    interval = 2.0
    once = False
    use_json = json_output

    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg in ("-h", "--help", "help"):
            _print_top_usage()
            return 0
        if arg in ("-v", "--vault"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: {arg} requires a vault name.", file=sys.stderr)
                return 1
            idx += 1
            filter_vault = argv[idx]
        elif arg in ("-p", "--pool"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: {arg} requires a pool name.", file=sys.stderr)
                return 1
            idx += 1
            filter_pool = argv[idx]
        elif arg in ("-i", "--interval"):
            if idx + 1 >= len(argv) or not argv[idx + 1]:
                print(f"ERROR: {arg} requires seconds.", file=sys.stderr)
                return 1
            idx += 1
            try:
                interval = float(argv[idx])
                if interval <= 0.0:
                    raise ValueError
            except ValueError:
                print(
                    f"ERROR: Invalid --interval '{argv[idx]}' (expected positive number of seconds).",
                    file=sys.stderr,
                )
                return 1
        elif arg.startswith("--interval="):
            raw_iv = arg.split("=", 1)[1]
            try:
                interval = float(raw_iv)
                if interval <= 0.0:
                    raise ValueError
            except ValueError:
                print(
                    f"ERROR: Invalid --interval '{raw_iv}' (expected positive number of seconds).",
                    file=sys.stderr,
                )
                return 1
        elif arg in ("-1", "--once", "--no-loop"):
            once = True
        elif arg == "--json":
            use_json = True
            once = True
        elif arg.startswith("-"):
            print(f"ERROR: Unknown option '{arg}' for top.", file=sys.stderr)
            _print_top_usage()
            return 1
        elif not filter_vault:
            filter_vault = arg
        else:
            print(f"ERROR: Unexpected argument '{arg}'.", file=sys.stderr)
            return 1
        idx += 1

    active_backend = backend if backend is not None else get_backend()
    tracker = TopTrackerState()

    if use_json:
        try:
            snap = collect_top_snapshot(
                filter_vault=filter_vault,
                filter_pool=filter_pool,
                backend=active_backend,
                state=tracker,
            )
        except FileNotFoundError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(snap, indent=2))
        return 0

    stdout_tty = sys.stdout.isatty()
    live_tty = stdout_tty and not once
    if not stdout_tty:
        once = True
    use_color = stdout_tty
    use_ascii = not stdout_tty
    reset_seq = "\033[0m" if use_color else ""

    if not live_tty:
        try:
            snap = collect_top_snapshot(
                filter_vault=filter_vault,
                filter_pool=filter_pool,
                backend=active_backend,
                state=tracker,
            )
        except FileNotFoundError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        rows, cols = _resolve_term_size(snap_once=True)
        lines = render_top_lines(
            snap,
            rows=rows,
            cols=cols,
            interval=interval,
            once=True,
            use_color=use_color,
            use_ascii=use_ascii,
        )
        _flush_frame(lines, rows=rows, cols=cols, live_tty=False, reset_seq=reset_seq)
        return 0

    stdin_tty = sys.stdin.isatty()
    stdin_fd = sys.stdin.fileno() if stdin_tty else -1
    orig_termios = termios.tcgetattr(stdin_fd) if stdin_tty else None
    wakeup_r, wakeup_w = os.pipe()
    os.set_blocking(wakeup_r, False)
    os.set_blocking(wakeup_w, False)
    old_wakeup_fd = signal.set_wakeup_fd(wakeup_w)
    old_winch = signal.getsignal(signal.SIGWINCH)
    resized = False

    def _on_winch(_signum: int, _frame: FrameType | None) -> None:
        nonlocal resized
        resized = True

    signal.signal(signal.SIGWINCH, _on_winch)
    show_help = False
    tty_active = False
    stdin_watch = stdin_tty
    pending_err: str | None = None

    try:
        if stdin_tty:
            tty.setcbreak(stdin_fd)
        sys.stdout.write("\033[?1049h\033[?25l\033[?7l\033[2J\033[H")
        sys.stdout.flush()
        tty_active = True

        while True:
            resized = False
            rows, cols = _resolve_term_size(snap_once=False)
            if show_help:
                lines = render_help_lines(cols=cols, use_color=use_color, use_ascii=use_ascii)
            else:
                try:
                    snap = collect_top_snapshot(
                        filter_vault=filter_vault,
                        filter_pool=filter_pool,
                        backend=active_backend,
                        state=tracker,
                    )
                except FileNotFoundError as exc:
                    pending_err = f"ERROR: {exc}"
                    break
                lines = render_top_lines(
                    snap,
                    rows=rows,
                    cols=cols,
                    interval=interval,
                    once=False,
                    use_color=use_color,
                    use_ascii=use_ascii,
                )
            _flush_frame(lines, rows=rows, cols=cols, live_tty=True, reset_seq=reset_seq)

            watch_fds = [wakeup_r] + ([stdin_fd] if stdin_watch else [])
            try:
                readable, _, _ = select.select(watch_fds, [], [], interval)
            except InterruptedError:
                continue

            if wakeup_r in readable:
                try:
                    os.read(wakeup_r, 64)
                except OSError:
                    pass
                if resized:
                    continue

            if stdin_watch and stdin_fd in readable:
                raw_bytes = os.read(stdin_fd, 1)
                if not raw_bytes:
                    stdin_watch = False
                    continue
                ch = raw_bytes.decode("utf-8", errors="ignore")
                if ch in ("q", "Q"):
                    break
                if ch in ("h", "H", "?"):
                    show_help = not show_help
                elif ch in ("r", "R"):
                    tracker.reap_cache.clear()
                    continue
                elif ch == "\x1b":
                    extra_r, _, _ = select.select([stdin_fd], [], [], 0.02)
                    if stdin_fd in extra_r:
                        os.read(stdin_fd, 16)
                    if show_help:
                        show_help = False
                elif ch in (" ", "\n", "\r") and show_help:
                    show_help = False
    except KeyboardInterrupt:
        pass
    finally:
        if tty_active:
            sys.stdout.write("\033[?7h\033[?25h\033[?1049l")
            sys.stdout.flush()
        if orig_termios is not None and stdin_tty:
            termios.tcsetattr(stdin_fd, termios.TCSADRAIN, orig_termios)
        signal.signal(signal.SIGWINCH, old_winch)
        signal.set_wakeup_fd(old_wakeup_fd)
        os.close(wakeup_r)
        os.close(wakeup_w)
    if pending_err is not None:
        print(pending_err, file=sys.stderr)
        return 1
    return 0
