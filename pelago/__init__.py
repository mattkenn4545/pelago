"""Pelago core package metadata and FHS directory resolution."""

from __future__ import annotations

import os
from pathlib import Path

__version__ = "0.8.0"

__all__ = [
    "__version__",
    "get_conf_dir",
    "get_lock_dir",
    "get_log_dir",
    "get_pool_dir",
    "get_share_dir",
    "get_state_dir",
]


def _env_path(name: str) -> Path | None:
    """Return a Path from a non-empty environment variable, or None."""
    value = os.environ.get(name, "")
    return Path(value) if value else None


def get_conf_dir() -> Path:
    """Return the vault configuration directory (PELAGO_CONF_DIR or /etc/pelago/vaults.d)."""
    return _env_path("PELAGO_CONF_DIR") or Path("/etc/pelago/vaults.d")


def get_pool_dir() -> Path:
    """Return the pool configuration directory (PELAGO_POOL_DIR or /etc/pelago/pools.d)."""
    return _env_path("PELAGO_POOL_DIR") or Path("/etc/pelago/pools.d")


def get_share_dir() -> Path:
    """Return the shared assets directory (PELAGO_SHARE_DIR, repo share/, or /usr/share/pelago)."""
    if override := _env_path("PELAGO_SHARE_DIR"):
        return override
    repo_share = Path(__file__).resolve().parent.parent / "share"
    if repo_share.is_dir():
        return repo_share
    return Path("/usr/share/pelago")


def get_state_dir() -> Path:
    """Return the Pelago persistent state directory (PELAGO_STATE_DIR or /var/lib/pelago)."""
    return _env_path("PELAGO_STATE_DIR") or Path("/var/lib/pelago")


def get_log_dir() -> Path:
    """Return the log directory (PELAGO_LOG_DIR, <PELAGO_STATE_DIR>/log, or /var/log/pelago)."""
    if override := _env_path("PELAGO_LOG_DIR"):
        return override
    if state_override := _env_path("PELAGO_STATE_DIR"):
        return state_override / "log"
    return Path("/var/log/pelago")


def get_lock_dir() -> Path:
    """Return the lock directory (PELAGO_LOCK_DIR, <PELAGO_STATE_DIR>/lock, or /run/lock/pelago)."""
    if override := _env_path("PELAGO_LOCK_DIR"):
        return override
    if state_override := _env_path("PELAGO_STATE_DIR"):
        return state_override / "lock"
    return Path("/run/lock/pelago")
