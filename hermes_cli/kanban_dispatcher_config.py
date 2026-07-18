"""Sanitized loaded-vs-written observability for the embedded dispatcher."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Optional

from utils import atomic_json_write


BOOT_KEYS = (
    "dispatch_in_gateway",
    "dispatch_interval_seconds",
    "max_spawn",
    "max_in_progress",
    "max_in_progress_per_profile",
    "failure_limit",
    "dispatch_stale_timeout_seconds",
    "default_assignee",
)
LIVE_RELOAD_KEYS = ("worker_isolation",)
SANITIZED_KEYS = BOOT_KEYS + LIVE_RELOAD_KEYS


def _snapshot_path() -> Path:
    from hermes_cli.kanban_db import kanban_home

    return kanban_home() / "kanban" / "dispatcher-config.json"


def _positive_int(value: Any, default: Optional[int]) -> Optional[int]:
    if value is None:
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed >= 1 else default


def sanitize_dispatcher_config(raw: Optional[dict]) -> dict[str, Any]:
    """Return the bounded, non-secret Kanban settings relevant to dispatch."""
    from hermes_cli.config import DEFAULT_CONFIG
    from hermes_cli.kanban_db import DEFAULT_FAILURE_LIMIT

    full = raw if isinstance(raw, dict) else {}
    supplied = full.get("kanban", full)
    cfg = supplied if isinstance(supplied, dict) else {}
    defaults = DEFAULT_CONFIG.get("kanban", {})
    interval_raw = cfg.get(
        "dispatch_interval_seconds",
        defaults.get("dispatch_interval_seconds", 60),
    )
    try:
        interval = max(float(interval_raw or 60), 1.0)
    except (TypeError, ValueError):
        interval = 60.0
    stale_raw = cfg.get(
        "dispatch_stale_timeout_seconds",
        defaults.get("dispatch_stale_timeout_seconds", 0),
    )
    try:
        stale = max(int(stale_raw or 0), 0)
    except (TypeError, ValueError):
        stale = 0
    return {
        "dispatch_in_gateway": bool(cfg.get("dispatch_in_gateway", True)),
        "dispatch_interval_seconds": interval,
        "max_spawn": _positive_int(cfg.get("max_spawn"), None),
        "max_in_progress": _positive_int(cfg.get("max_in_progress"), None),
        "max_in_progress_per_profile": _positive_int(
            cfg.get("max_in_progress_per_profile"), None
        ),
        "failure_limit": _positive_int(
            cfg.get("failure_limit", DEFAULT_FAILURE_LIMIT),
            DEFAULT_FAILURE_LIMIT,
        ),
        "dispatch_stale_timeout_seconds": stale,
        "default_assignee": str(cfg.get("default_assignee") or "").strip() or None,
        "worker_isolation": str(
            cfg.get("worker_isolation", defaults.get("worker_isolation", "auto"))
            or "auto"
        ).strip().lower(),
    }


def write_loaded_snapshot(
    config: dict,
    *,
    pid: Optional[int] = None,
    loaded_at: Optional[int] = None,
) -> dict[str, Any]:
    payload = {
        "version": 1,
        "pid": int(pid if pid is not None else os.getpid()),
        "loaded_at": int(loaded_at if loaded_at is not None else time.time()),
        "effective": sanitize_dispatcher_config(config),
    }
    path = _snapshot_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_json_write(path, payload, indent=2)
    return payload


def read_loaded_snapshot() -> Optional[dict[str, Any]]:
    try:
        value = json.loads(_snapshot_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(value, dict) or not isinstance(value.get("effective"), dict):
        return None
    return value


def dispatcher_config_status(
    written_config: Optional[dict] = None,
) -> dict[str, Any]:
    if written_config is None:
        from hermes_cli.config import load_config

        written_config = load_config()
    written = sanitize_dispatcher_config(written_config)
    snapshot = read_loaded_snapshot()
    loaded_effective = snapshot.get("effective", {}) if snapshot else {}
    drift = {
        key: {"loaded": loaded_effective.get(key), "written": written[key]}
        for key in BOOT_KEYS
        if snapshot and loaded_effective.get(key) != written[key]
    }
    live_drift = {
        key: {"loaded": loaded_effective.get(key), "written": written[key]}
        for key in LIVE_RELOAD_KEYS
        if snapshot and loaded_effective.get(key) != written[key]
    }
    return {
        "written": written,
        "loaded": snapshot,
        "drift": drift,
        "live_reload_drift": live_drift,
        "restart_required": bool(drift),
        "snapshot_available": snapshot is not None,
    }
