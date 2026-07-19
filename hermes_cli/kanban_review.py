"""Bounded review-ownership projection for Kanban API consumers.

Lifecycle evidence remains in ``task_events``.  This module projects only the
small, non-sensitive ownership contract needed by authenticated board clients.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from typing import Any, Optional

from agent.redact import redact_sensitive_text


_REVIEW_EVENT_KINDS = {
    "blocked",
    "control_needs_max",
    "control_complete",
    "remediation_created",
    "remediation_reused",
}
_ABSOLUTE_PATH_RE = re.compile(
    r"(?<![\w.-])(?:~[/\\]|/(?:[^\s/:]+/)+[^\s:]*|[A-Za-z]:[\\/](?:[^\s:]+[\\/])*[^\s:]*)"
)
_PROTECTED_APPROVAL_RE = re.compile(
    r"\b(?:production|publish(?:ing)?|deploy(?:ment)?|rollout|irreversible|protected)\b",
    re.IGNORECASE,
)
_ACCESS_RE = re.compile(
    r"\b(?:access|credential(?:s)?|permission(?:s)?|login|log[ -]?in|auth(?:entication|orization)?|token)\b",
    re.IGNORECASE,
)
_TASK_ID_RE = re.compile(r"^t_[0-9a-f]{8}$")


def _safe_reason(value: Any, *, fallback: str = "") -> str:
    """Return a bounded, one-line, secret/path-free reason for product UI."""

    text = " ".join(str(value or fallback).split())
    if not text:
        return ""
    text = redact_sensitive_text(text, force=True)
    text = _ABSOLUTE_PATH_RE.sub("[internal path]", text)
    return text[:240]


def _payload(row: Optional[sqlite3.Row]) -> dict[str, Any]:
    if row is None:
        return {}
    try:
        value = json.loads(row["payload"]) if row["payload"] else {}
    except (TypeError, ValueError):
        value = {}
    return value if isinstance(value, dict) else {}


def _latest_events(conn: sqlite3.Connection, task_id: str) -> list[sqlite3.Row]:
    placeholders = ",".join("?" for _ in _REVIEW_EVENT_KINDS)
    return conn.execute(
        "SELECT id, kind, payload FROM task_events WHERE task_id=? "
        f"AND kind IN ({placeholders}) ORDER BY id DESC LIMIT 32",
        (task_id, *sorted(_REVIEW_EVENT_KINDS)),
    ).fetchall()


def _latest(rows: list[sqlite3.Row], *kinds: str) -> Optional[sqlite3.Row]:
    wanted = set(kinds)
    return next((row for row in rows if row["kind"] in wanted), None)


def _continuation(
    conn: sqlite3.Connection, rows: list[sqlite3.Row]
) -> tuple[Optional[str], Optional[sqlite3.Row]]:
    for row in rows:
        continuation_id = _payload(row).get("continuation_task_id")
        if not continuation_id:
            continue
        continuation_id = str(continuation_id)
        if not _TASK_ID_RE.fullmatch(continuation_id):
            continue
        continuation = conn.execute(
            "SELECT id, status FROM tasks WHERE id=?", (continuation_id,)
        ).fetchone()
        return continuation_id, continuation
    return None, None


def _notification_status(
    conn: sqlite3.Connection, task: Any, control_event_id: Optional[int]
) -> str:
    if control_event_id is None:
        return "pending"
    rows = conn.execute(
        "SELECT kind, payload FROM task_events WHERE task_id=? "
        "AND kind IN ('notification_delivered','notification_delivery_failed') "
        "ORDER BY id DESC LIMIT 64",
        (task.id,),
    ).fetchall()
    expected_platform = str(getattr(task, "delivery_platform", None) or "").lower()
    expected_chat = str(getattr(task, "delivery_chat_id", None) or "")
    expected_thread = str(getattr(task, "delivery_thread_id", None) or "")
    expected_profile = str(getattr(task, "delivery_profile", None) or "")
    if not expected_platform or not expected_chat:
        return "pending"
    expected_fingerprint = hashlib.sha256(expected_chat.encode()).hexdigest()[:12]
    for row in rows:
        payload = _payload(row)
        raw_event_id = payload.get("event_id")
        if raw_event_id is None:
            continue
        try:
            event_id = int(raw_event_id)
        except (TypeError, ValueError):
            continue
        route_matches = (
            str(payload.get("platform") or "").lower() == expected_platform
            and str(payload.get("chat_id_fingerprint") or "") == expected_fingerprint
            and str(payload.get("thread_id") or "") == expected_thread
            and str(payload.get("notifier_profile") or "") == expected_profile
        )
        if event_id == int(control_event_id) and route_matches:
            return "delivered" if row["kind"] == "notification_delivered" else "failed"
    return "pending"


def _max_state(reason: str, block_kind: Optional[str]) -> str:
    if _PROTECTED_APPROVAL_RE.search(reason):
        return "blocked_protected_approval"
    if block_kind == "capability" or _ACCESS_RE.search(reason):
        return "blocked_access_credentials"
    return "waiting_for_max_review"


def review_ownership(conn: sqlite3.Connection, task: Any) -> dict[str, Any]:
    """Project lifecycle evidence into the bounded ``reviewOwnership`` contract."""

    rows = _latest_events(conn, task.id)
    latest_needs_max = _latest(rows, "control_needs_max")
    latest_complete = _latest(rows, "control_complete")
    latest_remediation = _latest(rows, "remediation_created", "remediation_reused")
    latest_blocked = _latest(rows, "blocked")
    continuation_id, continuation = _continuation(conn, rows)

    effective_state: Optional[str] = None
    next_owner: Optional[str] = None
    action_required = ""
    safe_reason = ""
    notification_status = "not_required"

    needs_max_active = bool(
        latest_needs_max
        and (not latest_complete or latest_needs_max["id"] > latest_complete["id"])
        and (not latest_remediation or latest_needs_max["id"] > latest_remediation["id"])
    )

    if needs_max_active:
        assert latest_needs_max is not None
        safe_reason = _safe_reason(
            _payload(latest_needs_max).get("reason"),
            fallback="Max must review this task and provide the requested decision.",
        )
        effective_state = _max_state(safe_reason, getattr(task, "block_kind", None))
        next_owner = "max"
        action_required = safe_reason
        notification_status = _notification_status(conn, task, latest_needs_max["id"])
    elif continuation is not None and getattr(task, "status", None) not in {"done", "archived"}:
        effective_state = (
            "agent_review_in_progress"
            if continuation["status"] in {"running", "done"}
            else "agent_review_queued"
        )
        next_owner = "agent"
        action_required = "None"
        safe_reason = "Hermes owns the next action."
    elif getattr(task, "status", None) in {"blocked", "review"}:
        blocked_payload = _payload(latest_blocked)
        safe_reason = _safe_reason(
            blocked_payload.get("reason"),
            fallback="This task is blocked and requires review.",
        )
        block_kind = getattr(task, "block_kind", None) or blocked_payload.get("kind")
        if block_kind in {"needs_input", "capability"} or task.status == "review":
            effective_state = _max_state(safe_reason, block_kind)
            next_owner = "max"
            action_required = safe_reason
            notification_status = "pending"
        else:
            effective_state = "blocked_other"
            next_owner = "max"
            action_required = safe_reason
            notification_status = "pending"

    return {
        "effectiveState": effective_state,
        "nextActionOwner": next_owner,
        "actionRequired": action_required,
        "safeReason": safe_reason,
        "continuationTaskId": continuation_id,
        "continuationStatus": continuation["status"] if continuation is not None else None,
        "maxNotificationStatus": notification_status,
    }


__all__ = ["review_ownership"]
