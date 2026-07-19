"""Board-independent Kanban closure and delivery recovery manifests.

The SQLite board remains the coordination source of truth while it is healthy.
This module persists only the minimum information needed to recover a verified
terminal result when the board cannot be read: graph/task identity, durable
artifact/workspace/log paths, the exact destination, the delivery contract,
its single owner, and a route-bound acknowledgement.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional

VALID_DELIVERY_MODES = frozenset(
    {"inline", "attachment", "inline_and_attachment", "summary_with_link"}
)
DEFAULT_DELIVERY_MODE = "inline"
DEFAULT_DELIVERY_SLA_SECONDS = 300
MANIFEST_VERSION = 1
_TASK_ID_RE = re.compile(r"^t_[0-9a-f]{8,64}$")
_GRAPH_ID_RE = re.compile(r"^g_[0-9a-f]{16}$")
_MAX_INLINE_BYTES = 96 * 1024
_CLAIM_LEASE_SECONDS = 90


class ClosureManifestError(RuntimeError):
    """A closure manifest is malformed or cannot be updated safely."""


def _root() -> Path:
    # Lazy import avoids a kanban_db -> kanban_closure import cycle.
    from hermes_cli import kanban_db as kb

    return kb.kanban_home() / "kanban" / "closure-manifests"


def _manifest_path(graph_id: str) -> Path:
    if not _GRAPH_ID_RE.fullmatch(str(graph_id or "")):
        raise ClosureManifestError("invalid closure graph id")
    return _root() / "graphs" / f"{graph_id}.json"


def _index_path(task_id: str) -> Path:
    if not _TASK_ID_RE.fullmatch(str(task_id or "")):
        raise ClosureManifestError("invalid task id")
    return _root() / "task-index" / f"{task_id}.json"


def _lock_path(graph_id: str) -> Path:
    return _root() / "locks" / f"{graph_id}.lock"


def _graph_id(board: str, root_task_id: str) -> str:
    digest = hashlib.sha256(f"{board}\0{root_task_id}".encode()).hexdigest()[:16]
    return f"g_{digest}"


def _now() -> int:
    return int(time.time())


def _clean_paths(values: Optional[Iterable[Any]]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values or ():
        text = str(value or "").strip()
        if not text or not Path(text).expanduser().is_absolute() or text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result[:128]


def _clean_links(values: Optional[Iterable[Any]]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values or ():
        text = str(value or "").strip()
        if not text.startswith(("https://", "http://")) or text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result[:32]


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.parent.chmod(0o700)
    except OSError:
        pass
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb", closefd=True) as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        try:
            dir_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            dir_fd = None
        if dir_fd is not None:
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


@contextlib.contextmanager
def _manifest_lock(graph_id: str, *, timeout: float = 5.0) -> Iterator[None]:
    """Cross-process manifest lock using Hermes' platform-safe file lock."""
    from gateway.status import _release_file_lock, _try_acquire_file_lock

    path = _lock_path(graph_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+", encoding="utf-8")
    deadline = time.monotonic() + timeout
    acquired = False
    try:
        while time.monotonic() < deadline:
            if _try_acquire_file_lock(handle):
                acquired = True
                break
            time.sleep(0.025)
        if not acquired:
            raise ClosureManifestError(f"closure manifest lock timed out: {graph_id}")
        yield
    finally:
        if acquired:
            _release_file_lock(handle)
        handle.close()


def _validate_manifest(value: Any, graph_id: Optional[str] = None) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("version") != MANIFEST_VERSION:
        raise ClosureManifestError("unsupported closure manifest")
    actual_graph = str(value.get("graph_id") or "")
    if not _GRAPH_ID_RE.fullmatch(actual_graph) or (graph_id and actual_graph != graph_id):
        raise ClosureManifestError("closure manifest graph id mismatch")
    root_task_id = str(value.get("root_task_id") or "")
    owner_task_id = str((value.get("delivery") or {}).get("owner_task_id") or "")
    task_ids = value.get("task_ids") or []
    if (
        not _TASK_ID_RE.fullmatch(root_task_id)
        or not _TASK_ID_RE.fullmatch(owner_task_id)
        or not isinstance(task_ids, list)
        or root_task_id not in task_ids
        or owner_task_id not in task_ids
        or any(not _TASK_ID_RE.fullmatch(str(item or "")) for item in task_ids)
    ):
        raise ClosureManifestError("closure manifest task identity is malformed")
    destination = value.get("destination") or {}
    if not str(destination.get("platform") or "") or not str(destination.get("chat_id") or ""):
        raise ClosureManifestError("closure manifest destination is incomplete")
    delivery = value.get("delivery") or {}
    if delivery.get("mode") not in VALID_DELIVERY_MODES:
        raise ClosureManifestError("closure manifest delivery mode is invalid")
    ack = delivery.get("acknowledgement") or {}
    if ack.get("state") not in {"pending", "claimed", "delivered", "failed"}:
        raise ClosureManifestError("closure manifest acknowledgement is invalid")
    return value


def load_manifest(graph_id: str) -> dict[str, Any]:
    path = _manifest_path(graph_id)
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ClosureManifestError(f"cannot read closure manifest {graph_id}: {exc}") from exc
    return _validate_manifest(value, graph_id)


def manifest_for_task(task_id: str) -> Optional[dict[str, Any]]:
    try:
        index = json.loads(_index_path(task_id).read_text(encoding="utf-8"))
        graph_id = str(index.get("graph_id") or "")
        if index.get("task_id") != task_id:
            return None
        return load_manifest(graph_id)
    except (OSError, json.JSONDecodeError, ClosureManifestError):
        # Index loss must not defeat recovery: manifests are intentionally
        # bounded and task IDs are unique, so scan as a repair fallback.
        root = _root() / "graphs"
        if not root.is_dir():
            return None
        for path in sorted(root.glob("g_*.json")):
            try:
                value = _validate_manifest(json.loads(path.read_text(encoding="utf-8")), path.stem)
            except Exception:
                continue
            if task_id in value.get("task_ids", []):
                try:
                    _atomic_write_json(
                        _index_path(task_id),
                        {"version": MANIFEST_VERSION, "task_id": task_id, "graph_id": value["graph_id"]},
                    )
                except OSError:
                    pass
                return value
        return None


def _write_manifest(value: dict[str, Any]) -> dict[str, Any]:
    value["updated_at"] = _now()
    _validate_manifest(value, value["graph_id"])
    _atomic_write_json(_manifest_path(value["graph_id"]), value)
    for task_id in value["task_ids"]:
        _atomic_write_json(
            _index_path(task_id),
            {"version": MANIFEST_VERSION, "task_id": task_id, "graph_id": value["graph_id"]},
        )
    return value


def register_task(
    *,
    task_id: str,
    board: str,
    parents: Iterable[str],
    destination: Optional[dict[str, Any]],
    delivery_required: bool,
    delivery_mode: str = DEFAULT_DELIVERY_MODE,
    delivery_owner: bool = False,
    expected_artifacts: Optional[Iterable[Any]] = None,
    assignee: Optional[str] = None,
    workspace_path: Optional[str] = None,
    log_path: Optional[str] = None,
    sla_seconds: int = DEFAULT_DELIVERY_SLA_SECONDS,
) -> Optional[dict[str, Any]]:
    """Create/inherit a closure manifest after a task insert commits.

    Tasks without an exact delivery destination do not need a manifest. Child
    tasks inherit the first parent manifest and are notification-suppressed;
    callers may explicitly transfer terminal ownership to a final synthesizer.
    """
    parent_manifest = None
    parent_graph_ids: set[str] = set()
    for parent_id in parents:
        candidate = manifest_for_task(str(parent_id))
        if candidate is not None:
            parent_graph_ids.add(str(candidate["graph_id"]))
            if parent_manifest is None:
                parent_manifest = candidate
    if len(parent_graph_ids) > 1:
        raise ClosureManifestError(
            "cannot join tasks from closure graphs with different exact destinations"
        )
    if parent_manifest is None and not delivery_required:
        return None
    mode = str(delivery_mode or DEFAULT_DELIVERY_MODE).strip().lower()
    if mode not in VALID_DELIVERY_MODES:
        raise ClosureManifestError(
            f"delivery_mode must be one of {sorted(VALID_DELIVERY_MODES)}"
        )
    now = _now()
    if parent_manifest is None:
        dest = dict(destination or {})
        if not str(dest.get("platform") or "").strip() or not str(dest.get("chat_id") or "").strip():
            raise ClosureManifestError("delivery-required root needs an exact destination")
        graph_id = _graph_id(board, task_id)
        value = {
            "version": MANIFEST_VERSION,
            "graph_id": graph_id,
            "board": str(board or "default"),
            "root_task_id": task_id,
            "task_ids": [task_id],
            "expected_artifacts": _clean_paths(expected_artifacts),
            "destination": {
                "platform": str(dest.get("platform") or "").strip().lower(),
                "chat_id": str(dest.get("chat_id") or "").strip(),
                "thread_id": str(dest.get("thread_id") or "").strip(),
                "user_id": str(dest.get("user_id") or "").strip(),
                "notifier_profile": str(dest.get("notifier_profile") or "").strip(),
            },
            "delivery": {
                "mode": mode,
                "owner": "front-door",
                "owner_task_id": task_id,
                "sla_seconds": max(30, min(int(sla_seconds), 3600)),
                "result_ready_at": None,
                "due_at": None,
                "acknowledgement": {
                    "state": "pending",
                    "claim_token": None,
                    "claim_expires_at": None,
                    "attempts": 0,
                    "delivered_at": None,
                    "sla_breached_at": None,
                    "event_id": None,
                    "route_fingerprint": None,
                    "error": None,
                },
            },
            "tasks": {},
            "health": {"board_state": "unknown", "last_error": None, "checked_at": None},
            "failover": {"state": "idle", "attempts": 0, "started_at": None, "ended_at": None, "error": None},
            "created_at": now,
            "updated_at": now,
        }
    else:
        graph_id = parent_manifest["graph_id"]
        value = parent_manifest
    with _manifest_lock(graph_id):
        if parent_manifest is not None:
            value = load_manifest(graph_id)
        if task_id not in value["task_ids"]:
            value["task_ids"].append(task_id)
        if delivery_owner:
            ack_state = value["delivery"]["acknowledgement"].get("state")
            if ack_state == "delivered" and value["delivery"].get("owner_task_id") != task_id:
                raise ClosureManifestError("cannot transfer delivery ownership after acknowledgement")
            value["delivery"]["owner_task_id"] = task_id
            # The explicit gateway context that commissions the terminal owner
            # supersedes an older parent topic. Keep the manifest and task row
            # on one exact route instead of retaining a stale graph destination.
            owner_destination = dict(destination or {})
            if (
                str(owner_destination.get("platform") or "").strip()
                and str(owner_destination.get("chat_id") or "").strip()
            ):
                value["destination"] = {
                    "platform": str(owner_destination.get("platform") or "").strip().lower(),
                    "chat_id": str(owner_destination.get("chat_id") or "").strip(),
                    "thread_id": str(owner_destination.get("thread_id") or "").strip(),
                    "user_id": str(owner_destination.get("user_id") or "").strip(),
                    "notifier_profile": str(
                        owner_destination.get("notifier_profile") or ""
                    ).strip(),
                }
        value["expected_artifacts"] = list(
            dict.fromkeys(value.get("expected_artifacts", []) + _clean_paths(expected_artifacts))
        )[:128]
        task_entry = value.setdefault("tasks", {}).setdefault(
            task_id,
            {
                "assignee": "",
                "workspace_path": "",
                "log_path": "",
                "state": "registered",
                "summary": None,
                "artifacts": [],
                "artifact_links": [],
                "outcome": None,
                "reported_at": None,
                "verified_at": None,
            },
        )
        # Registration retries may occur after a result was already reported;
        # refresh only static discovery fields and never erase handoff/ack state.
        task_entry["assignee"] = str(assignee or task_entry.get("assignee") or "")
        task_entry["workspace_path"] = str(
            workspace_path or task_entry.get("workspace_path") or ""
        )
        task_entry["log_path"] = str(log_path or task_entry.get("log_path") or "")
        return _write_manifest(value)


def record_task_result(
    task_id: str,
    *,
    summary: Optional[str],
    artifacts: Optional[Iterable[Any]],
    metadata: Optional[dict[str, Any]],
    result: Optional[str] = None,
) -> bool:
    """Checkpoint a worker handoff before any subsequent SQLite read/write."""
    current = manifest_for_task(task_id)
    if current is None:
        return False
    graph_id = current["graph_id"]
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        task = value.setdefault("tasks", {}).setdefault(task_id, {})
        task.update(
            state="reported",
            summary=str(summary if summary is not None else result or "")[:200_000],
            artifacts=_clean_paths(artifacts),
            artifact_links=_clean_links((metadata or {}).get("artifact_links") if isinstance(metadata, dict) else None),
            outcome=str((metadata or {}).get("outcome") or "").strip().upper() or None,
            action_required=str(
                (metadata or {}).get("action_required") or ""
            ).strip()[:2000] or None,
            decision=str(
                (metadata or {}).get("acceptance_decision") or ""
            ).strip().upper()[:200] or None,
            reported_at=_now(),
        )
        return bool(_write_manifest(value))


def mark_task_verified(task_id: str, *, event_id: Optional[int] = None) -> bool:
    current = manifest_for_task(task_id)
    if current is None:
        return False
    graph_id = current["graph_id"]
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        task = value.get("tasks", {}).get(task_id)
        if not isinstance(task, dict) or task.get("state") not in {"reported", "verified"}:
            return False
        now = _now()
        task["state"] = "verified"
        task["verified_at"] = now
        if event_id is not None:
            task["event_id"] = int(event_id)
        delivery = value["delivery"]
        ready = delivery.get("result_ready_at")
        if ready is None or task_id == delivery.get("owner_task_id"):
            delivery["result_ready_at"] = now
            delivery["due_at"] = now + int(delivery.get("sla_seconds") or DEFAULT_DELIVERY_SLA_SECONDS)
        _write_manifest(value)
        return True


def set_board_health(graph_id: str, *, healthy: bool, error: Optional[str] = None) -> None:
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        now = _now()
        state = "healthy" if healthy else "unreadable"
        detail = None if healthy else str(error or "board read failed")[:500]
        current = value.get("health") or {}
        if (
            current.get("board_state") == state
            and current.get("last_error") == detail
            and now - int(current.get("checked_at") or 0) < 60
        ):
            return
        value["health"] = {"board_state": state, "last_error": detail, "checked_at": now}
        _write_manifest(value)


def list_manifests() -> list[dict[str, Any]]:
    root = _root() / "graphs"
    if not root.is_dir():
        return []
    result: list[dict[str, Any]] = []
    for path in sorted(root.glob("g_*.json")):
        try:
            result.append(_validate_manifest(json.loads(path.read_text(encoding="utf-8")), path.stem))
        except Exception:
            continue
    return result


def _delivery_source(value: dict[str, Any], *, board_unhealthy: bool) -> Optional[tuple[str, dict[str, Any]]]:
    tasks = value.get("tasks") or {}
    owner_id = str(value["delivery"]["owner_task_id"])
    owner = tasks.get(owner_id)
    if (
        isinstance(owner, dict)
        and owner.get("state") == "verified"
        and (board_unhealthy or owner.get("event_id") is not None)
    ):
        return owner_id, owner
    if not board_unhealthy:
        return None
    # Immediate board-failure recovery: prefer a verified PASS artifact/handoff,
    # especially a verifier, then fall back to the newest verified graph result.
    candidates = [
        (task_id, task)
        for task_id, task in tasks.items()
        if isinstance(task, dict) and task.get("state") == "verified"
    ]
    candidates.sort(
        key=lambda item: (
            item[1].get("outcome") == "PASS",
            bool(item[1].get("artifacts")),
            int(item[1].get("verified_at") or 0),
        ),
        reverse=True,
    )
    return candidates[0] if candidates else None


def claim_delivery_for_task(
    task_id: str,
    *,
    board_unhealthy: bool = False,
    now: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    value = manifest_for_task(task_id)
    if value is None:
        return None
    graph_id = value["graph_id"]
    now = int(now if now is not None else _now())
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        source = _delivery_source(value, board_unhealthy=board_unhealthy)
        if source is None:
            return None
        owner_id = str(value["delivery"]["owner_task_id"])
        # Child events never own terminal delivery. During a board outage the
        # independent recovery watcher calls with the graph owner id and may use
        # a verified child as the content source.
        if task_id != owner_id:
            return None
        ack = value["delivery"]["acknowledgement"]
        if ack.get("state") == "delivered":
            return None
        if ack.get("state") == "claimed" and int(ack.get("claim_expires_at") or 0) > now:
            return None
        token = uuid.uuid4().hex
        ack.update(
            state="claimed",
            claim_token=token,
            claim_expires_at=now + _CLAIM_LEASE_SECONDS,
            attempts=int(ack.get("attempts") or 0) + 1,
            error=None,
        )
        source_id, source_task = source
        value["delivery"]["selected_source_task_id"] = source_id
        _write_manifest(value)
        return {
            "graph_id": graph_id,
            "board": str(value.get("board") or "default"),
            "task_id": owner_id,
            "source_task_id": source_id,
            "claim_token": token,
            "destination": dict(value["destination"]),
            "mode": value["delivery"]["mode"],
            "summary": str(source_task.get("summary") or ""),
            "outcome": str(source_task.get("outcome") or "").strip().upper(),
            "action_required": str(
                source_task.get("action_required") or ""
            ).strip(),
            "decision": str(source_task.get("decision") or "").strip().upper(),
            "artifacts": list(source_task.get("artifacts") or value.get("expected_artifacts") or []),
            "artifact_links": list(source_task.get("artifact_links") or []),
            "event_id": source_task.get("event_id"),
            "due_at": value["delivery"].get("due_at"),
            "recovered_from_board_failure": bool(board_unhealthy and source_id != owner_id),
        }


def claim_pending_deliveries(*, board_unhealthy: bool = False) -> list[dict[str, Any]]:
    claims: list[dict[str, Any]] = []
    for value in list_manifests():
        claim = claim_delivery_for_task(
            str(value["delivery"]["owner_task_id"]),
            board_unhealthy=board_unhealthy,
        )
        if claim is not None:
            claims.append(claim)
    return claims


def acknowledge_delivery(
    graph_id: str,
    claim_token: str,
    *,
    delivered: bool,
    error: Optional[str] = None,
) -> bool:
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        ack = value["delivery"]["acknowledgement"]
        if ack.get("state") != "claimed" or ack.get("claim_token") != claim_token:
            return False
        destination = value["destination"]
        route = "\0".join(
            [
                str(destination.get("platform") or "").lower(),
                str(destination.get("chat_id") or ""),
                str(destination.get("thread_id") or ""),
                str(destination.get("notifier_profile") or ""),
            ]
        )
        now = _now()
        due_at = int(value["delivery"].get("due_at") or 0)
        sla_breached_at = ack.get("sla_breached_at")
        if due_at and now > due_at and not sla_breached_at:
            sla_breached_at = now
        ack.update(
            state="delivered" if delivered else "pending",
            claim_token=None,
            claim_expires_at=None,
            delivered_at=now if delivered else None,
            sla_breached_at=sla_breached_at,
            event_id=value["tasks"].get(value["delivery"].get("selected_source_task_id"), {}).get("event_id"),
            route_fingerprint=hashlib.sha256(route.encode()).hexdigest()[:16] if delivered else None,
            error=None if delivered else str(error or "delivery failed")[:500],
        )
        _write_manifest(value)
        return True


def pending_board_acknowledgements() -> list[dict[str, Any]]:
    """Return platform-confirmed sends not yet mirrored to the board log."""
    pending: list[dict[str, Any]] = []
    for value in list_manifests():
        ack = value["delivery"]["acknowledgement"]
        event_id = ack.get("event_id")
        if (
            ack.get("state") != "delivered"
            or ack.get("board_acknowledged_at")
            or event_id is None
        ):
            continue
        pending.append(
            {
                "graph_id": str(value["graph_id"]),
                "board": str(value.get("board") or "default"),
                "task_id": str(value["delivery"]["owner_task_id"]),
                "event_id": int(event_id),
                "destination": dict(value["destination"]),
            }
        )
    return pending


def acknowledge_board_event(graph_id: str, *, event_id: int) -> bool:
    """Record that the board now carries the platform delivery evidence."""
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        ack = value["delivery"]["acknowledgement"]
        if (
            ack.get("state") != "delivered"
            or int(ack.get("event_id") or -1) != int(event_id)
        ):
            return False
        ack["board_acknowledged_at"] = _now()
        _write_manifest(value)
        return True


def _requires_action(claim: dict[str, Any]) -> bool:
    outcome = str(claim.get("outcome") or "").strip().upper()
    decision = str(claim.get("decision") or "").strip().upper()
    action = str(claim.get("action_required") or "").strip()
    if outcome in {"REVISE", "BLOCKED", "FAILED"}:
        return True
    if action and action.casefold() not in {"none", "none.", "n/a", "not required"}:
        return True
    return any(token in decision for token in ("ROLLBACK", "REJECT", "BLOCK"))


def _render_heading_and_action(claim: dict[str, Any]) -> str:
    if not _requires_action(claim):
        return "✅ COMPLETE"
    action = str(claim.get("action_required") or "").strip()
    if not action:
        action = str(claim.get("summary") or "").strip()
    if not action:
        action = "Review the terminal result and provide the required approval."
    return "🚨 ACTION REQUIRED\n• " + action[:2000]


def render_inline_result(claim: dict[str, Any]) -> str:
    """Render a verified result inline; never turns local paths into uploads."""
    pieces: list[str] = []
    summary = str(claim.get("summary") or "").strip()
    if summary:
        pieces.append(summary)
    for raw_path in claim.get("artifacts") or []:
        path = Path(str(raw_path)).expanduser()
        if not path.is_file() or path.suffix.lower() not in {".md", ".txt", ".json", ".csv", ".log"}:
            continue
        try:
            data = path.read_bytes()[:_MAX_INLINE_BYTES]
            text = data.decode("utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        if text.strip() and text.strip() not in pieces:
            pieces.append(text.strip())
        if sum(len(item.encode("utf-8")) for item in pieces) >= _MAX_INLINE_BYTES:
            break
    body = "\n\n".join(pieces).strip() or "Verified work completed; no inline text artifact was available."
    if len(body.encode("utf-8")) > _MAX_INLINE_BYTES:
        body = body.encode("utf-8")[:_MAX_INLINE_BYTES].decode("utf-8", "ignore") + "\n\n[inline result truncated]"
    if claim.get("recovered_from_board_failure"):
        body = "Recovered directly from verified artifacts after Kanban became unreadable.\n\n" + body
    return _render_heading_and_action(claim) + "\n\n" + body


def render_summary_with_link(claim: dict[str, Any]) -> str:
    summary = str(claim.get("summary") or "Verified work completed.").strip()
    links = _clean_links(claim.get("artifact_links"))
    if not links:
        raise ClosureManifestError("summary_with_link requires at least one http(s) artifact link")
    return _render_heading_and_action(claim) + "\n\n" + summary + "\n\n" + "\n".join(links)


def render_delivery(claim: dict[str, Any]) -> tuple[str, list[str]]:
    """Render and validate one explicit delivery contract."""
    mode = str(claim.get("mode") or DEFAULT_DELIVERY_MODE)
    artifacts = _clean_paths(claim.get("artifacts"))
    if mode == "inline":
        return render_inline_result(claim), []
    if mode == "summary_with_link":
        return render_summary_with_link(claim), []
    if mode not in {"attachment", "inline_and_attachment"}:
        raise ClosureManifestError(f"unsupported delivery mode: {mode}")
    if not artifacts:
        raise ClosureManifestError(f"{mode} delivery requires an available artifact")
    if mode == "inline_and_attachment":
        return render_inline_result(claim), artifacts
    summary = str(claim.get("summary") or "Verified work completed.").strip()
    return _render_heading_and_action(claim) + "\n\n" + summary, artifacts


def claim_direct_failover(graph_id: str) -> Optional[dict[str, Any]]:
    """Claim one bounded direct specialist run when no verified result exists."""
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        if _delivery_source(value, board_unhealthy=True) is not None:
            return None
        state = value.get("failover") or {}
        if state.get("state") == "running" or int(state.get("attempts") or 0) >= 1:
            return None
        owner = str(value["delivery"]["owner_task_id"])
        task = value.get("tasks", {}).get(owner) or {}
        state.update(
            state="running",
            attempts=int(state.get("attempts") or 0) + 1,
            started_at=_now(),
            ended_at=None,
            error=None,
        )
        value["failover"] = state
        _write_manifest(value)
        return {
            "graph_id": graph_id,
            "task_id": owner,
            "assignee": str(task.get("assignee") or "default"),
            "workspace_path": str(task.get("workspace_path") or ""),
            "log_path": str(task.get("log_path") or ""),
            "expected_artifacts": list(value.get("expected_artifacts") or []),
        }


def finish_direct_failover(graph_id: str, *, output: Optional[str], error: Optional[str]) -> bool:
    with _manifest_lock(graph_id):
        value = load_manifest(graph_id)
        state = value.get("failover") or {}
        if state.get("state") != "running":
            return False
        now = _now()
        state.update(
            state="completed" if output else "failed",
            ended_at=now,
            error=None if output else str(error or "direct specialist failed")[:500],
        )
        owner = str(value["delivery"]["owner_task_id"])
        if output:
            task = value.setdefault("tasks", {}).setdefault(owner, {})
            task.update(
                state="verified",
                summary=str(output)[:200_000],
                outcome="PASS",
                reported_at=now,
                verified_at=now,
            )
            value["delivery"]["result_ready_at"] = now
            value["delivery"]["due_at"] = now + int(value["delivery"].get("sla_seconds") or 300)
        _write_manifest(value)
        return True
