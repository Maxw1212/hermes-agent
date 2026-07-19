"""Crash-safe external gateway generation handoffs for Hermes Kanban.

A gateway restart is a generation change: the process hosting the dispatcher and
notifier is replaced while isolated worker services must keep running.  This
module persists the replacement as an external transaction, blocks dispatch
while the transaction is unsafe, and lets the new generation (or the external
helper after proving the new generation healthy) arm exactly one verifier.

Transactions deliberately live outside any one board database under the
machine-global Kanban root.  A gateway generation owns every board on the host,
so a board-local transaction would leave the other boards free to dispatch.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Iterator, Optional


ACTIVE_STATES = frozenset({"prepared", "draining", "activating", "health_check"})
TERMINAL_STATES = frozenset({"verified", "rolled_back", "failed"})
VALID_STATES = ACTIVE_STATES | TERMINAL_STATES
_TRANSITIONS = {
    "prepared": frozenset({"prepared", "draining", "failed"}),
    "draining": frozenset({"draining", "activating", "rolled_back", "failed"}),
    "activating": frozenset({"activating", "health_check", "rolled_back", "failed"}),
    "health_check": frozenset({"health_check", "verified", "rolled_back", "failed"}),
    "verified": frozenset({"verified"}),
    "rolled_back": frozenset({"rolled_back"}),
    "failed": frozenset({"failed"}),
}
_DEPENDENCY_STATES = frozenset({"waiting", "promotion_pending", "promoted", "cancelled"})
_COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
_WORKER_UNIT_RE = re.compile(r"(?:^|/)hermes-kanban-worker-[^/]+\.service(?:$|/)")
_STALE_HELPER_SECONDS = 15 * 60
_PREPARED_LAUNCH_LEASE_SECONDS = 2 * 60


class GenerationSafetyError(RuntimeError):
    """A generation transaction could not prove its safety prerequisites."""


class GenerationActivationError(RuntimeError):
    """The external activation failed or could not prove the new runtime."""


def _generation_root() -> Path:
    from hermes_cli import kanban_db as kb

    return kb.kanban_home() / "kanban" / "generations"


def transaction_path(transaction_id: str) -> Path:
    if not re.fullmatch(r"g_[0-9a-f]{16}", str(transaction_id or "")):
        raise ValueError("invalid generation transaction id")
    return _generation_root() / f"{transaction_id}.json"


def _runtime_marker_path() -> Path:
    return _generation_root() / "runtime.json"


def _activation_lock_path() -> Path:
    return _generation_root() / ".activation.lock"


def _now() -> int:
    return int(time.time())


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.parent.chmod(0o700)
    except OSError:
        pass
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb", closefd=True) as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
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
            tmp_path.unlink()
        except FileNotFoundError:
            pass


def load_transaction(transaction_id: str) -> dict[str, Any]:
    path = transaction_path(transaction_id)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GenerationSafetyError(f"cannot read generation transaction {transaction_id}: {exc}") from exc
    return _validate_transaction(data, transaction_id)


def _validate_transaction(data: Any, transaction_id: str) -> dict[str, Any]:
    if not isinstance(data, dict) or data.get("id") != transaction_id:
        raise GenerationSafetyError(f"malformed generation transaction {transaction_id}")
    if data.get("state") not in VALID_STATES:
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid state")
    if not _COMMIT_RE.fullmatch(str(data.get("requested_source_commit") or "")):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid source evidence")
    if not Path(str(data.get("source_path") or "")).is_absolute():
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid source path")
    if int((data.get("old_process") or {}).get("pid") or 0) <= 0:
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid old process")
    if not str((data.get("requesting") or {}).get("task_id") or ""):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has no requester")
    origin = data.get("exact_origin") or {}
    if not str(origin.get("platform") or "") or not str(origin.get("chat_id") or ""):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has no exact origin")
    dependency = data.get("activation_dependency") or {}
    if (
        not str(dependency.get("board") or "")
        or not str(dependency.get("task_id") or "")
        or dependency.get("state") not in _DEPENDENCY_STATES
    ):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid verifier dependency")
    rollback = data.get("rollback_data") or {}
    if not _COMMIT_RE.fullmatch(str(rollback.get("source_commit") or "")):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid rollback evidence")
    launch_deadline = data.get("helper_launch_deadline")
    if launch_deadline is not None and int(launch_deadline or 0) <= int(data.get("created_at") or 0):
        raise GenerationSafetyError(f"generation transaction {transaction_id} has invalid helper launch lease")
    return data


def _scan_transaction_files() -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    root = _generation_root()
    if not root.is_dir():
        return [], []
    valid: list[dict[str, Any]] = []
    malformed: list[dict[str, str]] = []
    for path in sorted(root.glob("g_*.json")):
        transaction_id = path.stem
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            valid.append(_validate_transaction(data, transaction_id))
        except Exception as exc:
            malformed.append({"transaction_id": transaction_id, "error": str(exc)[:500]})
    valid.sort(key=lambda row: (int(row.get("created_at") or 0), str(row.get("id") or "")))
    return valid, malformed


def list_transactions() -> list[dict[str, Any]]:
    valid, malformed = _scan_transaction_files()
    if malformed:
        ids = ", ".join(item["transaction_id"] for item in malformed[:5])
        raise GenerationSafetyError(f"malformed generation control state: {ids}")
    return valid


def pending_generation() -> Optional[dict[str, Any]]:
    pending = [
        tx
        for tx in list_transactions()
        if tx.get("state") in ACTIVE_STATES
        or (
            tx.get("state") == "verified"
            and (tx.get("activation_dependency") or {}).get("state") != "promoted"
        )
    ]
    return pending[0] if pending else None


@contextlib.contextmanager
def dispatch_generation_guard() -> Iterator[Optional[str]]:
    """Serialize one complete dispatch tick against transaction preparation."""
    with _activation_lock(blocking=False) as held:
        if not held:
            yield "generation-preparing"
            return
        try:
            pending = pending_generation()
        except Exception:
            yield "generation-state-error"
            return
        if pending is not None:
            yield str(pending.get("id") or "generation-active")
            return
        yield None


def verifier_wait_reason(task_id: str) -> Optional[str]:
    """Return the generation transaction keeping a verifier non-dispatchable."""
    for tx in list_transactions():
        dependency = tx.get("activation_dependency") or {}
        if dependency.get("task_id") != task_id:
            continue
        if dependency.get("state") != "promoted":
            return str(tx.get("id") or "generation-verifier-wait")
    return None


def waiting_verifier_task_ids() -> frozenset[str]:
    """Return every verifier task still owned by an activation dependency."""
    return frozenset(
        str(dependency.get("task_id"))
        for tx in list_transactions()
        for dependency in [tx.get("activation_dependency") or {}]
        if dependency.get("task_id") and dependency.get("state") != "promoted"
    )


def transition_generation(
    transaction_id: str,
    state: str,
    *,
    result: Optional[dict[str, Any]] = None,
    helper: Optional[dict[str, Any]] = None,
    activation_dependency: Optional[dict[str, Any]] = None,
    rollback_data: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    if state not in VALID_STATES:
        raise ValueError(f"invalid generation state: {state}")
    with _transaction_lock(transaction_id):
        tx = load_transaction(transaction_id)
        current_state = tx["state"]
        if state not in _TRANSITIONS[current_state]:
            raise GenerationSafetyError(
                f"illegal generation transition {current_state} -> {state} for {transaction_id}"
            )
        tx["state"] = state
        tx["updated_at"] = _now()
        if result is not None:
            tx["result"] = result
        if helper is not None:
            tx["helper"] = helper
        if rollback_data is not None:
            tx["rollback_data"] = rollback_data
        if activation_dependency is not None:
            tx["activation_dependency"] = activation_dependency
        _validate_transaction(tx, transaction_id)
        _atomic_write_json(transaction_path(transaction_id), tx)
        return tx

def _git_output(source: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(source), *args],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise GenerationSafetyError((proc.stderr or proc.stdout or "git command failed").strip())
    return (proc.stdout or "").strip()


def _validate_source(source: Path, commit: str) -> None:
    if not source.is_absolute() or not source.is_dir():
        raise GenerationSafetyError("source_path must be an existing absolute directory")
    actual = _git_output(source, "rev-parse", "HEAD")
    if actual != commit:
        raise GenerationSafetyError(f"requested source commit {commit} does not match source HEAD {actual}")
    dirty = _git_output(source, "status", "--porcelain", "--untracked-files=normal")
    if dirty:
        raise GenerationSafetyError("canonical source is dirty; refusing generation activation")


def _read_cgroup(pid: int) -> str:
    try:
        rows = Path(f"/proc/{int(pid)}/cgroup").read_text(encoding="utf-8").splitlines()
    except (OSError, ValueError):
        return ""
    paths = [row.split(":", 2)[-1] for row in rows if ":" in row]
    return "\n".join(paths)


def _children_of(pid: int) -> list[int]:
    try:
        text = Path(f"/proc/{int(pid)}/task/{int(pid)}/children").read_text(encoding="utf-8")
    except (OSError, ValueError):
        return []
    direct = [int(token) for token in text.split() if token.isdigit()]
    out: list[int] = []
    queue = list(direct)
    seen: set[int] = set()
    while queue:
        child = queue.pop(0)
        if child in seen:
            continue
        seen.add(child)
        out.append(child)
        queue.extend(_children_of(child))
    return sorted(out)


def _proc_start_ticks(pid: int) -> Optional[int]:
    """Return Linux /proc start ticks, robust to spaces in process names."""
    try:
        stat = Path(f"/proc/{int(pid)}/stat").read_text(encoding="utf-8")
        tail = stat.rsplit(")", 1)[1].strip().split()
        return int(tail[19])  # field 22 overall; tail starts at field 3
    except (OSError, ValueError, IndexError):
        return None


def _worker_identity(task: Any) -> Optional[dict[str, Any]]:
    pid = int(getattr(task, "worker_pid", 0) or 0)
    if pid <= 0 or not _pid_alive(pid):
        return None
    cgroup = _read_cgroup(pid)
    match = _WORKER_UNIT_RE.search(cgroup)
    unit = match.group(0).strip("/") if match else ""
    children = _children_of(pid)
    return {
        "task_id": task.id,
        "run_id": task.current_run_id,
        "pid": pid,
        "start_ticks": _proc_start_ticks(pid),
        "cgroup": cgroup,
        "unit": unit,
        "children": children,
        "child_start_ticks": {
            str(child): _proc_start_ticks(child) for child in children
        },
        "isolated": bool(match and "hermes-gateway.service" not in cgroup),
    }


def snapshot_active_workers() -> list[dict[str, Any]]:
    from hermes_cli import kanban_db as kb

    out: list[dict[str, Any]] = []
    seen_db: set[str] = set()
    for meta in kb.list_boards(include_archived=False):
        board = meta.get("slug") or kb.DEFAULT_BOARD
        db_path = str(kb.kanban_db_path(board=board).resolve())
        if db_path in seen_db:
            continue
        seen_db.add(db_path)
        with kb.connect_closing(board=board) as conn:
            for task in kb.list_tasks(conn, status="running"):
                identity = _worker_identity(task)
                if identity is not None:
                    identity["board"] = board
                    out.append(identity)
    return out


def _validate_worker_snapshot(workers: list[dict[str, Any]]) -> None:
    unsafe = [row for row in workers if not row.get("isolated")]
    if unsafe:
        ids = ", ".join(str(row.get("task_id") or row.get("pid")) for row in unsafe)
        raise GenerationSafetyError(f"active Kanban worker is not isolated from the gateway cgroup: {ids}")
    for row in workers:
        if not row.get("unit") or int(row.get("pid") or 0) <= 0:
            raise GenerationSafetyError("isolated worker snapshot is missing unit or PID evidence")


def _normalize_origin(origin: dict[str, Any]) -> dict[str, str]:
    normalized = {
        "platform": str(origin.get("platform") or "").strip().lower(),
        "chat_id": str(origin.get("chat_id") or "").strip(),
        "thread_id": str(origin.get("thread_id") or "").strip(),
        "user_id": str(origin.get("user_id") or "").strip(),
        "notifier_profile": str(origin.get("notifier_profile") or origin.get("profile") or "").strip(),
    }
    if not normalized["platform"] or not normalized["chat_id"]:
        raise GenerationSafetyError("an exact-origin platform and chat_id are required")
    return normalized


def _validate_local_health_url(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    parsed = urllib.parse.urlparse(str(value))
    if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}:
        raise GenerationSafetyError("health URL must use HTTP on the local loopback interface")
    if parsed.username or parsed.password or not parsed.path:
        raise GenerationSafetyError("health URL must not contain credentials and must include a path")
    return str(value)


def _capture_interlocks(rollback_data: dict[str, Any]) -> dict[str, Any]:
    copied = dict(rollback_data)
    captured: list[dict[str, Any]] = []
    for raw in copied.get("interlocks") or []:
        if not isinstance(raw, dict):
            raise GenerationSafetyError("interlock specifications must be objects")
        path = Path(str(raw.get("path") or ""))
        if not path.is_absolute():
            raise GenerationSafetyError("interlock paths must be absolute")
        try:
            original = path.read_bytes()
            existed = True
        except FileNotFoundError:
            original = b""
            existed = False
        except OSError as exc:
            raise GenerationSafetyError(f"cannot capture interlock {path}: {exc}") from exc
        temporary = raw.get("temporary", "")
        if not isinstance(temporary, str):
            raise GenerationSafetyError("interlock temporary content must be text")
        captured.append({
            "path": str(path),
            "temporary": temporary,
            "existed": existed,
            "original_b64": base64.b64encode(original).decode("ascii"),
        })
    copied["interlocks"] = captured
    copied["interlocks_armed"] = False
    return copied


def _validate_verifier_spec(
    board: str, task_id: str, exact_origin: dict[str, str]
) -> None:
    from hermes_cli import kanban_db as kb
    from hermes_cli.profiles import profile_exists

    with kb.connect_closing(board=board) as conn:
        task = kb.get_task(conn, task_id)
        if task is None:
            raise GenerationSafetyError(f"verifier task {task_id} does not exist on board {board}")
        if task.status in {"done", "archived"}:
            raise GenerationSafetyError("verifier task is already terminal")
        if task.status not in {"todo", "ready", "blocked"}:
            raise GenerationSafetyError(
                "verifier task must be dormant before generation activation"
            )
        if not task.assignee or not profile_exists(task.assignee):
            raise GenerationSafetyError("verifier task must have a dispatchable Hermes profile")
        persisted_origin = {
            "platform": str(task.delivery_platform or "").strip().lower(),
            "chat_id": str(task.delivery_chat_id or "").strip(),
            "thread_id": str(task.delivery_thread_id or "").strip(),
        }
        required_origin = {
            "platform": exact_origin["platform"],
            "chat_id": exact_origin["chat_id"],
            "thread_id": exact_origin.get("thread_id") or "",
        }
        if not task.delivery_required or persisted_origin != required_origin:
            raise GenerationSafetyError(
                "verifier task does not persist the exact required delivery origin"
            )
        if task.workspace_kind in {"dir", "worktree"}:
            path = Path(task.workspace_path or "")
            if not path.is_absolute():
                raise GenerationSafetyError("verifier workspace must have a canonical absolute path")
        # Resolve inferred/explicit resources now so malformed mutable-workspace
        # claims fail before the gateway process is touched.
        if kb._workspace_claim_error(conn, task.id):
            raise GenerationSafetyError("verifier task has an invalid workspace/resource claim")


def prepare_generation(
    *,
    requested_source_commit: str,
    source_path: Path | str,
    requesting_task_id: str,
    requesting_run_id: Optional[int],
    verifier_task_id: str,
    verifier_board: str,
    exact_origin: dict[str, Any],
    old_pid: int,
    rollback_data: dict[str, Any],
    worker_snapshot: Optional[list[dict[str, Any]]] = None,
    service_unit: str = "hermes-gateway.service",
    health_url: Optional[str] = None,
    validate_source: bool = True,
    validate_verifier: bool = True,
) -> dict[str, Any]:
    commit = str(requested_source_commit or "").strip().lower()
    if not _COMMIT_RE.fullmatch(commit):
        raise GenerationSafetyError("requested_source_commit must be a full lowercase Git SHA")
    source = Path(source_path).expanduser()
    if validate_source:
        _validate_source(source, commit)
    elif not source.is_absolute():
        source = source.resolve()
    if not requesting_task_id or not verifier_task_id or not verifier_board:
        raise GenerationSafetyError("requesting task and explicit verifier specification are required")
    rollback_commit = str((rollback_data or {}).get("source_commit") or "").strip().lower()
    if not _COMMIT_RE.fullmatch(rollback_commit):
        raise GenerationSafetyError("rollback_data.source_commit must be a full lowercase Git SHA")
    if validate_source:
        _git_output(source, "cat-file", "-e", f"{rollback_commit}^{{commit}}")
    normalized_origin = _normalize_origin(exact_origin)
    if int(old_pid or 0) <= 0:
        raise GenerationSafetyError("old gateway PID must be captured before activation")
    with _activation_lock(blocking=False) as held:
        if not held:
            raise GenerationSafetyError("another gateway generation activation holds the global lock")
        if pending_generation() is not None:
            raise GenerationSafetyError("another gateway generation transaction is already active")
        # Dispatch holds the same activation lock. Capture worker and verifier
        # state only after acquiring it so no tick can spawn work between the
        # safety snapshot and publication of the prepared transaction.
        workers = (
            list(worker_snapshot)
            if worker_snapshot is not None
            else snapshot_active_workers()
        )
        _validate_worker_snapshot(workers)
        if validate_verifier:
            _validate_verifier_spec(verifier_board, verifier_task_id, normalized_origin)

        now = _now()
        transaction_id = f"g_{uuid.uuid4().hex[:16]}"
        tx: dict[str, Any] = {
            "id": transaction_id,
            "requested_source_commit": commit,
            "source_path": str(source),
            "old_process": {"pid": int(old_pid)},
            "requesting": {"task_id": requesting_task_id, "run_id": requesting_run_id},
            "exact_origin": normalized_origin,
            "state": "prepared",
            "created_at": now,
            "updated_at": now,
            "helper_launch_deadline": now + _PREPARED_LAUNCH_LEASE_SECONDS,
            "result": None,
            "rollback_data": _capture_interlocks(dict(rollback_data or {})),
            "worker_snapshot": workers,
            "activation_dependency": {
                "board": verifier_board,
                "task_id": verifier_task_id,
                "state": "waiting",
            },
            "service": {
                "unit": service_unit,
                "health_url": _validate_local_health_url(health_url) or "",
            },
            "helper": None,
        }
        _atomic_write_json(transaction_path(transaction_id), tx)
    try:
        _attach_origin_and_progress(tx)
    except Exception as exc:
        dependency = dict(tx["activation_dependency"])
        dependency["state"] = "cancelled"
        terminal = transition_generation(
            transaction_id,
            "failed",
            result={"error": f"verifier handoff preparation failed: {exc}"},
            activation_dependency=dependency,
        )
        _record_generation_failure(terminal)
        raise GenerationSafetyError(
            f"could not arm generation verifier handoff: {exc}"
        ) from exc
    return tx


def _attach_origin_and_progress(tx: dict[str, Any]) -> None:
    """Idempotently retain exact origin and emit the one IN PROGRESS event."""
    from hermes_cli import kanban_db as kb

    dep = tx["activation_dependency"]
    origin = tx["exact_origin"]
    try:
        with kb.connect_closing(board=dep["board"]) as conn:
            task = kb.get_task(conn, dep["task_id"])
            if task is None:
                return
            kb.add_notify_sub(
                conn,
                task_id=task.id,
                platform=origin["platform"],
                chat_id=origin["chat_id"],
                thread_id=origin.get("thread_id") or "",
                user_id=origin.get("user_id") or None,
                notifier_profile=origin.get("notifier_profile") or None,
            )
            existing = conn.execute(
                "SELECT 1 FROM task_events WHERE task_id=? AND kind='generation_in_progress' "
                "AND json_extract(payload, '$.transaction_id')=? LIMIT 1",
                (task.id, tx["id"]),
            ).fetchone()
            wait_reason = f"generation-activation:{tx['id']}"
            with kb.write_txn(conn):
                current = kb.get_task(conn, task.id)
                if current and current.status in {"todo", "ready", "blocked"}:
                    if current.status == "blocked" and current.result != wait_reason:
                        raise GenerationSafetyError(
                            "verifier task is blocked for a reason unrelated to this generation"
                        )
                    conn.execute(
                        "UPDATE tasks SET status='todo', block_kind=NULL, result=? "
                        "WHERE id=? AND status IN ('todo','ready','blocked')",
                        (wait_reason, task.id),
                    )
                if not existing:
                    kb._append_event(
                        conn,
                        task.id,
                        "generation_in_progress",
                        {"transaction_id": tx["id"], "message": "IN PROGRESS"},
                    )
    except GenerationSafetyError:
        raise
    except Exception as exc:
        raise GenerationSafetyError(f"could not persist verifier handoff: {exc}") from exc


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(int(pid), 0)
    except (OSError, ValueError):
        return False
    return True


def _verify_worker_survival(
    tx: dict[str, Any], pid_alive_fn: Callable[[int], bool] = _pid_alive
) -> None:
    for worker in tx.get("worker_snapshot") or []:
        pid = int(worker.get("pid") or 0)
        if not pid_alive_fn(pid):
            raise GenerationActivationError(f"worker PID changed or exited during activation: {pid}")
        expected_start = worker.get("start_ticks")
        if expected_start is not None and _proc_start_ticks(pid) != int(expected_start):
            raise GenerationActivationError(f"worker PID identity changed during activation: {pid}")
        current_cgroup = _read_cgroup(pid)
        if current_cgroup and worker.get("cgroup") and current_cgroup != worker["cgroup"]:
            raise GenerationActivationError(f"worker PID changed cgroup during activation: {pid}")
        for child in worker.get("children") or []:
            if not pid_alive_fn(int(child)):
                raise GenerationActivationError(f"worker child PID changed or exited during activation: {child}")
            expected_child_start = (worker.get("child_start_ticks") or {}).get(str(child))
            if expected_child_start is not None and _proc_start_ticks(int(child)) != int(expected_child_start):
                raise GenerationActivationError(
                    f"worker child PID identity changed during activation: {child}"
                )


def _write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb", closefd=True) as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def _apply_interlocks(tx: dict[str, Any]) -> None:
    for item in tx.get("rollback_data", {}).get("interlocks") or []:
        _write_bytes_atomic(Path(item["path"]), str(item.get("temporary") or "").encode())


def _set_interlocks_armed(tx: dict[str, Any], armed: bool) -> dict[str, Any]:
    rollback_data = dict(tx.get("rollback_data") or {})
    rollback_data["interlocks_armed"] = bool(armed)
    return transition_generation(
        tx["id"],
        str(tx["state"]),
        rollback_data=rollback_data,
    )


def _restore_interlocks(tx: dict[str, Any]) -> None:
    errors: list[str] = []
    for item in tx.get("rollback_data", {}).get("interlocks") or []:
        path = Path(item["path"])
        try:
            if item.get("existed"):
                _write_bytes_atomic(path, base64.b64decode(item.get("original_b64") or ""))
            else:
                path.unlink(missing_ok=True)
        except Exception as exc:
            errors.append(f"{path}: {exc}")
    if errors:
        raise GenerationActivationError("failed to restore safety interlocks: " + "; ".join(errors))


@contextlib.contextmanager
def _activation_lock(*, blocking: bool) -> Iterator[bool]:
    path = _activation_lock_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+b")
    held = False
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            mode = msvcrt.LK_LOCK if blocking else msvcrt.LK_NBLCK
            try:
                msvcrt.locking(handle.fileno(), mode, 1)
                held = True
            except OSError:
                held = False
        else:
            import fcntl

            flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(handle.fileno(), flags)
                held = True
            except BlockingIOError:
                held = False
        yield held
    finally:
        if held:
            try:
                if os.name == "nt":
                    import msvcrt

                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


@contextlib.contextmanager
def _transaction_lock(transaction_id: str) -> Iterator[None]:
    """Serialize read-modify-replace updates for one durable transaction."""
    safe_id = transaction_path(transaction_id).stem
    root = _generation_root()
    root.mkdir(parents=True, exist_ok=True)
    path = root / f".{safe_id}.lock"
    handle = path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        handle.close()


def _systemctl(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    systemctl = shutil.which("systemctl")
    if not systemctl:
        raise GenerationActivationError("systemctl is required for gateway activation")
    proc = subprocess.run(
        [systemctl, *args],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=30,
        check=False,
    )
    if check and proc.returncode != 0:
        raise GenerationActivationError((proc.stderr or proc.stdout or "systemctl failed").strip())
    return proc


def _default_replace(tx: dict[str, Any]) -> None:
    unit = str(tx.get("service", {}).get("unit") or "hermes-gateway.service")
    _systemctl("daemon-reload")
    _systemctl("restart", unit)


def _capture_service_pid(unit: str) -> int:
    shown = _systemctl(
        "show", unit, "--property=MainPID", "--value", "--no-pager"
    )
    try:
        pid = int((shown.stdout or "").strip())
    except ValueError as exc:
        raise GenerationSafetyError(f"gateway service {unit} did not report a valid MainPID") from exc
    if pid <= 0 or not _pid_alive(pid):
        raise GenerationSafetyError(f"gateway service {unit} has no live MainPID")
    return pid


def _wait_for_rollback_runtime(
    tx: dict[str, Any], *, timeout_seconds: float = 60.0
) -> dict[str, Any]:
    rollback = tx.get("rollback_data") or {}
    expected = dict(tx)
    expected["requested_source_commit"] = rollback["source_commit"]
    expected["source_path"] = str(rollback.get("source_path") or tx["source_path"])
    deadline = time.monotonic() + max(1.0, float(timeout_seconds))
    latest: dict[str, Any] = {"healthy": False, "error": "rollback runtime not probed"}
    while time.monotonic() < deadline:
        latest = probe_gateway_runtime(expected)
        if latest.get("healthy"):
            return latest
        time.sleep(1.0)
    raise GenerationActivationError(
        "rollback command exited but previous runtime readiness was not proven: "
        + str(latest.get("error") or "source/PID/API evidence did not match")[:500]
    )


def _default_rollback(tx: dict[str, Any]) -> dict[str, Any]:
    rollback = tx.get("rollback_data") or {}
    command = rollback.get("command")
    if command:
        if not isinstance(command, list) or not all(isinstance(v, str) for v in command):
            raise GenerationActivationError("rollback command must be an argv list")
        proc = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=120,
            check=False,
        )
        if proc.returncode != 0:
            raise GenerationActivationError((proc.stderr or proc.stdout or "rollback failed").strip())
    else:
        raise GenerationActivationError(
            "a real rollback command is required; restarting the current source is not rollback"
        )
    return _wait_for_rollback_runtime(tx)


def write_runtime_marker(*, pid: int, source_path: Path | str, source_commit: str) -> dict[str, Any]:
    marker = {
        "pid": int(pid),
        "source_path": str(Path(source_path).resolve()),
        "source_commit": str(source_commit),
        "started_at": _now(),
    }
    _atomic_write_json(_runtime_marker_path(), marker)
    return marker


def _pid_owns_loopback_listener(pid: int, health_url: str) -> bool:
    """Prove the health listener socket belongs to the gateway service PID."""
    try:
        port = urllib.parse.urlparse(health_url).port
    except ValueError:
        return False
    if not port or int(pid or 0) <= 0:
        return False
    socket_inodes: set[str] = set()
    try:
        for fd in Path(f"/proc/{int(pid)}/fd").iterdir():
            try:
                target = os.readlink(fd)
            except OSError:
                continue
            match = re.fullmatch(r"socket:\[(\d+)\]", target)
            if match:
                socket_inodes.add(match.group(1))
    except OSError:
        return False
    if not socket_inodes:
        return False
    for table in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        try:
            rows = table.read_text(encoding="ascii").splitlines()[1:]
        except OSError:
            continue
        for row in rows:
            fields = row.split()
            if len(fields) < 10 or fields[3] != "0A":
                continue
            try:
                local_port = int(fields[1].rsplit(":", 1)[1], 16)
            except (IndexError, ValueError):
                continue
            if local_port == port and fields[9] in socket_inodes:
                return True
    return False


def register_gateway_runtime(source_path: Optional[Path | str] = None) -> dict[str, Any]:
    source = Path(source_path) if source_path is not None else Path(__file__).resolve().parents[1]
    try:
        commit = _git_output(source, "rev-parse", "HEAD")
    except GenerationSafetyError:
        commit = "unknown"
    marker = write_runtime_marker(pid=os.getpid(), source_path=source, source_commit=commit)
    reconcile_generation_transactions()
    return marker


def probe_gateway_runtime(tx: dict[str, Any]) -> dict[str, Any]:
    unit = str(tx.get("service", {}).get("unit") or "hermes-gateway.service")
    shown = _systemctl("show", unit, "--property=MainPID", "--value", "--no-pager", check=False)
    try:
        pid = int((shown.stdout or "").strip())
    except ValueError:
        pid = 0
    try:
        marker = json.loads(_runtime_marker_path().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        marker = {}
    expected = tx["requested_source_commit"]
    healthy = bool(
        shown.returncode == 0
        and pid > 0
        and pid != int(tx.get("old_process", {}).get("pid") or 0)
        and marker.get("pid") == pid
        and marker.get("source_commit") == expected
        and str(Path(marker.get("source_path") or "").resolve()) == str(Path(tx["source_path"]).resolve())
    )
    health_url = str(tx.get("service", {}).get("health_url") or "").strip()
    error = ""
    if healthy and not health_url:
        healthy = False
        error = "a local application health URL is required for readiness"
    elif healthy and not _pid_owns_loopback_listener(pid, health_url):
        healthy = False
        error = "the gateway MainPID does not own the configured loopback health listener"
    elif healthy:
        try:
            with urllib.request.urlopen(health_url, timeout=5) as response:  # noqa: S310 - operator-supplied local health URL
                healthy = 200 <= int(response.status) < 300
                if not healthy:
                    error = f"health URL returned HTTP {response.status}"
                else:
                    payload = json.loads(response.read().decode("utf-8"))
                    healthy = bool(
                        isinstance(payload, dict)
                        and payload.get("status") == "ok"
                        and payload.get("platform") == "hermes-agent"
                        and isinstance(payload.get("version"), str)
                        and payload["version"]
                    )
                    if not healthy:
                        error = "health URL did not return the Hermes gateway health contract"
        except Exception as exc:
            healthy = False
            error = f"health URL failed: {exc}"
    if not healthy and not error:
        error = "new gateway runtime marker/source/PID evidence is incomplete"
    return {"healthy": healthy, "pid": pid, "source_commit": marker.get("source_commit"), "error": error}


def _wait_for_health(tx: dict[str, Any], timeout: int = 120) -> dict[str, Any]:
    deadline = time.monotonic() + max(1, int(timeout))
    last: dict[str, Any] = {"healthy": False, "error": "health check not run"}
    while time.monotonic() < deadline:
        last = probe_gateway_runtime(tx)
        if last.get("healthy"):
            return last
        time.sleep(1)
    return last


def _cleanup_failed_units() -> None:
    try:
        _systemctl("reset-failed", "hermes-kanban-worker-*", check=False)
    except Exception:
        pass


def _promote_verifier(tx: dict[str, Any]) -> None:
    from hermes_cli import kanban_db as kb

    if tx.get("state") != "verified" or (
        tx.get("activation_dependency") or {}
    ).get("state") != "promotion_pending":
        raise GenerationActivationError(
            "verifier promotion requires verified runtime and promotion-pending ownership"
        )
    dep = tx["activation_dependency"]
    origin = tx["exact_origin"]
    with kb.connect_closing(board=dep["board"]) as conn:
        task = kb.get_task(conn, dep["task_id"])
        if task is None:
            raise GenerationActivationError(f"verifier task {dep['task_id']} does not exist")
        kb.add_notify_sub(
            conn,
            task_id=task.id,
            platform=origin["platform"],
            chat_id=origin["chat_id"],
            thread_id=origin.get("thread_id") or "",
            user_id=origin.get("user_id") or None,
            notifier_profile=origin.get("notifier_profile") or None,
        )
        existing = conn.execute(
            "SELECT 1 FROM task_events WHERE task_id=? AND kind='generation_verifier_promoted' "
            "AND json_extract(payload, '$.transaction_id')=? LIMIT 1",
            (task.id, tx["id"]),
        ).fetchone()
        if not existing:
            with kb.write_txn(conn):
                expected = f"generation-activation:{tx['id']}"
                if task.status not in {"todo", "ready"} or task.result != expected:
                    raise GenerationActivationError(
                        "verifier task no longer owns the transaction waiting state"
                    )
                conn.execute(
                    "UPDATE tasks SET status='todo', block_kind=NULL, result=NULL WHERE id=?",
                    (task.id,),
                )
                kb._append_event(
                    conn,
                    task.id,
                    "generation_verifier_promoted",
                    {"transaction_id": tx["id"], "new_pid": (tx.get("result") or {}).get("new_pid")},
                )
        promoted_dependency = dict(dep)
        promoted_dependency["state"] = "promoted"
        transition_generation(
            tx["id"], "verified", activation_dependency=promoted_dependency
        )
        kb.recompute_ready(conn)


def _record_generation_failure(tx: dict[str, Any]) -> None:
    """Persist one origin-routed final failure event for a terminal rollback."""
    from hermes_cli import kanban_db as kb

    dep = tx["activation_dependency"]
    origin = tx["exact_origin"]
    try:
        with kb.connect_closing(board=dep["board"]) as conn:
            task = kb.get_task(conn, dep["task_id"])
            if task is None:
                return
            expected = f"generation-activation:{tx['id']}"
            with kb.write_txn(conn):
                if task.status in {"todo", "ready"} and task.result == expected:
                    conn.execute(
                        "UPDATE tasks SET status='archived', block_kind=NULL, result=? WHERE id=?",
                        (f"generation-cancelled:{tx['id']}", task.id),
                    )
            existing = conn.execute(
                "SELECT id FROM task_events WHERE task_id=? AND kind='generation_failed' "
                "AND json_extract(payload, '$.transaction_id')=? ORDER BY id LIMIT 1",
                (task.id, tx["id"]),
            ).fetchone()
            if existing:
                delivered = conn.execute(
                    "SELECT 1 FROM task_events WHERE task_id=? AND kind='notification_delivered' "
                    "AND json_extract(payload, '$.event_id')=? LIMIT 1",
                    (task.id, existing["id"]),
                ).fetchone()
                if delivered:
                    return
            kb.add_notify_sub(
                conn,
                task_id=task.id,
                platform=origin["platform"],
                chat_id=origin["chat_id"],
                thread_id=origin.get("thread_id") or "",
                user_id=origin.get("user_id") or None,
                notifier_profile=origin.get("notifier_profile") or None,
            )
            if not existing:
                with kb.write_txn(conn):
                    kb._append_event(
                        conn,
                        task.id,
                        "generation_failed",
                        {"transaction_id": tx["id"], "message": "FAILED"},
                    )
    except Exception:
        # The terminal transaction is authoritative. Startup reconciliation
        # retries notification persistence until a delivery acknowledgement is
        # durable, without recreating a subscription after success.
        return


def _mark_verified(tx: dict[str, Any], health: dict[str, Any]) -> dict[str, Any]:
    result = {
        "verified_at": _now(),
        "new_pid": int(health.get("pid") or 0),
        "source_commit": health.get("source_commit"),
        "workers_survived": [
            {
                "task_id": row.get("task_id"),
                "run_id": row.get("run_id"),
                "pid": row.get("pid"),
                "children": row.get("children") or [],
            }
            for row in tx.get("worker_snapshot") or []
        ],
    }
    dep = dict(tx["activation_dependency"])
    dep["state"] = "promotion_pending"
    tx = transition_generation(tx["id"], "verified", result=result, activation_dependency=dep)
    try:
        _promote_verifier(tx)
    except Exception as exc:
        result["promotion_error"] = str(exc)[:1000]
        return transition_generation(tx["id"], "verified", result=result)
    dep["state"] = "promoted"
    result.pop("promotion_error", None)
    tx = transition_generation(tx["id"], "verified", result=result, activation_dependency=dep)
    _cleanup_failed_units()
    return tx


def run_activation(
    transaction_id: str,
    *,
    replace_fn: Callable[[dict[str, Any]], None] = _default_replace,
    health_fn: Optional[Callable[[dict[str, Any]], dict[str, Any]]] = None,
    rollback_fn: Callable[[dict[str, Any]], Any] = _default_rollback,
    pid_alive_fn: Callable[[int], bool] = _pid_alive,
) -> dict[str, Any]:
    with _activation_lock(blocking=False) as held:
        if not held:
            raise GenerationActivationError("another generation activation helper holds the global lock")
        tx = load_transaction(transaction_id)
        if tx["state"] == "verified" and tx.get("activation_dependency", {}).get("state") == "promoted":
            return tx
        helper = {"pid": os.getpid(), "started_at": _now()}
        transition_generation(transaction_id, "draining", helper=helper)
        tx = load_transaction(transaction_id)
        error: Optional[Exception] = None
        rollback_error: Optional[Exception] = None
        health_evidence: Optional[dict[str, Any]] = None
        interlocks_armed = False
        try:
            _verify_worker_survival(tx, pid_alive_fn)
            tx = _set_interlocks_armed(tx, True)
            interlocks_armed = True
            _apply_interlocks(tx)
            transition_generation(transaction_id, "activating", helper=helper)
            tx = load_transaction(transaction_id)
            replace_fn(tx)
            transition_generation(transaction_id, "health_check", helper=helper)
            tx = load_transaction(transaction_id)
            health = health_fn(tx) if health_fn is not None else _wait_for_health(tx)
            if not health.get("healthy"):
                raise GenerationActivationError(str(health.get("error") or "gateway readiness failed"))
            if int(health.get("pid") or 0) == int(tx.get("old_process", {}).get("pid") or 0):
                raise GenerationActivationError("gateway service did not replace the old process")
            if health.get("source_commit") != tx["requested_source_commit"]:
                raise GenerationActivationError("new gateway loaded the wrong source commit")
            _verify_worker_survival(tx, pid_alive_fn)
            health_evidence = health
        except Exception as exc:
            error = exc
        finally:
            if interlocks_armed:
                try:
                    current = load_transaction(transaction_id)
                    _restore_interlocks(current)
                    _systemctl("daemon-reload", check=False)
                    _set_interlocks_armed(load_transaction(transaction_id), False)
                except Exception as exc:
                    rollback_error = rollback_error or exc
        if error is None and rollback_error is None and health_evidence is not None:
            return _mark_verified(load_transaction(transaction_id), health_evidence)
        if error is None:
            error = GenerationActivationError("safety interlock restoration failed")
        rollback_evidence: Any = None
        try:
            rollback_evidence = rollback_fn(load_transaction(transaction_id))
        except Exception as exc:
            rollback_error = rollback_error or exc
        message = str(error or "activation failed")
        dependency = dict(load_transaction(transaction_id)["activation_dependency"])
        dependency["state"] = "cancelled"
        if rollback_error is not None:
            message = f"{message}; rollback/interlock restoration failed: {rollback_error}"
            terminal = transition_generation(
                transaction_id,
                "failed",
                result={"error": message, "failed_at": _now()},
                activation_dependency=dependency,
            )
        else:
            rollback_result = {"error": message, "rolled_back_at": _now()}
            if isinstance(rollback_evidence, dict):
                rollback_result["rollback_health"] = rollback_evidence
            terminal = transition_generation(
                transaction_id,
                "rolled_back",
                result=rollback_result,
                activation_dependency=dependency,
            )
        _record_generation_failure(terminal)
        raise GenerationActivationError(message) from error


def reconcile_generation_transactions() -> list[str]:
    reconciled: list[str] = []
    with _activation_lock(blocking=False) as held:
        if not held:
            return reconciled
        for tx in list_transactions():
            rollback = tx.get("rollback_data") or {}
            if rollback.get("interlocks_armed"):
                try:
                    _restore_interlocks(tx)
                    _systemctl("daemon-reload", check=False)
                    tx = _set_interlocks_armed(load_transaction(tx["id"]), False)
                except Exception:
                    # Keep the durable armed marker so the next startup retries.
                    continue
            dep = tx.get("activation_dependency") or {}
            if tx.get("state") in {"failed", "rolled_back"}:
                _record_generation_failure(tx)
                continue
            if tx.get("state") == "verified":
                if dep.get("state") != "promoted":
                    try:
                        _promote_verifier(tx)
                    except Exception as exc:
                        result = dict(tx.get("result") or {})
                        result["promotion_error"] = str(exc)[:1000]
                        dep = dict(dep)
                        dep["state"] = "promotion_pending"
                        transition_generation(
                            tx["id"], "verified", result=result, activation_dependency=dep
                        )
                    else:
                        dep = dict(dep)
                        dep["state"] = "promoted"
                        result = dict(tx.get("result") or {})
                        result.pop("promotion_error", None)
                        transition_generation(
                            tx["id"], "verified", result=result, activation_dependency=dep
                        )
                        reconciled.append(tx["id"])
                continue
            if tx.get("state") == "prepared" and (tx.get("helper") or {}).get("unit"):
                # systemd-run can report a successful launch before the helper
                # acquires the activation lock and records ``draining``.  Do
                # not race a live unit, but terminalize a helper that died in
                # that narrow handoff window; otherwise the prepared gate
                # would block dispatch forever with no recovery owner.
                unit = str(tx["helper"]["unit"])
                active = _systemctl("is-active", unit, check=False)
                if active.returncode == 0:
                    continue
                dependency = dict(dep)
                dependency["state"] = "cancelled"
                terminal = transition_generation(
                    tx["id"],
                    "failed",
                    result={
                        "error": "generation helper exited before claiming activation ownership",
                        "failed_at": _now(),
                    },
                    activation_dependency=dependency,
                )
                _record_generation_failure(terminal)
                reconciled.append(tx["id"])
                continue
            if tx.get("state") == "prepared":
                deadline = int(
                    tx.get("helper_launch_deadline")
                    or int(tx.get("created_at") or 0) + _PREPARED_LAUNCH_LEASE_SECONDS
                )
                if _now() <= deadline:
                    continue
                dependency = dict(dep)
                dependency["state"] = "cancelled"
                terminal = transition_generation(
                    tx["id"],
                    "failed",
                    result={
                        "error": "generation helper launch ownership deadline expired",
                        "failed_at": _now(),
                    },
                    activation_dependency=dependency,
                )
                _record_generation_failure(terminal)
                reconciled.append(tx["id"])
                continue
            if tx.get("state") not in {"draining", "activating", "health_check"}:
                continue
            health = probe_gateway_runtime(tx) if tx.get("state") in {"activating", "health_check"} else {}
            if health.get("healthy"):
                _verify_worker_survival(tx)
                _mark_verified(tx, health)
                reconciled.append(tx["id"])
                continue
            helper_pid = int((tx.get("helper") or {}).get("pid") or 0)
            if helper_pid > 0 and _pid_alive(helper_pid):
                continue
            dependency = dict(dep)
            dependency["state"] = "cancelled"
            error = str(health.get("error") or "activation helper exited before readiness")
            rollback_health: Optional[dict[str, Any]] = None
            try:
                rollback_health = _default_rollback(tx)
            except Exception as exc:
                terminal = transition_generation(
                    tx["id"],
                    "failed",
                    result={"error": f"{error}; startup rollback failed: {exc}", "failed_at": _now()},
                    activation_dependency=dependency,
                )
            else:
                terminal = transition_generation(
                    tx["id"],
                    "rolled_back",
                    result={
                        "error": error,
                        "rolled_back_at": _now(),
                        "rollback_health": rollback_health,
                    },
                    activation_dependency=dependency,
                )
            _record_generation_failure(terminal)
            reconciled.append(tx["id"])
    return reconciled


def _fail_pre_activation_launch(transaction_id: str, error: str) -> None:
    tx = load_transaction(transaction_id)
    if tx["state"] != "prepared":
        return
    dependency = dict(tx["activation_dependency"])
    dependency["state"] = "cancelled"
    terminal = transition_generation(
        transaction_id,
        "failed",
        result={"error": error[:1000], "failed_at": _now()},
        activation_dependency=dependency,
    )
    _record_generation_failure(terminal)


def launch_generation_service(transaction_id: str) -> str:
    tx = load_transaction(transaction_id)
    if tx["state"] != "prepared":
        raise GenerationSafetyError("only prepared generation transactions may be launched")
    systemd_run = shutil.which("systemd-run")
    if not systemd_run or not Path("/run/systemd/system").is_dir():
        raise GenerationSafetyError("an isolated systemd service is required for generation activation")
    digest = hashlib.sha256(transaction_id.encode()).hexdigest()[:12]
    unit = f"hermes-kanban-generation-{digest}"
    env = dict(os.environ)
    argv = [
        systemd_run,
        "--quiet",
        "--collect",
        "--service-type=exec",
        f"--unit={unit}",
        "--property=KillMode=control-group",
        "--property=RuntimeMaxSec=600",
        "--property=StandardOutput=journal",
        "--property=StandardError=journal",
    ]
    for name in ("HERMES_HOME", "HERMES_KANBAN_HOME", "HERMES_KANBAN_BOARD", "HERMES_KANBAN_DB"):
        if env.get(name):
            argv.append(f"--setenv={name}")
    argv.extend(["--", sys.executable, "-m", "hermes_cli.kanban_generation", "run", transaction_id])
    try:
        proc = subprocess.run(
            argv,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=30,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        _systemctl("stop", f"{unit}.service", check=False)
        message = "systemd-run timed out before helper ownership was confirmed"
        _fail_pre_activation_launch(transaction_id, message)
        raise GenerationActivationError(message) from exc
    if proc.returncode != 0:
        _systemctl("stop", f"{unit}.service", check=False)
        message = (proc.stderr or proc.stdout or "systemd-run failed").strip()
        _fail_pre_activation_launch(transaction_id, message)
        raise GenerationActivationError(message)
    tx = load_transaction(transaction_id)
    helper = {"unit": f"{unit}.service", "launched_at": _now()}
    try:
        transition_generation(transaction_id, tx["state"], helper=helper)
    except Exception:
        _systemctl("stop", f"{unit}.service", check=False)
        _fail_pre_activation_launch(
            transaction_id, "helper ownership could not be recorded after launch"
        )
        raise
    return f"{unit}.service"


def generation_diagnostics(*, now: Optional[int] = None) -> list[dict[str, Any]]:
    now_ts = int(now if now is not None else time.time())
    findings: list[dict[str, Any]] = []
    marker: dict[str, Any] = {}
    try:
        marker = json.loads(_runtime_marker_path().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        pass
    transactions, malformed = _scan_transaction_files()
    for item in malformed:
        findings.append({
            "kind": "malformed_generation_state",
            "severity": "critical",
            "transaction_id": item["transaction_id"],
            "error": item["error"],
        })
    verified = [tx for tx in transactions if tx.get("state") == "verified"]
    latest_verified_id = verified[-1]["id"] if verified else None
    for tx in transactions:
        state = tx.get("state")
        if state in ACTIVE_STATES:
            findings.append({"kind": "pending_generation", "severity": "warning", "transaction_id": tx["id"], "state": state})
        if state in {"failed", "rolled_back"}:
            findings.append({"kind": "failed_generation", "severity": "error", "transaction_id": tx["id"], "state": state})
        if state == "verified" and (tx.get("activation_dependency") or {}).get("state") != "promoted":
            findings.append({
                "kind": "verifier_promotion_pending",
                "severity": "error",
                "transaction_id": tx["id"],
            })
        if (tx.get("rollback_data") or {}).get("interlocks_armed"):
            findings.append({
                "kind": "leaked_generation_interlock",
                "severity": "critical",
                "transaction_id": tx["id"],
            })
        for worker in tx.get("worker_snapshot") or []:
            if not worker.get("isolated"):
                findings.append({"kind": "non_isolated_generation_worker", "severity": "critical", "transaction_id": tx["id"], "pid": worker.get("pid")})
        helper = tx.get("helper") or {}
        helper_pid = int(helper.get("pid") or 0)
        helper_started = int(helper.get("started_at") or helper.get("launched_at") or 0)
        if state in ACTIVE_STATES and helper_started and now_ts - helper_started > _STALE_HELPER_SECONDS and (not helper_pid or not _pid_alive(helper_pid)):
            findings.append({"kind": "stale_generation_helper", "severity": "error", "transaction_id": tx["id"]})
        if marker and tx["id"] == latest_verified_id and marker.get("source_commit") not in {None, "unknown", tx.get("requested_source_commit")}:
            findings.append({"kind": "source_runtime_drift", "severity": "error", "transaction_id": tx["id"], "expected": tx.get("requested_source_commit"), "actual": marker.get("source_commit")})
    return findings


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="External Kanban gateway generation helper")
    sub = parser.add_subparsers(dest="action", required=True)
    prepare = sub.add_parser("prepare")
    prepare.add_argument(
        "spec",
        type=Path,
        help="Path to a mode-0600 JSON object accepted by prepare_generation()",
    )
    launch = sub.add_parser("launch")
    launch.add_argument("transaction_id")
    run = sub.add_parser("run")
    run.add_argument("transaction_id")
    status = sub.add_parser("status")
    status.add_argument("transaction_id", nargs="?")
    sub.add_parser("reconcile")
    sub.add_parser("diagnostics")
    return parser


@contextlib.contextmanager
def _activation_signal_guard() -> Iterator[None]:
    previous: dict[int, Any] = {}

    def interrupted(signum, _frame):
        raise GenerationActivationError(f"activation interrupted by signal {signum}")

    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, interrupted)
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def main(argv: Optional[list[str]] = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.action == "prepare":
        try:
            mode = args.spec.stat().st_mode & 0o777
            if mode & 0o077:
                raise GenerationSafetyError("generation spec must not be readable or writable by group/other")
            raw = json.loads(args.spec.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise GenerationSafetyError("generation spec must be a JSON object")
            forbidden = {
                "old_pid", "worker_snapshot", "validate_source", "validate_verifier"
            } & raw.keys()
            if forbidden:
                raise GenerationSafetyError(
                    "generation spec may not override runtime safety evidence: "
                    + ", ".join(sorted(forbidden))
                )
            rollback_command = (raw.get("rollback_data") or {}).get("command")
            if (
                not isinstance(rollback_command, list)
                or not rollback_command
                or not all(isinstance(value, str) and value for value in rollback_command)
                or not Path(rollback_command[0]).is_absolute()
            ):
                raise GenerationSafetyError(
                    "rollback_data.command must be a non-empty argv list with an absolute executable"
                )
            if not raw.get("health_url"):
                raise GenerationSafetyError("health_url is required for application readiness proof")
            service_unit = str(raw.get("service_unit") or "hermes-gateway.service")
            raw["old_pid"] = _capture_service_pid(service_unit)
            tx = prepare_generation(**raw)
        except Exception as exc:
            print(f"generation preparation failed: {exc}", file=sys.stderr)
            return 1
        print(tx["id"])
        return 0
    if args.action == "launch":
        try:
            print(launch_generation_service(args.transaction_id))
        except Exception as exc:
            print(f"generation launch failed: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.action == "run":
        try:
            with _activation_signal_guard():
                run_activation(args.transaction_id)
        except Exception as exc:
            print(f"generation activation failed: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.action == "reconcile":
        print(json.dumps(reconcile_generation_transactions()))
        return 0
    if args.action == "diagnostics":
        findings = generation_diagnostics()
        print(json.dumps(findings, indent=2, sort_keys=True))
        return 1 if any(item.get("severity") in {"error", "critical"} for item in findings) else 0
    if args.transaction_id:
        print(json.dumps(load_transaction(args.transaction_id), indent=2, sort_keys=True))
    else:
        print(json.dumps(list_transactions(), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
