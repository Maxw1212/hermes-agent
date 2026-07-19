"""Bounded, non-destructive Telegram message acceptance helper.

This module deliberately exposes only one exact send and one exact delete.  It
never enumerates message IDs and never forwards or copies existing messages.
A bounded update observer is mandatory; unexplained bursts disable further live
sends for the exact chat/topic until a human removes the evidence marker.
"""

from __future__ import annotations

import contextlib
import hashlib
import inspect
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator, Optional

from hermes_constants import get_hermes_home


class TelegramAcceptanceError(RuntimeError):
    """A fail-closed live acceptance precondition or assertion failed."""


AsyncCall = Callable[..., Awaitable[Any]]
UpdateSnapshot = int | list[int]
UpdateObserver = Callable[[], Awaitable[UpdateSnapshot] | UpdateSnapshot]


def _field(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(name, default)
    return getattr(value, name, default)


def _route_key(chat_id: int | str, thread_id: Optional[int]) -> str:
    raw = f"{chat_id}:{thread_id or 0}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


def _evidence_root(override: Optional[Path]) -> Path:
    root = override or (get_hermes_home() / "runtime" / "telegram-acceptance")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


@contextlib.contextmanager
def _route_lock(path: Path) -> Iterator[bool]:
    handle = path.open("a+b")
    held = False
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            if handle.read(1) == b"":
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                held = True
            except OSError:
                held = False
        else:
            import fcntl

            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                held = True
            except OSError:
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


async def _observe(observer: Optional[UpdateObserver]) -> UpdateSnapshot:
    if observer is None:
        return []
    value = observer()
    if inspect.isawaitable(value):
        value = await value
    if isinstance(value, int):
        if value < 0:
            raise TelegramAcceptanceError("update observer count must not be negative")
        return value
    if not isinstance(value, list) or any(not isinstance(item, int) for item in value):
        raise TelegramAcceptanceError("update observer must return a count or bounded integer ID list")
    if len(value) > 20:
        raise TelegramAcceptanceError("update observer exceeded the 20-ID safety bound")
    return value


def _write_evidence(path: Path, payload: dict[str, Any]) -> None:
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    data = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
        _fsync_parent(path.parent)
    finally:
        try:
            temp.unlink()
        except FileNotFoundError:
            pass


def _fsync_parent(path: Path) -> None:
    try:
        dir_fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


def _unlink_evidence(path: Path) -> None:
    path.unlink()
    _fsync_parent(path.parent)


async def run_bounded_message_acceptance(
    *,
    send_message: AsyncCall,
    delete_message: AsyncCall,
    chat_id: int | str,
    thread_id: Optional[int] = None,
    observe_updates: Optional[UpdateObserver] = None,
    evidence_dir: Optional[Path] = None,
    max_messages: int = 1,
) -> dict[str, Any]:
    """Send one tagged message, verify its exact API acknowledgement, then delete it."""
    if max_messages != 1:
        raise TelegramAcceptanceError("live acceptance budget is exactly one message")
    if observe_updates is None:
        raise TelegramAcceptanceError("a bounded update observer is required before any live send")
    try:
        target_chat_id = int(chat_id)
    except (TypeError, ValueError) as exc:
        raise TelegramAcceptanceError("live acceptance requires an exact numeric chat ID") from exc
    root = _evidence_root(evidence_dir)
    key = _route_key(chat_id, thread_id)
    disabled = root / f"{key}.disabled.json"
    state_path = root / f"{key}.state.json"
    completed_path = root / f"{key}.last.json"
    lock_path = root / f"{key}.lock"
    if disabled.exists():
        raise TelegramAcceptanceError(f"live sends disabled by preserved evidence: {disabled}")

    with _route_lock(lock_path) as held:
        if not held:
            raise TelegramAcceptanceError("another acceptance run already owns this chat/topic")
        if disabled.exists():
            raise TelegramAcceptanceError(f"live sends disabled by preserved evidence: {disabled}")
        if completed_path.exists():
            raise TelegramAcceptanceError(
                "live acceptance budget already exhausted for this chat/topic; "
                f"an operator must explicitly reset preserved evidence: {completed_path}"
            )
        if state_path.exists():
            raise TelegramAcceptanceError(
                f"an unresolved prior send intent blocks this route: {state_path}"
            )

        before_snapshot = await _observe(observe_updates)
        tag = f"hermes-acceptance-{uuid.uuid4().hex}"
        _write_evidence(state_path, {
            "phase": "intent",
            "created_at": int(time.time()),
            "chat_topic_key": key,
            "tag_sha256": hashlib.sha256(tag.encode("utf-8")).hexdigest(),
            "max_messages": 1,
        })
        send_kwargs: dict[str, Any] = {
            "chat_id": target_chat_id,
            "text": tag,
            "disable_notification": True,
        }
        if thread_id is not None:
            send_kwargs["message_thread_id"] = int(thread_id)

        message_id: Optional[int] = None
        acknowledged = False
        failure: Optional[BaseException] = None
        try:
            response = await send_message(**send_kwargs)
            message_id = int(_field(response, "message_id", 0) or 0)
            response_chat = _field(_field(response, "chat", {}), "id")
            response_thread = _field(response, "message_thread_id")
            if message_id <= 0 or int(response_chat or 0) != target_chat_id:
                raise TelegramAcceptanceError("send acknowledgement did not match the exact target")
            if thread_id is not None and int(response_thread or 0) != int(thread_id):
                raise TelegramAcceptanceError("send acknowledgement did not match the exact topic")
            if thread_id is None and response_thread not in {None, 0}:
                raise TelegramAcceptanceError("send acknowledgement unexpectedly targeted a topic")
            acknowledged = True
            _write_evidence(state_path, {
                "phase": "acknowledged",
                "acknowledged_at": int(time.time()),
                "chat_topic_key": key,
                "message_id": message_id,
                "chat_id": target_chat_id,
                "thread_id": int(thread_id) if thread_id is not None else None,
                "max_messages": 1,
            })

            after_snapshot = await _observe(observe_updates)
            if isinstance(before_snapshot, int) and isinstance(after_snapshot, int):
                unexpected_count = max(0, after_snapshot - before_snapshot)
                unexpected: list[int] = []
            elif isinstance(before_snapshot, list) and isinstance(after_snapshot, list):
                unexpected = sorted(set(after_snapshot) - set(before_snapshot))
                unexpected_count = len(unexpected)
            else:
                raise TelegramAcceptanceError("update observer changed snapshot type")
            if unexpected_count > 1:
                _write_evidence(disabled, {
                    "kind": "unexplained_update_burst",
                    "observed_at": int(time.time()),
                    "chat_topic_key": key,
                    "message_id": message_id,
                    "unexpected_update_count": unexpected_count,
                    "unexpected_update_ids": unexpected,
                })
                raise TelegramAcceptanceError(
                    "unexplained Telegram update burst; evidence preserved and live sends disabled"
                )
            return {
                "status": "pass",
                "message_id": message_id,
                "chat_topic_key": key,
                "updates_observed": unexpected_count,
            }
        except BaseException as exc:
            failure = exc
            if message_id is not None and not acknowledged:
                try:
                    _write_evidence(disabled, {
                        "kind": "unverified_send_acknowledgement",
                        "observed_at": int(time.time()),
                        "chat_topic_key": key,
                        "message_id": message_id,
                    })
                except Exception:
                    # The unresolved intent ledger is itself a fail-closed
                    # route disable when the richer evidence write fails.
                    pass
            raise
        finally:
            if message_id is not None and acknowledged:
                try:
                    deleted = await delete_message(chat_id=target_chat_id, message_id=message_id)
                    if deleted is not True:
                        raise TelegramAcceptanceError("exact message delete was not acknowledged")
                except BaseException as delete_exc:
                    try:
                        _write_evidence(disabled, {
                            "kind": "exact_delete_failed",
                            "observed_at": int(time.time()),
                            "chat_topic_key": key,
                            "message_id": message_id,
                            "error_type": type(delete_exc).__name__,
                        })
                    except Exception:
                        # state_path remains and blocks every later send.
                        pass
                    if failure is None:
                        raise TelegramAcceptanceError(
                            "exact cleanup failed; evidence preserved and live sends disabled"
                        ) from delete_exc
                else:
                    if failure is None:
                        try:
                            _write_evidence(completed_path, {
                                "phase": "completed",
                                "completed_at": int(time.time()),
                                "chat_topic_key": key,
                                "message_id": message_id,
                                "max_messages": 1,
                            })
                            _unlink_evidence(state_path)
                        except Exception as cleanup_exc:
                            raise TelegramAcceptanceError(
                                "cleanup succeeded but durable completion evidence failed; "
                                "the route remains disabled"
                            ) from cleanup_exc
