#!/usr/bin/env python3
"""Disposable end-to-end hermes-mini remote-handle cleanup smoke.

Launches a real remote process tree, attaches its PID/start-token/result path to
an isolated Kanban run, stops the run, and proves terminal control reaps both
the remote leader and child while durably closing the handle exactly once.
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

WRAPPER = os.environ.get("HERMES_KANBAN_HERMES_MINI_SSH", "/root/bin/hermes-mini-ssh")


def remote(script: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [WRAPPER, script],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=60,
        check=check,
    )


def main() -> int:
    token = uuid.uuid4().hex
    remote_dir = f"/tmp/hermes-kanban-handle-{token}"
    result_path = f"{remote_dir}/result.json"
    launch = remote(
        "set -e; "
        f"mkdir -p {remote_dir}; "
        "setsid bash -c '"
        f"trap \"printf terminated > {result_path}\" EXIT; "
        "sleep 300 & child=$!; "
        f"printf %s \"$child\" > {remote_dir}/child.pid; wait"
        "' </dev/null >/dev/null 2>&1 & "
        "pid=$!; "
        "for _ in 1 2 3 4 5 6 7 8 9 10; do "
        f"[ -r /proc/$pid/stat ] && [ -s {remote_dir}/child.pid ] && break; sleep 0.1; done; "
        "stat=$(</proc/$pid/stat); tail=${stat##*) }; set -- $tail; "
        f"child=$(cat {remote_dir}/child.pid); printf '%s %s %s\\n' \"$pid\" \"${{20}}\" \"$child\""
    )
    pid_text, start_text, child_text = launch.stdout.strip().split()
    remote_pid = int(pid_text)
    remote_start = int(start_text)
    child_pid = int(child_text)

    try:
        with tempfile.TemporaryDirectory(prefix="hermes-remote-handle-smoke-") as td:
            for key in (
                "HERMES_KANBAN_TASK",
                "HERMES_KANBAN_RUN_ID",
                "HERMES_KANBAN_WORKSPACE",
                "HERMES_KANBAN_CLAIM_LOCK",
                "HERMES_KANBAN_DB",
                "HERMES_KANBAN_HOME",
                "HERMES_KANBAN_WORKSPACES_ROOT",
            ):
                os.environ.pop(key, None)
            os.environ["HERMES_HOME"] = td
            os.environ["HERMES_KANBAN_BOARD"] = "default"
            os.environ["HERMES_KANBAN_HERMES_MINI_SSH"] = WRAPPER

            from hermes_cli import kanban_db as kb

            kb.init_db()
            with kb.connect() as conn:
                task_id = kb.create_task(conn, title="remote handle smoke", assignee="worker")
                assert kb.claim_task(conn, task_id)
                task = kb.get_task(conn, task_id)
                assert task is not None and task.current_run_id is not None
                run_id = task.current_run_id
                handle_id = kb.register_remote_process_handle(
                    conn,
                    task_id,
                    run_id=run_id,
                    provider="hermes-mini",
                    remote_pid=remote_pid,
                    remote_start_ticks=remote_start,
                    result_path=result_path,
                )
                kb.block_task(conn, task_id, reason="review-required: stop remote smoke")
                kb.terminal_control_tick(conn)
                handle = conn.execute(
                    "SELECT status, terminated_at, last_error FROM kanban_remote_process_handles "
                    "WHERE handle_id=?",
                    (handle_id,),
                ).fetchone()
                assert handle is not None
                assert handle["status"] == "terminated", dict(handle)
                assert handle["terminated_at"] is not None
                assert handle["last_error"] is None
                event_count = conn.execute(
                    "SELECT COUNT(*) FROM task_events WHERE task_id=? "
                    "AND kind='remote_handle_reaped'",
                    (task_id,),
                ).fetchone()[0]
                assert event_count == 1
                kb.terminal_control_tick(conn)
                assert conn.execute(
                    "SELECT COUNT(*) FROM task_events WHERE task_id=? "
                    "AND kind='remote_handle_reaped'",
                    (task_id,),
                ).fetchone()[0] == 1

        probe = remote(
            f"for pid in {remote_pid} {child_pid}; do "
            "if [ -r /proc/$pid/stat ]; then stat=$(</proc/$pid/stat); "
            "tail=${stat##*) }; set -- $tail; [ \"$1\" != Z ] && exit 9; fi; done; "
            f"test -f {result_path}"
        )
        assert probe.returncode == 0
        print(json.dumps({
            "status": "pass",
            "handle_status": "terminated",
            "remote_leader_reaped": True,
            "remote_child_reaped": True,
            "result_handle_written": True,
            "reap_event_count": 1,
        }, sort_keys=True))
        return 0
    finally:
        remote(
            f"kill -KILL -- -{remote_pid} 2>/dev/null || true; "
            f"kill -KILL {remote_pid} {child_pid} 2>/dev/null || true; "
            f"rm -rf {remote_dir}",
            check=False,
        )


if __name__ == "__main__":
    raise SystemExit(main())
