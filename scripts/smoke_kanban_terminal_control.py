#!/usr/bin/env python3
"""Disposable native terminal-control smoke graph.

Exercises: resource conflict -> one idempotent verifier continuation -> verified
artifact-backed closure -> exactly one final control event.
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from pathlib import Path


def _process_alive(pid: int) -> bool:
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
    except OSError:
        return False
    return not any(
        line.startswith("State:") and "Z" in line for line in status.splitlines()
    )


def _smoke_process_tree(kb) -> None:
    """Prove production reclaim kills a worker's descendant process group."""
    if os.name == "nt" or not Path("/proc").is_dir():
        return
    proc = subprocess.Popen(
        ["bash", "-c", "sleep 60 & wait"],
        start_new_session=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    child_pid = None
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            found = subprocess.run(
                ["pgrep", "-P", str(proc.pid)],
                capture_output=True,
                text=True,
                check=False,
            )
            candidates = [
                line.strip() for line in found.stdout.splitlines()
                if line.strip().isdigit()
            ]
            if candidates:
                child_pid = int(candidates[0])
                break
            time.sleep(0.05)
        assert child_pid is not None, "worker descendant did not start"
        termination = kb._terminate_reclaimed_worker(
            proc.pid,
            f"{kb._claimer_id().split(':', 1)[0]}:smoke",
        )
        assert termination["tree_signal"] is True
        proc.wait(timeout=5)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and _process_alive(child_pid):
            time.sleep(0.05)
        assert not _process_alive(child_pid), "worker descendant survived terminalization"
    finally:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, 9)
            except ProcessLookupError:
                pass
            proc.wait(timeout=5)


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="hermes-terminal-control-") as td:
        # Isolate the disposable graph from a dispatcher-spawned caller.  In
        # particular, inherited run/task IDs would make worker mutation guards
        # correctly reject the synthetic task transitions below.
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

        from hermes_cli import kanban_db as kb
        from hermes_cli import profiles

        _smoke_process_tree(kb)
        profiles.profile_exists = lambda _name: True  # disposable synthetic profile
        kb.init_db()
        spawned: list[str] = []

        with kb.connect() as conn:
            holder = kb.create_task(
                conn,
                title="hold shared runtime",
                assignee="worker",
                resources=[{"resource": "service:smoke", "mode": "exclusive"}],
            )
            kb.claim_task(conn, holder)
            kb._set_worker_pid(conn, holder, os.getpid())

            root = kb.create_task(
                conn,
                title="ship verified smoke artifact",
                body="Produce and verify result.txt; do not close on a worker claim alone.",
                assignee="worker",
                resources=[{"resource": "service:smoke", "mode": "exclusive"}],
            )
            kb.block_task(conn, root, reason="review-required: verify smoke output")
            first_control = kb.terminal_control_tick(conn)
            assert len(first_control.remediations_created) == 1
            continuation = first_control.remediations_created[0][1]

            def fake_spawn(task, workspace):
                spawned.append(task.id)
                return os.getpid()

            blocked = kb.dispatch_once(
                conn,
                spawn_fn=fake_spawn,
                max_in_progress_per_profile=2,
            )
            assert continuation not in spawned
            assert any(row["task_id"] == continuation for row in blocked.resource_waiters)

            kb.complete_task(conn, holder, summary="resource released")
            released = kb.dispatch_once(
                conn,
                spawn_fn=fake_spawn,
                max_in_progress_per_profile=2,
            )
            assert continuation in spawned
            assert any(row[0] == continuation for row in released.spawned)

            continuation_task = kb.get_task(conn, continuation)
            assert continuation_task and continuation_task.workspace_path
            artifact = Path(continuation_task.workspace_path) / "result.txt"
            artifact.parent.mkdir(parents=True, exist_ok=True)
            artifact.write_text("verified\n", encoding="utf-8")
            kb.complete_task(
                conn,
                continuation,
                summary="verified result.txt and acceptance criteria",
                metadata={"artifacts": [str(artifact)]},
            )
            final_control = kb.terminal_control_tick(conn)

            root_task = kb.get_task(conn, root)
            assert root_task and root_task.status == "done"
            assert final_control.completed == [root]
            continuation_count = conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE idempotency_key=?",
                (f"terminal-control:{root}",),
            ).fetchone()[0]
            final_events = conn.execute(
                "SELECT kind, COUNT(*) AS n FROM task_events WHERE task_id=? "
                "AND kind IN ('control_complete','control_needs_max') GROUP BY kind",
                (root,),
            ).fetchall()
            assert continuation_count == 1
            assert {row["kind"]: row["n"] for row in final_events} == {"control_complete": 1}

        print(json.dumps({
            "status": "pass",
            "root_task": root,
            "continuation_task": continuation,
            "resource_wait_observed": True,
            "continuation_count": 1,
            "final_control_event": "control_complete",
            "process_tree_reaped": True,
        }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
