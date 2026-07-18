import os
import time
from pathlib import Path

from hermes_cli import kanban_db as kb


def _latest_event(conn, task_id, kind):
    return conn.execute(
        "SELECT * FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
        (task_id, kind),
    ).fetchone()


def test_agent_remediable_stop_creates_one_bounded_continuation_with_resources(tmp_path):
    workspace = tmp_path / "preserved"
    workspace.mkdir()
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn,
            title="finish artifact",
            body="Produce and verify the artifact.",
            assignee="worker",
            workspace_kind="dir",
            workspace_path=str(workspace),
            resources=[{"resource": f"repo:{workspace}", "mode": "exclusive"}],
            max_runtime_seconds=7200,
        )
        kb.block_task(conn, task_id, reason="review-required: verify the existing output")

        first = kb.terminal_control_tick(conn)
        second = kb.terminal_control_tick(conn)

        assert first.remediations_created and len(first.remediations_created) == 1
        continuation_id = first.remediations_created[0][1]
        assert second.remediations_created == []
        assert kb.get_task(conn, task_id).status == "blocked"
        continuation = kb.get_task(conn, continuation_id)
        assert continuation is not None
        assert continuation.status == "ready"
        assert continuation.workspace_kind == "dir"
        assert continuation.workspace_path == str(workspace)
        assert continuation.max_runtime_seconds == kb.TERMINAL_CONTROL_MAX_RUNTIME_SECONDS
        assert continuation.max_retries == 1
        assert continuation.idempotency_key == f"terminal-control:{task_id}"
        assert kb.child_ids(conn, continuation_id) == [task_id]
        assert kb.list_task_resources(conn, continuation_id) == [
            {"resource": f"repo:{workspace}", "mode": "exclusive", "source": "explicit"}
        ]
        assert _latest_event(conn, task_id, "control_classified") is not None
        assert _latest_event(conn, task_id, "remediation_created") is not None


def test_needs_max_is_restricted_and_does_not_create_continuation():
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="publish release", assignee="worker")
        kb.block_task(
            conn,
            task_id,
            reason="Need explicit production publishing approval before irreversible rollout",
            kind="needs_input",
        )

        result = kb.terminal_control_tick(conn)

        assert result.remediations_created == []
        assert result.needs_max == [task_id]
        event = _latest_event(conn, task_id, "control_needs_max")
        assert event is not None
        assert kb.get_task(conn, task_id).status == "blocked"


def test_completed_continuation_verifies_and_closes_original_and_promotes_child(tmp_path):
    workspace = tmp_path / "work"
    workspace.mkdir()
    artifact = workspace / "proof.txt"
    artifact.write_text("verified", encoding="utf-8")
    with kb.connect() as conn:
        original = kb.create_task(
            conn,
            title="produce proof",
            assignee="worker",
            workspace_kind="dir",
            workspace_path=str(workspace),
        )
        downstream = kb.create_task(conn, title="accept proof", assignee="reviewer", parents=[original])
        kb.block_task(conn, original, reason="review-required: inspect proof")
        created = kb.terminal_control_tick(conn)
        continuation = created.remediations_created[0][1]
        kb.complete_task(
            conn,
            continuation,
            summary="Proof exists and was inspected.",
            metadata={"artifacts": [str(artifact)], "verification": "pass"},
        )

        result = kb.terminal_control_tick(conn)

        assert result.completed == [original]
        assert kb.get_task(conn, original).status == "done"
        assert kb.get_task(conn, downstream).status == "ready"
        event = _latest_event(conn, original, "control_complete")
        assert event is not None
        assert event["payload"] is not None


def test_control_continuation_dispatch_obeys_resource_lease(tmp_path, all_assignees_spawnable):
    workspace = tmp_path / "shared"
    workspace.mkdir()
    spawned = []

    def fake_spawn(task, path, **kwargs):
        spawned.append(task.id)
        return 123456

    with kb.connect() as conn:
        holder = kb.create_task(
            conn,
            title="holder",
            assignee="worker",
            resources=[{"resource": f"repo:{workspace}", "mode": "exclusive"}],
        )
        kb.claim_task(conn, holder)
        conn.execute("UPDATE tasks SET worker_pid=? WHERE id=?", (os.getpid(), holder))
        original = kb.create_task(
            conn,
            title="stopped",
            assignee="worker",
            workspace_kind="dir",
            workspace_path=str(workspace),
            resources=[{"resource": f"repo:{workspace}", "mode": "exclusive"}],
        )
        kb.block_task(conn, original, reason="review-required: continue safely")
        control = kb.terminal_control_tick(conn)
        continuation = control.remediations_created[0][1]

        first = kb.dispatch_once(
            conn, spawn_fn=fake_spawn, max_in_progress_per_profile=2,
        )
        assert continuation not in spawned
        assert any(row["task_id"] == continuation for row in first.resource_waiters), (
            first,
            kb.get_task(conn, continuation),
            kb.list_task_resources(conn, continuation),
            kb.resource_conflicts(conn, continuation),
            [dict(row) for row in conn.execute("SELECT * FROM resource_leases")],
        )

        kb.complete_task(conn, holder, summary="released")
        second = kb.dispatch_once(
            conn, spawn_fn=fake_spawn, max_in_progress_per_profile=2,
        )
        assert continuation in spawned
        assert any(row[0] == continuation for row in second.spawned)


def test_fresh_heartbeat_without_material_workspace_progress_is_stale(tmp_path, monkeypatch):
    workspace = tmp_path / "idle"
    workspace.mkdir()
    old = int(time.time()) - 7200
    path = workspace / "unchanged.txt"
    path.write_text("old", encoding="utf-8")
    path.touch()
    monkeypatch.setattr(kb, "_workspace_material_progress_at", lambda _task: old)

    with kb.connect() as conn:
        task_id = kb.create_task(
            conn,
            title="heartbeat-only",
            assignee="worker",
            workspace_kind="dir",
            workspace_path=str(workspace),
        )
        kb.claim_task(conn, task_id)
        conn.execute(
            "UPDATE tasks SET started_at=?, last_heartbeat_at=? WHERE id=?",
            (old, int(time.time()), task_id),
        )
        conn.execute(
            "UPDATE task_runs SET started_at=?, last_heartbeat_at=? WHERE id=?",
            (old, int(time.time()), kb.get_task(conn, task_id).current_run_id),
        )

        stale = kb.detect_stale_running(
            conn,
            stale_timeout_seconds=3600,
            signal_fn=lambda *_: None,
        )

        assert stale == [task_id]
        assert kb.get_task(conn, task_id).status == "ready"
        event = _latest_event(conn, task_id, "stale")
        assert event is not None


def test_terminal_control_ignores_stop_event_from_superseded_run():
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="racy stop", assignee="worker")
        assert kb.claim_task(conn, task_id)
        first_run = kb.get_task(conn, task_id).current_run_id
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE task_runs SET ended_at=?, status='crashed', outcome='crashed' WHERE id=?",
                (int(time.time()), first_run),
            )
            conn.execute(
                "UPDATE tasks SET status='ready', current_run_id=NULL, claim_lock=NULL, "
                "claim_expires=NULL, worker_pid=NULL WHERE id=?",
                (task_id,),
            )
            kb._append_event(
                conn,
                task_id,
                "crashed",
                {"reason": "old worker stopped"},
                run_id=first_run,
            )

        assert kb.claim_task(conn, task_id)
        second_run = kb.get_task(conn, task_id).current_run_id
        assert second_run != first_run

        result = kb.terminal_control_tick(conn)

        assert result.completed == []
        assert result.remediations_created == []
        assert result.needs_max == []
        current = kb.get_task(conn, task_id)
        assert current.status == "running"
        assert current.current_run_id == second_run
        classified = _latest_event(conn, task_id, "control_classified")
        assert classified is not None
        assert '"classification": "STALE_EVENT"' in classified["payload"]


def test_reclaim_targets_worker_process_group(monkeypatch):
    if os.name == "nt":
        return
    calls = []
    alive = iter([True, False])
    monkeypatch.setattr(kb.os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(kb.os, "killpg", lambda pgid, sig: calls.append((pgid, sig)))
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: next(alive, False))

    info = kb._terminate_reclaimed_worker(
        424242,
        f"{kb._claimer_id().split(':', 1)[0]}:test",
    )

    assert info["termination_attempted"] is True
    assert info["terminated"] is True
    assert info["tree_signal"] is True
    assert info["process_group"] == 424242
    assert calls and calls[0][0] == 424242
