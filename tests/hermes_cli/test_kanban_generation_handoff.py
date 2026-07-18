"""Reliability contracts for external Kanban gateway generation handoffs."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_generation as kg


def _origin():
    return {
        "platform": "telegram",
        "chat_id": "chat-1",
        "thread_id": "thread-839",
        "notifier_profile": "platform-dev",
    }


def _isolated_worker(pid: int = 41001):
    return {
        "task_id": "t_request",
        "run_id": 7,
        "pid": pid,
        "cgroup": "/hermes-workers.slice/hermes-kanban-worker-t_request-r7.service",
        "unit": "hermes-kanban-worker-t_request-r7.service",
        "children": [pid + 1],
        "isolated": True,
    }


@pytest.fixture
def generation_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setattr(kg, "_generation_root", lambda: tmp_path / "generations")
    return tmp_path


def test_prepare_persists_complete_transaction_and_explicit_verifier_dependency(
    generation_home, tmp_path
):
    source = tmp_path / "source"
    source.mkdir()
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=source,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[_isolated_worker()],
        validate_source=False,
        validate_verifier=False,
    )

    raw = json.loads(kg.transaction_path(tx["id"]).read_text())
    assert raw["state"] == "prepared"
    assert raw["requested_source_commit"] == "a" * 40
    assert raw["old_process"]["pid"] == 40001
    assert raw["requesting"] == {"task_id": "t_request", "run_id": 7}
    assert raw["exact_origin"]["thread_id"] == "thread-839"
    assert raw["activation_dependency"] == {
        "board": "default",
        "task_id": "t_verify",
        "state": "waiting",
    }
    assert raw["worker_snapshot"][0]["children"] == [41002]
    assert raw["created_at"] <= raw["updated_at"]


def test_prepare_fails_closed_when_active_worker_is_not_isolated(generation_home, tmp_path):
    worker = _isolated_worker()
    worker.update(isolated=False, cgroup="/system.slice/hermes-gateway.service")

    with pytest.raises(kg.GenerationSafetyError, match="not isolated"):
        kg.prepare_generation(
            requested_source_commit="a" * 40,
            source_path=tmp_path,
            requesting_task_id="t_request",
            requesting_run_id=7,
            verifier_task_id="t_verify",
            verifier_board="default",
            exact_origin=_origin(),
            old_pid=40001,
            rollback_data={"source_commit": "b" * 40},
            worker_snapshot=[worker],
            validate_source=False,
            validate_verifier=False,
        )

    assert kg.list_transactions() == []


def test_prepare_requires_exact_clean_source_and_existing_rollback_commit(
    generation_home, tmp_path
):
    source = tmp_path / "source"
    source.mkdir()
    subprocess.run(["git", "init", "-q", str(source)], check=True)
    subprocess.run(["git", "-C", str(source), "config", "user.email", "test@example.invalid"], check=True)
    subprocess.run(["git", "-C", str(source), "config", "user.name", "Hermes Test"], check=True)
    (source / "tracked.txt").write_text("one\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(source), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(source), "commit", "-qm", "fixture"], check=True)
    commit = subprocess.run(
        ["git", "-C", str(source), "rev-parse", "HEAD"],
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()

    tx = kg.prepare_generation(
        requested_source_commit=commit,
        source_path=source,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": commit},
        worker_snapshot=[],
        validate_verifier=False,
    )
    kg.transition_generation(tx["id"], "failed")

    (source / "tracked.txt").write_text("dirty\n", encoding="utf-8")
    with pytest.raises(kg.GenerationSafetyError, match="canonical source is dirty"):
        kg.prepare_generation(
            requested_source_commit=commit,
            source_path=source,
            requesting_task_id="t_request",
            requesting_run_id=7,
            verifier_task_id="t_verify",
            verifier_board="default",
            exact_origin=_origin(),
            old_pid=40001,
            rollback_data={"source_commit": "f" * 40},
            worker_snapshot=[],
            validate_verifier=False,
        )


def test_prepare_cli_rejects_forged_runtime_evidence(tmp_path, capsys):
    spec = tmp_path / "generation.json"
    spec.write_text(json.dumps({"old_pid": 1234}), encoding="utf-8")
    spec.chmod(0o600)

    assert kg.main(["prepare", str(spec)]) == 1
    assert "may not override runtime safety evidence" in capsys.readouterr().err


def test_origin_subscription_and_progress_event_are_idempotent(
    generation_home, tmp_path
):
    with kb.connect() as conn:
        verifier_id = kb.create_task(conn, title="verify generation", assignee="worker")
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id=verifier_id,
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )

    kg._attach_origin_and_progress(tx)
    with kb.connect() as conn:
        subs = kb.list_notify_subs(conn, verifier_id)
        events = [ev for ev in kb.list_events(conn, verifier_id) if ev.kind == "generation_in_progress"]
        verifier = kb.get_task(conn, verifier_id)
    assert [(sub["platform"], sub["chat_id"], sub["thread_id"]) for sub in subs] == [
        ("telegram", "chat-1", "thread-839")
    ]
    assert len(events) == 1
    assert events[0].payload is not None
    assert events[0].payload["transaction_id"] == tx["id"]
    assert verifier is not None
    assert verifier.status == "blocked"
    assert verifier.result == f"generation-activation:{tx['id']}"

    kg._promote_verifier(tx)
    kg._promote_verifier(tx)
    with kb.connect() as conn:
        verifier = kb.get_task(conn, verifier_id)
        promotions = [
            ev
            for ev in kb.list_events(conn, verifier_id)
            if ev.kind == "generation_verifier_promoted"
        ]
    assert verifier is not None
    assert verifier.status == "ready"
    assert len(promotions) == 1


def test_atomic_write_interruption_preserves_previous_transaction(
    generation_home, tmp_path, monkeypatch
):
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[_isolated_worker()],
        validate_source=False,
        validate_verifier=False,
    )
    before = kg.transaction_path(tx["id"]).read_bytes()
    monkeypatch.setattr(kg.os, "replace", lambda *_args: (_ for _ in ()).throw(OSError("crash")))

    with pytest.raises(OSError, match="crash"):
        kg.transition_generation(tx["id"], "draining")

    assert kg.transaction_path(tx["id"]).read_bytes() == before


def test_dispatcher_blocks_all_spawns_during_active_generation(
    generation_home, tmp_path, all_assignees_spawnable
):
    kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    spawned = []
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="must wait", assignee="worker")
        result = kb.dispatch_once(conn, spawn_fn=lambda task, _path: spawned.append(task.id))

        assert spawned == []
        assert kb.get_task(conn, task_id).status == "ready"
        assert result.generation_blocked is not None


def test_reconcile_after_result_write_crash_verifies_and_promotes_exactly_once(
    generation_home, tmp_path, monkeypatch
):
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    kg.transition_generation(tx["id"], "health_check")
    promoted = []
    monkeypatch.setattr(
        kg,
        "probe_gateway_runtime",
        lambda _tx: {"healthy": True, "pid": 50001, "source_commit": "a" * 40},
    )
    monkeypatch.setattr(kg, "_promote_verifier", lambda data: promoted.append(data["id"]))

    first = kg.reconcile_generation_transactions()
    second = kg.reconcile_generation_transactions()

    assert first == [tx["id"]]
    assert second == []
    assert promoted == [tx["id"]]
    current = kg.load_transaction(tx["id"])
    assert current["state"] == "verified"
    assert current["activation_dependency"]["state"] == "promoted"
    assert current["result"]["new_pid"] == 50001


def test_activation_failure_rolls_back_and_restores_interlock(generation_home, tmp_path):
    interlock = tmp_path / "interlock.conf"
    interlock.write_text("safe\n", encoding="utf-8")
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={
            "source_commit": "b" * 40,
            "interlocks": [{"path": str(interlock), "temporary": "open\n"}],
        },
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    calls = []

    with pytest.raises(kg.GenerationActivationError, match="readiness failed"):
        kg.run_activation(
            tx["id"],
            replace_fn=lambda _tx: calls.append("replace"),
            health_fn=lambda _tx: {"healthy": False, "error": "readiness failed"},
            rollback_fn=lambda _tx: calls.append("rollback"),
        )

    assert calls == ["replace", "rollback"]
    assert interlock.read_text(encoding="utf-8") == "safe\n"
    failed = kg.load_transaction(tx["id"])
    assert failed["state"] == "rolled_back"
    assert "readiness failed" in failed["result"]["error"]


def test_success_restores_interlock_records_evidence_and_promotes_once(
    generation_home, tmp_path, monkeypatch
):
    interlock = tmp_path / "interlock.conf"
    interlock.write_text("safe\n", encoding="utf-8")
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={
            "source_commit": "b" * 40,
            "interlocks": [{"path": str(interlock), "temporary": "open\n"}],
        },
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    promoted = []
    monkeypatch.setattr(kg, "_promote_verifier", lambda data: promoted.append(data["id"]))

    verified = kg.run_activation(
        tx["id"],
        replace_fn=lambda _tx: None,
        health_fn=lambda _tx: {
            "healthy": True,
            "pid": 50001,
            "source_commit": "a" * 40,
        },
        rollback_fn=lambda _tx: pytest.fail("rollback must not run"),
    )

    assert verified["state"] == "verified"
    assert verified["activation_dependency"]["state"] == "promoted"
    assert verified["result"]["new_pid"] == 50001
    assert interlock.read_text(encoding="utf-8") == "safe\n"
    assert promoted == [tx["id"]]


def test_worker_and_child_identity_must_survive_health_check(generation_home, tmp_path):
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[_isolated_worker()],
        validate_source=False,
        validate_verifier=False,
    )

    with pytest.raises(kg.GenerationActivationError, match="worker PID changed"):
        kg.run_activation(
            tx["id"],
            replace_fn=lambda _tx: None,
            health_fn=lambda _tx: {
                "healthy": True,
                "pid": 50001,
                "source_commit": "a" * 40,
            },
            rollback_fn=lambda _tx: None,
            pid_alive_fn=lambda pid: pid != 41001,
        )


def test_generation_diagnostics_cover_pending_failed_stale_and_drift(
    generation_home, tmp_path
):
    tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=7,
        verifier_task_id="t_verify",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40001,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    kg.transition_generation(
        tx["id"],
        "health_check",
        helper={"pid": 999999, "started_at": 1},
    )
    kg.write_runtime_marker(pid=os.getpid(), source_path=tmp_path, source_commit="c" * 40)

    kinds = {item["kind"] for item in kg.generation_diagnostics(now=10_000)}
    assert "pending_generation" in kinds
    assert "stale_generation_helper" in kinds

    kg.transition_generation(tx["id"], "failed", result={"error": "boom"})
    kinds = {item["kind"] for item in kg.generation_diagnostics(now=10_000)}
    assert kinds == {"failed_generation"}

    kg.transition_generation(tx["id"], "verified")
    kinds = {item["kind"] for item in kg.generation_diagnostics(now=10_000)}
    assert "source_runtime_drift" in kinds
