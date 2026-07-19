"""Reliability contracts for external Kanban gateway generation handoffs."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import threading
import time
from pathlib import Path
from types import SimpleNamespace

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


def test_prepare_captures_workers_and_verifier_while_dispatch_lock_is_held(
    generation_home, tmp_path, monkeypatch
):
    observations = []

    def snapshot():
        with kg._activation_lock(blocking=False) as held:
            observations.append(("workers", held))
        return []

    def validate(*_args):
        with kg._activation_lock(blocking=False) as held:
            observations.append(("verifier", held))

    monkeypatch.setattr(kg, "snapshot_active_workers", snapshot)
    monkeypatch.setattr(kg, "_validate_verifier_spec", validate)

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
        validate_source=False,
    )

    assert observations == [("workers", False), ("verifier", False)]


def test_transaction_updates_are_serialized_without_lost_fields(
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
    first_write = threading.Event()
    release_first = threading.Event()
    real_write = kg._atomic_write_json
    calls = 0

    def delayed_write(path, payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_write.set()
            assert release_first.wait(timeout=2)
        return real_write(path, payload)

    monkeypatch.setattr(kg, "_atomic_write_json", delayed_write)
    rollback = dict(tx["rollback_data"])
    rollback["interlocks_armed"] = True
    errors = []

    def update_helper():
        try:
            kg.transition_generation(tx["id"], "prepared", helper={"pid": 10})
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    def update_interlock():
        try:
            kg.transition_generation(tx["id"], "prepared", rollback_data=rollback)
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    first = threading.Thread(target=update_helper)
    second = threading.Thread(target=update_interlock)
    first.start()
    assert first_write.wait(timeout=2)
    second.start()
    time.sleep(0.05)
    assert second.is_alive()
    release_first.set()
    first.join(timeout=2)
    second.join(timeout=2)

    assert errors == []
    current = kg.load_transaction(tx["id"])
    assert current["helper"] == {"pid": 10}
    assert current["rollback_data"]["interlocks_armed"] is True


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
    assert verifier.status == "todo"
    assert verifier.block_kind is None
    assert verifier.result == f"generation-activation:{tx['id']}"

    dependency = dict(tx["activation_dependency"])
    dependency["state"] = "promotion_pending"
    kg.transition_generation(tx["id"], "draining")
    kg.transition_generation(tx["id"], "activating")
    kg.transition_generation(tx["id"], "health_check")
    tx = kg.transition_generation(
        tx["id"], "verified", activation_dependency=dependency
    )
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


def test_malformed_transaction_fails_closed_for_enumeration_and_dispatch(
    generation_home, all_assignees_spawnable
):
    root = generation_home / "generations"
    root.mkdir()
    (root / "g_0123456789abcdef.json").write_text("{truncated", encoding="utf-8")

    with pytest.raises(kg.GenerationSafetyError, match="malformed generation control state"):
        kg.list_transactions()

    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="must remain queued", assignee="worker")
        spawned = []
        result = kb.dispatch_once(conn, spawn_fn=lambda task, _path: spawned.append(task.id))
        assert spawned == []
        assert kb.get_task(conn, task_id).status == "ready"
        assert result.generation_blocked == "generation-state-error"

    findings = kg.generation_diagnostics()
    assert [item["kind"] for item in findings] == ["malformed_generation_state"]


def test_transition_matrix_rejects_skipping_activation_states(generation_home, tmp_path):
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

    with pytest.raises(kg.GenerationSafetyError, match="illegal generation transition"):
        kg.transition_generation(tx["id"], "health_check")


def test_dispatch_holds_generation_lock_through_spawn(
    generation_home, all_assignees_spawnable
):
    observed = []
    with kb.connect() as conn:
        kb.create_task(conn, title="serialized", assignee="worker")

        def spawn(task, _path):
            with kg._activation_lock(blocking=False) as held:
                observed.append((task.id, held))

        kb.dispatch_once(conn, spawn_fn=spawn)

    assert len(observed) == 1
    assert observed[0][1] is False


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


def test_waiting_verifier_is_not_promoted_or_reported_spawnable(
    generation_home, tmp_path, all_assignees_spawnable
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

    with kb.connect() as conn:
        assert kb.recompute_ready(conn) == 0
        verifier = kb.get_task(conn, verifier_id)
        assert verifier is not None
        assert verifier.status == "todo"
        assert verifier.result == f"generation-activation:{tx['id']}"
        assert kb.has_spawnable_ready(conn) is False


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
    kg.transition_generation(tx["id"], "draining")
    kg.transition_generation(tx["id"], "activating")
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


def test_partial_interlock_apply_is_restored(generation_home, tmp_path, monkeypatch):
    first = tmp_path / "first.conf"
    second = tmp_path / "second.conf"
    first.write_text("safe-one\n", encoding="utf-8")
    second.write_text("safe-two\n", encoding="utf-8")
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
            "interlocks": [
                {"path": str(first), "temporary": "open-one\n"},
                {"path": str(second), "temporary": "open-two\n"},
            ],
        },
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    real_write = kg._write_bytes_atomic

    def fail_second(path, data):
        if Path(path) == second and data == b"open-two\n":
            raise OSError("injected interlock crash")
        real_write(path, data)

    monkeypatch.setattr(kg, "_write_bytes_atomic", fail_second)
    with pytest.raises(kg.GenerationActivationError, match="injected interlock crash"):
        kg.run_activation(
            tx["id"],
            replace_fn=lambda _tx: pytest.fail("replace must not run"),
            rollback_fn=lambda _tx: None,
        )

    assert first.read_text(encoding="utf-8") == "safe-one\n"
    assert second.read_text(encoding="utf-8") == "safe-two\n"
    assert kg.load_transaction(tx["id"])["rollback_data"]["interlocks_armed"] is False


def test_default_rollback_refuses_restart_without_real_rollback_command(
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

    with pytest.raises(kg.GenerationActivationError, match="real rollback command"):
        kg._default_rollback(tx)


def test_rollback_command_exit_zero_is_not_runtime_recovery_proof(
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
        rollback_data={"source_commit": "b" * 40, "command": ["/bin/true"]},
        health_url="http://127.0.0.1:8642/readyz",
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    times = iter([0.0, 0.0, 2.0])
    monkeypatch.setattr(kg.time, "monotonic", lambda: next(times))
    monkeypatch.setattr(kg.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(
        kg,
        "probe_gateway_runtime",
        lambda _tx: {"healthy": False, "error": "rollback source not loaded"},
    )

    with pytest.raises(kg.GenerationActivationError, match="readiness was not proven"):
        kg._wait_for_rollback_runtime(tx, timeout_seconds=1)


def test_helper_launch_timeout_is_bounded_and_cancels_prepared_transaction(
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
    real_is_dir = kg.Path.is_dir
    monkeypatch.setattr(kg.shutil, "which", lambda _name: "/usr/bin/systemd-run")
    monkeypatch.setattr(
        kg.Path,
        "is_dir",
        lambda self: True if str(self) == "/run/systemd/system" else real_is_dir(self),
    )
    monkeypatch.setattr(
        kg.subprocess,
        "run",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            subprocess.TimeoutExpired("systemd-run", 30)
        ),
    )
    systemctl_calls = []
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *args, **_kwargs: systemctl_calls.append(args),
    )

    with pytest.raises(kg.GenerationActivationError, match="timed out"):
        kg.launch_generation_service(tx["id"])

    current = kg.load_transaction(tx["id"])
    assert current["state"] == "failed"
    assert current["activation_dependency"]["state"] == "cancelled"
    assert systemctl_calls == [
        ("stop", f"hermes-kanban-generation-{kg.hashlib.sha256(tx['id'].encode()).hexdigest()[:12]}.service")
    ]


def test_reconcile_terminalizes_helper_that_dies_before_claiming_activation(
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
    kg.transition_generation(
        tx["id"],
        "prepared",
        helper={"unit": "hermes-kanban-generation-dead.service", "launched_at": 10},
    )
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=3, stdout="inactive\n"),
    )
    failures = []
    monkeypatch.setattr(kg, "_record_generation_failure", failures.append)

    reconciled = kg.reconcile_generation_transactions()

    assert reconciled == [tx["id"]]
    current = kg.load_transaction(tx["id"])
    assert current["state"] == "failed"
    assert current["activation_dependency"]["state"] == "cancelled"
    assert failures == [current]


def test_reconcile_leaves_live_preclaim_helper_prepared(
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
    kg.transition_generation(
        tx["id"],
        "prepared",
        helper={"unit": "hermes-kanban-generation-live.service", "launched_at": 10},
    )
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout="active\n"),
    )

    assert kg.reconcile_generation_transactions() == []
    assert kg.load_transaction(tx["id"])["state"] == "prepared"


def test_reconcile_terminalizes_stale_prepared_transaction_without_helper(
    generation_home, tmp_path, monkeypatch
):
    monkeypatch.setattr(kg, "_now", lambda: 100)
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
    monkeypatch.setattr(kg, "_now", lambda: 100 + kg._PREPARED_LAUNCH_LEASE_SECONDS + 1)
    failures = []
    monkeypatch.setattr(kg, "_record_generation_failure", failures.append)

    reconciled = kg.reconcile_generation_transactions()

    assert reconciled == [tx["id"]]
    current = kg.load_transaction(tx["id"])
    assert current["state"] == "failed"
    assert current["activation_dependency"]["state"] == "cancelled"
    assert "launch ownership deadline" in current["result"]["error"]
    assert failures == [current]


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


def test_verified_runtime_does_not_roll_back_when_promotion_needs_retry(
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
    rollbacks = []
    monkeypatch.setattr(
        kg,
        "_promote_verifier",
        lambda _tx: (_ for _ in ()).throw(kg.GenerationActivationError("board unavailable")),
    )

    verified = kg.run_activation(
        tx["id"],
        replace_fn=lambda _tx: None,
        health_fn=lambda _tx: {
            "healthy": True,
            "pid": 50001,
            "source_commit": "a" * 40,
        },
        rollback_fn=lambda _tx: rollbacks.append("rollback"),
    )

    assert rollbacks == []
    assert verified["state"] == "verified"
    assert verified["activation_dependency"]["state"] == "promotion_pending"
    assert "board unavailable" in verified["result"]["promotion_error"]


def test_interlock_restore_failure_prevents_verification_and_rolls_back(
    generation_home, tmp_path, monkeypatch
):
    interlock = tmp_path / "gateway.conf"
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
    rollbacks = []
    promotions = []
    monkeypatch.setattr(
        kg,
        "_restore_interlocks",
        lambda _tx: (_ for _ in ()).throw(kg.GenerationActivationError("restore failed")),
    )
    monkeypatch.setattr(kg, "_promote_verifier", lambda _tx: promotions.append("promoted"))

    with pytest.raises(kg.GenerationActivationError, match="restoration failed"):
        kg.run_activation(
            tx["id"],
            replace_fn=lambda _tx: None,
            health_fn=lambda _tx: {
                "healthy": True,
                "pid": 50001,
                "source_commit": "a" * 40,
            },
            rollback_fn=lambda _tx: rollbacks.append("rollback"),
        )

    assert rollbacks == ["rollback"]
    assert promotions == []
    assert kg.load_transaction(tx["id"])["state"] == "failed"


def test_startup_reconciliation_restores_crash_leaked_interlock(
    generation_home, tmp_path, monkeypatch
):
    interlock = tmp_path / "gateway.conf"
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
            "command": ["/bin/true"],
            "interlocks": [{"path": str(interlock), "temporary": "open\n"}],
        },
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    tx = kg.transition_generation(
        tx["id"], "draining", helper={"pid": 999999, "started_at": 1}
    )
    tx = kg._set_interlocks_armed(tx, True)
    kg._apply_interlocks(tx)
    assert interlock.read_text(encoding="utf-8") == "open\n"
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout=""),
    )
    monkeypatch.setattr(kg, "_pid_alive", lambda _pid: False)
    monkeypatch.setattr(
        kg,
        "_wait_for_rollback_runtime",
        lambda _tx: {
            "healthy": True,
            "pid": 50002,
            "source_commit": "b" * 40,
            "application_status": "ok",
        },
    )

    reconciled = kg.reconcile_generation_transactions()

    assert reconciled == [tx["id"]]
    assert interlock.read_text(encoding="utf-8") == "safe\n"
    current = kg.load_transaction(tx["id"])
    assert current["state"] == "rolled_back"
    assert current["rollback_data"]["interlocks_armed"] is False


def test_failed_activation_cancels_verifier_without_human_block(
    generation_home, tmp_path, all_assignees_spawnable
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
    with pytest.raises(kg.GenerationActivationError):
        kg.run_activation(
            tx["id"],
            replace_fn=lambda _tx: None,
            health_fn=lambda _tx: {"healthy": False, "error": "not ready"},
            rollback_fn=lambda _tx: None,
        )

    current = kg.load_transaction(tx["id"])
    assert current["activation_dependency"]["state"] == "cancelled"
    with kb.connect() as conn:
        verifier = kb.get_task(conn, verifier_id)
        assert verifier is not None
        spawned = []
        kb.dispatch_once(conn, spawn_fn=lambda task, _path: spawned.append(task.id))
        assert verifier.status == "archived"
        assert verifier.block_kind is None
        assert verifier.result == f"generation-cancelled:{tx['id']}"
        assert spawned == []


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


def test_runtime_probe_requires_application_health_contract(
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
    kg.write_runtime_marker(
        pid=50001, source_path=tmp_path, source_commit="a" * 40
    )
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout="50001\n"),
    )

    result = kg.probe_gateway_runtime(tx)

    assert result["healthy"] is False
    assert "health URL is required" in result["error"]


def test_loopback_listener_ownership_is_bound_to_exact_pid():
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        assert kg._pid_owns_loopback_listener(
            os.getpid(), f"http://127.0.0.1:{port}/health"
        ) is True
        assert kg._pid_owns_loopback_listener(
            999999, f"http://127.0.0.1:{port}/health"
        ) is False
    finally:
        listener.close()


def test_runtime_probe_accepts_exact_local_health_contract(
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
        health_url="http://127.0.0.1:8642/health",
        validate_source=False,
        validate_verifier=False,
    )
    kg.write_runtime_marker(
        pid=50001, source_path=tmp_path, source_commit="a" * 40
    )
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout="50001\n"),
    )

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return b'{"status":"ok","platform":"hermes-agent","version":"1.2.3"}'

    monkeypatch.setattr(kg.urllib.request, "urlopen", lambda *_args, **_kwargs: Response())
    monkeypatch.setattr(kg, "_pid_owns_loopback_listener", lambda *_args: True)

    result = kg.probe_gateway_runtime(tx)

    assert result == {
        "healthy": True,
        "pid": 50001,
        "source_commit": "a" * 40,
        "error": "",
    }


def test_runtime_probe_rejects_health_responder_not_owned_by_gateway_pid(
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
        health_url="http://127.0.0.1:8642/health",
        validate_source=False,
        validate_verifier=False,
    )
    kg.write_runtime_marker(pid=50001, source_path=tmp_path, source_commit="a" * 40)
    monkeypatch.setattr(
        kg,
        "_systemctl",
        lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout="50001\n"),
    )
    monkeypatch.setattr(kg, "_pid_owns_loopback_listener", lambda *_args: False)

    result = kg.probe_gateway_runtime(tx)

    assert result["healthy"] is False
    assert "does not own" in result["error"]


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
    kg.transition_generation(tx["id"], "draining")
    kg.transition_generation(tx["id"], "activating")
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

    verified_tx = kg.prepare_generation(
        requested_source_commit="a" * 40,
        source_path=tmp_path,
        requesting_task_id="t_request",
        requesting_run_id=8,
        verifier_task_id="t_verify_2",
        verifier_board="default",
        exact_origin=_origin(),
        old_pid=40002,
        rollback_data={"source_commit": "b" * 40},
        worker_snapshot=[],
        validate_source=False,
        validate_verifier=False,
    )
    dependency = dict(verified_tx["activation_dependency"])
    dependency["state"] = "promoted"
    kg.transition_generation(verified_tx["id"], "draining")
    kg.transition_generation(verified_tx["id"], "activating")
    kg.transition_generation(verified_tx["id"], "health_check")
    kg.transition_generation(
        verified_tx["id"], "verified", activation_dependency=dependency
    )
    kinds = {item["kind"] for item in kg.generation_diagnostics(now=10_000)}
    assert "source_runtime_drift" in kinds
