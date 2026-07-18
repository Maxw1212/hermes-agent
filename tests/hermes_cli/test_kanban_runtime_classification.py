"""Behavior contracts for Kanban failure classification and dispatcher config drift."""

from __future__ import annotations

from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_dispatcher_config as kdc


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _iteration_metadata():
    return {
        "failure_class": "iteration_exhausted",
        "budget_used": 7,
        "budget_max": 7,
    }


def test_failure_metadata_is_preserved_below_and_at_breaker(kanban_home):
    with kb.connect() as conn:
        tid = kb.create_task(conn, title="bounded", assignee="worker")
        kb.claim_task(conn, tid)
        assert kb._record_task_failure(
            conn,
            tid,
            error="Iteration budget exhausted (7/7)",
            outcome="iteration_exhausted",
            release_claim=True,
            end_run=True,
            failure_limit=2,
            event_payload_extra=_iteration_metadata(),
        ) is False
        first = kb.list_runs(conn, tid)[-1]
        assert first.outcome == "iteration_exhausted"
        assert first.failure_class == "iteration_exhausted"
        assert first.metadata == {"failures": 1, **_iteration_metadata()}
        event = [
            e for e in kb.list_events(conn, tid)
            if e.kind == "iteration_exhausted"
        ][-1]
        assert event.payload["budget_used"] == 7

        kb.claim_task(conn, tid)
        assert kb._record_task_failure(
            conn,
            tid,
            error="Iteration budget exhausted (7/7)",
            outcome="iteration_exhausted",
            release_claim=True,
            end_run=True,
            failure_limit=2,
            event_payload_extra=_iteration_metadata(),
        ) is True
        second = kb.list_runs(conn, tid)[-1]
        assert second.outcome == "gave_up"
        assert second.failure_class == "iteration_exhausted"
        assert second.metadata["budget_max"] == 7
        gave_up = [e for e in kb.list_events(conn, tid) if e.kind == "gave_up"][-1]
        assert gave_up.payload["budget_max"] == 7


def test_legacy_timed_out_iteration_run_has_migration_compatible_read_class(kanban_home):
    with kb.connect() as conn:
        tid = kb.create_task(conn, title="legacy", assignee="worker")
        kb.claim_task(conn, tid)
        kb._record_task_failure(
            conn,
            tid,
            error="Iteration budget exhausted (60/60) — task could not complete",
            outcome="timed_out",
            release_claim=True,
            end_run=True,
            failure_limit=3,
        )
        run = kb.list_runs(conn, tid)[-1]
    assert run.outcome == "timed_out"
    assert run.failure_class == "iteration_exhausted"


def test_dispatcher_config_snapshot_reports_only_restart_required_drift(
    kanban_home,
):
    loaded = {
        "dispatch_in_gateway": True,
        "dispatch_interval_seconds": 60,
        "max_spawn": 3,
        "max_in_progress": 3,
        "max_in_progress_per_profile": 2,
        "failure_limit": 3,
        "dispatch_stale_timeout_seconds": 14_400,
        "default_assignee": "platform-dev",
        "worker_isolation": "auto",
    }
    kdc.write_loaded_snapshot(loaded, pid=123, loaded_at=100)

    unchanged = kdc.dispatcher_config_status({"kanban": dict(loaded)})
    assert unchanged["restart_required"] is False
    assert unchanged["drift"] == {}
    assert unchanged["loaded"]["pid"] == 123

    written = dict(loaded)
    written["failure_limit"] = 5
    written["worker_isolation"] = "systemd"
    status = kdc.dispatcher_config_status({"kanban": written})
    assert status["restart_required"] is True
    assert status["drift"] == {
        "failure_limit": {"loaded": 3, "written": 5},
    }
    assert status["live_reload_drift"] == {
        "worker_isolation": {"loaded": "auto", "written": "systemd"},
    }
    assert set(status["written"]) == set(kdc.SANITIZED_KEYS)
