"""Behavior contracts for fail-closed structured Kanban completion."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _claim(conn, task_id: str) -> int:
    assert kb.claim_task(
        conn, task_id, claimer="worker:contract", ttl_seconds=900
    )
    task = kb.get_task(conn, task_id)
    assert task is not None and task.current_run_id is not None
    return task.current_run_id


def _events(conn, task_id: str, kind: str):
    return conn.execute(
        "SELECT * FROM task_events WHERE task_id=? AND kind=? ORDER BY id",
        (task_id, kind),
    ).fetchall()


def test_legacy_tasks_keep_legacy_completion_behavior(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="legacy card")
        assert kb.get_task(conn, task_id).completion_contract is None
        assert kb.complete_task(conn, task_id, summary="done")
        assert kb.get_task(conn, task_id).status == "done"


def test_migration_adds_nullable_completion_contract_for_existing_cards(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    with kb.connect() as conn:
        task_id = kb.create_task(conn, title="before migration")
        conn.execute("ALTER TABLE tasks RENAME COLUMN completion_contract TO old_completion_contract")
        conn.commit()
    kb.init_db()
    with kb.connect() as conn:
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}
        assert "completion_contract" in columns
        assert kb.get_task(conn, task_id).completion_contract is None


def test_implementation_revise_incident_is_rejected_atomically(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="implement release", assignee="worker",
            completion_contract="implementation",
        )
        run_id = _claim(conn, task_id)

        with pytest.raises(kb.CompletionRejectedError) as exc:
            kb.complete_task(
                conn,
                task_id,
                summary=(
                    "REVISE: unresolved critical and high findings remain; "
                    "review-only and no files modified."
                ),
                metadata={"outcome": "REVISE", "findings": ["critical defect"]},
                expected_run_id=run_id,
            )

        assert "PASS" in str(exc.value)
        task = kb.get_task(conn, task_id)
        run = kb.latest_run(conn, task_id)
        assert task.status == "running"
        assert task.current_run_id == run_id
        assert run is not None and run.status == "running" and run.ended_at is None
        assert len(_events(conn, task_id, "completion_rejected")) == 1
        rejected_payload = json.loads(
            _events(conn, task_id, "completion_rejected")[0]["payload"]
        )
        assert rejected_payload["reason_codes"]
        assert len(rejected_payload["reason_codes"]) <= 8
        assert not _events(conn, task_id, "completed")
        assert not _events(conn, task_id, "control_complete")


def test_implementation_pass_requires_commit_and_tests_then_completes(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="implement release", assignee="worker",
            completion_contract="implementation",
        )
        run_id = _claim(conn, task_id)

        assert kb.complete_task(
            conn,
            task_id,
            summary="Implemented the contract and all focused tests pass.",
            metadata={
                "outcome": "PASS",
                "commit_sha": "0123456789abcdef0123456789abcdef01234567",
                "tests": [{"command": "scripts/run_tests.sh tests/hermes_cli", "result": "PASS"}],
            },
            expected_run_id=run_id,
        )
        task = kb.get_task(conn, task_id)
        run = kb.latest_run(conn, task_id)
        assert task is not None
        assert task.status == "done"
        assert task.completion_outcome == "PASS"
        assert run is not None and run.outcome == "completed"
        assert run.metadata["outcome"] == "PASS"
        completed = _events(conn, task_id, "completed")[-1]
        assert json.loads(completed["payload"])["outcome"] == "PASS"


def test_accepted_no_change_proof_is_valid_implementation_evidence(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="confirm existing fix", completion_contract="implementation"
        )
        assert kb.complete_task(
            conn,
            task_id,
            summary="No files were modified: the existing implementation already satisfies the contract.",
            metadata={
                "outcome": "PASS",
                "no_change_proof": {"accepted": True, "reason": "Exact behavior was already present."},
                "acceptance": [{"check": "runtime contract probe", "result": "PASS"}],
            },
        )


def test_review_findings_complete_as_revise_but_do_not_close_parent(kanban_home):
    with kb.connect() as conn:
        implementation = kb.create_task(
            conn, title="implementation", completion_contract="implementation"
        )
        review = kb.create_task(
            conn,
            title="review implementation",
            completion_contract="review",
            closure_root_id=implementation,
        )
        assert kb.complete_task(
            conn,
            review,
            summary="REVISE: one unresolved, incomplete critical finding remains.",
            metadata={"outcome": "REVISE", "findings": ["critical race"]},
        )
        assert kb.get_task(conn, review).status == "done"
        assert kb.get_task(conn, implementation).status != "done"
        assert not _events(conn, implementation, "control_complete")


def test_implementation_rejects_unfinished_required_closure_descendant(kanban_home):
    with kb.connect() as conn:
        implementation = kb.create_task(
            conn,
            title="implementation root",
            completion_contract="implementation",
        )
        required = kb.create_task(
            conn,
            title="required acceptance",
            closure_root_id=implementation,
        )

        with pytest.raises(kb.CompletionRejectedError, match="required descendants"):
            kb.complete_task(
                conn,
                implementation,
                summary="Implementation and local tests pass.",
                metadata={
                    "outcome": "PASS",
                    "commit_sha": "0123456789abcdef0123456789abcdef01234567",
                    "tests": ["focused suite: PASS"],
                },
            )

        implementation_task = kb.get_task(conn, implementation)
        required_task = kb.get_task(conn, required)
        assert implementation_task is not None and implementation_task.status != "done"
        assert required_task is not None and required_task.status != "done"


def test_verification_pass_requires_acceptance_evidence(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="verify release", completion_contract="verification"
        )
        with pytest.raises(kb.CompletionRejectedError):
            kb.complete_task(
                conn, task_id, summary="PASS", metadata={"outcome": "PASS"}
            )
        assert kb.complete_task(
            conn,
            task_id,
            summary="All acceptance checks pass.",
            metadata={"outcome": "PASS", "acceptance": ["API contract probe: PASS"]},
        )


def test_stale_iteration_exhaustion_cannot_mutate_completed_run(kanban_home):
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="implement", assignee="worker",
            completion_contract="implementation",
        )
        run_id = _claim(conn, task_id)
        assert kb.complete_task(
            conn,
            task_id,
            summary="Implementation and tests pass.",
            metadata={
                "outcome": "PASS",
                "commit_sha": "abcdef0123456789abcdef0123456789abcdef01",
                "tests": ["focused suite: PASS"],
            },
            expected_run_id=run_id,
        )

        changed = kb._record_task_failure(
            conn,
            task_id,
            error="Iteration budget exhausted after completion",
            outcome="iteration_exhausted",
            release_claim=True,
            end_run=True,
            expected_run_id=run_id,
        )
        assert changed is False
        assert kb.get_task(conn, task_id).status == "done"
        assert not _events(conn, task_id, "iteration_exhausted")


def test_completion_rejection_does_not_spawn_duplicate_continuations(kanban_home, monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda _name: True)
    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="implement", assignee="worker",
            completion_contract="implementation",
        )
        run_id = _claim(conn, task_id)
        for _ in range(2):
            with pytest.raises(kb.CompletionRejectedError):
                kb.complete_task(
                    conn,
                    task_id,
                    summary="REVISE: unresolved; no files modified.",
                    metadata={"outcome": "REVISE"},
                    expected_run_id=run_id,
                )
        first = kb.terminal_control_tick(conn)
        second = kb.terminal_control_tick(conn)
        assert first.remediations_created == []
        assert second.remediations_created == []
        assert conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE idempotency_key=?",
            (f"terminal-control:{task_id}",),
        ).fetchone()[0] == 0


def test_contract_and_outcome_are_exposed_by_public_projections(kanban_home):
    from gateway.platforms.api_server import APIServerAdapter
    from plugins.kanban.dashboard.plugin_api import _task_dict
    from tools.kanban_tools import _task_summary_dict

    with kb.connect() as conn:
        task_id = kb.create_task(
            conn, title="projected implementation", completion_contract="implementation"
        )
        assert kb.complete_task(
            conn,
            task_id,
            summary="Implementation and acceptance pass.",
            metadata={
                "outcome": "PASS",
                "commit_sha": "0123456789abcdef0123456789abcdef01234567",
                "tests": ["contract projection: PASS"],
            },
        )
        task = kb.get_task(conn, task_id)
        assert task is not None
        compact = _task_summary_dict(kb, conn, task)
        dashboard = _task_dict(task)
        gateway = APIServerAdapter._kanban_task_projection(task, "default")
        assert compact["completion_contract"] == "implementation"
        assert compact["completion_outcome"] == "PASS"
        assert dashboard["completion_contract"] == "implementation"
        assert dashboard["completion_outcome"] == "PASS"
        assert gateway["completionContract"] == "implementation"
        assert gateway["completionOutcome"] == "PASS"
