from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


def _db(tmp_path: Path):
    path = tmp_path / "kanban.db"
    kb.init_db(path)
    return kb.connect(path)


def test_reasoning_effort_crud_and_inherited_representation(tmp_path):
    conn = _db(tmp_path)
    try:
        inherited_id = kb.create_task(conn, title="legacy semantics", assignee="worker")
        inherited = kb.get_task(conn, inherited_id)
        assert inherited is not None
        assert inherited.reasoning_effort is None

        task_id = kb.create_task(
            conn,
            title="deep task",
            assignee="worker",
            reasoning_effort=" ULTRA ",
        )
        assert kb.get_task(conn, task_id).reasoning_effort == "ultra"

        assert kb.update_task_reasoning_effort(conn, task_id, "max")
        assert kb.get_task(conn, task_id).reasoning_effort == "max"
        assert kb.update_task_reasoning_effort(conn, task_id, None)
        assert kb.get_task(conn, task_id).reasoning_effort is None
    finally:
        conn.close()


@pytest.mark.parametrize("value", ["off", "auto", "extreme", 7, False])
def test_reasoning_effort_rejects_invalid_values(tmp_path, value):
    conn = _db(tmp_path)
    try:
        with pytest.raises(ValueError, match="reasoning_effort must be one of"):
            kb.create_task(conn, title="bad", assignee="worker", reasoning_effort=value)
    finally:
        conn.close()


def test_reasoning_effort_schema_migration_preserves_legacy_rows_as_null(tmp_path):
    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    conn.execute(
        """
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT, assignee TEXT,
            status TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 0,
            created_by TEXT, created_at INTEGER NOT NULL, started_at INTEGER,
            completed_at INTEGER, workspace_kind TEXT NOT NULL DEFAULT 'scratch',
            workspace_path TEXT, claim_lock TEXT, claim_expires INTEGER, tenant TEXT,
            result TEXT
        )
        """
    )
    conn.execute(
        "INSERT INTO tasks(id,title,status,created_at) VALUES ('t_legacy','old','ready',1)"
    )
    conn.commit()
    conn.close()

    kb.init_db(path)
    migrated = kb.connect(path)
    try:
        columns = {row["name"] for row in migrated.execute("PRAGMA table_info(tasks)")}
        assert "reasoning_effort" in columns
        task = kb.get_task(migrated, "t_legacy")
        assert task is not None
        assert task.reasoning_effort is None
        with pytest.raises(sqlite3.IntegrityError):
            migrated.execute(
                "UPDATE tasks SET reasoning_effort='extreme' WHERE id='t_legacy'"
            )
    finally:
        migrated.close()


def test_reasoning_effort_edit_refuses_running_and_terminal_tasks(tmp_path):
    conn = _db(tmp_path)
    try:
        task_id = kb.create_task(conn, title="queued", assignee="worker", reasoning_effort="low")
        conn.execute("UPDATE tasks SET status='running' WHERE id=?", (task_id,))
        conn.commit()
        assert not kb.update_task_reasoning_effort(conn, task_id, "high")
        assert kb.get_task(conn, task_id).reasoning_effort == "low"
    finally:
        conn.close()


def test_kanban_cli_labels_ultra_as_requested_and_wire_max_when_known(tmp_path):
    from hermes_cli.kanban import _fmt_task_line, _task_to_dict

    conn = _db(tmp_path)
    try:
        task_id = kb.create_task(
            conn,
            title="wire-compatible task",
            assignee="worker",
            reasoning_effort="ultra",
        )
        conn.execute(
            "UPDATE tasks SET model_override='gpt-5.6-sol' WHERE id=?",
            (task_id,),
        )
        conn.commit()
        task = kb.get_task(conn, task_id)
        assert task is not None

        assert "[reasoning=ultra requested; wire=max]" in _fmt_task_line(task)
        payload = _task_to_dict(task, conn)
        assert payload["reasoning_effort"] == "ultra"
        assert payload["reasoning_requested"] == "ultra"
        assert payload["reasoning_effective"] == "max"
        assert "strongest accepted wire value is max" in payload[
            "reasoning_effective_detail"
        ]
    finally:
        conn.close()
