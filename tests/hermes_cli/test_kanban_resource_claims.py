from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def conn(tmp_path, monkeypatch):
    db = tmp_path / "kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    kb.init_db(db)
    c = kb.connect(db)
    yield c
    c.close()


def make(conn, resource=None, mode="exclusive", **kwargs):
    resources = [] if resource is None else [{"resource": resource, "mode": mode}]
    return kb.create_task(conn, title="task", assignee="default", resources=resources, **kwargs)


def test_exclusive_conflicts_and_reconsiders_after_complete(conn):
    a = make(conn, "site:Example.COM")
    b = make(conn, "site:example.com")
    assert kb.claim_task(conn, a)
    assert kb.claim_task(conn, b) is None
    assert kb.get_task(conn, b).status == "ready"
    assert kb.resource_wait_reason(conn, b)
    assert kb.complete_task(conn, a, summary="done")
    assert kb.claim_task(conn, b)


def test_shared_shared_parallel_but_shared_exclusive_blocks(conn):
    a = make(conn, "deploy:app:staging", "shared")
    b = make(conn, "deploy:app:staging", "shared")
    c = make(conn, "deploy:app:staging", "exclusive")
    assert kb.claim_task(conn, a)
    assert kb.claim_task(conn, b)
    assert kb.claim_task(conn, c) is None


def test_independent_same_and_different_profiles_run_concurrently(conn):
    ids = [make(conn), make(conn), make(conn)]
    conn.execute("UPDATE tasks SET assignee='other' WHERE id=?", (ids[2],))
    assert all(kb.claim_task(conn, tid) for tid in ids)


def test_path_normalization_and_symlink_alias(tmp_path, conn):
    repo = tmp_path / "repo"
    repo.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(repo, target_is_directory=True)
    a = make(conn, f"repo:{repo}")
    b = make(conn, f"repo:{alias}/.")
    assert kb.list_task_resources(conn, a)[0]["resource"] == kb.list_task_resources(conn, b)[0]["resource"]
    assert kb.claim_task(conn, a)
    assert kb.claim_task(conn, b) is None


def test_nonexistent_nested_dir_infers_containing_repo(tmp_path, conn):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    target = repo / "not" / "created" / "yet"

    tid = make(conn, workspace_kind="dir", workspace_path=str(target))

    assert kb.list_task_resources(conn, tid) == [{
        "resource": f"repo:{repo.resolve()}",
        "mode": "exclusive",
        "source": "inferred",
    }]
    assert not target.exists()


def test_nonexistent_dir_resolves_symlinked_existing_ancestor(tmp_path, conn):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    existing = repo / "existing"
    existing.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(existing, target_is_directory=True)

    tid = make(
        conn,
        workspace_kind="dir",
        workspace_path=str(alias / "future" / "nested"),
    )

    assert kb.list_task_resources(conn, tid)[0]["resource"] == f"repo:{repo.resolve()}"


def test_nonexistent_dir_outside_repo_retains_exact_path(tmp_path, conn):
    target = tmp_path / "outside" / "not" / "created"

    tid = make(conn, workspace_kind="dir", workspace_path=str(target))

    assert kb.list_task_resources(conn, tid)[0]["resource"] == f"repo:{target.resolve()}"


def test_nonexistent_nested_dir_conflicts_with_existing_repo_holder(tmp_path, conn):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    holder = make(conn, workspace_kind="dir", workspace_path=str(repo))
    waiter = make(
        conn,
        workspace_kind="dir",
        workspace_path=str(repo / "future" / "nested"),
    )

    assert kb.claim_task(conn, holder)
    assert kb.claim_task(conn, waiter) is None
    assert kb.get_task(conn, waiter).status == "ready"


def test_claim_and_integrity_require_repo_claim_for_nonexistent_nested_dir(tmp_path, conn):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    target = repo / "future" / "nested"
    tid = make(conn, workspace_kind="dir", workspace_path=str(target))
    conn.execute("DELETE FROM task_resource_claims WHERE task_id=?", (tid,))
    conn.execute(
        "INSERT INTO task_resource_claims VALUES (?, ?, 'exclusive', 'inferred')",
        (tid, f"repo:{target.resolve()}"),
    )

    assert any(
        finding["kind"] == "malformed_workspace_resource"
        and finding["task_id"] == tid
        for finding in kb.resource_integrity_diagnostics(conn)
    )
    assert kb.claim_task(conn, tid) is None


def test_separate_worktrees_parallel_shared_merge_target_explicitly_serializes(tmp_path, conn):
    w1, w2 = tmp_path / "w1", tmp_path / "w2"
    w1.mkdir(); w2.mkdir()
    a = make(conn, workspace_kind="worktree", workspace_path=str(w1))
    b = make(conn, workspace_kind="worktree", workspace_path=str(w2))
    assert kb.claim_task(conn, a) and kb.claim_task(conn, b)
    assert {r["resource"] for r in kb.list_task_resources(conn, a)} != {r["resource"] for r in kb.list_task_resources(conn, b)}


@pytest.mark.parametrize("resource", ["deploy:app:staging", "deploy:app:production", "site:example.com", "account:google-ads:acct-123"])
def test_operator_targets_serialize(conn, resource):
    a, b = make(conn, resource), make(conn, resource)
    assert kb.claim_task(conn, a)
    assert kb.claim_task(conn, b) is None


@pytest.mark.parametrize("terminal", ["complete", "block", "reclaim"])
def test_public_terminal_paths_release_lease(conn, terminal):
    tid = make(conn, "site:release.test")
    kb.claim_task(conn, tid)
    if terminal == "complete":
        assert kb.complete_task(conn, tid, summary="done")
    elif terminal == "block":
        assert kb.block_task(conn, tid, reason="blocked")
    else:
        assert kb.reclaim_task(conn, tid, reason="operator")
    assert not kb.list_active_resource_leases(conn)
    assert "resource_released" in [e.kind for e in kb.list_events(conn, tid)]


def test_crash_and_protocol_violation_release(conn, monkeypatch):
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    for exit_code in (1, 0):
        tid = make(conn, f"site:crash-{exit_code}.test")
        kb.claim_task(conn, tid, claimer=kb._claimer_id())
        kb._set_worker_pid(conn, tid, 9000 + exit_code)
        conn.execute("UPDATE tasks SET started_at=1 WHERE id=?", (tid,)); conn.commit()
        kb._record_worker_exit(9000 + exit_code, exit_code << 8)
        kb.detect_crashed_workers(conn)
        assert not conn.execute("SELECT 1 FROM resource_leases WHERE task_id=?", (tid,)).fetchone()
        kinds = [e.kind for e in kb.list_events(conn, tid)]
        assert ("protocol_violation" if exit_code == 0 else "crashed") in kinds


def test_timeout_releases(conn, monkeypatch):
    tid = make(conn, "site:timeout.test", max_runtime_seconds=1)
    kb.claim_task(conn, tid, claimer=kb._claimer_id()); kb._set_worker_pid(conn, tid, 8123)
    conn.execute("UPDATE task_runs SET started_at=1 WHERE id=(SELECT current_run_id FROM tasks WHERE id=?)", (tid,)); conn.commit()
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: False)
    assert tid in kb.enforce_max_runtime(conn, signal_fn=lambda *_: None)
    assert not kb.list_active_resource_leases(conn)


def test_failed_spawn_and_gave_up_release(conn, monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda _name: True)
    for limit in (2, 1):
        tid = make(conn, f"site:spawn-{limit}.test")
        result = kb._dispatch_once_locked(conn, spawn_fn=lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("boom")), failure_limit=limit)
        assert not conn.execute("SELECT 1 FROM resource_leases WHERE task_id=?", (tid,)).fetchone()
        outcomes = [r.outcome for r in kb.list_runs(conn, tid)]
        assert ("gave_up" if limit == 1 else "spawn_failed") in outcomes


def test_archive_and_remove_release(conn):
    tid = make(conn, "site:archive.test")
    kb.claim_task(conn, tid)
    assert kb.archive_task(conn, tid)
    assert not kb.list_active_resource_leases(conn)
    assert kb.delete_archived_task(conn, tid)


def test_concurrent_claim_race_has_one_winner(tmp_path, monkeypatch):
    db = tmp_path / "race.db"; monkeypatch.setenv("HERMES_KANBAN_DB", str(db)); kb.init_db(db)
    c = kb.connect(db); a = make(c, "site:race.test"); b = make(c, "site:race.test"); c.close()
    barrier = threading.Barrier(2); results = []
    def race(tid):
        cx = kb.connect(db); barrier.wait(); results.append(bool(kb.claim_task(cx, tid))); cx.close()
    threads = [threading.Thread(target=race, args=(tid,)) for tid in (a, b)]
    [t.start() for t in threads]; [t.join() for t in threads]
    assert sorted(results) == [False, True]


def test_diagnostics_detect_all_resource_invariants(conn):
    tid = make(conn, "site:diag.test")
    task = kb.claim_task(conn, tid)
    conn.execute("UPDATE resource_leases SET expires_at=1 WHERE task_id=?", (tid,))
    assert "stale_resource_lease" in {d["kind"] for d in kb.resource_integrity_diagnostics(conn, now=2)}
    conn.execute("DELETE FROM resource_leases WHERE task_id=?", (tid,))
    assert "running_task_missing_resource_leases" in {d["kind"] for d in kb.resource_integrity_diagnostics(conn)}
    conn.execute("INSERT INTO task_resource_claims VALUES (?, ?, ?, ?)", ("bad", "BAD", "exclusive", "explicit"))
    assert "malformed_resource" in {d["kind"] for d in kb.resource_integrity_diagnostics(conn)}
    from hermes_cli import kanban_diagnostics as kd
    surfaced = kd.compute_resource_diagnostics(conn)
    assert "running_task_missing_resource_leases" in {
        d.kind for diagnostics in surfaced.values() for d in diagnostics
    }


def test_resource_conflict_diagnostic_is_grouped_under_both_tasks_without_duplicates(
    conn, monkeypatch,
):
    from hermes_cli import kanban_diagnostics as kd

    conflict = {
        "kind": "concurrent_resource_conflict",
        "resource": "site:conflict.test",
        "left": {"task_id": "left"},
        "right": {"task_id": "right"},
    }
    runtime_kb = __import__("hermes_cli.kanban_db", fromlist=["kanban_db"])
    monkeypatch.setattr(runtime_kb, "resource_integrity_diagnostics", lambda *_args, **_kwargs: [conflict])
    grouped = kd.compute_resource_diagnostics(conn, now=123)
    assert set(grouped) == {"left", "right"}
    assert [d.kind for d in grouped["left"]] == ["concurrent_resource_conflict"]
    assert [d.kind for d in grouped["right"]] == ["concurrent_resource_conflict"]

    conflict["right"]["task_id"] = "left"
    grouped = kd.compute_resource_diagnostics(conn, now=123)
    assert list(grouped) == ["left"]
    assert len(grouped["left"]) == 1

    monkeypatch.setattr(
        runtime_kb, "resource_integrity_diagnostics",
        lambda *_args, **_kwargs: [{"kind": "malformed_resource"}],
    )
    assert list(kd.compute_resource_diagnostics(conn, now=123)) == ["resource-board"]


def test_legacy_database_migrates_without_claims(tmp_path, monkeypatch):
    db = tmp_path / "legacy.db"; monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    raw = sqlite3.connect(db)
    raw.execute("CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT, assignee TEXT, status TEXT NOT NULL, priority INTEGER DEFAULT 0, created_by TEXT, created_at INTEGER NOT NULL, started_at INTEGER, completed_at INTEGER, workspace_kind TEXT NOT NULL DEFAULT 'scratch', workspace_path TEXT, claim_lock TEXT, claim_expires INTEGER)")
    raw.commit(); raw.close()
    kb.init_db(db)
    c = kb.connect(db)
    assert kb.list_active_resource_leases(c) == []
    assert make(c)
    c.close()


def test_modern_pre_resource_database_backfills_mutable_workspace_claims(tmp_path, monkeypatch):
    db = tmp_path / "modern-pre-resource.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    sub = repo / "src"
    sub.mkdir()
    alias = tmp_path / "repo-alias"
    alias.symlink_to(repo, target_is_directory=True)
    worktree = tmp_path / "worktree"
    worktree.mkdir()
    missing = tmp_path / "not-created"
    missing_in_repo = repo / "future" / "nested"

    # Start from the modern tasks schema, then remove the feature tables to
    # model a board last opened by the immediately preceding release.
    kb.init_db(db)
    raw = sqlite3.connect(db)
    rows = [
        ("same-a", "dir", str(sub)),
        ("same-b", "dir", str(alias / "src")),
        ("worktree", "worktree", str(worktree)),
        ("shared-identical", "dir", str(repo)),
        ("unrelated-shared", "dir", str(repo)),
        ("missing-path", "dir", str(missing)),
        ("missing-in-repo", "dir", str(missing_in_repo)),
        ("malformed", "dir", "/bad\npath"),
    ]
    raw.executemany(
        "INSERT INTO tasks(id, title, status, created_at, workspace_kind, workspace_path) "
        "VALUES (?, ?, 'ready', 1, ?, ?)",
        [(task_id, task_id, kind, path) for task_id, kind, path in rows],
    )
    raw.execute("DROP TABLE resource_leases")
    raw.execute("DROP TABLE task_resource_claims")
    raw.commit()
    raw.close()

    kb.init_db(db)
    conn = kb.connect(db)
    repo_resource = f"repo:{repo.resolve()}"
    assert kb.list_task_resources(conn, "same-a") == [
        {"resource": repo_resource, "mode": "exclusive", "source": "inferred"}
    ]
    assert kb.list_task_resources(conn, "same-b") == kb.list_task_resources(conn, "same-a")
    assert kb.list_task_resources(conn, "worktree") == [{
        "resource": f"worktree:{worktree.resolve()}",
        "mode": "exclusive", "source": "inferred",
    }]
    assert kb.list_task_resources(conn, "missing-path") == [{
        "resource": f"repo:{missing.resolve()}",
        "mode": "exclusive", "source": "inferred",
    }]
    assert kb.list_task_resources(conn, "missing-in-repo") == [{
        "resource": repo_resource,
        "mode": "exclusive", "source": "inferred",
    }]

    # Model a partially upgraded board: identical shared claims must become
    # inferred/exclusive, while unrelated operator intent is untouched.
    conn.execute(
        "UPDATE task_resource_claims SET mode='shared', source='explicit' "
        "WHERE task_id='shared-identical' AND resource=?", (repo_resource,),
    )
    conn.execute(
        "INSERT INTO task_resource_claims VALUES "
        "('unrelated-shared', 'deploy:app:staging', 'shared', 'explicit')"
    )
    conn.commit()
    conn.close()
    kb.init_db(db)
    conn = kb.connect(db)
    assert kb.list_task_resources(conn, "shared-identical") == [
        {"resource": repo_resource, "mode": "exclusive", "source": "inferred"}
    ]
    assert kb.list_task_resources(conn, "unrelated-shared") == [
        {"resource": "deploy:app:staging", "mode": "shared", "source": "explicit"},
        {"resource": repo_resource, "mode": "exclusive", "source": "inferred"},
    ]

    findings = kb.resource_integrity_diagnostics(conn)
    assert any(d["kind"] == "malformed_workspace_resource" and d["task_id"] == "malformed"
               for d in findings)
    from hermes_cli import kanban_diagnostics as kd
    assert any(
        diagnostic.kind == "malformed_workspace_resource"
        for diagnostic in kd.compute_resource_diagnostics(conn)["malformed"]
    )
    assert kb.claim_task(conn, "malformed") is None

    before = conn.execute(
        "SELECT task_id, resource, mode, source FROM task_resource_claims ORDER BY 1, 2"
    ).fetchall()
    conn.close()
    kb.init_db(db)
    conn = kb.connect(db)
    after = conn.execute(
        "SELECT task_id, resource, mode, source FROM task_resource_claims ORDER BY 1, 2"
    ).fetchall()
    assert [tuple(row) for row in after] == [tuple(row) for row in before]
    conn.close()


def _prepare_pre_resource_active_runs(db, task_specs):
    """Create running task/run/claim state, then remove only the lease table."""
    kb.init_db(db)
    conn = kb.connect(db)
    for spec in task_specs:
        task_id = kb.create_task(
            conn, title=spec["id"], assignee="default",
            resources=spec.get("resources", []),
            workspace_kind=spec.get("workspace_kind", "scratch"),
            workspace_path=spec.get("workspace_path"),
        )
        desired_id = spec["id"]
        conn.execute("UPDATE tasks SET id=? WHERE id=?", (desired_id, task_id))
        conn.execute("UPDATE task_resource_claims SET task_id=? WHERE task_id=?", (desired_id, task_id))
        conn.execute("UPDATE task_events SET task_id=? WHERE task_id=?", (desired_id, task_id))
        task_id = desired_id
        started_at = spec.get("started_at", 100)
        expires_at = spec.get("expires_at", 200)
        cur = conn.execute(
            "INSERT INTO task_runs(task_id, status, claim_expires, started_at, ended_at) "
            "VALUES (?, 'running', ?, ?, ?)",
            (task_id, expires_at, started_at, spec.get("ended_at")),
        )
        conn.execute(
            "UPDATE tasks SET status='running', current_run_id=?, started_at=?, claim_expires=? "
            "WHERE id=?",
            (cur.lastrowid, started_at, expires_at, task_id),
        )
    conn.execute("DROP TABLE resource_leases")
    conn.close()


def test_migration_backfills_leases_for_active_current_run(tmp_path, monkeypatch):
    db = tmp_path / "active-migration.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _prepare_pre_resource_active_runs(db, [{
        "id": "active", "started_at": 123, "expires_at": 456,
        "workspace_kind": "worktree", "workspace_path": str(workspace),
        "resources": [{"resource": "deploy:app:staging", "mode": "shared"}],
    }])

    kb.init_db(db)
    conn = kb.connect(db)
    run_id = kb.get_task(conn, "active").current_run_id
    leases = kb.list_active_resource_leases(conn)
    assert {(row["resource"], row["mode"]) for row in leases} == {
        ("deploy:app:staging", "shared"),
        (f"worktree:{workspace.resolve()}", "exclusive"),
    }
    assert {row["run_id"] for row in leases} == {run_id}
    assert {row["acquired_at"] for row in leases} == {123}
    assert {row["expires_at"] for row in leases} == {456}
    acquired = [e for e in kb.list_events(conn, "active")
                if e.kind == "resource_acquired" and e.run_id == run_id]
    assert len(acquired) == 1 and acquired[0].payload["source"] == "migration"
    conn.close()


def test_migration_retains_multiple_conflicting_active_leases(tmp_path, monkeypatch):
    db = tmp_path / "conflicting-migration.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    specs = [
        {"id": task_id, "resources": [{"resource": "site:overlap.test", "mode": "exclusive"}]}
        for task_id in ("first", "second")
    ]
    _prepare_pre_resource_active_runs(db, specs)

    kb.init_db(db)
    conn = kb.connect(db)
    leases = kb.list_active_resource_leases(conn)
    assert {row["task_id"] for row in leases} == {"first", "second"}
    assert any(d["kind"] == "concurrent_resource_conflict"
               for d in kb.resource_integrity_diagnostics(conn))
    waiter = make(conn, "site:overlap.test")
    assert kb.claim_task(conn, waiter) is None
    conn.close()


def test_migration_active_lease_backfill_is_idempotent(tmp_path, monkeypatch):
    db = tmp_path / "idempotent-migration.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db))
    _prepare_pre_resource_active_runs(db, [{
        "id": "active", "resources": [{"resource": "site:idempotent.test", "mode": "exclusive"}],
    }])
    kb.init_db(db)
    conn = kb.connect(db)
    before_leases = [tuple(row) for row in conn.execute(
        "SELECT resource, mode, task_id, run_id, acquired_at, expires_at FROM resource_leases"
    )]
    before_events = conn.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id='active' AND kind='resource_acquired'"
    ).fetchone()[0]
    conn.close()

    kb.init_db(db)
    conn = kb.connect(db)
    after_leases = [tuple(row) for row in conn.execute(
        "SELECT resource, mode, task_id, run_id, acquired_at, expires_at FROM resource_leases"
    )]
    after_events = conn.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id='active' AND kind='resource_acquired'"
    ).fetchone()[0]
    assert after_leases == before_leases
    assert after_events == before_events == 1
    conn.close()


def test_created_event_and_inspection_are_auditable(conn):
    tid = make(conn, "deploy:app:production", "shared")
    event = kb.list_events(conn, tid)[0]
    assert event.payload["resources"][0]["mode"] == "shared"
    kb.claim_task(conn, tid)
    assert kb.list_active_resource_leases(conn)[0]["run_id"] == kb.get_task(conn, tid).current_run_id
    assert "resource_acquired" in [e.kind for e in kb.list_events(conn, tid)]


def test_pid_alive_stale_extension_updates_lease(conn, monkeypatch):
    tid = make(conn, "site:extend.test")
    task = kb.claim_task(conn, tid, ttl_seconds=1, claimer=kb._claimer_id())
    kb._set_worker_pid(conn, tid, 4242)
    conn.execute("UPDATE tasks SET claim_expires=1 WHERE id=?", (tid,))
    conn.execute("UPDATE task_runs SET claim_expires=1 WHERE id=?", (task.current_run_id,))
    conn.execute("UPDATE resource_leases SET expires_at=1 WHERE run_id=?", (task.current_run_id,)); conn.commit()
    monkeypatch.setattr(kb, "_pid_alive", lambda _pid: True)
    assert kb.release_stale_claims(conn) == 0
    task_exp = conn.execute("SELECT claim_expires FROM tasks WHERE id=?", (tid,)).fetchone()[0]
    lease_exp = conn.execute("SELECT expires_at FROM resource_leases WHERE run_id=?", (task.current_run_id,)).fetchone()[0]
    assert lease_exp == task_exp and lease_exp > int(time.time())


def test_wait_event_only_when_conflict_state_changes(conn):
    a, b = make(conn, "site:quiet.test"), make(conn, "site:quiet.test")
    kb.claim_task(conn, a)
    assert kb.claim_task(conn, b) is None
    assert kb.claim_task(conn, b) is None
    assert [e.kind for e in kb.list_events(conn, b)].count("resource_wait") == 1
    kb.complete_task(conn, a, summary="done")
    kb.claim_task(conn, b); kb.reclaim_task(conn, b)
    c = make(conn, "site:quiet.test"); kb.claim_task(conn, c)
    assert kb.claim_task(conn, b) is None
    assert [e.kind for e in kb.list_events(conn, b)].count("resource_wait") == 2


@pytest.mark.parametrize("bad", ["site:", "site:a::b", "site:a b", "site: a", "site:a ", "site:user@example", "site:a=b", "site:a\nb", "site:" + "x" * 129])
def test_non_path_resource_grammar_rejects_malformed(bad):
    with pytest.raises(ValueError):
        kb.normalize_resource_name(bad)


def test_path_resource_allows_valid_spaces_and_at(tmp_path):
    path = tmp_path / "repo @ work"
    assert kb.normalize_resource_name(f"repo:{path}").startswith("repo:/")


def test_mutable_dir_infers_git_repo_root(tmp_path, conn):
    repo = tmp_path / "repo"; repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    sub = repo / "src"; sub.mkdir()
    tid = make(conn, workspace_kind="dir", workspace_path=str(sub))
    assert kb.list_task_resources(conn, tid) == [{"resource": f"repo:{repo.resolve()}", "mode": "exclusive", "source": "inferred"}]


def test_mutable_dir_inference_overrides_identical_shared_claim_only(tmp_path, conn):
    repo = tmp_path / "repo"; repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    sub = repo / "src"; sub.mkdir()
    tid = kb.create_task(
        conn,
        title="task",
        assignee="default",
        workspace_kind="dir",
        workspace_path=str(sub),
        resources=[
            {"resource": f"repo:{repo / '.'}", "mode": "shared"},
            {"resource": "deploy:app:staging", "mode": "shared"},
        ],
    )
    assert kb.list_task_resources(conn, tid) == [
        {"resource": "deploy:app:staging", "mode": "shared", "source": "explicit"},
        {"resource": f"repo:{repo.resolve()}", "mode": "exclusive", "source": "inferred"},
    ]


def test_worktree_inference_overrides_identical_read_claim(tmp_path, conn):
    worktree = tmp_path / "tree"; worktree.mkdir()
    tid = kb.create_task(
        conn,
        title="task",
        assignee="default",
        workspace_kind="worktree",
        workspace_path=str(worktree),
        resources=[{"resource": f"worktree:{worktree}", "mode": "read"}],
    )
    assert kb.list_task_resources(conn, tid) == [
        {
            "resource": f"worktree:{worktree.resolve()}",
            "mode": "exclusive",
            "source": "inferred",
        }
    ]


def test_project_infers_unique_worktree_resource(tmp_path, conn, monkeypatch):
    repo = tmp_path / "project"; repo.mkdir()
    project = SimpleNamespace(id="p_1", primary_path=str(repo), slug="proj")
    @contextmanager
    def fake_connect():
        yield object()
    monkeypatch.setattr("hermes_cli.projects_db.connect_closing", fake_connect)
    monkeypatch.setattr("hermes_cli.projects_db.get_project", lambda *_: project)
    monkeypatch.setattr("hermes_cli.projects_db.branch_name_for", lambda *_a, **_k: "proj/task")
    tid = make(conn, project_id="p_1")
    task = kb.get_task(conn, tid)
    assert task.workspace_kind == "worktree"
    assert kb.list_task_resources(conn, tid)[0]["resource"] == f"worktree:{repo.resolve()}/.worktrees/{tid}"


def test_project_worktree_id_collision_rederives_candidate_state(tmp_path, conn, monkeypatch):
    failed_id = kb.create_task(conn, title="occupies first id")
    successful_id = "task-success-project"
    ids = iter((failed_id, successful_id))
    monkeypatch.setattr(kb, "_new_task_id", lambda: next(ids))

    repo = tmp_path / "project"; repo.mkdir()
    project = SimpleNamespace(id="p_1", primary_path=str(repo), slug="proj")
    @contextmanager
    def fake_connect():
        yield object()
    monkeypatch.setattr("hermes_cli.projects_db.connect_closing", fake_connect)
    monkeypatch.setattr("hermes_cli.projects_db.get_project", lambda *_: project)
    monkeypatch.setattr(
        "hermes_cli.projects_db.branch_name_for",
        lambda _project, task_id, **_kwargs: f"proj/{task_id}",
    )

    tid = kb.create_task(
        conn,
        title="collision",
        project_id=project.id,
        resources=[{"resource": "deploy:app:test", "mode": "shared"}],
    )
    task = kb.get_task(conn, tid)
    resources = kb.list_task_resources(conn, tid)
    created = kb.list_events(conn, tid)[0]

    assert tid == successful_id
    assert task.workspace_path == str(repo / ".worktrees" / successful_id)
    assert task.branch_name == f"proj/{successful_id}"
    assert {claim["resource"] for claim in resources} == {
        "deploy:app:test",
        f"worktree:{repo.resolve()}/.worktrees/{successful_id}",
    }
    assert failed_id not in json.dumps(created.payload)
    assert failed_id not in task.workspace_path
    assert failed_id not in task.branch_name


def test_repo_root_worktree_id_collision_rederives_candidate_state(tmp_path, conn, monkeypatch):
    failed_id = kb.create_task(conn, title="occupies first id")
    successful_id = "task-success-root"
    ids = iter((failed_id, successful_id))
    monkeypatch.setattr(kb, "_new_task_id", lambda: next(ids))

    repo = tmp_path / "repo"; repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    tid = kb.create_task(
        conn,
        title="collision",
        workspace_kind="worktree",
        workspace_path=str(repo),
        resources=[{"resource": "deploy:app:test", "mode": "shared"}],
    )
    task = kb.get_task(conn, tid)
    resources = kb.list_task_resources(conn, tid)
    created = kb.list_events(conn, tid)[0]

    assert tid == successful_id
    assert task.workspace_path == str(repo / ".worktrees" / successful_id)
    assert task.branch_name is None
    assert {claim["resource"] for claim in resources} == {
        "deploy:app:test",
        f"worktree:{repo.resolve()}/.worktrees/{successful_id}",
    }
    assert failed_id not in json.dumps(created.payload)
    assert failed_id not in task.workspace_path
    assert all(failed_id not in claim["resource"] for claim in resources)


def test_repo_root_worktrees_infer_distinct_final_targets_and_run_in_parallel(tmp_path, conn):
    repo = tmp_path / "repo"; repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    first = make(conn, workspace_kind="worktree", workspace_path=str(repo))
    second = make(conn, workspace_kind="worktree", workspace_path=str(repo))
    first_path = repo / ".worktrees" / first
    second_path = repo / ".worktrees" / second
    assert kb.get_task(conn, first).workspace_path == str(first_path)
    assert kb.get_task(conn, second).workspace_path == str(second_path)
    assert kb.list_task_resources(conn, first)[0]["resource"] == f"worktree:{first_path}"
    assert kb.list_task_resources(conn, second)[0]["resource"] == f"worktree:{second_path}"
    assert kb.claim_task(conn, first)
    assert kb.claim_task(conn, second)


def test_workspace_path_persistence_moves_active_inferred_claim_and_lease(tmp_path, conn):
    old = tmp_path / "old"; new = tmp_path / "new"
    old.mkdir(); new.mkdir()
    tid = make(
        conn, resource="deploy:app:staging", mode="shared",
        workspace_kind="worktree", workspace_path=str(old),
    )
    claimed = kb.claim_task(conn, tid)
    kb.set_workspace_path(conn, tid, new)
    resources = kb.list_task_resources(conn, tid)
    assert {r["resource"] for r in resources} == {
        "deploy:app:staging", f"worktree:{new.resolve()}",
    }
    leases = kb.list_active_resource_leases(conn)
    assert {(r["resource"], r["run_id"]) for r in leases} == {
        ("deploy:app:staging", claimed.current_run_id),
        (f"worktree:{new.resolve()}", claimed.current_run_id),
    }
    assert not any(r["resource"] == f"worktree:{old.resolve()}" for r in leases)

    # A retry sees only the final persisted target and its matching claim.
    assert kb.reclaim_task(conn, tid)
    retried = kb.claim_task(conn, tid)
    assert retried and retried.workspace_path == str(new)
    assert {r["resource"] for r in kb.list_active_resource_leases(conn)} == {
        "deploy:app:staging", f"worktree:{new.resolve()}",
    }


def test_active_workspace_lease_move_conflict_rolls_back_without_a_gap(tmp_path, conn):
    old = tmp_path / "old"; target = tmp_path / "target"
    old.mkdir(); target.mkdir()
    holder = make(conn, workspace_kind="worktree", workspace_path=str(target))
    moving = make(conn, workspace_kind="worktree", workspace_path=str(old))
    assert kb.claim_task(conn, holder)
    moving_run = kb.claim_task(conn, moving)

    with pytest.raises(RuntimeError, match="resource is leased"):
        kb.set_workspace_path(conn, moving, target)

    assert kb.get_task(conn, moving).workspace_path == str(old)
    assert {r["resource"] for r in kb.list_task_resources(conn, moving)} == {
        f"worktree:{old.resolve()}"
    }
    assert conn.execute(
        "SELECT 1 FROM resource_leases WHERE task_id=? AND run_id=? AND resource=?",
        (moving, moving_run.current_run_id, f"worktree:{old.resolve()}"),
    ).fetchone()
    assert not conn.execute(
        "SELECT 1 FROM resource_leases WHERE task_id=? AND run_id=? AND resource=?",
        (moving, moving_run.current_run_id, f"worktree:{target.resolve()}"),
    ).fetchone()


@pytest.mark.parametrize("source_status,claim_fn", [
    ("ready", kb.claim_task),
    ("review", kb.claim_review_task),
])
def test_workspace_setup_abort_restores_source_and_releases_only_new_run(
    tmp_path, conn, source_status, claim_fn,
):
    held_path = tmp_path / "held"
    moving_path = tmp_path / "moving"
    held_path.mkdir(); moving_path.mkdir()
    holder = make(conn, workspace_kind="worktree", workspace_path=str(held_path))
    moving = make(conn, workspace_kind="worktree", workspace_path=str(moving_path))
    held_run = kb.claim_task(conn, holder)
    assert held_run
    if source_status == "review":
        conn.execute("UPDATE tasks SET status='review' WHERE id=?", (moving,))
    claimed = claim_fn(conn, moving)
    assert claimed and claimed.current_run_id and claimed.claim_lock

    with pytest.raises(kb.WorkspaceResourceConflict):
        kb.set_workspace_path(conn, moving, held_path)
    assert kb.abort_claim_setup(
        conn,
        moving,
        run_id=claimed.current_run_id,
        claim_lock=claimed.claim_lock,
        source_status=source_status,
        reason="manual_claim_workspace_resource_conflict",
    )

    task = kb.get_task(conn, moving)
    assert task.status == source_status
    assert task.current_run_id is None
    assert task.claim_lock is None
    assert not any(r["task_id"] == moving for r in kb.list_active_resource_leases(conn))
    holder_leases = [r for r in kb.list_active_resource_leases(conn) if r["task_id"] == holder]
    assert len(holder_leases) == 1
    assert holder_leases[0]["run_id"] == held_run.current_run_id
    run = conn.execute("SELECT * FROM task_runs WHERE id=?", (claimed.current_run_id,)).fetchone()
    assert run["status"] == "reclaimed"
    assert run["ended_at"] is not None
    assert run["error"] == "manual_claim_workspace_resource_conflict"
    event = kb.list_events(conn, moving)[-1]
    assert event.kind == "claim_setup_failed"
    assert event.payload == {
        "reason": "manual_claim_workspace_resource_conflict",
        "source_status": source_status,
    }


def test_workspace_setup_abort_does_not_touch_different_run(conn):
    tid = make(conn)
    claimed = kb.claim_task(conn, tid)
    assert claimed and claimed.current_run_id and claimed.claim_lock

    assert not kb.abort_claim_setup(
        conn,
        tid,
        run_id=claimed.current_run_id + 1,
        claim_lock=claimed.claim_lock,
        source_status="ready",
        reason="manual_claim_workspace_resolution_failed",
    )
    task = kb.get_task(conn, tid)
    assert task.status == "running"
    assert task.current_run_id == claimed.current_run_id
    assert task.claim_lock == claimed.claim_lock


@pytest.mark.parametrize("status,claim_fn", [
    ("ready", kb.claim_task),
    ("review", kb.claim_review_task),
])
@pytest.mark.parametrize("corruption", ["missing", "shared"])
def test_mutable_workspace_claims_fail_closed_and_are_audited(
    tmp_path, conn, status, claim_fn, corruption,
):
    workspace = tmp_path / f"{status}-{corruption}"; workspace.mkdir()
    tid = make(conn, workspace_kind="worktree", workspace_path=str(workspace))
    resource = f"worktree:{workspace.resolve()}"
    if status == "review":
        conn.execute("UPDATE tasks SET status='review' WHERE id=?", (tid,))
    if corruption == "missing":
        conn.execute(
            "DELETE FROM task_resource_claims WHERE task_id=? AND resource=?", (tid, resource)
        )
    else:
        conn.execute(
            "UPDATE task_resource_claims SET mode='shared' WHERE task_id=? AND resource=?",
            (tid, resource),
        )
    conn.commit()

    assert claim_fn(conn, tid) is None
    task = kb.get_task(conn, tid)
    assert task.status == status and task.claim_lock is None
    rejected = [e for e in kb.list_events(conn, tid) if e.kind == "claim_rejected"]
    assert rejected[-1].payload["reason"] == "invalid_workspace_resource"
    assert "missing its inferred exclusive" in rejected[-1].payload["detail"]


@pytest.mark.parametrize("source_status", ["ready", "review"])
def test_dispatch_invalid_workspace_claim_uses_failure_budget_without_run_or_lease(
    tmp_path, conn, monkeypatch, source_status,
):
    from hermes_cli import profiles

    monkeypatch.setattr(profiles, "profile_exists", lambda _name: True)
    workspace = tmp_path / source_status
    workspace.mkdir()
    tid = make(conn, workspace_kind="worktree", workspace_path=str(workspace))
    conn.execute("DELETE FROM task_resource_claims WHERE task_id=?", (tid,))
    if source_status == "review":
        conn.execute("UPDATE tasks SET status='review' WHERE id=?", (tid,))
    conn.commit()

    first = kb.dispatch_once(conn, failure_limit=2)
    task = kb.get_task(conn, tid)
    assert task.status == source_status
    assert task.consecutive_failures == 1
    assert task.last_failure_error == "workspace: invalid workspace resource"
    assert first.auto_blocked == []
    assert conn.execute(
        "SELECT COUNT(*) FROM task_runs WHERE task_id=?", (tid,)
    ).fetchone()[0] == 0
    assert not conn.execute(
        "SELECT 1 FROM resource_leases WHERE task_id=?", (tid,)
    ).fetchone()
    rejected = [e for e in kb.list_events(conn, tid) if e.kind == "claim_rejected"]
    assert rejected[-1].payload == {
        "reason": "invalid_workspace_resource",
        "source_status": source_status,
        "failures": 1,
    }

    second = kb.dispatch_once(conn, failure_limit=2)
    task = kb.get_task(conn, tid)
    assert second.auto_blocked == [tid]
    assert task.status == "blocked"
    assert task.consecutive_failures == 2
    assert conn.execute(
        "SELECT COUNT(*) FROM task_runs WHERE task_id=?", (tid,)
    ).fetchone()[0] == 0
    gave_up = [e for e in kb.list_events(conn, tid) if e.kind == "gave_up"]
    assert gave_up[-1].payload["reason"] == "invalid_workspace_resource"
    assert gave_up[-1].payload["source_status"] == source_status


def test_dispatch_resource_contention_does_not_consume_failure_budget(
    conn, monkeypatch,
):
    from hermes_cli import profiles

    monkeypatch.setattr(profiles, "profile_exists", lambda _name: True)
    holder = make(conn, "site:busy.test")
    waiter = make(conn, "site:busy.test")
    assert kb.claim_task(conn, holder)

    result = kb.dispatch_once(conn, failure_limit=1)
    task = kb.get_task(conn, waiter)
    assert task.status == "ready"
    assert task.consecutive_failures == 0
    assert result.auto_blocked == []
    assert [entry["task_id"] for entry in result.resource_waiters] == [waiter]


def test_resource_locks_are_board_scoped_limitation(tmp_path, monkeypatch):
    db1, db2 = tmp_path / "one.db", tmp_path / "two.db"
    kb.init_db(db1); kb.init_db(db2)
    c1, c2 = kb.connect(db1), kb.connect(db2)
    try:
        a, b = make(c1, "site:cross-board.test"), make(c2, "site:cross-board.test")
        assert kb.claim_task(c1, a) and kb.claim_task(c2, b)
    finally:
        c1.close(); c2.close()


def test_recovery_removes_terminal_lease_emits_event_and_waiter_claims(conn):
    holder, waiter = make(conn, "site:recover.test"), make(conn, "site:recover.test")
    held = kb.claim_task(conn, holder)
    conn.execute("UPDATE tasks SET status='done' WHERE id=?", (holder,))
    conn.execute("UPDATE task_runs SET ended_at=2, status='done' WHERE id=?", (held.current_run_id,))
    conn.commit()
    assert kb.claim_task(conn, waiter) is not None
    assert not conn.execute("SELECT 1 FROM resource_leases WHERE task_id=?", (holder,)).fetchone()
    recovered = [e for e in kb.list_events(conn, holder) if e.kind == "resource_lease_recovered"]
    assert len(recovered) == 1 and recovered[0].run_id == held.current_run_id


def test_recovery_never_removes_expired_lease_for_active_current_run(conn):
    tid = make(conn, "site:active-expired.test")
    task = kb.claim_task(conn, tid)
    conn.execute("UPDATE resource_leases SET expires_at=1 WHERE run_id=?", (task.current_run_id,))
    conn.commit()
    assert kb.recover_stale_resource_leases(conn) == 0
    assert conn.execute("SELECT 1 FROM resource_leases WHERE run_id=?", (task.current_run_id,)).fetchone()
    assert "resource_lease_recovered" not in [e.kind for e in kb.list_events(conn, tid)]


def test_stale_self_prior_run_lease_is_recovered_before_new_claim(conn):
    tid = make(conn, "site:self-prior.test")
    old = kb.claim_task(conn, tid)
    conn.execute(
        "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL, worker_pid=NULL, current_run_id=NULL WHERE id=?",
        (tid,),
    )
    conn.commit()
    new = kb.claim_task(conn, tid)
    assert new is not None and new.current_run_id != old.current_run_id
    leases = conn.execute("SELECT run_id FROM resource_leases WHERE task_id=?", (tid,)).fetchall()
    assert [r["run_id"] for r in leases] == [new.current_run_id]
    assert any(e.kind == "resource_lease_recovered" and e.run_id == old.current_run_id for e in kb.list_events(conn, tid))


def test_slash_help_lists_resources_command():
    from hermes_cli import kanban
    assert "`resources`" in kanban.run_slash("help")


def test_cli_repeatable_resource_flags_and_json_show(conn, capsys):
    from hermes_cli import kanban
    output = kanban.run_slash("create cli-task --assignee default --resource site:cli.test --shared-resource deploy:app:staging")
    tid = output.split()[1]
    claims = kb.list_task_resources(conn, tid)
    assert {(c["resource"], c["mode"]) for c in claims} == {
        ("site:cli.test", "exclusive"), ("deploy:app:staging", "shared")
    }


def test_tool_create_and_show_resource_fields(conn):
    from tools import kanban_tools
    created = json.loads(kanban_tools._handle_create({
        "title": "tool-task", "assignee": "default",
        "resources": [{"resource": "account:google-ads:acct-42", "mode": "read"}],
    }))
    assert created["task_id"]
    shown = json.loads(kanban_tools._handle_show({"task_id": created["task_id"]}))
    assert shown["task"]["resources"][0]["mode"] == "shared"
    assert shown["task"]["resource_wait_reason"] is None
