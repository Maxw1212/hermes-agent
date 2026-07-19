from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

from gateway.kanban_watchers import GatewayKanbanWatchersMixin
from hermes_cli import kanban_closure as closure
from hermes_cli import kanban_db as kb


class RecordingAdapter:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict]] = []
        self.documents: list[str] = []

    async def send(self, chat_id: str, text: str, metadata=None):
        self.sent.append((chat_id, text, dict(metadata or {})))


class RecoveryGateway(GatewayKanbanWatchersMixin):
    def __init__(self, adapter: RecordingAdapter) -> None:
        self.adapter = adapter
        self.artifact_delivery_calls = 0

    def _authorization_adapter(self, platform, profile=None):
        return self.adapter

    async def _deliver_kanban_artifacts(self, **kwargs):
        self.artifact_delivery_calls += 1
        self.adapter.documents.extend(kwargs["event_payload"].get("artifacts") or [])


def _create_graph(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    monkeypatch.setenv("HERMES_KANBAN_BOARD", "default")
    kb.init_db()
    conn = kb.connect()
    origin = {
        "platform": "telegram",
        "chat_id": "exact-chat-42",
        "thread_id": "exact-thread-7",
        "user_id": "max",
        "notifier_profile": "platform-dev",
    }
    root = kb.create_task(
        conn,
        title="front door",
        assignee="platform-dev",
        delivery_origin=origin,
        delivery_required=True,
        delivery_mode="inline",
    )
    verifier = kb.create_task(
        conn,
        title="verify consolidated artifact",
        assignee="reviewer",
        parents=[root],
    )
    synthesizer = kb.create_task(
        conn,
        title="final synthesis",
        assignee="platform-dev",
        parents=[verifier],
        delivery_owner=True,
    )
    return conn, root, verifier, synthesizer


def test_unreadable_board_recovers_exactly_one_inline_result_without_child_attachment(
    tmp_path, monkeypatch
):
    conn, root, verifier, synthesizer = _create_graph(tmp_path, monkeypatch)
    artifact = tmp_path / "consolidated-audit.md"
    artifact.write_text("# Verified Red Letter OS audit\n\nAll required checks passed.\n")
    closure.record_task_result(
        verifier,
        summary="Verifier completed the consolidated audit.",
        artifacts=[str(artifact)],
        metadata={"outcome": "PASS"},
    )
    closure.mark_task_verified(verifier, event_id=99)
    manifest = closure.manifest_for_task(verifier)
    assert manifest is not None
    assert manifest["delivery"]["owner_task_id"] == synthesizer
    assert manifest["delivery"]["due_at"] - manifest["delivery"]["result_ready_at"] == 300

    # Incident boundary: artifact and external checkpoint exist, then SQLite
    # becomes unreadable before the normal synthesizer/notifier can run.
    conn.close()
    db_path = tmp_path / "kanban.db"
    for suffix in ("-wal", "-shm"):
        Path(str(db_path) + suffix).unlink(missing_ok=True)
    db_path.write_bytes(b"this is deliberately not a sqlite database\n")
    with sqlite3.connect(str(db_path)) as broken:
        try:
            broken.execute("PRAGMA quick_check").fetchone()
        except sqlite3.DatabaseError:
            pass
        else:
            raise AssertionError("test board did not become unreadable")

    # Child completion can never claim terminal delivery. The front-door owner
    # claims the verifier artifact only because the board is unreadable.
    assert closure.claim_delivery_for_task(verifier, board_unhealthy=True) is None
    claim = closure.claim_delivery_for_task(synthesizer, board_unhealthy=True)
    assert claim is not None
    assert claim["source_task_id"] == verifier
    assert claim["destination"] == {
        "platform": "telegram",
        "chat_id": "exact-chat-42",
        "thread_id": "exact-thread-7",
        "user_id": "max",
        "notifier_profile": "platform-dev",
    }
    assert claim["mode"] == "inline"

    adapter = RecordingAdapter()
    gateway = RecoveryGateway(adapter)
    asyncio.run(gateway._kanban_closure_send(claim))
    assert closure.acknowledge_delivery(
        claim["graph_id"], claim["claim_token"], delivered=True
    )

    # Exactly one result reaches the exact route, contains the artifact inline,
    # and no child/native attachment path is invoked. Ack makes retries no-op.
    assert len(adapter.sent) == 1
    chat_id, text, metadata = adapter.sent[0]
    assert chat_id == "exact-chat-42"
    assert metadata == {"thread_id": "exact-thread-7"}
    assert "Verified Red Letter OS audit" in text
    assert "All required checks passed" in text
    assert gateway.artifact_delivery_calls == 0
    assert adapter.documents == []
    assert closure.claim_delivery_for_task(synthesizer, board_unhealthy=True) is None
    final_manifest = closure.load_manifest(claim["graph_id"])
    assert final_manifest["delivery"]["acknowledgement"]["state"] == "delivered"


def test_delivery_contracts_are_explicit_and_inline_never_uploads(tmp_path, monkeypatch):
    conn, _, _, owner = _create_graph(tmp_path, monkeypatch)
    artifact = tmp_path / "result.md"
    artifact.write_text("inline body")
    closure.record_task_result(
        owner,
        summary="summary",
        artifacts=[str(artifact)],
        metadata={"outcome": "PASS", "artifact_links": ["https://example.invalid/result"]},
    )
    closure.mark_task_verified(owner, event_id=100)
    claim = closure.claim_delivery_for_task(owner)
    assert claim and claim["mode"] == "inline"
    adapter = RecordingAdapter()
    gateway = RecoveryGateway(adapter)
    asyncio.run(gateway._kanban_closure_send(claim))
    assert gateway.artifact_delivery_calls == 0
    conn.close()


def test_manifest_is_atomic_private_and_contains_required_contract(tmp_path, monkeypatch):
    conn, root, verifier, owner = _create_graph(tmp_path, monkeypatch)
    value = closure.manifest_for_task(owner)
    assert value is not None
    path = tmp_path / "kanban" / "closure-manifests" / "graphs" / f"{value['graph_id']}.json"
    assert path.stat().st_mode & 0o777 == 0o600
    on_disk = json.loads(path.read_text())
    assert on_disk["root_task_id"] == root
    assert set(on_disk["task_ids"]) == {root, verifier, owner}
    assert on_disk["delivery"]["owner"] == "front-door"
    assert on_disk["delivery"]["acknowledgement"]["state"] == "pending"
    assert on_disk["destination"]["chat_id"] == "exact-chat-42"
    conn.close()


def test_manifest_checkpoint_failure_rolls_back_db_completion(
    tmp_path, monkeypatch,
):
    conn, root, _verifier, _owner = _create_graph(tmp_path, monkeypatch)

    def _fail_checkpoint(*_args, **_kwargs):
        raise OSError("simulated manifest disk failure")

    monkeypatch.setattr(closure, "record_task_result", _fail_checkpoint)
    try:
        kb.complete_task(conn, root, summary="must not commit")
    except RuntimeError as exc:
        assert "durable closure checkpoint failed" in str(exc)
    else:
        raise AssertionError("manifest failure must reject terminal DB completion")
    task = kb.get_task(conn, root)
    assert task is not None and task.status == "ready"
    assert not any(
        event.kind == "completed" for event in kb.list_events(conn, task_id=root)
    )
    conn.close()


def test_all_delivery_contract_renderers_are_explicit(tmp_path):
    artifact = tmp_path / "final.md"
    artifact.write_text("full inline body", encoding="utf-8")
    base = {
        "graph_id": "g_contract",
        "destination": {"platform": "telegram", "chat_id": "42"},
        "summary": "short summary",
        "artifacts": [str(artifact)],
        "artifact_links": ["https://example.test/final"],
    }

    inline = json.loads(json.dumps(base))
    inline["mode"] = "inline"
    assert "full inline body" in closure.render_delivery(inline)[0]

    attachment = json.loads(json.dumps(base))
    attachment["mode"] = "attachment"
    text, paths = closure.render_delivery(attachment)
    assert "short summary" in text
    assert paths == [str(artifact)]

    both = json.loads(json.dumps(base))
    both["mode"] = "inline_and_attachment"
    text, paths = closure.render_delivery(both)
    assert "full inline body" in text
    assert paths == [str(artifact)]

    linked = json.loads(json.dumps(base))
    linked["mode"] = "summary_with_link"
    text, paths = closure.render_delivery(linked)
    assert "https://example.test/final" in text
    assert paths == []


def test_direct_specialist_failover_is_single_claim_and_becomes_deliverable(
    tmp_path, monkeypatch,
):
    conn, root_id, _verifier, _owner = _create_graph(tmp_path, monkeypatch)
    manifest = closure.manifest_for_task(root_id)
    assert manifest is not None

    first = closure.claim_direct_failover(manifest["graph_id"])
    assert first is not None
    assert closure.claim_direct_failover(manifest["graph_id"]) is None
    closure.finish_direct_failover(
        manifest["graph_id"],
        output="bounded specialist recovered the final result",
        error=None,
    )

    claim = closure.claim_delivery_for_task(
        manifest["delivery"]["owner_task_id"], board_unhealthy=True,
    )
    assert claim is not None
    assert claim["source_task_id"] == manifest["delivery"]["owner_task_id"]
    assert claim["destination"] == {
        "platform": "telegram",
        "chat_id": "exact-chat-42",
        "thread_id": "exact-thread-7",
        "user_id": "max",
        "notifier_profile": "platform-dev",
    }
    conn.close()


def test_healthy_board_waits_for_control_event_and_renders_exact_action(
    tmp_path, monkeypatch,
):
    conn, _root, _verifier, owner = _create_graph(tmp_path, monkeypatch)
    action = "Approve a remediated candidate build before any production redeploy."
    closure.record_task_result(
        owner,
        summary="REVISE: production acceptance rejected the candidate and rolled back.",
        artifacts=[],
        metadata={
            "outcome": "REVISE",
            "acceptance_decision": "REJECT_AND_ROLLBACK",
            "action_required": action,
        },
    )
    closure.mark_task_verified(owner)
    assert closure.claim_delivery_for_task(owner, board_unhealthy=False) is None

    closure.mark_task_verified(owner, event_id=321)
    claim = closure.claim_delivery_for_task(owner, board_unhealthy=False)
    assert claim is not None and claim["event_id"] == 321
    text, _ = closure.render_delivery(claim)
    assert text.startswith("🚨 ACTION REQUIRED\n• " + action)
    assert "REVISE:" in text
    conn.close()


def test_platform_confirmation_is_mirrored_once_to_board_event(
    tmp_path, monkeypatch,
):
    conn, _root, _verifier, owner = _create_graph(tmp_path, monkeypatch)
    closure.record_task_result(
        owner, summary="verified final result", artifacts=[],
        metadata={"outcome": "PASS"},
    )
    closure.mark_task_verified(owner, event_id=444)
    claim = closure.claim_delivery_for_task(owner)
    assert claim is not None
    assert closure.acknowledge_delivery(
        claim["graph_id"], claim["claim_token"], delivered=True,
    )
    pending = closure.pending_board_acknowledgements()
    assert [item["graph_id"] for item in pending] == [claim["graph_id"]]

    gateway = RecoveryGateway(RecordingAdapter())
    assert gateway._kanban_record_closure_delivery(pending[0])
    assert gateway._kanban_record_closure_delivery(pending[0])
    assert closure.acknowledge_board_event(claim["graph_id"], event_id=444)

    delivered = [
        event for event in kb.list_events(conn, task_id=owner)
        if event.kind == "notification_delivered"
    ]
    assert len(delivered) == 1
    assert delivered[0].payload["event_id"] == 444
    assert delivered[0].payload["thread_id"] == "exact-thread-7"
    assert closure.pending_board_acknowledgements() == []
    conn.close()
