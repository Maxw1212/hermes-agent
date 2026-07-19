import asyncio
from pathlib import Path


from gateway.config import Platform
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb


class RecordingAdapter:
    def __init__(self):
        self.sent = []
        self.handled = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text, "metadata": metadata or {}})

    async def handle_message(self, event):
        self.handled.append(event)


class DisconnectedAdapters(dict):
    """Expose a platform during collection, then simulate disconnect on get()."""

    def get(self, key, default=None):
        return None


async def _run_one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def _make_runner(adapter):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    return runner


def _create_completed_subscription(summary="done once"):
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn, title="notify once", assignee="worker",
            session_id="origin-session",
        )
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        kb.complete_task(conn, tid, summary=summary)
        control = kb.terminal_control_tick(conn)
        assert control.completed == [tid]
        assert conn.execute(
            "SELECT 1 FROM task_events WHERE task_id=? AND kind='control_complete'",
            (tid,),
        ).fetchone()
        return tid
    finally:
        conn.close()


def _unseen_terminal_events(tid):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            kinds=["control_complete", "control_needs_max"],
        )
        return events
    finally:
        conn.close()


def test_kanban_notifier_dedupes_board_slugs_pointing_to_same_db(tmp_path, monkeypatch):
    db_path = tmp_path / "shared-kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    kb.write_board_metadata("alias-a", name="Alias A")
    kb.write_board_metadata("alias-b", name="Alias B")

    tid = _create_completed_subscription()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    assert adapter.sent[0]["text"].startswith("✅ COMPLETE")
    assert "WHAT WAS COMPLETED" in adapter.sent[0]["text"]
    assert "NEXT STEPS / ACTION REQUIRED" in adapter.sent[0]["text"]
    assert tid not in adapter.sent[0]["text"]
    assert adapter.handled == []


def test_kanban_notifier_claim_prevents_second_watcher_send(tmp_path, monkeypatch):
    db_path = tmp_path / "single-owner.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    tid = _create_completed_subscription()

    adapter1 = RecordingAdapter()
    adapter2 = RecordingAdapter()

    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter1)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter2)))

    assert len(adapter1.sent) == 1
    assert adapter2.sent == []
    assert adapter1.handled == []
    assert adapter2.handled == []


def test_generation_progress_then_failure_delivers_exactly_once_and_unsubscribes(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "generation-notify.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="generation verifier", assignee="worker")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="839",
        )
        kb._append_event(
            conn,
            tid,
            "generation_in_progress",
            {"transaction_id": "g_0123456789abcdef"},
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    assert [item["text"].splitlines()[0] for item in adapter.sent] == ["IN PROGRESS"]
    conn = kb.connect()
    try:
        assert len(kb.list_notify_subs(conn, tid)) == 1
        kb._append_event(
            conn,
            tid,
            "generation_failed",
            {"transaction_id": "g_0123456789abcdef"},
        )
    finally:
        conn.close()

    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    assert [item["text"].splitlines()[0] for item in adapter.sent] == [
        "IN PROGRESS",
        "FAILED",
    ]
    conn = kb.connect()
    try:
        assert kb.list_notify_subs(conn, tid) == []
    finally:
        conn.close()


def test_kanban_notifier_rewinds_claim_if_adapter_disconnects(tmp_path, monkeypatch):
    db_path = tmp_path / "adapter-disconnect.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = DisconnectedAdapters({Platform.TELEGRAM: RecordingAdapter()})
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["control_complete"]


def test_kanban_db_path_is_test_isolated_from_real_home():
    hermes_home = Path(kb.kanban_home())
    production_db = Path.home() / ".hermes" / "kanban.db"
    assert kb.kanban_db_path().resolve() != production_db.resolve()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="x", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
    finally:
        conn.close()

    assert kb.kanban_db_path().resolve().is_relative_to(hermes_home.resolve())
    assert kb.kanban_db_path().resolve() != production_db.resolve()


def test_protocol_violation_is_silent_until_one_needs_max_decision(tmp_path, monkeypatch):
    """Raw closure failures are silent; the final control decision dedupes."""
    db_path = tmp_path / "protocol-notify.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="closure failure",
            assignee="worker",
            delivery_required=True,
            delivery_origin={
                "platform": "telegram",
                "chat_id": "-100-test",
                "thread_id": "1102",
            },
        )
        kb._append_event(conn, tid, kind="protocol_violation")
        kb._append_event(conn, tid, kind="gave_up")
        kb._append_event(
            conn, tid, kind="control_needs_max",
            payload={"reason": "ambiguous acceptance after bounded remediation"},
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert adapter.sent[0]["text"].startswith("⛔ BLOCKED")
    assert tid not in adapter.sent[0]["text"]
    assert "ACTION REQUIRED" in adapter.sent[0]["text"]
    assert adapter.sent[0]["chat_id"] == "-100-test"
    assert adapter.sent[0]["metadata"] == {"thread_id": "1102"}


def test_needs_max_uses_only_persisted_exact_origin(tmp_path, monkeypatch):
    db_path = tmp_path / "exact-only.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="exact only",
            assignee="worker",
            delivery_required=True,
            delivery_origin={
                "platform": "telegram",
                "chat_id": "exact-chat",
                "thread_id": "839",
            },
        )
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="home-fallback",
            thread_id="",
        )
        kb._append_event(
            conn,
            tid,
            kind="control_needs_max",
            payload={"reason": "approval required"},
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert [item["chat_id"] for item in adapter.sent] == ["exact-chat"]
    assert adapter.sent[0]["metadata"] == {"thread_id": "839"}


class FailingAdapter:
    """Adapter whose send() always raises, simulating a transient send error."""

    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        raise RuntimeError("simulated send failure")


class FailOnceAdapter(RecordingAdapter):
    async def send(self, chat_id, text, metadata=None):
        if not self.sent:
            self.sent.append({"failed": True})
            raise RuntimeError("simulated first-attempt failure")
        await super().send(chat_id, text, metadata=metadata)


def test_exact_telegram_topic_failure_retries_once_and_acks_once(tmp_path, monkeypatch):
    """Disposable parent→child acceptance for the incident's exact topic.

    The child models an agent-created continuation.  This one path proves the
    inherited destination, retryable adapter failure, single successful send,
    post-success acknowledgement, and absence of the old synthetic-wake
    duplicate. The external fallback is verified independently because it is a
    host-owned watchdog outside this repository.
    """
    db_path = tmp_path / "exact-topic.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        parent = kb.create_task(
            conn,
            title="exact-origin parent",
            assignee="worker",
            delivery_required=True,
            delivery_origin={
                "platform": "telegram",
                "chat_id": "1899553625",
                "thread_id": "839",
                "notifier_profile": None,
            },
        )
        tid = kb.create_task(
            conn,
            title="agent-created continuation",
            assignee="worker",
            parents=[parent],
        )
        child = kb.get_task(conn, tid)
        assert child is not None
        assert child.delivery_required is True
        assert child.delivery_platform == "telegram"
        assert child.delivery_chat_id == "1899553625"
        assert child.delivery_thread_id == "839"
        # Complete the dependency without emitting a terminal-control decision
        # for it; this acceptance is scoped to the inherited child delivery.
        conn.execute("UPDATE tasks SET status='done' WHERE id=?", (parent,))
        kb.recompute_ready(conn)
        kb.complete_task(conn, tid, summary="verified synthesis")
        result = kb.terminal_control_tick(conn)
        assert result.completed == [tid]
        source_event = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND kind='control_complete'",
            (tid,),
        ).fetchone()["id"]
    finally:
        conn.close()

    adapter = FailOnceAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    successful = [item for item in adapter.sent if not item.get("failed")]
    assert len(successful) == 1
    assert successful[0]["chat_id"] == "1899553625"
    assert successful[0]["metadata"] == {"thread_id": "839"}
    assert successful[0]["text"].startswith("✅ COMPLETE")
    assert adapter.handled == []

    conn = kb.connect()
    try:
        acknowledgements = conn.execute(
            "SELECT payload FROM task_events "
            "WHERE task_id=? AND kind='notification_delivered'",
            (tid,),
        ).fetchall()
        failures = conn.execute(
            "SELECT payload FROM task_events "
            "WHERE task_id=? AND kind='notification_delivery_failed'",
            (tid,),
        ).fetchall()
    finally:
        conn.close()
    assert len(acknowledgements) == 1
    assert __import__("json").loads(acknowledgements[0]["payload"])["event_id"] == source_event
    assert len(failures) == 1


def test_kanban_notifier_rewinds_claim_on_send_exception(tmp_path, monkeypatch):
    """A raising adapter rewinds the claim so the next tick can retry.

    This is the second rewind path (distinct from the adapter-disconnect path
    in test_kanban_notifier_rewinds_claim_if_adapter_disconnects). Here the
    adapter is connected and the send call actually fires; the claim must
    still rewind so the event isn't lost when send() raises mid-tick.
    """
    db_path = tmp_path / "send-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = FailingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # Send was attempted (so we exercised the failure path, not just the
    # disconnect path) and the claim was rewound — the unseen-events query
    # still returns the event for retry on the next tick.
    assert adapter.attempts >= 1, "send should have been attempted at least once"
    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["control_complete"]


def test_kanban_notifier_failure_retry_ceiling_survives_runner_restarts(tmp_path, monkeypatch):
    db_path = tmp_path / "bounded-send-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()
    adapter = FailingAdapter()

    for _ in range(5):
        asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.attempts == 3
    assert _unseen_terminal_events(tid) == []
    conn = kb.connect()
    try:
        source_event = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND kind='control_complete'",
            (tid,),
        ).fetchone()["id"]
        failures = conn.execute(
            "SELECT COUNT(*) AS count FROM task_events WHERE task_id=? "
            "AND kind='notification_delivery_failed'",
            (tid,),
        ).fetchone()["count"]
        assert failures == 3
        assert kb.notify_delivery_failure_count(
            conn,
            task_id=tid,
            event_id=source_event,
            platform="telegram",
            chat_id="chat-1",
        ) == 3
        assert kb.notify_delivery_failure_count(
            conn,
            task_id=tid,
            event_id=source_event,
            platform="telegram",
            chat_id="wrong-chat",
        ) == 0
        assert kb.notify_delivery_failure_count(
            conn,
            task_id=tid,
            event_id=source_event,
            platform="telegram",
            chat_id="chat-1",
            notifier_profile="wrong-profile",
        ) == 0
    finally:
        conn.close()


def test_delivery_failure_event_redacts_adapter_error(tmp_path, monkeypatch):
    db_path = tmp_path / "redacted-send-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    class SecretFailingAdapter(FailingAdapter):
        async def send(self, chat_id, text, metadata=None):
            self.attempts += 1
            raise RuntimeError("OPENAI_API_KEY=fake_sensitive_value_123")

    runner = _make_runner(SecretFailingAdapter())
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    conn = kb.connect()
    try:
        payload = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? "
            "AND kind='notification_delivery_failed' ORDER BY id DESC LIMIT 1",
            (tid,),
        ).fetchone()["payload"]
    finally:
        conn.close()
    assert "fake_sensitive_value_123" not in payload
    assert "OPENAI_API_KEY=***" in payload


def test_notifier_suppresses_retry_cycle_and_delivers_one_final_decision(tmp_path, monkeypatch):
    """Crash/reclaim churn is silent; only a final control decision is sent."""
    db_path = tmp_path / "redeliver-cycle.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="cycle test",
            assignee="worker",
            delivery_required=True,
            delivery_origin={"platform": "telegram", "chat_id": "chat-1"},
        )
        kb._append_event(conn, tid, kind="crashed")
        kb._append_event(conn, tid, kind="reclaimed")
        kb._append_event(conn, tid, kind="crashed")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))
    assert adapter.sent == []

    conn = kb.connect()
    try:
        assert len(kb.list_notify_subs(conn, tid)) == 1
        kb._append_event(
            conn, tid, kind="control_needs_max",
            payload={"reason": "human decision required"},
        )
    finally:
        conn.close()

    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert adapter.sent[0]["text"].startswith("⛔ BLOCKED")


def test_agent_owned_review_is_silent(tmp_path, monkeypatch):
    db_path = tmp_path / "agent-review-silent.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        source = kb.create_task(conn, title="review source", assignee="worker")
        continuation = kb.create_task(conn, title="review continuation", assignee="worker")
        kb.add_notify_sub(conn, task_id=source, platform="telegram", chat_id="exact-chat")
        kb.block_task(conn, source, reason="review-required: verify implementation")
        kb._append_event(
            conn,
            source,
            "remediation_created",
            {"continuation_task_id": continuation},
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.sent == []


def test_needs_max_delivers_once_only_to_persisted_origin(tmp_path, monkeypatch):
    db_path = tmp_path / "needs-max-exact-origin.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="approve release",
            assignee="worker",
            delivery_required=True,
            delivery_origin={
                "platform": "telegram",
                "chat_id": "exact-chat",
                "thread_id": "exact-topic",
            },
        )
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="home-chat",
            thread_id="home-topic",
        )
        kb.block_task(
            conn,
            tid,
            reason="Need explicit production rollout approval",
            kind="needs_input",
        )
        assert kb.terminal_control_tick(conn).needs_max == [tid]
        subscriptions = kb.list_notify_subs(conn, tid)
        assert [(s["chat_id"], s["thread_id"]) for s in subscriptions] == [
            ("exact-chat", "exact-topic")
        ]
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert adapter.sent[0]["chat_id"] == "exact-chat"
    assert adapter.sent[0]["metadata"] == {"thread_id": "exact-topic"}
    assert adapter.sent[0]["text"].startswith("⛔ BLOCKED")


def test_notifier_owning_profile_adapter_no_default_fallback(tmp_path, monkeypatch):
    """A subscription owned by a secondary profile whose profile-adapter
    registry entry EXISTS but lacks this platform must NOT fall back to the
    default profile's same-platform adapter — the notifier must route through
    the shared ``_authorization_adapter`` chokepoint, which forbids that
    fallback (gateway/authz_mixin.py). Delivering via the default profile's bot
    is the exact cross-profile mis-delivery this whole change exists to fix
    (`[230002] Bot can NOT be out of the chat`).

    Mutation check: reverting kanban_watchers.py's adapter selection to the old
    inline ``if adapter is None: adapter = self.adapters.get(plat)`` fallback
    makes this test FAIL (the default adapter receives the delivery).
    """
    db_path = tmp_path / "profile-no-fallback.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="owned by beta", assignee="worker")
        # Subscription is owned by profile "beta".
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-beta",
            notifier_profile="beta",
        )
        kb.complete_task(conn, tid, summary="done")
        kb.terminal_control_tick(conn)
    finally:
        conn.close()

    default_adapter = RecordingAdapter()
    other_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    # Default profile has a telegram adapter …
    runner.adapters = {Platform.TELEGRAM: default_adapter}
    # … and profile "beta" HAS a non-empty registry entry (so it passes the
    # notifier's upstream skip-filter, which only skips owning profiles with NO
    # adapter at all), but that entry does NOT contain a telegram adapter — beta
    # connected a different platform (discord). The telegram sub owned by beta
    # must therefore resolve to NO adapter, not silently borrow the default
    # profile's telegram bot.
    runner._profile_adapters = {"beta": {Platform.DISCORD: other_adapter}}
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # The default profile's adapter must never receive beta's notification.
    assert default_adapter.sent == [], (
        "Owning-profile subscription must not fall back to the default "
        f"profile's adapter; got {default_adapter.sent!r}"
    )
    assert other_adapter.sent == [], (
        f"beta's discord adapter must not receive a telegram sub; got {other_adapter.sent!r}"
    )
    # The claim is rewound (adapter resolved to None → treated as disconnected),
    # so the event is still unseen and will deliver once beta's adapter connects.
    assert [ev.kind for ev in _unseen_terminal_events_for(tid, "chat-beta")] == ["control_complete"]


def _unseen_terminal_events_for(tid, chat_id):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id=chat_id,
            kinds=["control_complete", "control_needs_max"],
        )
        return events
    finally:
        conn.close()
