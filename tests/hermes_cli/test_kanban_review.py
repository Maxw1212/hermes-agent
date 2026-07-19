import pytest

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_review import review_ownership


def _project(conn, task_id):
    return review_ownership(conn, kb.get_task(conn, task_id))


def _blocked(conn, reason, kind=None):
    task_id = kb.create_task(conn, title="review state", assignee="worker")
    assert kb.block_task(conn, task_id, reason=reason, kind=kind)
    return task_id


def _needs_max(conn, reason, kind="needs_input"):
    task_id = kb.create_task(
        conn,
        title="review state",
        assignee="worker",
        delivery_required=True,
        delivery_origin={
            "platform": "telegram",
            "chat_id": "exact-chat",
            "thread_id": "exact-thread",
        },
    )
    assert kb.block_task(conn, task_id, reason=reason, kind=kind)
    kb._append_event(
        conn, task_id, "control_needs_max", {"reason": reason}
    )
    event_id = conn.execute(
        "SELECT id FROM task_events WHERE task_id=? AND kind='control_needs_max' "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()["id"]
    return task_id, event_id


def test_regression_agent_review_queued_contract_uses_linked_continuation_ids(monkeypatch):
    ids = iter(["t_e7dcd525", "t_603f823b"])
    monkeypatch.setattr(kb, "_new_task_id", lambda: next(ids))
    with kb.connect() as conn:
        source = _blocked(conn, "review-required: verify existing output")
        continuation = kb.create_task(
            conn, title="Verify and finish", assignee="worker"
        )
        kb._append_event(
            conn,
            source,
            "remediation_created",
            {"continuation_task_id": continuation},
        )

        assert _project(conn, source) == {
            "effectiveState": "agent_review_queued",
            "nextActionOwner": "agent",
            "actionRequired": "None",
            "safeReason": "Hermes owns the next action.",
            "continuationTaskId": "t_603f823b",
            "continuationStatus": "ready",
            "maxNotificationStatus": "not_required",
        }


def test_agent_review_running_contract(monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda _name: True)
    with kb.connect() as conn:
        source = _blocked(conn, "review-required: verify existing output")
        continuation = kb.create_task(conn, title="Verify", assignee="worker")
        kb._append_event(
            conn, source, "remediation_created", {"continuation_task_id": continuation}
        )
        assert kb.claim_task(conn, continuation, claimer="worker:1") is not None

        projected = _project(conn, source)
        assert projected["effectiveState"] == "agent_review_in_progress"
        assert projected["continuationStatus"] == "running"
        assert projected["nextActionOwner"] == "agent"
        assert projected["actionRequired"] == "None"
        assert projected["maxNotificationStatus"] == "not_required"


def test_agent_review_resolves_when_source_completes(monkeypatch):
    monkeypatch.setattr("hermes_cli.profiles.profile_exists", lambda _name: True)
    with kb.connect() as conn:
        source = _blocked(conn, "review-required: verify existing output")
        continuation = kb.create_task(conn, title="Verify", assignee="worker")
        kb._append_event(
            conn, source, "remediation_created", {"continuation_task_id": continuation}
        )
        assert kb.complete_task(conn, source, result="Verified")

        assert _project(conn, source) == {
            "effectiveState": None,
            "nextActionOwner": None,
            "actionRequired": "",
            "safeReason": "",
            "continuationTaskId": continuation,
            "continuationStatus": "ready",
            "maxNotificationStatus": "not_required",
        }


@pytest.mark.parametrize(
    ("reason", "kind", "expected"),
    [
        ("Choose whether to accept the result", "needs_input", "waiting_for_max_review"),
        ("Provide repository access credentials", "capability", "blocked_access_credentials"),
        ("Approve the protected production rollout", "needs_input", "blocked_protected_approval"),
    ],
)
def test_max_owned_states_are_precise_and_pending(reason, kind, expected):
    with kb.connect() as conn:
        task_id, _ = _needs_max(conn, reason, kind)
        projected = _project(conn, task_id)

        assert projected["effectiveState"] == expected
        assert projected["nextActionOwner"] == "max"
        assert projected["actionRequired"] == reason
        assert projected["safeReason"] == reason
        assert projected["maxNotificationStatus"] == "pending"


def test_untyped_block_is_blocked_other():
    with kb.connect() as conn:
        task_id = _blocked(conn, "A non-classified external blocker")
        projected = _project(conn, task_id)

        assert projected["effectiveState"] == "blocked_other"
        assert projected["nextActionOwner"] == "max"
        assert projected["maxNotificationStatus"] == "pending"


@pytest.mark.parametrize(
    ("delivered", "expected"), [(True, "delivered"), (False, "failed")]
)
def test_max_notification_status_tracks_exact_control_event(delivered, expected):
    with kb.connect() as conn:
        task_id, event_id = _needs_max(conn, "Choose the release option")
        kb.record_notify_delivery(
            conn,
            task_id=task_id,
            event_ids=[event_id],
            platform="telegram",
            chat_id="exact-chat",
            thread_id="exact-thread",
            delivered=delivered,
            error=None if delivered else "temporary failure",
        )

        assert _project(conn, task_id)["maxNotificationStatus"] == expected


def test_max_notification_status_ignores_wrong_route_acknowledgement():
    with kb.connect() as conn:
        task_id, event_id = _needs_max(conn, "Choose the release option")
        kb.record_notify_delivery(
            conn,
            task_id=task_id,
            event_ids=[event_id],
            platform="telegram",
            chat_id="wrong-chat",
            thread_id="wrong-thread",
            delivered=True,
        )

        assert _project(conn, task_id)["maxNotificationStatus"] == "pending"


def test_max_notification_status_ignores_wrong_notifier_profile_acknowledgement():
    with kb.connect() as conn:
        task_id, event_id = _needs_max(conn, "Choose the release option")
        conn.execute(
            "UPDATE tasks SET delivery_profile='origin-profile' WHERE id=?",
            (task_id,),
        )
        kb.record_notify_delivery(
            conn,
            task_id=task_id,
            event_ids=[event_id],
            platform="telegram",
            chat_id="exact-chat",
            thread_id="exact-thread",
            notifier_profile="wrong-profile",
            delivered=True,
        )

        assert _project(conn, task_id)["maxNotificationStatus"] == "pending"

        kb.record_notify_delivery(
            conn,
            task_id=task_id,
            event_ids=[event_id],
            platform="telegram",
            chat_id="exact-chat",
            thread_id="exact-thread",
            notifier_profile="origin-profile",
            delivered=True,
        )

        assert _project(conn, task_id)["maxNotificationStatus"] == "delivered"


def test_invalid_continuation_payload_is_not_projected():
    with kb.connect() as conn:
        task_id = _blocked(conn, "review-required: verify existing output")
        kb._append_event(
            conn,
            task_id,
            "remediation_created",
            {"continuation_task_id": "/root/private/" + "x" * 500},
        )

        projected = _project(conn, task_id)

    assert projected["continuationTaskId"] is None
    assert projected["continuationStatus"] is None
    assert "/root/private" not in str(projected)


def test_needs_max_delivery_stops_claiming_after_three_failures():
    with kb.connect() as conn:
        task_id, event_id = _needs_max(conn, "Choose the release option")
        for _ in range(3):
            kb.record_notify_delivery(
                conn,
                task_id=task_id,
                event_ids=[event_id],
                platform="telegram",
                chat_id="exact-chat",
                thread_id="exact-thread",
                delivered=False,
                error="temporary failure",
            )

        old_cursor, new_cursor, claim_token, events = kb.claim_unseen_events_for_sub(
            conn,
            task_id=task_id,
            platform="telegram",
            chat_id="exact-chat",
            thread_id="exact-thread",
            kinds=["control_needs_max"],
        )

        assert old_cursor == 0
        assert new_cursor == event_id
        assert claim_token is None
        assert events == []
        assert kb.list_notify_subs(conn, task_id)[0]["last_event_id"] == event_id
        assert _project(conn, task_id)["maxNotificationStatus"] == "failed"


def test_safe_reason_redacts_secrets_paths_and_is_bounded():
    reason = "Need input for token=sk-example-secret at /root/private/release.log " + "x" * 400
    with kb.connect() as conn:
        task_id, _ = _needs_max(conn, reason)
        safe_reason = _project(conn, task_id)["safeReason"]

    assert "example-secret" not in safe_reason
    assert "/root/private" not in safe_reason
    assert "[internal path]" in safe_reason
    assert len(safe_reason) <= 240
