from gateway.notification_formatter import (
    format_failed,
    format_kanban_blocked,
    format_kanban_complete,
    format_script_alert,
)


def _assert_required_sections(message: str, *, heading: str) -> None:
    assert message.startswith(heading)
    assert "WHAT" in message
    assert "ACTION REQUIRED" in message


def test_complete_without_action_is_concise_and_explicit():
    message = format_kanban_complete(
        """WHAT WAS COMPLETED
- Notification formatter shipped.
VERIFIED
- 8 deterministic tests passed.
NEXT STEPS / ACTION REQUIRED
- None.
"""
    )
    assert message == (
        "✅ COMPLETE\n\n"
        "WHAT WAS COMPLETED\n"
        "• Notification formatter shipped.\n\n"
        "VERIFIED\n"
        "• 8 deterministic tests passed.\n\n"
        "NEXT STEPS / ACTION REQUIRED\n"
        "• None."
    )


def test_complete_with_action_required_preserves_exact_safe_action():
    message = format_kanban_complete(
        """Changes
- Configuration was applied.
Verified
- Syntax check passed.
Next steps / action required
- Restart the gateway from an external shell; until then the running process keeps the old behavior.
"""
    )
    assert "✅ COMPLETE" in message
    assert "Restart the gateway from an external shell" in message
    assert "until then the running process keeps the old behavior" in message


def test_blocked_has_plain_issue_change_boundary_and_exact_action():
    message = format_kanban_blocked("Approve the external gateway restart before activation.")
    _assert_required_sections(message, heading="🚨 ACTION REQUIRED")
    assert "No completion was recorded." in message
    assert "Resolve this blocker: Approve the external gateway restart" in message
    assert "Until then, the task remains blocked." in message


def test_failed_has_plain_issue_change_boundary_and_action():
    message = format_failed("provider authentication failed", subject="Daily sync")
    _assert_required_sections(message, heading="❌ FAILED")
    assert "Daily sync did not complete: provider authentication failed" in message
    assert "No completion was recorded." in message
    assert "retry after resolving" in message


def test_malformed_or_empty_summary_fails_closed_without_internal_details():
    empty = format_kanban_complete("")
    malformed = format_kanban_complete('{"metadata":{"run_id":117,"reasoning":"secret"}}')
    for message in (empty, malformed):
        assert "Completion was recorded, but no safe summary was provided." in message
        assert "The terminal completion state was confirmed." in message
        assert "• None." in message
        assert "run_id" not in message
        assert "reasoning" not in message


def test_raw_output_redaction_removes_ids_diagnostics_secrets_and_boilerplate():
    message = format_kanban_complete(
        """WHAT WAS COMPLETED
- task t_deadbeef run_id: 117 completed notification cleanup.
- Traceback (most recent call last):
- File \"/srv/private/worker.py\", line 99, in <module>
- api_key=super-secret-value
VERIFIED
- event_id: 1507 was acknowledged.
NEXT STEPS / ACTION REQUIRED
- To stop or manage this job, send me a new message.
"""
    )
    for forbidden in (
        "t_deadbeef",
        "run_id",
        "117",
        "Traceback",
        "/srv/private",
        "super-secret-value",
        "event_id",
        "1507",
        "To stop or manage",
    ):
        assert forbidden not in message
    assert "[redacted]" in message
    assert "• None." in message


def test_script_only_output_is_normalized_not_forwarded_raw():
    raw = "disk threshold exceeded\nrun_id: 44\nTraceback (most recent call last):"
    message = format_script_alert(raw, subject="Disk watcher")
    _assert_required_sections(message, heading="⚠️ ACTION REQUIRED")
    assert message != raw
    assert "disk threshold exceeded" in message
    assert "run_id" not in message
    assert "Traceback" not in message
    assert "The watcher made no changes." in message
