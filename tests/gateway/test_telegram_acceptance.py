import asyncio
import json
from types import SimpleNamespace

import pytest

from gateway import telegram_acceptance as acceptance

from gateway.telegram_acceptance import (
    TelegramAcceptanceError,
    _route_lock,
    run_bounded_message_acceptance,
)


class FakeTelegram:
    def __init__(self, *, chat_id=-10042, thread_id=77, delete_result=True):
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.delete_result = delete_result
        self.calls = []

    async def send_message(self, **kwargs):
        self.calls.append(("send", kwargs))
        return SimpleNamespace(
            message_id=314,
            chat=SimpleNamespace(id=self.chat_id),
            message_thread_id=self.thread_id,
        )

    async def delete_message(self, **kwargs):
        self.calls.append(("delete", kwargs))
        return self.delete_result

    async def forward_message(self, **_kwargs):
        pytest.fail("acceptance must never forward messages")

    async def copy_message(self, **_kwargs):
        pytest.fail("acceptance must never copy messages")

    async def edit_message_text(self, **_kwargs):
        pytest.fail("acceptance must never edit messages")


def run(coro):
    return asyncio.run(coro)


def test_acceptance_uses_one_exact_send_and_delete(tmp_path):
    telegram = FakeTelegram()

    result = run(run_bounded_message_acceptance(
        send_message=telegram.send_message,
        delete_message=telegram.delete_message,
        chat_id=-10042,
        thread_id=77,
        evidence_dir=tmp_path,
        observe_updates=lambda: [],
    ))

    assert result["status"] == "pass"
    assert result["message_id"] == 314
    assert telegram.calls == [
        ("send", {
            "chat_id": -10042,
            "text": telegram.calls[0][1]["text"],
            "disable_notification": True,
            "message_thread_id": 77,
        }),
        ("delete", {"chat_id": -10042, "message_id": 314}),
    ]
    assert telegram.calls[0][1]["text"].startswith("hermes-acceptance-")
    assert list(tmp_path.glob("*.state.json")) == []
    assert len(list(tmp_path.glob("*.last.json"))) == 1


def test_completed_route_exhausts_budget_until_operator_resets_evidence(tmp_path):
    first = FakeTelegram()
    run(run_bounded_message_acceptance(
        send_message=first.send_message,
        delete_message=first.delete_message,
        chat_id=-10042,
        thread_id=77,
        evidence_dir=tmp_path,
        observe_updates=lambda: [],
    ))

    second = FakeTelegram()
    with pytest.raises(TelegramAcceptanceError, match="budget already exhausted"):
        run(run_bounded_message_acceptance(
            send_message=second.send_message,
            delete_message=second.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))

    assert second.calls == []


def test_budget_rejects_more_than_one_before_any_api_call(tmp_path):
    telegram = FakeTelegram()

    with pytest.raises(TelegramAcceptanceError, match="exactly one"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            max_messages=2,
        ))

    assert telegram.calls == []


def test_chat_topic_lock_rejects_concurrent_acceptance(tmp_path):
    lock_path = tmp_path / "route.lock"

    with _route_lock(lock_path) as first:
        with _route_lock(lock_path) as second:
            assert first is True
            assert second is False


def test_missing_observer_and_non_numeric_chat_fail_before_send(tmp_path):
    telegram = FakeTelegram()

    with pytest.raises(TelegramAcceptanceError, match="observer is required"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            evidence_dir=tmp_path,
        ))
    with pytest.raises(TelegramAcceptanceError, match="numeric chat ID"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id="@ambiguous",
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))
    assert telegram.calls == []


def test_mismatched_acknowledgement_never_guesses_a_delete_target(tmp_path):
    telegram = FakeTelegram(chat_id=-10099)

    with pytest.raises(TelegramAcceptanceError, match="exact target"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))

    assert [name for name, _ in telegram.calls] == ["send"]
    assert len(list(tmp_path.glob("*.state.json"))) == 1
    assert len(list(tmp_path.glob("*.disabled.json"))) == 1


def test_send_timeout_leaves_durable_intent_and_blocks_rerun(tmp_path):
    telegram = FakeTelegram()

    async def timeout_after_send(**kwargs):
        telegram.calls.append(("send", kwargs))
        raise TimeoutError("response lost after possible acceptance")

    with pytest.raises(TimeoutError):
        run(run_bounded_message_acceptance(
            send_message=timeout_after_send,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))

    state_path = next(tmp_path.glob("*.state.json"))
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["phase"] == "intent"
    assert "tag" not in state
    second = FakeTelegram()
    with pytest.raises(TelegramAcceptanceError, match="unresolved prior send intent"):
        run(run_bounded_message_acceptance(
            send_message=second.send_message,
            delete_message=second.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))
    assert second.calls == []


def test_unexplained_update_burst_preserves_evidence_and_disables_route(tmp_path):
    telegram = FakeTelegram()
    observations = iter([[10], [10, 11, 12]])

    def observe():
        return next(observations)

    with pytest.raises(TelegramAcceptanceError, match="update burst"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=observe,
        ))

    assert [name for name, _ in telegram.calls] == ["send", "delete"]
    evidence = list(tmp_path.glob("*.disabled.json"))
    assert len(evidence) == 1

    second = FakeTelegram()
    with pytest.raises(TelegramAcceptanceError, match="live sends disabled"):
        run(run_bounded_message_acceptance(
            send_message=second.send_message,
            delete_message=second.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))
    assert second.calls == []


def test_delete_failure_disables_further_live_sends(tmp_path):
    telegram = FakeTelegram(delete_result=False)

    with pytest.raises(TelegramAcceptanceError, match="cleanup failed"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: [],
        ))

    assert len(list(tmp_path.glob("*.disabled.json"))) == 1
    assert len(list(tmp_path.glob("*.state.json"))) == 1


def test_evidence_write_failure_during_burst_still_fails_closed(
    tmp_path, monkeypatch
):
    telegram = FakeTelegram()
    observations = iter([[10], [10, 11, 12]])
    real_write = acceptance._write_evidence

    def fail_disabled_write(path, payload):
        if path.name.endswith(".disabled.json"):
            raise OSError("simulated evidence disk failure")
        return real_write(path, payload)

    monkeypatch.setattr(acceptance, "_write_evidence", fail_disabled_write)
    with pytest.raises(OSError, match="simulated evidence disk failure"):
        run(run_bounded_message_acceptance(
            send_message=telegram.send_message,
            delete_message=telegram.delete_message,
            chat_id=-10042,
            thread_id=77,
            evidence_dir=tmp_path,
            observe_updates=lambda: next(observations),
        ))

    assert [name for name, _ in telegram.calls] == ["send", "delete"]
    assert len(list(tmp_path.glob("*.state.json"))) == 1
