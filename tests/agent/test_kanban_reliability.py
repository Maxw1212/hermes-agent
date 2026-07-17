from types import SimpleNamespace

from agent.agent_runtime_helpers import strip_think_blocks
from agent.runtime_progress import EquivalentErrorGuard


def test_strip_think_blocks_normalizes_list_valued_codex_content():
    content = [
        {"type": "text", "text": "<think>private</think>Visible one"},
        {"type": "output_text", "text": "Visible two"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,abc"}},
    ]

    assert strip_think_blocks(SimpleNamespace(), content) == "Visible one\nVisible two"


def test_equivalent_runtime_errors_trip_despite_fresh_heartbeats():
    guard = EquivalentErrorGuard(limit=2)
    heartbeats = []

    for attempt in range(1, 40):
        heartbeats.append(attempt)  # liveness is intentionally not progress
        tripped = guard.record(TypeError("expected string or bytes-like object, got 'list'"))
        if tripped:
            break

    assert len(heartbeats) == 2
    assert guard.count == 2
    assert guard.signature == "TypeError:expected string or bytes-like object, got 'list'"


def test_equivalent_runtime_error_guard_resets_on_material_progress():
    guard = EquivalentErrorGuard(limit=3)
    assert not guard.record(ValueError("same"))
    assert not guard.record(ValueError("same"))
    guard.reset()
    assert not guard.record(ValueError("same"))
    assert guard.count == 1
