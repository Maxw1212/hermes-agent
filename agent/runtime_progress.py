"""Progress-aware guardrails for failures outside tool dispatch."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class EquivalentErrorGuard:
    """Trip after a bounded streak of equivalent runtime exceptions.

    Activity heartbeats deliberately do not reset this guard: liveness is not
    progress. A caller should reset it only after a materially successful step.
    """

    limit: int = 3
    signature: str | None = None
    count: int = 0

    def record(self, exc: BaseException) -> bool:
        signature = f"{type(exc).__name__}:{exc}"
        if signature == self.signature:
            self.count += 1
        else:
            self.signature = signature
            self.count = 1
        return self.count >= self.limit

    def reset(self) -> None:
        self.signature = None
        self.count = 0
