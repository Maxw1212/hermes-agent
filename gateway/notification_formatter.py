"""Safe, concise formatting for user-facing operational notifications.

Detailed task bodies, event metadata, diagnostics, and raw watcher output belong in
SQLite/log files.  This module is the single presentation boundary for messages
that leave the gateway.
"""

from __future__ import annotations

import re
from typing import Iterable

_MAX_BULLETS = 4
_MAX_BULLET_CHARS = 240

_ID_PATTERNS = (
    re.compile(r"\btask(?:[_ -]?id)?\s*[:=#-]?\s*t_[0-9a-f]{6,}\b", re.I),
    re.compile(r"\b(?:event|run|job)(?:[_ -]?id)?\s*[:=#-]\s*[A-Za-z0-9_.:-]+", re.I),
    re.compile(r"\bt_[0-9a-f]{6,}\b", re.I),
)
_UNSAFE_LINE = re.compile(
    r"(?:^|\s)(?:traceback \(most recent call last\)|file \".*\", line \d+|"
    r"worker_context|worker reasoning|internal metadata|raw task body|"
    r"^\s*(?:metadata|payload|events?|runs?)\s*[:=]\s*[\[{])",
    re.I,
)
_BOILERPLATE = re.compile(
    r"to stop or manage this job|send me (?:a )?(?:new )?message.*stop|"
    r"cronjob response:|^-{3,}$",
    re.I,
)
_SECRETISH = re.compile(
    r"\b(?:api[_ -]?key|token|password|secret|authorization)\s*[:=]\s*\S+",
    re.I,
)
_HEADING = re.compile(r"^\s{0,3}(?:#{1,6}\s*)?([A-Za-z][A-Za-z /_-]{2,})\s*:?[\s]*$")
_BULLET = re.compile(r"^\s*(?:[-*•]|\d+[.)])\s+(.*)$")


def _clean_line(value: object) -> str:
    text = str(value or "").replace("\x00", " ")
    if text.lstrip().startswith(("{", "[")):
        return ""
    text = re.sub(r"[`*_]+", "", text)
    text = re.sub(r"\s+", " ", text).strip(" -•\t")
    if not text or _UNSAFE_LINE.search(text) or _BOILERPLATE.search(text):
        return ""
    for pattern in _ID_PATTERNS:
        text = pattern.sub("", text)
    text = _SECRETISH.sub("[redacted]", text)
    text = re.sub(r"\s+", " ", text).strip(" ,;:-")
    if not text:
        return ""
    if len(text) > _MAX_BULLET_CHARS:
        text = text[: _MAX_BULLET_CHARS - 1].rstrip(" ,;:-") + "…"
    return text


def _safe_bullets(values: Iterable[object], *, fallback: str) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        line = _clean_line(value)
        key = line.casefold()
        if not line or key in seen:
            continue
        seen.add(key)
        result.append(line)
        if len(result) >= _MAX_BULLETS:
            break
    return result or [fallback]


def _parse_sections(text: object) -> dict[str, list[str]]:
    sections: dict[str, list[str]] = {"summary": []}
    current = "summary"
    in_fence = False
    for raw in str(text or "").splitlines():
        if raw.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        heading = _HEADING.match(raw)
        if heading:
            normalized = re.sub(r"[^a-z]+", " ", heading.group(1).lower()).strip()
            if "verified" in normalized or normalized in {"tests", "commands tests", "verification"}:
                current = "verified"
            elif "action required" in normalized or "next step" in normalized:
                current = "actions"
            elif "completed" in normalized or normalized in {"summary", "changes", "what changed"}:
                current = "summary"
            else:
                current = "ignored"
            sections.setdefault(current, [])
            continue
        bullet = _BULLET.match(raw)
        candidate = bullet.group(1) if bullet else raw
        if current != "ignored" and candidate.strip():
            sections.setdefault(current, []).append(candidate)
    return sections


def _render(heading: str, sections: tuple[tuple[str, list[str]], ...]) -> str:
    lines = [heading]
    for label, bullets in sections:
        lines.extend(("", label))
        lines.extend(f"• {item}" for item in bullets)
    return "\n".join(lines).strip()


def format_kanban_complete(summary: object) -> str:
    """Normalize an untrusted worker handoff into the required completion shape."""
    parsed = _parse_sections(summary)
    completed = _safe_bullets(
        parsed.get("summary", []),
        fallback="Completion was recorded, but no safe summary was provided.",
    )
    verified = _safe_bullets(
        parsed.get("verified", []),
        fallback="The terminal completion state was confirmed.",
    )
    actions = _safe_bullets(parsed.get("actions", []), fallback="None.")
    return _render(
        "✅ COMPLETE",
        (
            ("WHAT WAS COMPLETED", completed),
            ("VERIFIED", verified),
            ("NEXT STEPS / ACTION REQUIRED", actions),
        ),
    )


def format_kanban_blocked(reason: object) -> str:
    safe_reason = _safe_bullets(
        [reason], fallback="The task needs a decision before work can continue."
    )
    action = _clean_line(reason)
    if action:
        action = f"Resolve this blocker: {action} Until then, the task remains blocked."
    else:
        action = "Review the task in the Hermes dashboard and provide the missing decision."
    return _render(
        "🚨 ACTION REQUIRED",
        (
            ("WHAT HAPPENED", safe_reason),
            ("WHAT CHANGED", ["No completion was recorded."]),
            ("ACTION REQUIRED", [action]),
        ),
    )


def format_failed(reason: object, *, subject: str = "The operation") -> str:
    safe_subject = _clean_line(subject) or "The operation"
    safe_reason = _safe_bullets([reason], fallback="An unrecoverable error stopped the operation.")
    return _render(
        "❌ FAILED",
        (
            ("WHAT HAPPENED", [f"{safe_subject} did not complete: {safe_reason[0]}"]),
            ("WHAT CHANGED", ["No completion was recorded."]),
            (
                "ACTION REQUIRED",
                ["Review the operation in the Hermes dashboard and retry after resolving the reported issue."],
            ),
        ),
    )


def format_script_alert(output: object, *, subject: str = "The watcher") -> str:
    """Normalize successful script-only watcher stdout; never forward it raw."""
    safe_subject = _clean_line(subject) or "The watcher"
    details = _safe_bullets(str(output or "").splitlines(), fallback="The watcher reported a condition requiring review.")
    return _render(
        "⚠️ ACTION REQUIRED",
        (
            ("WHAT NEEDS ATTENTION", details),
            ("WHAT CHANGED", ["The watcher made no changes."]),
            ("ACTION REQUIRED", [f"Review {safe_subject} and resolve the reported condition."]),
        ),
    )
