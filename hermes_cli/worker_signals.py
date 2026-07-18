"""Signal-exit helpers shared by the CLI and behavior tests."""

from __future__ import annotations

import logging
import os
import signal
import sys
from typing import Callable, Optional


def terminate_kanban_worker_process(
    *,
    task_id: Optional[str] = None,
    exit_fn: Callable[[int], None] = os._exit,
) -> bool:
    """Hard-exit a worker so non-daemon threads cannot orphan the process.

    Returns ``False`` outside worker context. ``exit_fn`` makes the real branch
    behavior-testable without terminating the test runner; production uses
    ``os._exit`` and therefore never returns from the worker branch.
    """
    scoped_task = (
        task_id if task_id is not None else os.environ.get("HERMES_KANBAN_TASK")
    )
    if not scoped_task:
        return False
    try:
        if hasattr(signal, "SIGALRM"):
            signal.signal(signal.SIGALRM, lambda *_: exit_fn(0))
            signal.alarm(2)
    except Exception:
        pass
    try:
        logging.shutdown()
    except Exception:
        pass
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    exit_fn(0)
    return True