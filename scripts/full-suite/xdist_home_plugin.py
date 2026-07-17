"""Assign each pytest-xdist worker an isolated HERMES_HOME before collection."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


def pytest_configure(config: Any) -> None:
    root = os.environ.get("HERMES_XDIST_HOME_ROOT")
    worker_input = getattr(config, "workerinput", None) or {}
    worker = os.environ.get("PYTEST_XDIST_WORKER") or worker_input.get("workerid")
    if not root or not worker:
        return

    home = Path(root) / worker
    home.mkdir(parents=True, exist_ok=True)
    os.environ["HERMES_HOME"] = str(home)
    marker = home / f"bootstrap-{os.getpid()}.json"
    marker.write_text(
        json.dumps(
            {
                "hermes_home": str(home),
                "pid": os.getpid(),
                "worker": worker,
            },
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
