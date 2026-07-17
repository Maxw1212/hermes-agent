"""Bootstrap an isolated HERMES_HOME before pytest-xdist imports tests.

Add this directory to PYTHONPATH and set HERMES_XDIST_HOME_ROOT. Python imports
sitecustomize during interpreter startup, before pytest/plugin collection.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

root = os.environ.get("HERMES_XDIST_HOME_ROOT")
worker = os.environ.get("PYTEST_XDIST_WORKER")

if root and worker:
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
