#!/usr/bin/env python3
"""Write machine-readable evidence for the hermetic full-suite harness."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path


def _int(name: str) -> int:
    return int(os.environ[name])


def main() -> None:
    evidence = Path(os.environ["EVIDENCE_DIR"])
    log_path = evidence / "full-suite.log"
    log = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""

    summary_match = re.search(
        r"=== Summary: (?P<files>\d+) files, (?P<passed>\d+) tests passed, "
        r"(?P<failed>\d+) failed .* in (?P<seconds>[0-9.]+)s "
        r"\((?P<workers>\d+) workers\) ===",
        log,
    )
    counts = None
    if summary_match:
        counts = {
            key: (float(value) if key == "seconds" else int(value))
            for key, value in summary_match.groupdict().items()
        }

    worker_markers = []
    markers_path = evidence / "xdist-workers.jsonl"
    if markers_path.exists():
        for line in markers_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                worker_markers.append(json.loads(line))

    workers = sorted({item["worker"] for item in worker_markers})
    homes = sorted({item["hermes_home"] for item in worker_markers})
    smoke_exit = _int("SMOKE_EXIT")
    test_exit = _int("TEST_EXIT")
    result = {
        "schema_version": 1,
        "started_at": os.environ["STARTED"],
        "ended_at": os.environ["ENDED"],
        "git_sha": os.environ["GIT_SHA"],
        "python": os.environ["PYTHON_VERSION"],
        "network_mode": "none",
        "runner": "scripts/run_tests.sh",
        "jobs": _int("JOBS"),
        "xdist_isolation_smoke": {
            "exit_status": smoke_exit,
            "workers": workers,
            "homes": homes,
            "distinct_worker_homes": len(workers) >= 2 and len(workers) == len(homes),
        },
        "full_suite": {
            "exit_status": test_exit,
            "counts": counts,
            "status": "pass" if test_exit == 0 else "fail",
        },
    }
    (evidence / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
