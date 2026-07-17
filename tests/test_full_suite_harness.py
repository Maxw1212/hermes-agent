from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_SUITE = REPO_ROOT / "scripts" / "full-suite"


def _bootstrap_home(root: Path, worker: str) -> Path:
    env = os.environ.copy()
    env.update(
        {
            "HERMES_XDIST_HOME_ROOT": str(root),
            "PYTHONPATH": str(FULL_SUITE),
        }
    )
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import os, types; import xdist_home_plugin as p; "
            f"p.pytest_configure(types.SimpleNamespace(workerinput={{'workerid': {worker!r}}})); "
            "print(os.environ['HERMES_HOME'])",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    return Path(proc.stdout.strip())


def test_xdist_bootstrap_assigns_distinct_precollection_homes(tmp_path):
    gw0 = _bootstrap_home(tmp_path, "gw0")
    gw1 = _bootstrap_home(tmp_path, "gw1")

    assert gw0 == tmp_path / "gw0"
    assert gw1 == tmp_path / "gw1"
    assert gw0 != gw1
    assert list(gw0.glob("bootstrap-*.json"))
    assert list(gw1.glob("bootstrap-*.json"))


def test_summarizer_records_exact_exit_and_counts(tmp_path):
    (tmp_path / "full-suite.log").write_text(
        "=== Summary: 900 files, 17000 tests passed, 2 failed "
        "(100% complete) in 123.4s (8 workers) ===\n",
        encoding="utf-8",
    )
    (tmp_path / "xdist-workers.jsonl").write_text(
        json.dumps({"worker": "gw0", "hermes_home": "/tmp/h/gw0", "pid": 1})
        + "\n"
        + json.dumps({"worker": "gw1", "hermes_home": "/tmp/h/gw1", "pid": 2})
        + "\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    env.update(
        {
            "EVIDENCE_DIR": str(tmp_path),
            "STARTED": "2026-07-17T00:00:00Z",
            "ENDED": "2026-07-17T00:02:03Z",
            "GIT_SHA": "abc123",
            "PYTHON_VERSION": "Python 3.13.5",
            "JOBS": "8",
            "SMOKE_EXIT": "0",
            "TEST_EXIT": "1",
        }
    )
    subprocess.run(
        [sys.executable, str(FULL_SUITE / "summarize.py")],
        check=True,
        env=env,
    )

    result = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert result["network_mode"] == "none"
    assert result["xdist_isolation_smoke"]["distinct_worker_homes"] is True
    assert result["full_suite"]["exit_status"] == 1
    assert result["full_suite"]["counts"] == {
        "failed": 2,
        "files": 900,
        "passed": 17000,
        "seconds": 123.4,
        "workers": 8,
    }
