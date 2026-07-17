#!/usr/bin/env bash
set -uo pipefail

EVIDENCE_DIR=${HERMES_FULL_SUITE_EVIDENCE:-/evidence}
JOBS=${HERMES_FULL_SUITE_JOBS:-8}
REPO=/workspace
STARTED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
mkdir -p "$EVIDENCE_DIR"

cd "$REPO"
GIT_SHA=${HERMES_TEST_SOURCE_SHA:-unknown}
PYTHON_VERSION=$(.venv/bin/python --version 2>&1)

# Prove xdist workers receive distinct homes before collection. The canonical
# suite itself uses one fresh interpreter per test file, which is stronger than
# persistent xdist-worker isolation and is the repository-supported runner.
XDIST_ROOT=/tmp/hermes-xdist-homes
SMOKE=/tmp/test_xdist_worker_home.py
rm -rf "$XDIST_ROOT"
mkdir -p "$XDIST_ROOT"
printf '%s\n' \
  'import os' \
  'from pathlib import Path' \
  'def test_worker_home_is_precollection_isolated():' \
  '    worker = os.environ["PYTEST_XDIST_WORKER"]' \
  '    assert Path(os.environ["HERMES_HOME"]).name == worker' \
  > "$SMOKE"

set +e
PYTHONPATH="$REPO/scripts/full-suite${PYTHONPATH:+:$PYTHONPATH}" \
HERMES_XDIST_HOME_ROOT="$XDIST_ROOT" \
  .venv/bin/python -m pytest -q -p xdist_home_plugin -n 2 --max-worker-restart=0 \
  -o 'addopts=' "$SMOKE" > "$EVIDENCE_DIR/xdist-isolation-smoke.log" 2>&1
SMOKE_EXIT=$?
set -e

find "$XDIST_ROOT" -type f -name 'bootstrap-*.json' -print0 \
  | sort -z \
  | xargs -0 -r cat > "$EVIDENCE_DIR/xdist-workers.jsonl"

if [ "$SMOKE_EXIT" -ne 0 ]; then
  TEST_EXIT=125
  printf 'xdist isolation smoke failed; full suite not started\n' > "$EVIDENCE_DIR/full-suite.log"
else
  set +e
  HERMES_TEST_WORKERS="$JOBS" scripts/run_tests.sh \
    > >(tee "$EVIDENCE_DIR/full-suite.log") 2>&1
  TEST_EXIT=$?
  set -e
fi

ENDED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
printf '%s\n' "$TEST_EXIT" > "$EVIDENCE_DIR/exit-status.txt"
uv pip freeze --python .venv/bin/python \
  | sort > "$EVIDENCE_DIR/python-packages.txt"
dpkg-query -W -f='${Package}\t${Version}\n' \
  | sort > "$EVIDENCE_DIR/system-packages.txt"

EVIDENCE_DIR="$EVIDENCE_DIR" \
STARTED="$STARTED" ENDED="$ENDED" GIT_SHA="$GIT_SHA" \
PYTHON_VERSION="$PYTHON_VERSION" JOBS="$JOBS" \
SMOKE_EXIT="$SMOKE_EXIT" TEST_EXIT="$TEST_EXIT" \
.venv/bin/python "$REPO/scripts/full-suite/summarize.py"

exit "$TEST_EXIT"
