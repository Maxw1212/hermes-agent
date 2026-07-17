#!/usr/bin/env bash
# Build dependencies with network access, then run the full Python suite in a
# network-disabled container and retain structured evidence on the host.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DOCKERFILE="$SCRIPT_DIR/full-suite/Dockerfile"
SHA=$(git -C "$REPO_ROOT" rev-parse --short=12 HEAD)
IMAGE=${HERMES_FULL_SUITE_IMAGE:-hermes-agent-full-suite:$SHA}
EVIDENCE=${HERMES_FULL_SUITE_EVIDENCE:-$REPO_ROOT/full-suite-evidence/$SHA}
JOBS=${HERMES_FULL_SUITE_JOBS:-8}

mkdir -p "$EVIDENCE"
printf 'image=%s\ngit_sha=%s\njobs=%s\n' \
  "$IMAGE" "$(git -C "$REPO_ROOT" rev-parse HEAD)" "$JOBS" \
  > "$EVIDENCE/invocation.txt"
printf 'test_args=' >> "$EVIDENCE/invocation.txt"
if [ "$#" -gt 0 ]; then
  printf '%q ' "$@" >> "$EVIDENCE/invocation.txt"
fi
printf '\n' >> "$EVIDENCE/invocation.txt"

docker build \
  --file "$DOCKERFILE" \
  --build-arg "SOURCE_SHA=$(git -C "$REPO_ROOT" rev-parse HEAD)" \
  --tag "$IMAGE" \
  "$REPO_ROOT" \
  2>&1 | tee "$EVIDENCE/image-build.log"

docker image inspect "$IMAGE" \
  --format '{{json .}}' > "$EVIDENCE/image-inspect.json"

set +e
docker run --rm \
  --network none \
  --mount "type=bind,src=$EVIDENCE,dst=/evidence" \
  --env HERMES_FULL_SUITE_EVIDENCE=/evidence \
  --env HERMES_FULL_SUITE_JOBS="$JOBS" \
  "$IMAGE" "$@"
EXIT_STATUS=$?
set -e

printf '%s\n' "$EXIT_STATUS" > "$EVIDENCE/container-exit-status.txt"
exit "$EXIT_STATUS"
