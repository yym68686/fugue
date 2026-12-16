#!/usr/bin/env bash
set -euo pipefail
python3 -B -m unittest scripts.test_verify_production_synthetic_revision
if python3 -B - "${BASE_SHA:-}" <<'PYTHON'
import sys
from scripts.prepush import declaration_only

sys.exit(0 if declaration_only(sys.argv[1]) else 1)
PYTHON
then
  echo 'Declaration-only change. Compiling release validators and declared fixtures.'
  go test ./cmd/fugue-declarative-release ./internal/declarativerelease ./internal/releasesourceaudit -run '^$'
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    echo 'declaration_only=true' >> "$GITHUB_OUTPUT"
  fi
else
  go mod download
  go test ./... -run '^$'
fi
declaration=deploy/environments/production/postgres-cold/synthetic.json
[[ ${GITHUB_EVENT_NAME:-} == push && ${GITHUB_REF:-} == refs/heads/main ]] || exit 0
base=${BASE_SHA:?}
[[ "$base" =~ ^[a-f0-9]{40}$ && "$base" != 0000000000000000000000000000000000000000 ]]
if ! git diff --quiet "$base" HEAD -- "$declaration" && [[ -f "$declaration" ]]; then
  python3 -B -m unittest scripts.test_postgres_cold_synthetic
  go test ./internal/controller -count=1 -run '^TestCold(DirectPrimary|DirectBootstrap|SourceFence|OfflineRequires|TargetResume|StorageRetry|DirectTransportEndToEnd)'
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go test -c -o "${RUNNER_TEMP:?}/cold.test" ./internal/controller
  echo 'cold=true' >> "${GITHUB_OUTPUT:?}"
fi
