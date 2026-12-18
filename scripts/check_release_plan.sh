#!/usr/bin/env bash
# Run against the exact checkout used by the planner, before any fixture build.
set -euo pipefail
base="${1:-HEAD^}"
if [[ "$base" == 0000000000000000000000000000000000000000 ]]; then base=HEAD^; fi
base=$(git rev-parse --verify "$base^{commit}")
head=$(git rev-parse HEAD)
[[ "${GITHUB_SHA:-$head}" == "$head" ]] || { echo 'Release checkout differs from requested revision' >&2; exit 1; }
git diff --exit-code HEAD -- >/dev/null || { echo 'Release check requires the committed source and intent' >&2; exit 1; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git diff --no-renames --name-only "$base...$head" -- >"$tmp/paths"
go test -count=1 ./internal/releasesourceaudit -run '^TestRetiredReleaseModesHaveZeroRepositoryHits$' >&2
go build -trimpath -o "$tmp/release" ./cmd/fugue-declarative-release
"$tmp/release" plan deploy/releases/components.json "$base" "$head" "$tmp/paths" >"$tmp/plan"
# Preserve the immutable component plan bytes. Runtime declarations remain
# separate and are never interpreted as permission to execute a release.
if [[ -z "${2:-}" || -n "${RELEASE_OPERATIONS_FILE:-}" ]]; then
  python3 -B -m scripts.release_operations "$(git merge-base "$base" "$head")" "$head" >"${RELEASE_OPERATIONS_FILE:-$tmp/operations}"
  jq -r '"Components selected: " + ((.releases // [] | map(.component) | join(", ")) | if . == "" then "none" else . end)' "$tmp/plan" >&2
fi
selected=$(jq -r '(.releases // [])[] | .component' "$tmp/plan")
while IFS= read -r component; do
  [[ -n "$component" ]] || continue
  python3 -B -m scripts.artifact_content_storage --component "$component" --candidate-revision "$head" >&2
done <<< "$selected"
if [[ -n "${2:-}" ]]; then
  scripts/emit_traffic_safety_changed.sh "$tmp/paths" "$2" "$base" "$head"
  "$tmp/release" emit-github-output "$tmp/plan" "$2"
  if grep -Eq '^(cmd/fugue-declarative-release/(build|main)(_test)?\.go|internal/declarativerelease/|scripts/(check_release_plan\.sh|verify_registry_image\.py)$|\.github/workflows/ci\.yml$|go\.(mod|sum)$)' "$tmp/paths"; then
    echo "verify_candidate=true" >>"$2"
  fi
  # Independent checks can start before the fixture compiler. Use the same
  # conservative scope as prepush, including for a missing push base.
  python3 -B - "${1:-}" "$tmp/paths" >>"$2" <<'PYTHON'
from pathlib import Path
import sys
from scripts.prepush import declaration_only
from scripts.prepush_shadow import edge_event_scope

print("declaration_only=" + str(declaration_only(sys.argv[1])).lower())
paths = Path(sys.argv[2]).read_text().splitlines()
print("edge_event=" + edge_event_scope(paths))
if "deploy/edge-host/package.json" in paths:
    print("host_publication=true")
enrollment = Path("deploy/environments/production/edge-fleet/enrollment.json")
if str(enrollment) in paths:
    import json
    if json.loads(enrollment.read_text())["action"] != "disabled":
        print("host_enrollment=true")
PYTHON
fi
cat "$tmp/plan"
