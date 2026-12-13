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
selected=$(jq -r '(.releases // [])[] | .component' "$tmp/plan")
while IFS= read -r component; do
  [[ -n "$component" ]] || continue
  python3 -B -m scripts.artifact_content_storage --component "$component" --candidate-revision "$head" >&2
done <<< "$selected"
if [[ -n "${2:-}" ]]; then
  scripts/emit_traffic_safety_changed.sh "$tmp/paths" "$2" "$base" "$head"
  "$tmp/release" emit-github-output "$tmp/plan" "$2"
fi
cat "$tmp/plan"
