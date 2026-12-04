#!/usr/bin/env bash
# CI-only guard for staging an Observation Worker without Passive ASN access.
set -euo pipefail

worker=deploy/releases/observation-worker
issuer=deploy/releases/observation-identity
stage="$worker/comparison-stage.json"
phase=${1:?expected select, preflight or verify}

case "$phase" in
  select)
    git rev-parse --verify "$BASE_SHA^{commit}" >/dev/null
    if git diff --quiet "$BASE_SHA" HEAD -- "$stage"; then
      jq -e '[.items[] | select(.kind == "Deployment") |
        .spec.template.spec.containers[].env[]? |
        select(.name == "FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_MODE" and .value == "compare")] | length == 0' "$worker/resources.json" >/dev/null
      exit 0
    fi
    test "$(git rev-parse HEAD^)" = "$BASE_SHA"
    test -f "$stage" && test ! -L "$stage"
    printf '%s\n' "$SELECTED" | jq -e '. == ["observation-worker"]' >/dev/null
    changed=$(git diff --name-only "$BASE_SHA" HEAD)
    jq -e '(keys == ["dnsNodes","schema"] or keys == ["attempt","dnsNodes","schema"]) and
      .schema == "fugue.passive-asn-comparison-stage/v1" and
      (.dnsNodes | type == "array" and length >= 1 and length <= 8 and length == (unique | length)
        and all(.[]; strings and test("^[a-z0-9.-]{1,253}$")))' "$stage" >/dev/null
    if jq -e 'has("attempt")' "$stage" >/dev/null; then
      # A stale-before-write release can be reissued without altering its
      # workload, predecessor, DNS review or writer permission boundary.
      test "$changed" = "$(printf '%s\n' "$stage" "$worker/intent.json")"
      git show "$BASE_SHA:$stage" | jq -e --slurpfile next "$stage" '
        ((.attempt // 1) + 1) as $attempt | $attempt <= 100 and
        $next == [(. + {attempt: $attempt})]' >/dev/null
      git show "$BASE_SHA:$worker/intent.json" | jq -e --slurpfile next "$worker/intent.json" '
        (has("supersedesFailedConfigSha") | not) and $next == [(.generation += 1)]' >/dev/null
    else
      test "$changed" = "$(printf '%s\n' "$stage" "$worker/intent.json" "$worker/resources.json")"
    fi
    printf 'selected=true\n' >>"$GITHUB_OUTPUT"
    exit 0
    ;;
  preflight|verify) ;;
  *) exit 2 ;;
esac

git fetch origin main
python3 -B -m scripts.verify_observation_release_revision HEAD origin/main
work="$RUNNER_TEMP/fugue-passive-asn-stage-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
helper=$(jq -er '.issuerImage' "$worker/enrollment-only.json")
node_names=$(jq -er '.dnsNodes[]' "$stage")
common=(--database "$worker/database.json" --standby-manifest "$work/standby.json" --enrolled-manifest "$work/enrolled.json"
  --comparison-manifest "$worker/resources.json" --release "$issuer/enrollment-observation.json"
  --admission "$issuer/worker-binding-v2.json" --helper-image "$helper")
while IFS= read -r node; do common+=(--dns-node "$node"); done < <(printf '%s\n' "$node_names")

if [[ "$phase" == preflight ]]; then
  mkdir -m 0700 "$work"
  standby=$(jq -er '.worker.revision | select(test("^[a-f0-9]{40}$"))' "$issuer/enrollment-observation.json")
  predecessor=$(jq -er '.workerRevision | select(test("^[a-f0-9]{40}$"))' "$issuer/worker-binding-v2.json")
  git show "$standby:$worker/resources.json" >"$work/standby.json"
  git show "$predecessor:$worker/resources.json" >"$work/enrolled.json"
  python3 -B -m scripts.verify_passive_asn_comparison stage-preflight "${common[@]}" \
    --intent "$worker/intent.json" >"$work/before.json"
else
  python3 -B -m scripts.verify_passive_asn_comparison staged "${common[@]}" \
    --credential unavailable --before "$work/before.json" --revision "$GITHUB_SHA" \
    --receipt "$RUNNER_TEMP/fugue-component-artifact/fugue-observation-worker-artifact-receipt.json" >"$work/result.json"
fi
