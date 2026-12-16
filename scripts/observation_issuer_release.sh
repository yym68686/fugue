#!/usr/bin/env bash
# Serialize the issuer release against its exact Git and Worker inputs.
set -euo pipefail

config=deploy/releases/observation-identity
declaration="$config/comparison-worker-binding.json"
backend="$config/backend-admission.json"
phase=${1:?expected fence, select-comparison, comparison-preflight or comparison-verify}

fence() {
  git fetch origin main
  git diff --exit-code HEAD origin/main -- "$config" deploy/releases/components.json deploy/releases/observation-worker \
    Dockerfile.observation-identity cmd/fugue-observation-identity internal/observationdiagnostics \
    scripts/verify_observation_identity_standby.py scripts/deploy_passive_asn_enrollment.py scripts/test_deploy_passive_asn_enrollment.py \
    scripts/observe_passive_asn_enrollment_prerequisites.py scripts/provision_observation_worker_database.py \
    scripts/verify_observation_rollback_floor.py scripts/verify_observation_writer_handoff.py \
    scripts/verify_passive_asn_worker_binding.py scripts/test_verify_passive_asn_worker_binding.py \
    scripts/prepare_passive_asn_comparison_issuer.py scripts/test_prepare_passive_asn_comparison_issuer.py \
    scripts/passive_asn_backend_policy.py scripts/prepare_passive_asn_server_diagnostics.py \
    scripts/prestage_passive_asn_front_accounts.py scripts/check_unselected_dns_roll.py \
    scripts/check_passive_asn_backend_stage.py scripts/publish_platform_acme_lease.py \
    scripts/verify_observation_worker_enrollment.py scripts/prepare_observation_worker_diagnostic_wiring.py \
    scripts/observation_issuer_release.sh scripts/prepare_passive_asn_comparison_worker_binding.py \
    scripts/test_prepare_passive_asn_comparison_worker_binding.py scripts/verify_passive_asn_comparison.py \
    scripts/passive_asn_comparison_access.py scripts/passive_asn_inventory_access.py scripts/passive_asn_serving_evidence.py \
    cmd/fugue-declarative-release internal/declarativerelease \
    .github/workflows/ci.yml .github/actions/deploy-declarative-component \
    ':(exclude,glob)internal/declarativerelease/**/*_test.go'
}

case "$phase" in
  fence) fence; exit ;;
  select-comparison)
    test ! -L "$declaration"
    if [[ ! -e "$declaration" ]]; then exit 0; fi
    test -f "$declaration"
    git rev-parse --verify "$BASE_SHA^{commit}" >/dev/null
    test "$(git rev-parse HEAD^)" = "$BASE_SHA"
    printf '%s\n' "$SELECTED" | jq -e '. == ["observation-identity"]' >/dev/null
    grants=internal/declarativerelease/public_configmaps.json
    # A legacy-to-Pod migration must install the reader and its checks
    # atomically. It cannot grant ownership of any additional resources.
    migration=false
    exclude=(":(exclude)$grants" ':(exclude)scripts/observation_issuer_release.sh'
             ':(exclude)scripts/test_prepare_passive_asn_comparison_worker_binding.py')
    if [[ -f "$backend" ]] && jq -e '.schema == "fugue.passive-asn-backend-admission/v2"' "$backend" >/dev/null; then
      previous=$(jq -er '.expectedPreviousManifestSha | strings | select(test("^[a-f0-9]{40}$"))' "$config/intent.json")
      git merge-base --is-ancestor "$previous" "$BASE_SHA"
      git diff --quiet "$previous" HEAD -- "$grants"
      if git show "$previous:$backend" | jq -e '.schema == "fugue.passive-asn-backend-admission/v1"' >/dev/null; then
        for path in cmd/fugue-observation-identity/{main,main_test}.go \
          scripts/{deploy_passive_asn_enrollment,prepare_passive_asn_comparison_issuer,prepare_passive_asn_comparison_worker_binding,prepare_passive_asn_trial,verify_diagnostic_candidate,check_passive_asn_backend_stage}.py \
          scripts/test_{deploy_passive_asn_enrollment,verify_diagnostic_candidate,check_passive_asn_backend_stage}.py; do
          exclude+=(":(exclude)$path")
        done
        migration=true
      fi
    fi
    changed=$(git diff --name-only "$BASE_SHA" HEAD -- . "${exclude[@]}")
    if [[ "$changed" == "$(printf '%s\n' "$declaration" "$config/intent.json" "$config/resources.json")" ]]; then
      mode=worker
      binding=$declaration
    elif [[ "$changed" == "$(printf '%s\n' "$backend" "$config/intent.json" "$config/resources.json")" ]]; then
      test -f "$backend" && test ! -L "$backend"
      mode=backends
      binding=$backend
    elif [[ "$changed" == "$config/intent.json" ]]; then
      git diff --quiet "$BASE_SHA" HEAD -- "$grants"
      intent="$config/intent.json"
      failed=$(jq -er '.supersedesFailedConfigSha | strings | select(test("^[a-f0-9]{40}$"))' "$intent")
      previous=$(jq -er '.expectedPreviousManifestSha | strings | select(test("^[a-f0-9]{40}$"))' "$intent")
      git merge-base --is-ancestor "$failed" "$BASE_SHA"
      test "$(git log -1 --format=%H "$BASE_SHA" -- "$backend")" = "$failed"
      git diff --quiet "$failed" HEAD -- "$backend" "$config/resources.json" "$declaration"
      test "$(git diff --name-only "$previous" HEAD -- "$backend" "$config/resources.json" "$declaration")" = "$(printf '%s\n' "$backend" "$config/resources.json")"
      test -f "$backend" && test ! -L "$backend"
      mode=backends
    else
      echo 'expected exactly one issuer binding or backend-extension atom' >&2
      exit 1
    fi
    # Only the exact new immutable binding may acquire ownership in this change.
    if [[ "$migration" == false ]] && ! git diff --quiet "$BASE_SHA" HEAD -- "$grants"; then
      test -f "$grants" && test ! -L "$grants"
      name=$(jq -er '.bindingName | strings | select(length > 0)' "$binding")
      git show "$BASE_SHA:$grants" | jq -es --arg name "$name" '
        length == 2 and (.[0] | all(.name != $name)) and
        ((.[0] + [{component:"observation-identity",name:$name}] | sort) == (.[1] | sort))
      ' - "$grants" >/dev/null
    fi
    fence
    python3 -B -c 'import json,sys; from scripts.prepare_passive_asn_comparison_worker_binding import load_declaration; d=load_declaration(json.load(sys.stdin)); print("run="+d["stageRun"], "attempt="+d["stageAttempt"], "revision="+d["workerRevision"], sep="\n")' \
      <"$declaration" >>"$GITHUB_OUTPUT"
    printf 'selected=true\n' >>"$GITHUB_OUTPUT"
    printf 'mode=%s\n' "$mode" >>"$GITHUB_OUTPUT"
    exit 0
    ;;
  comparison-preflight|comparison-verify) ;;
  *) exit 2 ;;
esac

fence
work="$RUNNER_TEMP/fugue-enrollment-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
source="$RUNNER_TEMP/fugue-comparison-stage-source-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
args=(--rollback-manifest "$work/rollback.json"
  --stage-result "$source/evidence/result.json")
case "${COMPARISON_ADMISSION_MODE:?missing exact comparison admission mode}" in
  worker) args+=(--stage-receipt "$source/oci/fugue-observation-worker-artifact-receipt.json") ;;
  backends) args+=(--extend-backends) ;;
  *) exit 2 ;;
esac
proof=scripts.prepare_passive_asn_comparison_worker_binding

if [[ "$phase" == comparison-preflight ]]; then
  mkdir -m 0700 "$work"
  previous=$(jq -er '.expectedPreviousManifestSha | select(test("^[a-f0-9]{40}$"))' "$config/intent.json")
  git show "$previous:$config/resources.json" >"$work/rollback.json"
  python3 -B -m unittest scripts.test_prepare_passive_asn_comparison_worker_binding scripts.test_verify_passive_asn_comparison
  python3 -B -m "$proof" preflight "${args[@]}" >"$work/before.json"
else
  python3 -B -m "$proof" verify "${args[@]}" --before "$work/before.json" --revision "$GITHUB_SHA" \
    --receipt "$RUNNER_TEMP/fugue-component-artifact/fugue-observation-identity-artifact-receipt.json" >"$work/binding.json"
fi
