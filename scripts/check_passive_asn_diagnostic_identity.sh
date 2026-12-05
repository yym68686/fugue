#!/usr/bin/env bash
set -euo pipefail
base="$BASE_SHA"
if [[ ! "$base" =~ ^[0-9a-f]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then base="$(git rev-parse HEAD^)"; fi
if git diff --quiet "$base" HEAD -- cmd/fugue-observation-identity internal/observationdiagnostics \
  Dockerfile.observation-identity deploy/releases/observation-identity \
  scripts/verify_observation_identity_standby.py scripts/test_verify_observation_identity_standby.py \
  scripts/observe_passive_asn_enrollment_prerequisites.py scripts/test_observe_passive_asn_enrollment_prerequisites.py \
  scripts/deploy_passive_asn_enrollment.py scripts/test_deploy_passive_asn_enrollment.py \
  scripts/prepare_passive_asn_server_diagnostics.py scripts/test_prepare_passive_asn_server_diagnostics.py \
  scripts/prepare_passive_asn_comparison_issuer.py scripts/test_prepare_passive_asn_comparison_issuer.py \
  scripts/verify_passive_asn_worker_binding.py scripts/test_verify_passive_asn_worker_binding.py \
  scripts/prepare_passive_asn_comparison_worker_binding.py scripts/test_prepare_passive_asn_comparison_worker_binding.py \
  scripts/observation_issuer_release.sh scripts/check_passive_asn_diagnostic_identity.sh; then exit 0; fi
go test -race ./cmd/fugue-observation-identity ./internal/observationdiagnostics/...
python3 -B -m unittest scripts.test_verify_observation_identity_standby scripts.test_observe_passive_asn_enrollment_prerequisites scripts.test_deploy_passive_asn_enrollment
python3 -B -m unittest scripts.test_prepare_passive_asn_server_diagnostics
python3 -B -m unittest scripts.test_prepare_passive_asn_comparison_issuer scripts.test_prepare_passive_asn_comparison_worker_binding
config=deploy/releases/observation-identity
if git diff --quiet "$base" HEAD -- "$config"; then exit 0; fi
if test -f "$config/worker-binding-v2.json"; then
  python3 -B -m unittest scripts.test_verify_passive_asn_worker_binding scripts.test_verify_observation_rollback_floor
  previous="$(jq -er '.expectedPreviousManifestSha | select(test("^[a-f0-9]{40}$"))' "$config/intent.json")"
  predecessor="$(mktemp "$RUNNER_TEMP/fugue-observer-binding-lkg.XXXXXXXX")"
  git show "$previous:$config/resources.json" >"$predecessor"
  proof=scripts.verify_passive_asn_worker_binding
  proof_args=()
  if [[ -f "$config/comparison-worker-binding.json" ]]; then
    proof=scripts.prepare_passive_asn_comparison_worker_binding
    if git diff --quiet "$previous" HEAD -- "$config/comparison-worker-binding.json" &&
        ! git diff --quiet "$previous" HEAD -- "$config/backend-admission.json"; then
      proof_args+=(--extend-backends)
    fi
  elif [[ -e "$config/backend-admission.json" || -L "$config/backend-admission.json" ]]; then
    test -f "$config/backend-admission.json" && test ! -L "$config/backend-admission.json"
    proof=scripts.prepare_passive_asn_comparison_issuer
  fi
  python3 -B -m "$proof" validate --rollback-manifest "$predecessor" "${proof_args[@]}"
else
  python3 -B -m scripts.deploy_passive_asn_enrollment validate-manifest
fi
