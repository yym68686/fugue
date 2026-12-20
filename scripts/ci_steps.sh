#!/usr/bin/env bash
set -euo pipefail

prepush_tls_issuer_rehearsal() {
  set -euo pipefail
  base="$BASE_SHA"
  if [[ ! "$base" =~ ^[0-9a-f]{40}$ || "$base" == 0000000000000000000000000000000000000000 ]]; then base="$(git rev-parse HEAD^)"; fi
  if git diff --quiet "$base" HEAD -- scripts/ci_postgres.sh Dockerfile.tls-issuer cmd/fugue-tls-issuer deploy/releases/{components.json,tls-issuer} internal/{model,store/contract,tlscertificate,tlsissuer,tlsissuance} internal/schemamigrate/tls_issuer_worker.sql internal/schemamigrate/tls_issuer_activate.sql scripts/apply_tls_issuer_handoff.py scripts/test_apply_tls_issuer_handoff.py scripts/provision_tls_issuer.py scripts/verify_tls_issuer.py .github/workflows/ci.yml; then exit 0; fi
  source scripts/ci_postgres.sh
  start_ci_postgres
  for arch in amd64 arm64; do
    dependencies="$(GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go list -deps ./cmd/fugue-tls-issuer)"
    if grep -Fxq fugue/internal/store <<< "$dependencies"; then
      echo 'TLS Issuer must build without the control-plane Store' >&2
      exit 1
    fi
  done
  python3 -B -m unittest scripts.test_apply_tls_issuer_handoff
  go test -count=1 ./internal/tlsissuer ./internal/tlsissuance ./cmd/fugue-tls-issuer
  docker build --platform linux/amd64 --file Dockerfile.tls-issuer --tag fugue-tls-issuer:ci .
  test "$(docker image inspect --format '{{.Config.User}}' fugue-tls-issuer:ci)" = '65532:65532'
  echo 'verified=true' >> "$GITHUB_OUTPUT"
}

prepush_postgres_fast_drain() {
  set -euo pipefail
  base="$BASE_SHA"
  if [[ ! "$base" =~ ^[0-9a-f]{40}$ || "$base" == 0000000000000000000000000000000000000000 ]]; then base="$(git rev-parse HEAD^)"; fi
  if git diff --quiet "$base" HEAD -- internal/pgimage internal/controller/postgres_image_fast_drain.go internal/controller/postgres_image_migration.go scripts/smoke_postgres_image_fast_drain.py; then exit 0; fi
  dir="$(mktemp -d "$RUNNER_TEMP/fugue-postgres-drain.XXXXXX")"
  cluster="fugue-baked-${GITHUB_SHA:0:12}"
  config="$dir/kubeconfig"
  curl -fsSL --retry 3 https://github.com/kubernetes-sigs/kind/releases/download/v0.27.0/kind-linux-amd64 -o "$dir/kind"
  echo "a6875aaea358acf0ac07786b1a6755d08fd640f4c79b7a2e46681cc13f49a04b  $dir/kind" | sha256sum -c -
  curl -fsSL --retry 3 https://dl.k8s.io/release/v1.32.2/bin/linux/amd64/kubectl -o "$dir/kubectl"
  echo "4f6a959dcc5b702135f8354cc7109b542a2933c46b808b248a214c1f69f817ea  $dir/kubectl" | sha256sum -c -
  chmod 755 "$dir/kind" "$dir/kubectl"
  export PATH="$dir:$PATH"
  trap 'kind delete cluster --name "$cluster" --kubeconfig "$config"' EXIT
  kind create cluster --name "$cluster" --kubeconfig "$config" \
    --image kindest/node:v1.32.2@sha256:142f543559cc55d64e1ab9341df08e5ced84bd2e893736da8f51320f26f5950b --wait 120s
  curl -fsSL --retry 3 \
    https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/23eae00cd7aad82978397798dd27b600eb25ae3d/releases/cnpg-1.29.0.yaml \
    -o "$dir/cnpg-upstream.yaml"
  python3 -m scripts.smoke_postgres_image_fast_drain --cluster-name "$cluster" --kubeconfig "$config" \
    --revision "$GITHUB_SHA" --operator-manifest "$dir/cnpg-upstream.yaml" \
    --release deploy/environments/production/cnpg-controller/release.json
}

front_replacement_plan_select() {
  set -euo pipefail
  base="$BASE_SHA"
  if ! [[ "$base" =~ ^[0-9a-f]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then
    base="$(git rev-parse HEAD^)"
  fi
  mapfile -t declarations < <(git diff --name-only "$base" HEAD -- deploy/environments/production/front-executor-replacement)
  mapfile -t retirements < <(git diff --name-only "$base" HEAD -- deploy/environments/production/front-hostport-retirement)
  mapfile -t idle < <(git diff --name-only "$base" HEAD -- deploy/environments/production/idle-front-standby-release)
  if (( ${#declarations[@]} + ${#retirements[@]} + ${#idle[@]} > 1 )); then
    echo 'one physical Front replacement atom is required' >&2
    exit 1
  fi
  if (( ${#idle[@]} == 1 )); then
    config="${idle[0]}"
    [[ "$config" =~ ^deploy/environments/production/idle-front-standby-release/[a-z0-9][a-z0-9-]*\.json$ ]]
    test -f "$config" && test ! -L "$config"
    git diff --quiet "$base" HEAD -- deploy/releases deploy/environments/production/node-worker-handoff deploy/environments/production/front-serving-handoff deploy/environments/production/front-serving-stage deploy/environments/production/front-probe-transport deploy/environments/production/front-transport-transition internal/edge/component
    python3 -m scripts.release_idle_front_standby validate "$config"
    echo "idle_standby_config=$config" >> "$GITHUB_OUTPUT"
  fi
  if (( ${#retirements[@]} == 1 )); then
    config="${retirements[0]}"
    [[ "$config" =~ ^deploy/environments/production/front-hostport-retirement/[a-z0-9][a-z0-9-]*\.json$ ]]
    test -f "$config" && test ! -L "$config"
    git diff --quiet "$base" HEAD -- deploy/releases deploy/environments/production/node-worker-handoff deploy/environments/production/front-serving-handoff deploy/environments/production/front-serving-stage deploy/environments/production/front-probe-transport deploy/environments/production/front-transport-transition internal/edge/component
    python3 -m scripts.retire_front_hostport validate "$config"
    echo "hostport_config=$config" >> "$GITHUB_OUTPUT"
  fi
  if (( ${#declarations[@]} == 1 )); then
    config="${declarations[0]}"
    [[ "$config" =~ ^deploy/environments/production/front-executor-replacement/[a-z0-9][a-z0-9-]*\.json$ ]]
    python3 -m scripts.replace_front_executor validate "$config"
    echo "config=$config" >> "$GITHUB_OUTPUT"
    echo 'selected=true' >> "$GITHUB_OUTPUT"
  fi
}

cnpg_baked_postgres_build() {
  set -euo pipefail
  python3 -m unittest scripts.test_baked_postgres scripts.test_release_external_controller
  # Reuse the existing public artifact package. A new private package
  # would need new pull credentials in every tenant namespace.
  operand="$IMAGE_REPOSITORY:18.3-baked-$SOURCE_SHA"
  docker buildx build --platform linux/amd64,linux/arm64 --file Dockerfile.postgres-baked-manager \
    --label "org.opencontainers.image.revision=$SOURCE_SHA" \
    --label "org.opencontainers.image.source=https://github.com/${GITHUB_REPOSITORY}" \
    --tag "$operand" --metadata-file "$RUNNER_TEMP/baked-postgres-build.json" --push .
  digest="$(python3 -c 'import json,os; print(json.load(open(os.environ["RUNNER_TEMP"]+"/baked-postgres-build.json"))["containerimage.digest"])')"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]
  python3 scripts/verify_baked_postgres.py "$operand@$digest" "$SOURCE_SHA" \
    --catalog third_party/cloudnative-pg/baked-postgres-images.json \
    --previous-release deploy/environments/production/cnpg-controller/release.json > "$RUNNER_TEMP/baked-postgres-verification.json"
  # Independently verify anonymous metadata/layer access, not just the
  # publishing token's access. Never activate an unpullable operand.
  env -u FUGUE_REGISTRY_USERNAME -u FUGUE_REGISTRY_PASSWORD python3 scripts/verify_registry_image.py \
    --image "$IMAGE_REPOSITORY@$digest" --expected-revision "$SOURCE_SHA" > "$RUNNER_TEMP/baked-postgres-public-pull.json"
}

cnpg_candidate_rehearsal() {
  set -euo pipefail
  curl --fail --silent --show-error --location --retry 3 https://github.com/kubernetes-sigs/kind/releases/download/v0.27.0/kind-linux-amd64 -o "$RUNNER_TEMP/kind"
  echo "a6875aaea358acf0ac07786b1a6755d08fd640f4c79b7a2e46681cc13f49a04b  $RUNNER_TEMP/kind" | sha256sum -c -
  chmod 755 "$RUNNER_TEMP/kind"
  curl --fail --silent --show-error --location --retry 3 https://dl.k8s.io/release/v1.32.2/bin/linux/amd64/kubectl -o "$RUNNER_TEMP/kubectl"
  echo "4f6a959dcc5b702135f8354cc7109b542a2933c46b808b248a214c1f69f817ea  $RUNNER_TEMP/kubectl" | sha256sum -c -
  chmod 755 "$RUNNER_TEMP/kubectl"
  export PATH="$RUNNER_TEMP:$PATH"
  cluster="fugue-baked-${SOURCE_SHA:0:12}"
  "$RUNNER_TEMP/kind" create cluster --name "$cluster" --kubeconfig "$RUNNER_TEMP/cnpg-rehearsal.kubeconfig" \
    --image kindest/node:v1.32.2@sha256:142f543559cc55d64e1ab9341df08e5ced84bd2e893736da8f51320f26f5950b --wait 120s
  curl --fail --silent --show-error --location --retry 3 \
    https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/23eae00cd7aad82978397798dd27b600eb25ae3d/releases/cnpg-1.29.0.yaml \
    -o "$RUNNER_TEMP/cnpg-upstream.yaml"
  candidate="$(python3 -c 'import json,os; print(json.load(open(os.environ["RUNNER_TEMP"]+"/cnpg-verification.json"))["candidate_image"])')"
  python3 scripts/smoke_cnpg_baked_manager.py --kubeconfig "$RUNNER_TEMP/cnpg-rehearsal.kubeconfig" \
    --cluster-name "$cluster" --candidate "$candidate" --revision "$SOURCE_SHA" \
    --catalog third_party/cloudnative-pg/baked-postgres-images.json --operator-manifest "$RUNNER_TEMP/cnpg-upstream.yaml" > "$RUNNER_TEMP/cnpg-smoke.json"
  python3 scripts/verify_cnpg_candidate.py "$candidate" "$SOURCE_SHA" \
    third_party/cloudnative-pg/baked-postgres-images.json "$RUNNER_TEMP/baked-postgres-verification.json" \
    "$RUNNER_TEMP/cnpg-smoke.json" > "$RUNNER_TEMP/cnpg-verification.json"
}

deploy_observation_identity_binding() {
  set -euo pipefail
  jq -e '. == ["observation-identity"]' <<<"$SELECTED" >/dev/null
  bash scripts/observation_issuer_release.sh fence
  python3 -B -m unittest scripts.test_verify_observation_identity_standby scripts.test_deploy_passive_asn_enrollment
  config=deploy/releases/observation-identity
  previous="$(jq -er '.expectedPreviousManifestSha | select(test("^[a-f0-9]{40}$"))' "$config/intent.json")"
  mkdir -m 0700 "$RUNNER_TEMP/fugue-enrollment-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
  work="$RUNNER_TEMP/fugue-enrollment-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
  git show "$previous:$config/resources.json" >"$work/rollback.json"
  if test -f "$config/worker-binding-v2.json"; then
    test ! -L "$config/worker-binding-v2.json"
    git diff --quiet "$previous" HEAD -- "$config/enrollment-observation.json" "$config/enrollment-network.json"
    previous_worker="$(jq -er '.worker.revision | select(test("^[a-f0-9]{40}$"))' "$config/enrollment-observation.json")"
    git show "$previous_worker:deploy/releases/observation-worker/resources.json" >"$work/worker-rollback.json"
    python3 -B -m unittest scripts.test_verify_passive_asn_worker_binding scripts.test_verify_observation_worker_enrollment \
      scripts.test_verify_observation_rollback_floor
    proof=scripts.verify_passive_asn_worker_binding
    if [[ -e "$config/backend-admission.json" || -L "$config/backend-admission.json" ]]; then
      test -f "$config/backend-admission.json" && test ! -L "$config/backend-admission.json"
      git diff --quiet "$previous" HEAD -- "$config/worker-binding-v2.json"
      python3 -B -m unittest scripts.test_prepare_passive_asn_comparison_issuer
      proof=scripts.prepare_passive_asn_comparison_issuer
      echo 'backend_admission=true' >>"$GITHUB_OUTPUT"
    fi
    python3 -B -m "$proof" preflight --rollback-manifest "$work/rollback.json" \
      --worker-rollback-manifest "$work/worker-rollback.json" >"$work/before.json"
    echo 'worker_v2=true' >>"$GITHUB_OUTPUT"
    worker_renewal="$(jq -er '.continuousRenewalObservation | select(. == "required" or . == "skipped")' "$work/before.json")"
    echo "worker_renewal=$worker_renewal" >>"$GITHUB_OUTPUT"
  else
    kubectl auth can-i create pods --subresource=portforward -n fugue-system --quiet
    kubectl auth can-i create serviceaccounts --subresource=token -n fugue-system --quiet
    python3 -B -m scripts.deploy_passive_asn_enrollment preflight --rollback-manifest "$work/rollback.json" >"$work/before.json"
  fi
}

deploy_observation_worker_enrollment() {
  set -euo pipefail
  worker=deploy/releases/observation-worker
  declaration="$worker/enrollment-only.json"
  recovery="$worker/enrollment-recovery.json"
  if git diff --quiet "$BASE_SHA" HEAD -- "$declaration" "$recovery"; then exit 0; fi
  test "$(git rev-parse HEAD^)" = "$BASE_SHA"
  test -f "$declaration" && test ! -L "$declaration"
  jq -e '. == ["observation-worker"]' <<<"$SELECTED" >/dev/null
  jq -e 'keys == ["issuerImage","issuerRevision","schema"] and .schema == "fugue.observation-worker.enrollment-only/v1"' "$declaration" >/dev/null
  if ! git diff --quiet "$BASE_SHA" HEAD -- "$recovery"; then
    test -f "$recovery" && test ! -L "$recovery"
    failed="$(jq -er '.supersedesFailedConfigSha | strings | select(test("^[a-f0-9]{40}$"))' "$worker/intent.json")"
    git merge-base --is-ancestor "$failed" "$BASE_SHA"
    git diff --exit-code "$failed" HEAD -- "$declaration" "$worker/resources.json" "$worker/database.json" \
      Dockerfile.observation-worker cmd/fugue-observation-worker internal/observationstorage \
      internal/schemamigrate scripts/provision_observation_worker_database.py \
      scripts/provision_observation_heartbeat_retention.py scripts/provision_observation_sample_retention.py \
      scripts/provision_quality_evidence_retention.py
    jq -e '.schema == "fugue.observation-worker.enrollment-recovery/v1" and
      (.failedRun | type == "string" and test("^[1-9][0-9]{5,19}$")) and
      (.failedAttempt | type == "string" and test("^[1-9][0-9]{0,4}$"))' "$recovery" >/dev/null
    printf 'run=%s\nattempt=%s\n' "$(jq -er .failedRun "$recovery")" "$(jq -er .failedAttempt "$recovery")" >>"$GITHUB_OUTPUT"
    echo 'recovery=true' >>"$GITHUB_OUTPUT"
  else
    jq -e 'has("supersedesFailedConfigSha") | not' "$worker/intent.json" >/dev/null
  fi
  echo 'selected=true' >>"$GITHUB_OUTPUT"
}

deploy_database_import_recovery() {
  set -euo pipefail
  dir=deploy/releases/database-import-worker
  if git diff --quiet "$BASE_SHA" HEAD -- "$dir/intent.json"; then exit 0; fi
  test -f "$dir/recovery-observation.json" || exit 0
  if git diff --quiet "$BASE_SHA" HEAD -- "$dir/recovery-observation.json"; then exit 0; fi
  jq -e 'keys == ["handoffRun", "predecessorRun", "schema"] and .schema == "fugue.database-import-worker-recovery/v1" and
    ([.predecessorRun, .handoffRun] | all(strings and test("^[1-9][0-9]{5,19}$")))' "$dir/recovery-observation.json" >/dev/null
  run=$(jq -er .predecessorRun "$dir/recovery-observation.json")
  handoff=$(jq -er .handoffRun "$dir/recovery-observation.json")
  revision=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$dir/intent.json")
  test "$run" = "$(jq -er .workerReleaseRun "$dir/writer-handoff.json")"
  test "$revision" = "$(jq -er .workerRevision "$dir/writer-handoff.json")"
  echo "run=$run" >> "$GITHUB_OUTPUT"
  echo "handoff=$handoff" >> "$GITHUB_OUTPUT"
  echo "revision=$revision" >> "$GITHUB_OUTPUT"
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_tls_issuer_recovery() {
  set -euo pipefail
  dir=deploy/releases/tls-issuer
  if git diff --quiet "$BASE_SHA" HEAD -- "$dir/intent.json" || git diff --quiet "$BASE_SHA" HEAD -- "$dir/recovery-observation.json"; then exit 0; fi
  generation=$(jq -e '.generation | select(type == "number" and . > 0 and floor == .)' "$dir/intent.json")
  jq -e --argjson generation "$generation" 'keys == ["generation", "handoffRun", "predecessorRun", "schema"] and
    (.schema == "fugue.tls-issuer-worker-recovery/v1" or .schema == "fugue.tls-issuer-worker-recovery/v2") and .generation == $generation and
    ([.predecessorRun, .handoffRun] | all(strings and test("^[1-9][0-9]{5,19}$")))' "$dir/recovery-observation.json" >/dev/null
  run=$(jq -er .predecessorRun "$dir/recovery-observation.json")
  handoff=$(jq -er .handoffRun "$dir/recovery-observation.json")
  revision=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$dir/intent.json")
  first_run=$(jq -er .workerRun "$dir/writer-handoff.json")
  first_revision=$(jq -er .workerRevision "$dir/writer-handoff.json")
  if [[ $(jq -er .schema "$dir/recovery-observation.json") == fugue.tls-issuer-worker-recovery/v1 ]]; then
    test "$run" = "$first_run"
    test "$revision" = "$first_revision"
  else
    test "$run" != "$first_run"
    test "$revision" != "$first_revision"
    echo 'subsequent=true' >> "$GITHUB_OUTPUT"
  fi
  echo "run=$run" >> "$GITHUB_OUTPUT"
  echo "handoff=$handoff" >> "$GITHUB_OUTPUT"
  echo "revision=$revision" >> "$GITHUB_OUTPUT"
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_backup_execution_predecessor() {
  set -euo pipefail
  directory=deploy/releases/backup-execution-worker
  git fetch origin main
  filter='[.components[] | select(.id == "backup-execution-worker")] | if length == 1 then .[0] else error("missing backup execution worker registration") end'
  bound=$(jq -cSe "$filter" deploy/releases/components.json)
  current=$(git show origin/main:deploy/releases/components.json | jq -cSe "$filter")
  test "$bound" = "$current"
  roots=$(jq -er '.sourceRoots[]' <<< "$bound")
  mapfile -t source_roots <<< "$roots"
  git diff --exit-code HEAD origin/main -- "$directory" .github/workflows/ci.yml \
    scripts/ci_steps.sh scripts/{provision_backup_execution_source,provision_backup_execution,provision_observation_worker_database,verify_backup_execution_rollout,apply_backup_execution_handoff,verify_observation_rollback_floor,verify_observation_writer_handoff}.py \
    deploy/environments/production/cnpg-controller/release.json internal/appmanageddb "${source_roots[@]}"
  previous=$(jq -er '.expectedPreviousPresent | select(type=="boolean") | tostring' "$directory/intent.json")
  mode=$(jq -er '[.items[] | select(.kind=="Deployment") | .spec.template.spec.containers[].env[] | select(.name=="FUGUE_BACKUP_EXECUTION_MODE") | .value] | select(length==1) | .[0]' "$directory/resources.json")
  maintenance=$(jq -er '[.items[] | select(.kind=="Deployment") | .spec.template.spec.containers[].env[] | select(.name=="FUGUE_BACKUP_MAINTENANCE_CAPABILITIES") | .value] | if length==0 then "false" elif length==1 and .[0]=="true" then .[0] else error("invalid backup maintenance capability switch") end' "$directory/resources.json")
  if [[ "$mode" == standby ]]; then
    test "$previous" = false
    test "$maintenance" = false
    existing=$(kubectl -n fugue-system get deployment fugue-backup-execution-worker --ignore-not-found -o name)
    test -z "$existing"
    python3 -B -m scripts.provision_backup_execution "$directory/database.json"
  else
    test "$mode" = enabled && test "$previous" = true
    live_mode=$(kubectl -n fugue-system get deployment fugue-backup-execution-worker -o json | jq -er '[.spec.template.spec.containers[].env[] | select(.name=="FUGUE_BACKUP_EXECUTION_MODE") | .value] | select(length==1) | .[0]')
    if [[ "$live_mode" == standby ]]; then
      python3 -B -m scripts.provision_backup_execution "$directory/database.json" --with-cleanup
      python3 -B -m scripts.provision_backup_execution_source "$directory/database.json"
    else
      test "$live_mode" = enabled
      # New schemas and new object owners are not covered by older per-schema
      # default grants. Reconcile the bound login before restarting any Pod.
      kubectl -n fugue-system get deployment fugue-backup-execution-worker -o json |
        jq -e --slurpfile intent "$directory/intent.json" '
          $intent[0] as $i | .spec.template as $t |
          .metadata.deletionTimestamp == null and .spec.replicas == 1 and
          .metadata.annotations["fugue.pro/production-config-sha"] == $i.expectedPreviousConfigSha and
          $t.metadata.annotations["fugue.pro/source-commit"] == $i.expectedPreviousManifestSha and
          $t.metadata.annotations["fugue.pro/oci-revision"] == $i.expectedPreviousOciRevision and
          [$t.spec.containers[] | select(.name == "backup-execution-worker").image] ==
            ["ghcr.io/yym68686/fugue-backup-execution-worker@" + $i.expectedPreviousImageDigest]' >/dev/null
      prior_revision=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$directory/intent.json")
      git cat-file -e "$prior_revision^{commit}"
      if [[ "$maintenance" == true ]] && ! git diff --quiet "$prior_revision" HEAD -- \
          internal/schemamigrate/{backup_execution_worker,backup_execution_cleanup_worker,backup_maintenance_worker}.sql; then
        python3 -B -m scripts.provision_backup_execution "$directory/database.json" --upgrade-protection
        echo 'protection_upgraded=true' >> "$GITHUB_OUTPUT"
      else
        python3 -B -m scripts.provision_backup_execution "$directory/database.json" --verify-enabled
      fi
      python3 -B -m scripts.provision_backup_execution_source "$directory/database.json" --existing
    fi
    if [[ "$maintenance" == true ]]; then
      test "$live_mode" = enabled
      python3 -B -m scripts.provision_backup_execution "$directory/database.json" --with-maintenance
    fi
  fi
}

deploy_backup_execution_rollout() {
  set -euo pipefail
  directory=deploy/releases/backup-execution-worker
  declaration="$directory/rollout-observation.json"
  if git diff --quiet "$BASE_SHA" HEAD -- "$declaration"; then exit 0; fi
  test "$(git rev-parse HEAD^)" = "$BASE_SHA"
  test -f "$declaration" && test ! -L "$declaration"
  jq -e '. == ["backup-execution-worker"]' <<< "$RELEASES" >/dev/null
  jq -er 'select((keys == ["apiRevision", "apiRun", "predecessorRun", "schema"] or
      (keys == ["apiRevision", "apiRun", "maintenanceActive", "predecessorRun", "schema"] and .maintenanceActive == true) or
      (keys == ["apiRevision", "apiRun", "maintenanceStandby", "predecessorRun", "schema"] and .maintenanceStandby == true) or
      (keys == ["apiRevision", "apiRun", "maintenanceRollback", "maintenanceStandby", "predecessorRun", "schema"] and
        .maintenanceStandby == true and .maintenanceRollback == true))
    and .schema == "fugue.backup-execution-worker-rollout/v1"
    and ([.apiRun, .predecessorRun] | all(strings and test("^[1-9][0-9]{5,19}$")))
    and (.apiRevision | strings and test("^[a-f0-9]{40}$"))) |
    "api_run=\(.apiRun)", "api_revision=\(.apiRevision)", "predecessor_run=\(.predecessorRun)",
    "maintenance_standby=\(.maintenanceStandby // false)",
    "maintenance_rollback=\(.maintenanceRollback // false)",
    "maintenance_active=\(.maintenanceActive // false)", "selected=true"' \
    "$declaration" >> "$GITHUB_OUTPUT"
  previous=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$directory/intent.json")
  # The execution bundle retains the original build receipt after the build artifact expires.
  provenance=$(python3 -B -m scripts.select_app_mail_receipt backup-execution-worker "$previous")
  read -r run attempt <<< "$provenance"
  test "$run" = "$(jq -er '.predecessorRun' "$declaration")"
  echo "predecessor_artifact=fugue-backup-execution-worker-execution-$run-$attempt" >> "$GITHUB_OUTPUT"
  echo "previous=$previous" >> "$GITHUB_OUTPUT"
}

deploy_backup_inventory_recovery() {
  set -euo pipefail
  dir=deploy/releases/backup-inventory-worker
  recovery="$dir/recovery-observation.json"
  if git diff --quiet "$BASE_SHA" HEAD -- "$recovery"; then exit 0; fi
  test -f "$recovery" && test ! -L "$recovery"
  mode=$(jq -er 'def run: strings and test("^[1-9][0-9]{5,19}$");
    select(([.predecessorRun, .apiRun] | all(run)) and (.apiRevision | strings and test("^[a-f0-9]{40}$"))) |
    if keys == ["apiRevision", "apiRun", "handoffRun", "predecessorRun", "schema"] and
      .schema == "fugue.backup-inventory-worker-recovery/v1" and (.handoffRun | run) then "handoff"
    elif keys == ["apiRevision", "apiRun", "predecessorRun", "schema"] and
      .schema == "fugue.backup-inventory-worker-recovery/v2" then "active"
    else empty end' "$recovery")
  previous=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$dir/intent.json")
  if [[ "$mode" == handoff ]]; then
    test "$previous" = "$(jq -er .worker.revision "$dir/writer-handoff.json")"
    echo "handoff_run=$(jq -er .handoffRun "$recovery")" >> "$GITHUB_OUTPUT"
  elif [[ "$RELEASES_API" == true ]]; then
    echo 'Active backup inventory verification requires an independent worker release.' >&2
    exit 1
  fi
  echo "previous=$previous" >> "$GITHUB_OUTPUT"
  echo "predecessor_run=$(jq -er .predecessorRun "$recovery")" >> "$GITHUB_OUTPUT"
  echo "api_run=$(jq -er .apiRun "$recovery")" >> "$GITHUB_OUTPUT"
  echo "api_revision=$(jq -er .apiRevision "$recovery")" >> "$GITHUB_OUTPUT"
  echo "mode=$mode" >> "$GITHUB_OUTPUT"
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_api_signed_heartbeat_before() {
  set -euo pipefail
  executor=cmd/fugue-api/main.go
  marker='go store.RunObservationRetention('
  if [[ $(< "$executor") == *"$marker"* ]]; then exit 0; fi
  previous=$(jq -er '.expectedPreviousConfigSha | strings | select(test("^[0-9a-f]{40}$"))' deploy/releases/api/intent.json)
  source=$(git show "$previous:$executor")
  if [[ "$source" != *"$marker"* ]]; then exit 0; fi
  dir=deploy/releases/observation-worker
  python3 -B -m unittest scripts.test_verify_signed_heartbeat_retention_api_rollout
  python3 -B -m scripts.verify_signed_heartbeat_retention_api_rollout "$dir/database.json" \
    "$dir/signed-heartbeat-retention-handoff.json" deploy/releases/api/intent.json \
    deploy/environments/production/storage-policy/policy.json deploy/environments/production/observability/scrape-policy.json \
    --grant-status-read deploy/releases/storage-audit-worker/database.json \
    > "$RUNNER_TEMP/fugue-signed-heartbeat-before-api-rollout.json"
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_api_app_mail_receipts() {
  set -euo pipefail
  source=cmd/fugue-api/main.go
  marker='server.RunAppMailReconciler(ctx)'
  if [[ $(< "$source") == *"$marker"* ]]; then exit 0; fi
  intent=deploy/releases/api/intent.json
  previous=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$intent")
  if [[ $(git show "$previous:$source") != *"$marker"* ]]; then exit 0; fi
  declaration=deploy/releases/controller/app-mail-reconcile-handoff.json
  activation=$(git log -1 --format=%H -- "$declaration")
  test "$(git show "$activation:$declaration")" = "$(< "$declaration")"
  python3 -B -m unittest scripts.test_select_app_mail_receipt
  provenance=$(python3 -B -m scripts.select_app_mail_receipt handoff "$activation")
  read -r run attempt <<< "$provenance"
  echo "handoff_run=$run" >> "$GITHUB_OUTPUT"
  echo "handoff_artifact=fugue-app-mail-reconcile-handoff-$run-$attempt" >> "$GITHUB_OUTPUT"
  observation=deploy/releases/api/app-mail-rollout-observation.json
  if [[ -f "$observation" ]]; then
    jq -e 'keys == ["controllerRevision", "schema"] and .schema=="fugue.app-mail-api-rollout/v1"' "$observation" >/dev/null
    controller=$(jq -er '.controllerRevision | strings | select(test("^[a-f0-9]{40}$"))' "$observation")
    provenance=$(python3 -B -m scripts.select_app_mail_receipt controller "$controller")
    read -r controller_run _ <<< "$provenance"
    echo "controller_run=$controller_run" >> "$GITHUB_OUTPUT"
    echo "controller=$controller" >> "$GITHUB_OUTPUT"
  fi
}

deploy_api_backup_credential() {
  set -euo pipefail
  definition=deploy/releases/api/deployment.json
  variable=FUGUE_BACKUP_CREDENTIAL_ENCRYPTION_KEY
  has_key() {
    jq -e --arg name "$variable" '[.items[] | select(.kind=="Deployment" and .metadata.name=="fugue-fugue-api")
      | .spec.template.spec.containers[] | select(.name=="api") | .env[]? | select(.name==$name)] | length==1' >/dev/null
  }
  if ! has_key < "$definition"; then exit 0; fi
  deadline=$((SECONDS + 60))
  while ! kubectl --request-timeout=5s get --raw=/readyz >/dev/null; do
    if (( SECONDS >= deadline )); then
      echo 'Kubernetes API did not become ready for the backup credential authorization check' >&2
      exit 1
    fi
    sleep 2
  done
  kubectl --request-timeout=10s -n fugue-system auth can-i get secrets/fugue-backup-credential-envelope \
    --as=system:serviceaccount:fugue-system:fugue-release-guardian
  previous=$(jq -er '.expectedPreviousManifestSha | strings | select(test("^[a-f0-9]{40}$"))' deploy/releases/api/intent.json)
  prior=$(git show "$previous:$definition")
  if has_key <<< "$prior"; then exit 0; fi
  git fetch origin main
  git diff --exit-code HEAD origin/main -- "$definition" deploy/releases/api/intent.json \
    deploy/releases/guardian/resources.json deploy/releases/backup-inventory-worker/database.json \
    scripts/{provision_backup_inventory,prepare_backup_inventory_credentials,provision_observation_worker_database}.py
  python3 -B -m scripts.provision_backup_inventory deploy/releases/backup-inventory-worker/database.json --prepare-key
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_api_backup_execution_cleanup() {
  set -euo pipefail
  declaration=deploy/releases/api/backup-execution-cleanup.json
  source=cmd/fugue-api/main.go
  intent=deploy/releases/api/intent.json
  fence=deploy/releases/api/backup-maintenance-fence-observation.json
  external=deploy/releases/api/backup-maintenance-cleanup.json
  definition=deploy/releases/api/deployment.json
  previous=$(jq -er '.expectedPreviousOciRevision | strings | select(test("^[a-f0-9]{40}$"))' "$intent")
  external_maintenance() {
    jq -e '[.items[] | select(.kind == "Deployment") | .spec.template.spec.containers[] |
      select(.name == "api") | .env[] | select(.name == "FUGUE_EXTERNAL_BACKUP_MAINTENANCE")] ==
      [{"name":"FUGUE_EXTERNAL_BACKUP_MAINTENANCE","value":"true"}]' >/dev/null
  }
  maintenance=false
  if external_maintenance <"$definition" && ! external_maintenance < <(git show "$previous:$definition"); then
    test -f "$external" && test ! -L "$external"
    test "$(jq -er '.schema' "$external")" = fugue.backup-maintenance-api-cleanup/v1
    declaration="$external"
  elif ! git diff --quiet HEAD^ HEAD -- "$fence" && [[ -f "$fence" && ! -L "$fence" ]]; then
    declaration="$fence"
    maintenance=true
  else
    if [[ $(< "$source") == *'.StartBackgroundBackups('* ]]; then exit 0; fi
    if [[ $(git show "$previous:$source") != *'.StartBackgroundBackups('* ]]; then exit 0; fi
  fi
  jq -e '[.items[] | select(.kind == "Deployment") | .spec.template.spec.containers[] |
    select(.name == "api") | .env[] | select(.name == "FUGUE_EMBEDDED_BACKUP_EXECUTION")] ==
    [{"name":"FUGUE_EMBEDDED_BACKUP_EXECUTION","value":"false"}]' deploy/releases/api/deployment.json >/dev/null
  worker=$(jq -er '.workerRevision | strings | select(test("^[a-f0-9]{40}$"))' "$declaration")
  git merge-base --is-ancestor "$worker" HEAD^
  provenance=$(python3 -B -m scripts.select_app_mail_receipt backup-execution-worker "$worker")
  read -r run attempt <<< "$provenance"
  echo "run=$run" >> "$GITHUB_OUTPUT"
  echo "declaration=$declaration" >> "$GITHUB_OUTPUT"
  echo "maintenance=$maintenance" >> "$GITHUB_OUTPUT"
  echo "artifact=fugue-backup-execution-worker-rollout-$run-$attempt" >> "$GITHUB_OUTPUT"
  echo 'selected=true' >> "$GITHUB_OUTPUT"
}

deploy_api_traffic_shadow() {
  set -euo pipefail
  previous="$(jq -r '.expectedPreviousOciRevision // empty' deploy/releases/api/intent.json)"
  if [[ "$previous" =~ ^[a-f0-9]{40}$ ]] && git cat-file -e "$previous^{commit}" &&
      git diff --quiet "$previous" HEAD -- internal/api/app_traffic_shadow.go internal/api/app_traffic_shadow_readiness.go internal/store/app_traffic_shadow.go internal/schemamigrate/app_traffic_shadow.go; then
    exit 0
  fi
  deadline=$((SECONDS + 45))
  while (( SECONDS < deadline )); do
    pods="$(kubectl --request-timeout=5s -n fugue-system get pods -l app.kubernetes.io/component=api -o json |
      jq -r --arg revision "$GITHUB_SHA" '.items[] |
        select(.metadata.deletionTimestamp == null and .metadata.annotations["fugue.pro/oci-revision"] == $revision) |
        select(any(.status.containerStatuses[]?; .name == "api" and .ready)) | .metadata.name')" || pods=
    for pod in $pods; do
      if kubectl --request-timeout=5s -n fugue-system logs "$pod" -c api --limit-bytes=262144 |
          awk '/app traffic shadow worker active/ { active=1 } END { exit !active }'; then
        printf 'Application traffic shadow worker opened its queue on revision %s\n' "$GITHUB_SHA"
        exit 0
      fi
    done
    sleep 2
  done
  echo 'No ready API pod on the deployed revision reported opening the shadow queue' >&2
  exit 1
}

deploy_controller_app_mail_receipt() {
  set -euo pipefail
  observation=deploy/releases/controller/app-mail-recovery-observation.json
  if git diff --quiet "$BASE_SHA" HEAD -- "$observation"; then exit 0; fi
  jq -e '.==["controller"]' <<< "$RELEASE_COMPONENTS" >/dev/null
  dir=deploy/releases/controller
  database=deploy/releases/observation-worker/database.json
  git diff --exit-code HEAD origin/main -- "$dir" deploy/releases/api "$database" .github/workflows/ci.yml \
    scripts/select_app_mail_receipt.py scripts/apply_app_mail_reconcile_handoff.py \
    scripts/verify_app_mail_api_rollout.py scripts/verify_app_mail_controller_rollout.py
  jq -e 'keys==["apiRolloutSha","schema"] and .schema=="fugue.app-mail-controller-recovery/v1"
    and (.apiRolloutSha | strings | test("^[a-f0-9]{40}$"))' "$observation" >/dev/null
  api_sha=$(jq -r .apiRolloutSha "$observation")
  git merge-base --is-ancestor "$api_sha" HEAD^
  provenance=$(python3 -B -m scripts.select_app_mail_receipt api "$api_sha")
  read -r run attempt <<< "$provenance"
  echo "api_sha=$api_sha" >> "$GITHUB_OUTPUT"
  echo "run=$run" >> "$GITHUB_OUTPUT"
  echo "artifact=fugue-app-mail-api-rollout-$run-$attempt" >> "$GITHUB_OUTPUT"
}

cmd="${1:-}"
if [[ -z "$cmd" ]]; then
  echo "usage: $0 <subcommand>" >&2
  exit 2
fi
shift
case "$cmd" in
  prepush_tls_issuer_rehearsal|prepush_postgres_fast_drain|front_replacement_plan_select|cnpg_baked_postgres_build|cnpg_candidate_rehearsal|deploy_observation_identity_binding|deploy_observation_worker_enrollment|deploy_database_import_recovery|deploy_tls_issuer_recovery|deploy_backup_execution_predecessor|deploy_backup_execution_rollout|deploy_backup_inventory_recovery|deploy_api_signed_heartbeat_before|deploy_api_app_mail_receipts|deploy_api_backup_credential|deploy_api_backup_execution_cleanup|deploy_api_traffic_shadow|deploy_controller_app_mail_receipt)
    "$cmd" "$@"
    ;;
  *)
    echo "unknown subcommand: $cmd" >&2
    exit 2
    ;;
esac
