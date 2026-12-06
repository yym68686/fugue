#!/usr/bin/env bash
set -euo pipefail

policy=deploy/environments/production/storage-policy/policy.json
database=deploy/releases/storage-audit-worker/database.json
git fetch origin main
if ! git diff --quiet HEAD origin/main -- deploy/environments/production/storage-policy scripts/publish_storage_policy.py scripts/artifact_content_storage.py "$database" scripts/publish_storage_audit_policy.py scripts/provision_storage_lifecycle_audit.py scripts/provision_observation_worker_database.py scripts/storage_policy_ci.sh .github/workflows/ci.yml; then
  echo "A newer storage policy supersedes this run."
  exit 0
fi
python3 -m unittest scripts.test_publish_storage_policy scripts.test_artifact_content_storage scripts.test_compiler_input_storage scripts.test_compiler_input_history_compatibility
python3 scripts/publish_storage_policy.py "$policy"
prior_audit=$(git show "${BASE_SHA:?previous main revision required}:$policy" | jq -cS '.storageLifecycle')
target_audit=$(jq -cS '.storageLifecycle' "$policy")
if [[ "$prior_audit" != "$target_audit" && -f "$database" ]]; then
  python3 -m scripts.publish_storage_audit_policy "$database" "$policy"
  python3 -m scripts.publish_storage_audit_policy "$database" "$policy" --apply
fi
python3 scripts/publish_storage_policy.py "$policy" --apply
