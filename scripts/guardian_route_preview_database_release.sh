#!/usr/bin/env bash
set -euo pipefail

declaration=deploy/releases/guardian/route-preview-database.json
case "${1:?expected select or apply}" in
  select)
    if git diff --quiet "$BASE_SHA" HEAD -- "$declaration"; then exit 0; fi
    test "$(git rev-list --parents -n 1 HEAD)" = "$GITHUB_SHA $BASE_SHA"
    test "$(git diff --name-only --no-renames "$BASE_SHA" HEAD --)" = "$declaration"
    test -f "$declaration" && test ! -L "$declaration"
    jq -e '(.releases // []) == []' "$PLAN" >/dev/null
    python3 -B -m scripts.provision_guardian_route_recovery_preview "$declaration" --validate
    echo 'selected=true' >>"$GITHUB_OUTPUT"
    ;;
  apply)
    test -f "$declaration" && test ! -L "$declaration"
    git fetch origin main
    git diff --exit-code HEAD origin/main -- "$declaration" deploy/environments/production/cnpg-controller/release.json \
      scripts/provision_guardian_route_recovery_preview.py scripts/test_provision_guardian_route_recovery_preview.py \
      scripts/provision_observation_worker_database.py 'internal/schemamigrate/platform_recovery_*' \
      internal/schemamigrate/platform_producer_writer.sql internal/schemamigrate/compiler_input_zero_temp.sql \
      scripts/guardian_route_preview_database_release.sh .github/workflows/ci.yml
    python3 -B -m unittest scripts.test_provision_guardian_route_recovery_preview
    python3 -B -m scripts.provision_guardian_route_recovery_preview "$declaration" --apply
    ;;
  *) exit 2 ;;
esac
