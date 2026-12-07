#!/usr/bin/env bash
set -euo pipefail

preview=deploy/releases/guardian/route-preview-database.json
installer=deploy/releases/guardian/route-projection-installer-database.json
authorizer=deploy/releases/guardian/route-projection-authorizer-database.json
pick_declaration() {
  local path
  declaration=
  for path in "$preview" "$installer" "$authorizer"; do
    if git diff --quiet "$BASE_SHA" HEAD -- "$path"; then continue; fi
    test -z "$declaration"
    declaration="$path"
  done
}

provision() {
  local path="$declaration"
  case "$path" in
    "$installer") set -- --installer "$@" ;;
    "$authorizer") set -- --authorizer "$@" ;;
  esac
  python3 -B -m scripts.provision_guardian_route_recovery_preview "$path" "$@"
}

require_declaration_only() {
  test -n "$declaration"
  test "$(git rev-list --parents -n 1 HEAD)" = "${GITHUB_SHA:?missing pinned deployment commit} $BASE_SHA"
  test "$(git diff --name-only --no-renames "$BASE_SHA" HEAD --)" = "$declaration"
  test -f "$declaration" && test ! -L "$declaration"
}

case "${1:?expected select or apply}" in
  select)
    pick_declaration
    if [[ -z "$declaration" ]]; then exit 0; fi
    require_declaration_only
    jq -e '(.releases // []) == []' "$PLAN" >/dev/null
    provision --validate
    echo 'selected=true' >>"$GITHUB_OUTPUT"
    ;;
  apply)
    BASE_SHA="$(git rev-parse HEAD^)"
    pick_declaration
    require_declaration_only
    git fetch origin main
    git diff --exit-code HEAD FETCH_HEAD -- "$preview" "$installer" "$authorizer" deploy/environments/production/cnpg-controller/release.json \
      scripts/provision_guardian_route_recovery_preview.py scripts/test_provision_guardian_route_recovery_preview.py \
      scripts/provision_observation_worker_database.py 'internal/schemamigrate/platform_recovery_*' \
      'internal/schemamigrate/platform_route_projection_install.*' 'internal/schemamigrate/platform_route_projection_authorization.*' \
      internal/schemamigrate/platform_producer_writer.sql internal/schemamigrate/platform_recovery_checkpoint.sql \
      internal/schemamigrate/platform_recovery_projection.sql internal/schemamigrate/compiler_input_zero_temp.sql \
      scripts/guardian_route_preview_database_release.sh .github/workflows/ci.yml
    python3 -B -m unittest scripts.test_provision_guardian_route_recovery_preview
    provision --apply
    ;;
  *) exit 2 ;;
esac
