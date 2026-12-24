#!/bin/sh
# Runs only in an unprivileged pod, without a Kubernetes token or a registry writer.
set -eu
export HOME=/tmp GOCACHE=/cache/gobuild GOPATH=/cache/gopath GOMAXPROCS=3
export CGO_ENABLED=0 GIT_TERMINAL_PROMPT=0 GOTOOLCHAIN=local GOFLAGS=-mod=readonly
mkdir /tmp/out
cd /cache
test -d source/.git || git clone -q -b main --single-branch "$SOURCE" source
cd source
test "$(git remote get-url origin)" = "$SOURCE"
git fetch -q --no-tags origin "$REV"
git checkout --detach -q "$REV"
test "$(git rev-parse HEAD)" = "$REV"
test "$(git rev-parse HEAD^)" = "$BASE"
test -z "$(git status --porcelain)"
git diff --name-only --no-renames "$BASE" "$REV" -- > /tmp/changed
echo "building $REV"
go mod verify
go build -trimpath -ldflags='-s -w' -o /tmp/out/fugue-declarative-release ./cmd/fugue-declarative-release
/tmp/out/fugue-declarative-release plan deploy/releases/components.json "$BASE" "$REV" /tmp/changed > /tmp/out/plan.json
python3 -c 'import json;print(*[c["component"] for c in json.load(open("/tmp/out/plan.json"))["releases"] or []],sep="\n")' > /tmp/components
build() {
  echo "compiling $1"
  go build -trimpath -ldflags='-s -w' -o "/tmp/out/$1" "$2"
}
while read -r component; do
  case "$component" in
    api)
      build fugue-api ./cmd/fugue-api
      build fugue-diagnostic-agent ./cmd/fugue-api/diagnostic_agent
      build fugue-pprof cmd/pprof
      build fugue-input-storage ./cmd/fugue-input-storage
      build fugue-fs-helper ./cmd/fugue-fs-helper ;;
    controller)
      build fugue-controller ./cmd/fugue-controller
      build fugue-registry-maintenance ./cmd/fugue-registry-maintenance ;;
    release-guardian) build fugue-release-guardian ./cmd/fugue-release-guardian ;;
    schema) build fugue-schema-migrate ./cmd/fugue-schema-migrate ;;
  esac
done < /tmp/components
if grep -Eq '^(api|controller|release-guardian|schema)$' /tmp/components; then
  # Never use a production Postgres connection for tests.
  go test -trimpath ./internal/sourceimport ./internal/declarativerelease ./internal/releaseguardian ./cmd/fugue-declarative-release > /tmp/tests.log 2>&1 || {
    grep -E 'FAIL|_test.go:|^#' /tmp/tests.log | cut -c1-200 | head -20
    exit 1
  }
  grep '^ok' /tmp/tests.log
fi
test -z "$(git status --porcelain --untracked-files=no)"
cd /tmp/out
sha256sum * > /tmp/checksums
echo "artifacts-ready"
while ! test -e /tmp/collected; do sleep 2; done
