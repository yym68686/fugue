#!/usr/bin/env bash
# Read the build info without executing the cross-compiled programs.
set -euo pipefail

dist=${1:?archive directory required}
commit=${2:?source commit required}
[[ "$commit" =~ ^[0-9a-f]{40}$ ]]
temp=$(mktemp)
trap 'rm -- "$temp"' EXIT

verify_archive() {
  local program=$1 os=$2 arch=$3
  local stem="$dist/${program//-/_}_${os}_$arch"
  if [[ "$os" == windows ]]; then
    unzip -p "$stem.zip" "$program.exe" >"$temp"
  else
    tar -xzOf "$stem.tar.gz" "$program" >"$temp"
  fi
  go version -m -json "$temp" | jq -e \
    --arg path "fugue/cmd/$program" --arg commit "$commit" --arg os "$os" --arg arch "$arch" '
      (.Settings | from_entries) as $build |
      .Path == $path and $build.GOOS == $os and $build.GOARCH == $arch and
      $build["vcs.revision"] == $commit and $build["vcs.modified"] == "false"
    ' >/dev/null || { echo "Build information mismatch for $stem" >&2; exit 1; }
  echo "Verified $program $os/$arch at $commit"
}

for arch in amd64 arm64; do
  for os in linux darwin windows; do verify_archive fugue "$os" "$arch"; done
  verify_archive fugue-static-edge-manager linux "$arch"
  verify_archive fugue-entry-failover linux "$arch"
done
