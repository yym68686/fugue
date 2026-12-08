package api

import (
	"path"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

// The ordinary file API does not introspect runtime or secret mounts.
func filesystemProtectedPath(app model.App, name string, includeSpecialRoots bool) bool {
	name = path.Clean(name)
	if includeSpecialRoots {
		for _, root := range []string{"/proc", "/sys", "/dev", "/run/fugue", "/var/run/fugue", "/run/secrets", "/var/run/secrets"} {
			if model.PathWithinBase(root, name) {
				return true
			}
		}
	}
	if ssh := model.NormalizeAppSSHSpec(app.Spec.SSH); ssh != nil {
		if model.PathWithinBase(ssh.AuthorizedKeysPath, name) || model.PathWithinBase(ssh.HostKeysPath, name) ||
			model.PathWithinBase(runtime.AppSSHSessionEnvConfigPath, name) {
			return true
		}
	}
	for _, part := range strings.Split(name, "/") {
		switch part {
		case model.AppWorkspaceInternalDirName, model.AppPersistentStorageInternalDirName:
			return true
		}
	}
	for _, file := range app.Spec.Files {
		if file.Secret && model.PathWithinBase(file.Path, name) {
			return true
		}
	}
	if app.Spec.PersistentStorage != nil {
		for _, mount := range app.Spec.PersistentStorage.Mounts {
			if mount.Secret && model.PathWithinBase(mount.Path, name) {
				return true
			}
		}
	}
	return false
}

// This early check rejects static links and noncanonical paths. It is
// defense in depth only: checking and opening are not atomic in a shell.
func filesystemNoLinksGuard() string {
	return `fugue_block() {
  printf '` + filesystemMarkerProtected + `'
  exit 49
}
case "$1" in /*) ;; *) fugue_block ;; esac
fugue_rest="${1#/}"
fugue_prefix=""
while [ -n "$fugue_rest" ]; do
  fugue_part="${fugue_rest%%/*}"
  case "$fugue_part" in ''|.|..) fugue_block ;; esac
  fugue_prefix="$fugue_prefix/$fugue_part"
  [ ! -L "$fugue_prefix" ] || fugue_block
  case "$fugue_rest" in */*) fugue_rest="${fugue_rest#*/}" ;; *) fugue_rest="" ;; esac
done
if [ -e "$1" ]; then
  if ! fugue_canonical="$(realpath -e -- "$1" 2>/dev/null)"; then
    if ! fugue_canonical="$(readlink -f "$1" 2>/dev/null)"; then
      fugue_canonical="$(realpath "$1" 2>/dev/null)" || fugue_block
    fi
  fi
  [ "$fugue_canonical" = "$1" ] || fugue_block
fi
`
}
