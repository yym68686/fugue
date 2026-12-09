package diagnosticprobe

import (
	"encoding/json"
	"fugue/internal/testkit"
	"runtime/debug"
	"strings"
	"testing"
)

func TestGoBuildSelectionPreservesReplacementsWithoutBuildSecrets(t *testing.T) {
	build := &debug.BuildInfo{Deps: []*debug.Module{
		{Path: "example.org/store", Version: "v1.2.3", Sum: "h1:original", Replace: &debug.Module{Path: "example.org/store-fork", Version: "v1.2.4", Sum: "h1:replacement"}},
		{Path: "example.org/local", Version: "v1.0.0", Replace: &debug.Module{Path: "/private/build/workspace"}},
		{Path: "example.org/unselected", Version: "v3.0.0"},
	}, Settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "source-revision"}, {Key: "vcs.modified", Value: "true"}, {Key: "-ldflags", Value: "private-build-secret"}}}
	result, missing := selectedGoBuild(build, []string{"example.org/store", "example.org/local", "example.org/missing"})
	testkit.Requiref(t, !(len(missing) != 1 || missing[0] != "example.org/missing"), "missing dependency hidden: %v", missing)
	raw, _ := json.Marshal(result)
	for _, forbidden := range []string{"private-build-secret", "/private/build/workspace", "example.org/unselected"} {
		testkit.Requiref(t, !strings.Contains(string(raw), forbidden), "excluded build metadata exported: %s", raw)
	}
	for _, required := range []string{"v1.2.3", "v1.2.4", "h1:replacement", "source-revision", `"local_replacement":true`, `"vcs.modified":"true"`} {
		testkit.Requiref(t, strings.Contains(string(raw), required), "provenance lost: %s", raw)
	}
}

func TestGoBuildSelectionBoundsAndMissingMetadata(t *testing.T) {
	for _, selection := range [][]string{{"example.org/a", "example.org/a"}, {"bad\nselector"}, {strings.Repeat("x", 257)}, make([]string, 33)} {
		testkit.Requiref(t, validateGoModules(selection) != nil, "accepted invalid dependency selection: %q", selection)
	}
	testkit.NoErr(t, validateGoModules([]string{"go.etcd.io/etcd/server/v3", "go.etcd.io/bbolt"}))
	_, missing := selectedGoBuild(&debug.BuildInfo{Deps: []*debug.Module{{Path: "example.org/store", Version: strings.Repeat("x", 257)}}}, []string{"example.org/store"})
	testkit.Require(t, len(missing) == 1, "oversized metadata silently appeared complete")
}
