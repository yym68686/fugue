package sourceimport

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
)

func TestManifestEnvironmentSync(t *testing.T) {
	dir := t.TempDir()
	for path, data := range map[string]string{
		"Dockerfile": "FROM scratch\nEXPOSE 8080\n",
		"fugue.yaml": `version: 2
services:
  site:
    port: 8080
    build: {context: ., dockerfile: Dockerfile}
    env:
      LOGIN: '${LOGIN:-}'
      URL: '${FUGUE_ENTRYPOINT_ORIGIN:browser}'
      FLAGS: 'on'
      FEATURE: enabled
      TIMEOUT: '60'
    force_env: [TIMEOUT]
entrypoints:
  - name: browser
    routes: [{path: /, service: site}]
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s, err := suggestComposeServiceEnvFromRepo(clonedGitHubRepo{RepoDir: dir}, "site", nil, map[string]string{"site": "default.example"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.SourceKind != TopologySourceKindFugue || s.Env["URL"] != "https://default.example" {
		t.Fatal("unexpected source/entrypoint")
	}
	before := map[string]string{"LOGIN": "private", "URL": "https://custom.example", "FLAGS": "", "CUSTOM": "retained", "TIMEOUT": "30"}
	got, err := MergeManifestEnvironment(before, s.Env, s.ForceEnv)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"LOGIN": "private", "URL": "https://custom.example", "FLAGS": "", "CUSTOM": "retained", "TIMEOUT": "60", "FEATURE": "enabled"}
	if !maps.Equal(got, want) || before["TIMEOUT"] != "30" {
		t.Fatal("settings changed or source map mutated")
	}
	if summary := EnvironmentSummary(before, got); summary != "environment: 1 added, 1 changed, 0 removed, 4 retained (values hidden)" {
		t.Fatal("unsafe or incorrect summary")
	}
	for _, keys := range [][]string{{"LOGIN"}, {"MISSING"}, {"TIMEOUT", "TIMEOUT"}} {
		if _, err = MergeManifestEnvironment(before, s.Env, keys); err == nil {
			t.Fatal("invalid override accepted")
		}
	}
	second, err := MergeManifestEnvironment(got, s.Env, s.ForceEnv)
	if err != nil || !maps.Equal(got, second) {
		t.Fatal("rebuild was not idempotent")
	}
}
