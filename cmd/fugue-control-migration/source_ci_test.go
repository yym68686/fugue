package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sourceWorkflowFixture = `on:
  pull_request:
permissions:
  contents: read
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0
        with:
          persist-credentials: false
      - run: go test ./...
`

func TestSourceWorkflowRestrictsAuthority(t *testing.T) {
	if err := validateSourceWorkflow([]byte(sourceWorkflowFixture)); err != nil {
		t.Fatalf("hosted source workflow rejected: %v", err)
	}
	for _, tt := range []struct{ name, old, replacement string }{
		{"contents write", "contents: read", "contents: write"},
		{"OIDC", "contents: read", "contents: read\n  id-token: write"},
		{"unbounded defaults", "permissions:\n  contents: read\n", ""},
		{"scheduled trigger", "pull_request:", "schedule:\n    - cron: '*/5 * * * *'"},
		{"privileged pull request", "pull_request:", "pull_request_target:"},
		{"self-hosted", "runs-on: ubuntu-latest", "runs-on: [self-hosted, linux]"},
		{"job permission override", "runs-on: ubuntu-latest", "runs-on: ubuntu-latest\n    permissions: write-all"},
		{"environment", "runs-on: ubuntu-latest", "runs-on: ubuntu-latest\n    environment: production"},
		{"reusable workflow", "runs-on: ubuntu-latest", "uses: ./.github/workflows/reuse.yml"},
		{"untrusted step", "actions/checkout@", "third-party/publish@"},
		{"floating action", "9c091bb21b7c1c1d1991bb908d89e4e9dddfe3e0", "v7"},
		{"checkout token", "persist-credentials: false", "persist-credentials: false\n          token: custom"},
		{"credential persistence", "persist-credentials: false", "persist-credentials: true"},
		{"checkout defaults", "persist-credentials: false", "fetch-depth: 0"},
		{"private step env", "run: go test ./...", "env: {TOKEN: '${{ secrets.DEPLOY_KEY }}'}\n        run: go test ./..."},
		{"private step condition", "run: go test ./...", "if: vars.RUNTIME == 'prod'\n        run: go test ./..."},
		{"duplicate YAML key", "contents: read", "contents: read\n  contents: write"},
		{"additional YAML document", "go test ./...", "go test ./...\n---\npermissions: write-all"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := strings.Replace(sourceWorkflowFixture, tt.old, tt.replacement, 1)
			if fixture == sourceWorkflowFixture {
				t.Fatal("fixture not modified")
			}
			if err := validateSourceWorkflow([]byte(fixture)); err == nil {
				t.Fatal("unsafe source workflow accepted")
			}
		})
	}
}

func TestRetiredSourceGateRejectsLegacyPathsAndAllowsSourceOnly(t *testing.T) {
	root := t.TempDir()
	const name = ".github/workflows/build-native-control.yml"
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(sourceWorkflowFixture), 0600); err != nil {
		t.Fatal(err)
	}
	const sourceTool = "scripts/package_fugue_cli.sh"
	toolPath := filepath.Join(root, sourceTool)
	if err := os.MkdirAll(filepath.Dir(toolPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(toolPath, []byte("#!/bin/sh\n"), 0600); err != nil {
		t.Fatal(err)
	}
	files := []string{name, sourceTool}
	for _, retired := range []bool{false, true} {
		if err := checkSourceCI(root, files, retired, io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	for _, old := range []string{
		".github/workflows/ci.yml", ".github/workflows/deploy-renamed.yml", ".github/actions",
		".github/actions/deploy/action.yml", "deploy/environments/production/policy.json", "deploy/releases/dns-a/intent.json",
		"scripts/prepush.py", "scripts/verify_registry_image.py", "scripts/reconcile_dns.py",
		"scripts/test_reconcile_dns.py", "scripts/runtime-policy.json", "scripts/tools/maintenance",
	} {
		got := checkSourceCI(root, append(append([]string{}, files...), old), true, io.Discard)
		if got == nil || !strings.Contains(got.Error(), old) {
			t.Fatalf("expected %s in retirement findings, got %v", old, got)
		}
	}
	if err := os.Rename(toolPath, toolPath+".fixture"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(toolPath+".fixture", toolPath); err != nil {
		t.Fatal(err)
	}
	if err := checkSourceCI(root, files, true, io.Discard); err == nil || !strings.Contains(err.Error(), sourceTool) {
		t.Fatalf("expected retained script symlink to fail, got %v", err)
	}
	if err := checkSourceCI(root, nil, true, io.Discard); err != nil {
		t.Fatalf("removing GitHub workflows entirely is valid: %v", err)
	}
}
