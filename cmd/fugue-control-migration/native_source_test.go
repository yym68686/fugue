package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestStageNativeSourceUsesIndexWithoutRetiredPaths(t *testing.T) {
	repo, stage := t.TempDir(), filepath.Join(t.TempDir(), "projected")
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if raw, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s (%v)", args, raw, err)
		}
	}
	write := func(path, content string) {
		t.Helper()
		path = filepath.Join(repo, path)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q", "--template=")
	keep := []string{
		"internal/runtime/state.go",
		".github/workflows/build-native-control.yml",
		"scripts/package_fugue_cli.sh",
	}
	drop := []string{
		".github/workflows/ci.yml",
		".github/actions/legacy/action.yml",
		"deploy/edge/topology.json",
		"deploy/environments/production/example/policy.json",
		"deploy/releases/example/intent.json",
		"scripts/reconcile_example.py",
		"internal/edgetopology/topology_legacy_production_test.go",
	}
	for _, path := range append(append([]string{}, keep...), drop...) {
		write(path, "indexed\n")
	}
	git("add", "--", ".")
	write(keep[0], "unstaged\n")
	write("internal/ignored.go", "untracked\n")

	args := []string{"stage-native-source", repo, stage}
	var output bytes.Buffer
	if err := run(args, &output); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); got != "Staged 3 indexed files without 7 retired-source paths or Git metadata.\n" {
		t.Fatalf("projection output: %q", got)
	}
	if err := run(args, &output); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrote an existing projection: %v", err)
	}
	if err := run([]string{"stage-native-source", repo, filepath.Join(repo, "nested")}, &output); err == nil {
		t.Fatal("accepted source tree as a destination parent")
	}
	for _, path := range keep {
		got, err := os.ReadFile(filepath.Join(stage, path))
		if err != nil || string(got) != "indexed\n" {
			t.Fatalf("retained path %q: %q %v", path, got, err)
		}
	}
	for _, path := range append(append([]string{}, drop...), ".git", "internal/ignored.go") {
		if _, err := os.Lstat(filepath.Join(stage, path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected path in projection %q: %v", path, err)
		}
	}
}
