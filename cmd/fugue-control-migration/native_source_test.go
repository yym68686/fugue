package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestStageNativeSourceUsesIndexWithoutRetiredPaths(t *testing.T) {
	repo, stage := t.TempDir(), t.TempDir()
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
		"deploy/environments/production/example/policy.json",
		"deploy/releases/example/intent.json",
		"scripts/reconcile_example.py",
	}
	for _, path := range append(append([]string{}, keep...), drop...) {
		write(path, "indexed\n")
	}
	git("add", "--", ".")
	write(keep[0], "unstaged\n")
	write("internal/ignored.go", "untracked\n")

	gotRetained, gotExcluded, err := stageNativeSource(repo, stage)
	if err != nil || gotRetained != len(keep) || gotExcluded != len(drop) {
		t.Fatalf("projection: retained=%d excluded=%d err=%v", gotRetained, gotExcluded, err)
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
