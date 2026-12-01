package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// verifyNativeSource tests the projected tree with a fresh Git index for tests
// that enumerate tracked source paths.
func verifyNativeSource(root string, out io.Writer) error {
	stage, err := os.MkdirTemp("", "fugue-native-source-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	retained, excluded, err := stageNativeSource(root, stage)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "Testing %d indexed files without %d retired-source paths or source repository history.\n", retained, excluded); err != nil {
		return err
	}
	for _, args := range [][]string{
		{"init", "-q", "--template="},
		{"add", "--force", "--", "."},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = stage
		cmd.Env = gitProjectionEnv(cmd.Environ())
		if output, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("index retired-source projection: git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
		}
	}

	for _, args := range [][]string{
		{"run", "-mod=readonly", "./cmd/fugue-control-migration", "check-retired-source", "."},
		{"run", "-mod=readonly", "./cmd/fugue-openapi-gen", "-spec", "openapi/openapi.yaml", "-routes-out", "internal/api/routes_gen.go", "-spec-out", "internal/apispec/spec_gen.go", "-check"},
		{"test", "-mod=readonly", "-tags=fugue_native_control", "-count=1", "./..."},
		{"-C", "tests/snapshot-native-fold", "test", "-mod=readonly", "-count=1", "./..."},
	} {
		cmd := exec.Command("go", args...)
		cmd.Dir = stage
		cmd.Env = append(gitProjectionEnv(cmd.Environ()), "GOWORK=off")
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("retired-source projection: go %s: %w", strings.Join(args, " "), err)
		}
	}
	return nil
}

func gitProjectionEnv(env []string) []string {
	clean := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
			"GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE", "GIT_PREFIX":
			continue
		}
		clean = append(clean, entry)
	}
	return clean
}

func createNativeSource(repository, destination string, out io.Writer) error {
	root, err := filepath.Abs(repository)
	if err != nil {
		return err
	}
	stage, err := filepath.Abs(destination)
	if err != nil {
		return err
	}
	if stage == root || strings.HasPrefix(stage, root+string(filepath.Separator)) {
		return fmt.Errorf("native source destination must be outside the source tree")
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	retained, excluded, err := stageNativeSource(root, stage)
	if err != nil {
		_ = os.RemoveAll(stage)
		return err
	}
	_, err = fmt.Fprintf(out, "Staged %d indexed files without %d retired-source paths or Git metadata.\n", retained, excluded)
	return err
}

func stageNativeSource(root, stage string) (retained, excluded int, err error) {
	cmd := exec.Command("git", "ls-files", "--full-name", "-z")
	cmd.Dir = root
	raw, err := cmd.Output()
	if err != nil {
		return 0, 0, fmt.Errorf("list tracked sources for retirement projection: %w", err)
	}
	var selected bytes.Buffer
	for _, path := range strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00") {
		if path == "" {
			continue
		}
		if !sourceWorkflows[path] && retiredSourcePath(path) {
			excluded++
			continue
		}
		selected.WriteString(path)
		selected.WriteByte(0)
		retained++
	}
	if retained == 0 {
		return 0, 0, fmt.Errorf("no tracked source to stage")
	}

	cmd = exec.Command("git", "checkout-index", "--prefix="+stage+string(filepath.Separator), "--stdin", "-z")
	cmd.Dir = root
	cmd.Stdin = &selected
	if output, err := cmd.CombinedOutput(); err != nil {
		return 0, 0, fmt.Errorf("stage indexed source without retired paths: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return retained, excluded, nil
}
