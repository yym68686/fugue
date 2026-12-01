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

// verifyNativeSource tests the Git index projected into the post-retirement
// tree. It does not alter the source checkout or supply a historical release
// catalog. Do not confuse this with checking the actual tree after removal.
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
	if _, err := fmt.Fprintf(out, "Testing %d indexed files without %d retired-source paths or Git metadata.\n", retained, excluded); err != nil {
		return err
	}

	for _, args := range [][]string{
		{"run", "-mod=readonly", "./cmd/fugue-openapi-gen", "-spec", "openapi/openapi.yaml", "-routes-out", "internal/api/routes_gen.go", "-spec-out", "internal/apispec/spec_gen.go", "-check"},
		{"test", "-mod=readonly", "-tags=fugue_native_control", "-count=1",
			"./cmd/fugue-api", "./internal/api/...", "./cmd/fugue-production-control",
			"./cmd/fugue-backup-execution-worker", "./internal/storagemaintenance",
			"./cmd/fugue-release-bootstrap", "./cmd/fugue-release-guardian",
			"./internal/productioncontrol/...", "./internal/releaseguardian/...", "./third_party/cloudnative-pg",
			"./internal/edgetopology", "./internal/livediagnostics", "./internal/storageaudit"},
		{"test", "-mod=readonly", "-tags=fugue_native_control", "-count=1", "-run", "^TestNative", "./cmd/fugue-declarative-release"},
	} {
		cmd := exec.Command("go", args...)
		cmd.Dir = stage
		cmd.Env = append(cmd.Environ(), "GOWORK=off")
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("retired-source projection: go %s: %w", strings.Join(args, " "), err)
		}
	}
	return nil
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
