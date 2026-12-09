package api

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	testkit.Require(t, ok, "resolve test file path")
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func TestTopologyLabelerTemplateDoesNotManageSharedPoolMembership(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), "deploy", "helm", "fugue", "templates", "topology-labeler-daemonset.yaml")
	data, err := os.ReadFile(path)
	mustNoErr(t, err)
	testkit.Requiref(t, !strings.Contains(string(data), "fugue.io/shared-pool"), "expected topology labeler template to leave shared-pool membership to policy/runtime reconciliation: %s", path)
}
