package backupinventory

import (
	"os/exec"
	"strings"
	"testing"
)

func TestInventoryWorkerPreservesIndependentBuild(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "fugue/cmd/fugue-backup-inventory-worker")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("list backup inventory worker dependencies: %v\n%s", err, output)
	}
	for _, dependency := range strings.Fields(string(output)) {
		switch dependency {
		case "fugue/internal/api", "fugue/internal/controller", "fugue/internal/store":
			t.Errorf("backup inventory worker depends on %s", dependency)
		}
	}
}
