package backupworker

import (
	"os/exec"
	"strings"
	"testing"
)

func TestEngineDoesNotDependOnComposition(t *testing.T) {
	deps, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("list backup engine dependencies: %v\n%s", err, deps)
	}
	for _, name := range strings.Fields(string(deps)) {
		for _, root := range []string{"fugue/internal/api", "fugue/internal/controller", "fugue/internal/store"} {
			if name != "fugue/internal/store/contract" && (name == root || strings.HasPrefix(name, root+"/")) {
				t.Errorf("backup engine depends on implementation package %s", name)
			}
		}
	}
}
