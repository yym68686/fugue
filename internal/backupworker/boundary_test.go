package backupworker

import (
	"fugue/internal/testkit"
	"os/exec"
	"strings"
	"testing"
)

func TestEngineDoesNotDependOnComposition(t *testing.T) {
	deps, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	testkit.NoErrf(t, err, "list backup engine dependencies: %v\n%s", err, deps)
	for _, name := range strings.Fields(string(deps)) {
		for _, root := range []string{"fugue/internal/api", "fugue/internal/controller", "fugue/internal/store"} {
			testkit.Checkf(t, !(name != "fugue/internal/store/contract" && (name == root || strings.HasPrefix(name, root+"/"))), "backup engine depends on implementation package %s", name)
		}
	}
}
