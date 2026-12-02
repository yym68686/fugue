package edgeevidence

import (
	"os/exec"
	"strings"
	"testing"
)

func TestEvidenceDoesNotDependOnWriters(t *testing.T) {
	deps, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("list evidence dependencies: %v\n%s", err, deps)
	}
	for _, name := range strings.Fields(string(deps)) {
		if name == "fugue/internal/controller" || name == "fugue/internal/api" ||
			strings.HasPrefix(name, "fugue/internal/api/") || name == "fugue/internal/store" ||
			strings.HasPrefix(name, "fugue/internal/store/") {
			t.Errorf("Edge evidence must consume observations, not import %s", name)
		}
	}
}
