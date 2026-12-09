package edgeactivationpg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestEdgeActivationWritesStayInTheirRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	mutation := regexp.MustCompile(`(?i)\b(?:insert\s+into|update|delete\s+from|truncate(?:\s+table)?|merge\s+into|copy)\s+(?:"?public"?\s*\.\s*)?"?fugue_(?:edge_activation|edge_active_epochs|edge_node_instances)\b`)
	owners := map[string]bool{
		"internal/store/internal/edgeactivationpg/write.go": true,
		// This one-shot schema migration seeds activation and converts legacy rows.
		"internal/schemamigrate/edge_instance_fencing.go": true,
	}
	adapters := map[string]string{
		"edgeactivationpg.Advance(":                     "internal/store/edge_activation.go",
		"edgeactivationpg.AdvanceRemediation(":          "internal/store/edge_remediation.go",
		"edgeactivationpg.UpdateHeartbeat(":             "internal/store/edge_node_instances_pg.go",
		"edgeactivationpg.ApplyNodeControlToInstances(": "internal/store/edge_nodes_pg.go",
	}
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !(!owners[rel] && mutation.Match(source)), "%s: activation writes must go through the private transaction repository", rel)
			for call, adapter := range adapters {
				testkit.Checkf(t, !(rel != adapter && strings.Contains(string(source), call)), "%s: %s belongs to the scoped Store adapter %s", rel, call, adapter)
			}
			return nil
		})
		testkit.NoErr(t, err)
	}
}
