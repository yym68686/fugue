package edgequality

import (
	"bytes"
	"fugue/internal/testkit"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEdgeQualityWritesStayOnTheirDomainPorts(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	const repository = "internal/observationstorage/internal/edgequality/"
	const adapter = "internal/store/edge_quality.go"
	const facade = "internal/observationstorage/worker.go"
	ports := map[string]map[string]bool{
		"NewControlPlaneQuality":             {"internal/store/edge_quality.go": true},
		"RecordEdgePerformanceSamples":       {"internal/api/edge_nodes.go": true, "internal/qualityrollup/rolluptest/fixtures.go": true},
		"BeginEdgeQualityRollupBuild":        {},
		"BeginRollupPass":                    {"cmd/fugue-observation-worker/main.go": true},
		"TransferEdgeQualityRollupsToWorker": {},
	}
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			relative = filepath.ToSlash(relative)
			if strings.HasPrefix(relative, repository) || relative == adapter || relative == facade {
				return nil
			}
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !bytes.Contains(content, []byte(`"fugue/internal/observationstorage/internal/edgequality"`)), "%s: only the observation storage facade may open the edge quality repository", relative)
			aggregation := strings.HasPrefix(relative, "internal/qualityrollup/") && !strings.HasPrefix(relative, "internal/qualityrollup/rolluptest/")
			worker := strings.HasPrefix(relative, "cmd/fugue-observation-worker/") || strings.HasPrefix(relative, "internal/observationstorage/")
			testkit.Checkf(t, !((aggregation || worker) && bytes.Contains(content, []byte(`"fugue/internal/store"`))), "%s: observation code must use its own ports and transaction contract", relative)
			if !strings.HasPrefix(relative, "internal/schemamigrate/") && relative != "internal/store/postgres.go" {
				for _, table := range []string{"fugue_edge_performance_samples", "fugue_edge_quality_rollups", "fugue_edge_quality_rollup_watermarks"} {
					testkit.Checkf(t, !bytes.Contains(bytes.ToLower(content), []byte(table)), "%s: access %s through the edge quality repository", relative, table)
				}
			}
			usesPort := false
			for port := range ports {
				usesPort = usesPort || bytes.Contains(content, []byte(port))
			}
			if !usesPort {
				return nil
			}
			files := token.NewFileSet()
			file, err := parser.ParseFile(files, path, content, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				if sel, ok := node.(*ast.SelectorExpr); ok {
					if allowed := ports[sel.Sel.Name]; allowed != nil && !allowed[relative] {
						t.Errorf("%s: %s is reserved for its domain adapter", files.Position(sel.Pos()), sel.Sel.Name)
					}
				}
				return true
			})
			return nil
		})
		testkit.NoErr(t, err)
	}
}
