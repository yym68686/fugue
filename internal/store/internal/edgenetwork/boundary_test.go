package edgenetwork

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

func TestEdgeNetworkWritesStayOnCollectionPorts(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	const repository = "internal/store/internal/edgenetwork/"
	const adapter = "internal/store/edge_network.go"
	ports := map[string]map[string]bool{
		"RecordEdgeNetworkRouteWitnesses":  {"internal/api/edge_network_witness.go": true, "internal/api/client_probe_capacity.go": true},
		"RecordEdgeNetworkSamples":         {"internal/api/edge_nodes.go": true},
		"RecordEdgeAPIPassiveFrontSamples": {"internal/api/edge_passive_asn.go": true},
		"RecordEdgeClientProbeReport":      {"internal/api/client_probe.go": true},
	}
	for _, sourceTree := range []string{"internal", "cmd"} {
		if err := filepath.WalkDir(filepath.Join(root, sourceTree), func(path string, entry fs.DirEntry, err error) error {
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
			if strings.HasPrefix(relative, repository) {
				return nil
			}
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !(bytes.Contains(bytes.ToLower(content), []byte("fugue_edge_network_samples")) && relative != "internal/store/postgres.go"), "%s: use the edge network repository for sample storage", relative)
			if relative == adapter {
				return nil
			}
			testkit.Checkf(t, !bytes.Contains(content, []byte(`"fugue/internal/store/internal/edgenetwork"`)), "%s: only the Store adapter may open the edge network repository", relative)
			if !bytes.Contains(content, []byte("RecordEdge")) {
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
						t.Errorf("%s: %s is reserved for its collection adapter", files.Position(sel.Pos()), sel.Sel.Name)
					}
				}
				return true
			})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
