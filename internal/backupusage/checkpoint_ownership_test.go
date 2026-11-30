package backupusage

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProductionDoesNotAcquireTheSharedStoreInventoryWriter(t *testing.T) {
	root := filepath.Join("..", "..")
	const apiWriter = "BackupInventoryCheckpointWriter"
	const workerWriter = "BackupInventoryWorkerCheckpoints"
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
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
			source, err := os.ReadFile(path)
			if err != nil || (!bytes.Contains(source, []byte(apiWriter)) && !bytes.Contains(source, []byte(workerWriter))) {
				return err
			}
			set := token.NewFileSet()
			file, err := parser.ParseFile(set, path, source, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok && (selector.Sel.Name == apiWriter || selector.Sel.Name == workerWriter) {
					t.Errorf("%s: production uses the dedicated backup inventory worker store", set.Position(selector.Pos()))
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}
