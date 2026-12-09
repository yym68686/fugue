package oomrightsizing

import (
	"bytes"
	"fugue/internal/testkit"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestOOMRightSizingDoesNotImportComposition(t *testing.T) {
	deps, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	testkit.NoErrf(t, err, "list dependencies: %v\n%s", err, deps)
	for _, dependency := range strings.Fields(string(deps)) {
		for _, root := range []string{"fugue/internal/api", "fugue/internal/controller", "fugue/internal/store"} {
			testkit.Checkf(t, !(dependency == root || strings.HasPrefix(dependency, root+"/")), "runtime OOM domain imports %s", dependency)
		}
	}
}

func TestOnlyAPIAdapterUsesOOMRightSizingWritePort(t *testing.T) {
	const method = "EnqueueOOMRightSizingDeploy"
	const allowed = "internal/api/oom_right_sizing.go"
	root := filepath.Join("..", "..")
	for _, sourceTree := range []string{"internal", "cmd"} {
		testkit.NoErr(t, filepath.WalkDir(filepath.Join(root, sourceTree), func(path string, info fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() {
				if info.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			relative, err := filepath.Rel(root, path)
			if err != nil || filepath.ToSlash(relative) == allowed {
				return err
			}
			content, err := os.ReadFile(path)
			if err != nil || !bytes.Contains(content, []byte(method)) {
				return err
			}
			set := token.NewFileSet()
			source, err := parser.ParseFile(set, path, content, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(source, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == method {
					t.Errorf("%s: only the API OOM adapter may acquire this write port", set.Position(selector.Pos()))
				}
				return true
			})
			return nil
		}))
	}
}
