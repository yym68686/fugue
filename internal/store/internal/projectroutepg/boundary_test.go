package projectroutepg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestProjectRouteTableWritesStayInTheirRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:public\.)?fugue_project_route_tables\b`)
	for _, tree := range []string{"internal", "cmd"} {
		if err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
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
			relative, err := filepath.Rel(root, path)
			if err != nil || strings.HasPrefix(filepath.ToSlash(relative), "internal/store/internal/projectroutepg/") {
				return err
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !write.Match(source), "%s: project route tables must be changed through their transaction repository", relative)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
