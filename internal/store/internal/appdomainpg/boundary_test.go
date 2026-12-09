package appdomainpg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestAppDomainWritesStayInTheirRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:public\.)?fugue_app_domains\b`)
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
			if err != nil || strings.HasPrefix(filepath.ToSlash(relative), "internal/store/internal/appdomainpg/") {
				return err
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !write.Match(source), "%s: hostname claims must be written through the app-domain repository", relative)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
