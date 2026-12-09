package managedsshpg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestManagedSSHControlWritesStayInRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(insert\s+into|update|delete\s+from|truncate(?:\s+table)?)\s+(?:only\s+)?(?:"?public"?\s*\.\s*)?"?fugue_managed_ssh_(control|artifacts)\b`)
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			if entry.IsDir() || strings.HasSuffix(path, "_test.go") || (filepath.Ext(path) != ".go" && filepath.Ext(path) != ".sql") {
				return nil
			}
			name, err := filepath.Rel(root, path)
			if err != nil || filepath.ToSlash(name) == "internal/store/internal/managedsshpg/control.go" {
				return err
			}
			body, err := os.ReadFile(path)
			testkit.Checkf(t, !(err == nil && write.Match(body)), "%s writes managed SSH control state outside its repository", name)
			return err
		})
		testkit.NoErr(t, err)
	}
}
