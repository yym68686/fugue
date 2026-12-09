package apprelease

import (
	"bytes"
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReleaseTablesStayInRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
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
			if strings.HasPrefix(relative, "internal/store/internal/apprelease/") {
				return nil
			}
			switch relative {
			case "internal/store/postgres.go", "internal/schemamigrate/app_release_retirement.go", "internal/schemamigrate/app_release_workload.go",
				"internal/schemamigrate/app_traffic_shadow.go":
				return nil // Bootstrap, migrations and database-enforced lifecycle invariants.
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			body = bytes.ToLower(body)
			testkit.Checkf(t, !(bytes.Contains(body, []byte("fugue_app_releases")) || bytes.Contains(body, []byte("fugue_app_traffic_policies"))), "%s: release and traffic access must go through the release repository", relative)
			return nil
		})
		testkit.NoErr(t, err)
	}
}
