package appsshidentity

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestIdentityWritesHaveExplicitOwners(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(insert\s+into|update|delete\s+from|truncate(?:\s+table)?)\s+fugue_app_ssh_identit(?:y_anchors|ies)\b`)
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
			switch relative {
			case "internal/store/internal/appsshidentity/repository.go", "internal/sshmaintenance/identity.go":
				// The maintenance lane can rewrap an existing record by CAS.
				// It cannot create an identity or overwrite its anchor.
				return nil
			}
			body, err := os.ReadFile(path)
			testkit.Checkf(t, !(err == nil && write.Match(body)), "%s writes application SSH identity outside its owner", relative)
			return err
		})
		testkit.NoErr(t, err)
	}
}
