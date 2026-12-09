package apikeypg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestAPIKeySQLAndAdministrationStayInTheirDomain(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	table := regexp.MustCompile(`(?i)\b(from|join|insert\s+into|update|truncate(?:\s+table)?)\s+(?:only\s+)?(?:"?public"?\s*\.\s*)?"?fugue_api_keys\b`)
	administration := regexp.MustCompile(`\.\s*APIKeyAdministration\b`)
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
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !(relative != "internal/store/internal/apikeypg/repository.go" && table.Match(body)), "%s queries the API key table outside its repository", relative)
			switch relative {
			case "internal/api/api_key_administration.go", "internal/api/internal/apikeyadmin/handler.go", "internal/store/api_keys.go":
			default:
				if administration.Match(body) {
					t.Errorf("%s accesses the API key administration port outside its composition or owner", relative)
				}
			}
			return nil
		})
		testkit.NoErr(t, err)
	}
}
