package qualityevidence

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestQualityEvidenceWritesStayWithinExplicitOwners(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	writes := regexp.MustCompile(`(?i)\b(insert\s+into|update|delete\s+from|truncate(?:\s+table)?|copy)\s+(?:only\s+)?(?:"?public"?\s*\.\s*)?"?fugue_platform_quality_evidence\b`)
	for _, tree := range []string{"internal", "cmd"} {
		if err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			if entry.IsDir() || filepath.Ext(path) != ".go" && filepath.Ext(path) != ".sql" || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			switch filepath.ToSlash(relative) {
			case "internal/store/internal/qualityevidence/pool.go", "internal/schemamigrate/platform_quality_evidence_retention.sql":
				return nil
			}
			body, err := os.ReadFile(path)
			testkit.Checkf(t, !(err == nil && writes.Match(body)), "%s writes outside foreground admission and the fenced retention function", relative)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
}
