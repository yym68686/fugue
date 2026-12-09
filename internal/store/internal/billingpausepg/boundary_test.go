package billingpausepg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestBillingPauseWritesStayInTheirRepository(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+(?:"?public"?\s*\.\s*)?"?fugue_billing_workload_pauses\b`)
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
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
			if err != nil || strings.HasPrefix(filepath.ToSlash(relative), "internal/store/internal/billingpausepg/") {
				return err
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !write.Match(source), "%s: billing hold episodes must be changed through their transaction repository", relative)
			return nil
		})
		testkit.NoErr(t, err)
	}
}
