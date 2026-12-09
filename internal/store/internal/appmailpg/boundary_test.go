package appmailpg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestMailWritesHaveExplicitOwners(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	write := regexp.MustCompile(`(?i)\b(insert\s+into|update|delete\s+from|truncate(?:\s+table)?)\s+(?:only\s+)?(?:"?public"?\s*\.\s*)?"?fugue_(app_mail_bindings|app_mail_reconcile|mail_platform_config)\b`)
	executor := regexp.MustCompile(`\.\s*AppMailExecutor\b`)
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			if entry.IsDir() || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			ext := filepath.Ext(path)
			if ext != ".go" && ext != ".sql" {
				return nil
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			relative = filepath.ToSlash(relative)
			switch relative {
			case "internal/store/internal/appmailpg/bindings.go", "internal/store/internal/appmailpg/reconciliation.go":
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			testkit.Checkf(t, !write.Match(body), "%s writes mail data outside the mail repository", relative)
			testkit.Checkf(t, !(ext == ".go" && relative != "internal/controller/app_mail.go" && executor.Match(body)), "%s acquires the application mail executor outside Controller assembly", relative)
			return nil
		})
		testkit.NoErr(t, err)
	}
}
