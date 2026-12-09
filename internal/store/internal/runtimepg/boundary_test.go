package runtimepg

import (
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestRuntimeWritesHaveExplicitOwners(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	mutation := regexp.MustCompile(`(?i)\b(?:insert\s+into|update|delete\s+from|truncate(?:\s+table)?)\s+(?:public\.)?fugue_(?:runtimes|runtime_access_grants)\b`)
	commands := map[string]map[string]bool{
		".SyncManagedSharedLocationRuntimes(": {
			"internal/api/internal/sharedlocation/location.go": true,
		},
		".EnsureManagedSharedLocationRuntime(": {
			"internal/controller/internal/sharedplacement/runtime.go": true,
		},
	}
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
			testkit.Checkf(t, !(!strings.HasPrefix(relative, "internal/store/internal/runtimepg/") && mutation.Match(body)), "%s: runtime writes must use the private runtime repository", relative)
			for command, owners := range commands {
				testkit.Checkf(t, !(!owners[relative] && strings.Contains(string(body), command)), "%s: shared location command %s belongs to its domain adapter", relative, command)
			}
			return nil
		})
		testkit.NoErr(t, err)
	}
}
