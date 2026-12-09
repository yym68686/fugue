package machines

import (
	"bytes"
	"fugue/internal/testkit"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMachineWritesStayOnDomainPorts(t *testing.T) {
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
			if strings.HasPrefix(relative, "internal/store/internal/machines/") {
				return nil
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			words := strings.Join(strings.Fields(string(bytes.ToLower(body))), " ")
			for _, mutation := range []string{"insert into fugue_machines", "update fugue_machines", "delete from fugue_machines", "truncate fugue_machines"} {
				if strings.Contains(words, mutation) {
					t.Errorf("%s: machine writes must use the private machine repository", relative)
					break
				}
			}
			testkit.Checkf(t, !(relative != "internal/store/machines_pg.go" && relative != "internal/store/machine_edge_admission.go" && bytes.Contains(body, []byte("machines.Upsert("))), "%s: use a specific machine transaction port to write a machine", relative)
			return nil
		})
		testkit.NoErr(t, err)
	}
}
