//go:build linux

package workspacefs

import (
	"errors"
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestReadFileRequiresRealBusinessFile(t *testing.T) {
	parent := t.TempDir()
	volume := filepath.Join(parent, "business")
	testkit.NoErr(t, os.Mkdir(volume, 0700))
	regular := filepath.Join(volume, "regular.txt")
	testkit.NoErr(t, os.WriteFile(regular, []byte("business data"), 0600))
	testkit.NoErr(t, os.Symlink("regular.txt", filepath.Join(volume, "alias")))
	testkit.NoErr(t, os.Symlink(".", filepath.Join(volume, "dir-alias")))
	linked := filepath.Join(volume, "linked.txt")
	testkit.NoErr(t, os.WriteFile(linked, []byte("non-unique file"), 0600))
	testkit.NoErr(t, os.Link(linked, filepath.Join(volume, "copy.txt")))
	testkit.NoErr(t, os.Mkdir(filepath.Join(volume, "directory"), 0700))
	root, err := os.Open(volume)
	testkit.NoErr(t, err)
	defer root.Close()
	data, info, err := ReadFile(root, "regular.txt", 8, nil)
	testkit.Requiref(t, !(err != nil || string(data) != "business" || info.Size() != 13), "business read failed: %q %v", data, err)
	for _, name := range []string{"alias", "dir-alias/regular.txt", "linked.txt", "directory", "../regular.txt", "/regular.txt"} {
		if data, _, err := ReadFile(root, name, 8, nil); len(data) != 0 || !errors.Is(err, ErrProtected) {
			t.Fatalf("unsafe path was not rejected: %q, %v", name, err)
		}
	}
	if data, _, err := ReadFile(root, "regular.txt", 8, []string{"regular.txt"}); len(data) != 0 || !errors.Is(err, ErrProtected) {
		t.Fatalf("reserved path returned data: %v", err)
	}
}
