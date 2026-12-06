//go:build linux

package workspacefs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadFileRequiresRealBusinessFile(t *testing.T) {
	parent := t.TempDir()
	volume := filepath.Join(parent, "business")
	if err := os.Mkdir(volume, 0700); err != nil {
		t.Fatal(err)
	}
	regular := filepath.Join(volume, "regular.txt")
	if err := os.WriteFile(regular, []byte("business data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("regular.txt", filepath.Join(volume, "alias")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", filepath.Join(volume, "dir-alias")); err != nil {
		t.Fatal(err)
	}
	linked := filepath.Join(volume, "linked.txt")
	if err := os.WriteFile(linked, []byte("non-unique file"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(linked, filepath.Join(volume, "copy.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(volume, "directory"), 0700); err != nil {
		t.Fatal(err)
	}
	root, err := os.Open(volume)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	data, info, err := ReadFile(root, "regular.txt", 8, nil)
	if err != nil || string(data) != "business" || info.Size() != 13 {
		t.Fatalf("business read failed: %q %v", data, err)
	}
	for _, name := range []string{"alias", "dir-alias/regular.txt", "linked.txt", "directory", "../regular.txt", "/regular.txt"} {
		if data, _, err := ReadFile(root, name, 8, nil); len(data) != 0 || !errors.Is(err, ErrProtected) {
			t.Fatalf("unsafe path was not rejected: %q, %v", name, err)
		}
	}
	if data, _, err := ReadFile(root, "regular.txt", 8, []string{"regular.txt"}); len(data) != 0 || !errors.Is(err, ErrProtected) {
		t.Fatalf("reserved path returned data: %v", err)
	}
}
