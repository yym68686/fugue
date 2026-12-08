//go:build linux

package workspacefs

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConfinedOperationsAndSymlinkProtection(t *testing.T) {
	parent := t.TempDir()
	volume := filepath.Join(parent, "business")
	outside := filepath.Join(parent, "outside.txt")
	if err := os.Mkdir(volume, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outside, []byte("secret-outside"), 0o600); err != nil {
		t.Fatal(err)
	}

	root, err := OpenMountRoot(volume)
	if err != nil {
		t.Fatalf("OpenMountRoot: %v", err)
	}
	defer root.Close()

	// Write with parent creation.
	written, err := WriteFile(root, "notes/hello.txt", []byte("hello world"), 0o640, true, []string{".fugue-workspace-state"})
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if written.Size != 11 || written.Mode != 0o640 {
		t.Fatalf("unexpected write metadata: %+v", written)
	}

	// Read back.
	data, info, err := ReadFile(root, "notes/hello.txt", 1024, []string{".fugue-workspace-state"})
	if err != nil || string(data) != "hello world" || info.Size() != 11 {
		t.Fatalf("ReadFile: data=%q err=%v", data, err)
	}

	// Create symlink and hardlink inside volume; both must be hidden from listing and rejected for read/write.
	if err := os.Symlink(outside, filepath.Join(volume, "escape-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(volume, "notes/hello.txt"), filepath.Join(volume, "hardlink.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(volume, ".fugue-workspace-state"), 0o700); err != nil {
		t.Fatal(err)
	}

	entries, err := ListDir(root, ".", []string{".fugue-workspace-state"})
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "notes" || entries[0].Kind != "dir" {
		t.Fatalf("unexpected entries (symlinks, hardlinks, reserved dirs must be excluded): %+v", entries)
	}

	// Reading symlink or hardlink fails with ErrProtected.
	if _, _, err := ReadFile(root, "escape-link", 64, nil); !errors.Is(err, ErrProtected) {
		t.Fatalf("expected ErrProtected for symlink read, got %v", err)
	}
	if _, _, err := ReadFile(root, "notes/hello.txt", 64, nil); !errors.Is(err, ErrProtected) {
		t.Fatalf("expected ErrProtected for hardlinked file read, got %v", err)
	}
	// Writing over symlink or hardlink fails with ErrProtected without modifying outside file.
	if _, err := WriteFile(root, "escape-link", []byte("overwrite"), 0o644, false, nil); !errors.Is(err, ErrProtected) {
		t.Fatalf("expected ErrProtected for symlink write, got %v", err)
	}
	rawOutside, _ := os.ReadFile(outside)
	if string(rawOutside) != "secret-outside" {
		t.Fatalf("outside file was modified via symlink: %q", rawOutside)
	}

	// Unlink hardlink, then verify DeletePath removes symlink itself without deleting target.
	if err := DeletePath(root, "escape-link", false, nil); err != nil {
		t.Fatalf("DeletePath symlink: %v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside file should remain intact after deleting symlink: %v", err)
	}
	if err := DeletePath(root, "hardlink.txt", false, nil); err != nil {
		t.Fatalf("DeletePath hardlink: %v", err)
	}

	// Mkdir & recursive delete.
	dirEntry, err := CreateDir(root, "assets/sub", 0o750, true, nil)
	if err != nil || dirEntry.Mode != 0o750 {
		t.Fatalf("CreateDir: %+v err=%v", dirEntry, err)
	}
	if _, err := WriteFile(root, "assets/sub/item.txt", []byte("ok"), 0o644, false, nil); err != nil {
		t.Fatalf("WriteFile nested: %v", err)
	}
	if err := DeletePath(root, "assets", false, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for non-empty dir without recursive, got %v", err)
	}
	if err := DeletePath(root, "assets", true, nil); err != nil {
		t.Fatalf("DeletePath recursive: %v", err)
	}
}

func TestServeOnceRoundTrip(t *testing.T) {
	dir := t.TempDir()
	reserved := []string{".fugue-workspace-state", ".fugue-persistent-storage-state"}

	// Write via ServeOnce.
	writeReq := HelperRequest{
		Operation:    OpWrite,
		RootPath:     dir,
		RelativePath: "sub/doc.txt",
		Reserved:     reserved,
		Mode:         0o644,
		MkdirParents: true,
		DataLength:   5,
	}
	hdr, _ := json.Marshal(writeReq)
	var in bytes.Buffer
	in.Write(hdr)
	in.WriteByte('\n')
	in.WriteString("hello")
	var out bytes.Buffer
	if err := ServeOnce(&in, &out); err != nil {
		t.Fatalf("ServeOnce write: %v", err)
	}
	var resp HelperResponse
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &resp); err != nil || !resp.OK || resp.Size != 5 {
		t.Fatalf("unexpected write response: %s (%v)", out.String(), err)
	}

	// Read via ServeOnce.
	readReq := HelperRequest{
		Operation:    OpRead,
		RootPath:     dir,
		RelativePath: "sub/doc.txt",
		Reserved:     reserved,
		MaxBytes:     100,
	}
	hdr, _ = json.Marshal(readReq)
	in.Reset()
	out.Reset()
	in.Write(hdr)
	in.WriteByte('\n')
	if err := ServeOnce(&in, &out); err != nil {
		t.Fatalf("ServeOnce read: %v", err)
	}
	nl := bytes.IndexByte(out.Bytes(), '\n')
	if nl < 0 {
		t.Fatalf("missing response header newline: %q", out.String())
	}
	resp = HelperResponse{}
	if err := json.Unmarshal(out.Bytes()[:nl], &resp); err != nil || !resp.OK || resp.ContentLen != 5 {
		t.Fatalf("unexpected read header: %+v (%v)", resp, err)
	}
	if got := string(out.Bytes()[nl+1:]); got != "hello" {
		t.Fatalf("unexpected read body: %q", got)
	}

	// Direct file mount read & write.
	directFile := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(directFile, []byte("a: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	readDirect := HelperRequest{
		Operation:    OpRead,
		RootPath:     directFile,
		RootIsFile:   true,
		RelativePath: ".",
		MaxBytes:     100,
	}
	hdr, _ = json.Marshal(readDirect)
	in.Reset()
	out.Reset()
	in.Write(hdr)
	in.WriteByte('\n')
	if err := ServeOnce(&in, &out); err != nil {
		t.Fatalf("ServeOnce direct read: %v", err)
	}
	nl = bytes.IndexByte(out.Bytes(), '\n')
	if got := string(out.Bytes()[nl+1:]); got != "a: 1\n" {
		t.Fatalf("unexpected direct file read: %q", got)
	}
}
