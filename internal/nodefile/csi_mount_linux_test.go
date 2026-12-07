//go:build linux

package nodefile

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPinCSIPublishedMountRejectsAnUnpublishedDirectory(t *testing.T) {
	root, w, parent := csiMetadataFixture(t)
	if err := os.MkdirAll(filepath.Join(parent, "mount"), 0700); err != nil {
		t.Fatal(err)
	}
	pinned, err := pinCSIPublishedMount(t.Context(), root, w, csiRootIdentity{
		device: mountDevice{major: 8, minor: 1}, inode: 2,
	})
	if pinned != nil || err != ErrUnauthorized {
		if pinned != nil {
			pinned.Close()
		}
		t.Fatalf("unpublished directory accepted: %v", err)
	}
}

func TestPinPublishedDirectoryRequiresExactKernelMountAndRoot(t *testing.T) {
	open := func(name string) int {
		t.Helper()
		fd, err := unix.Open(name, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Skipf("separate test mounts unavailable: %v", err)
		}
		t.Cleanup(func() { unix.Close(fd) })
		return fd
	}
	parent, child := open("/dev"), open("/dev/shm")
	p, err := observeMountedDirectory(parent)
	if err != nil {
		t.Skip("kernel does not return unique mount IDs")
	}
	c, err := observeMountedDirectory(child)
	if err != nil || p.id == c.id || p.root.device == c.root.device {
		t.Skip("separate shm mount unavailable")
	}
	pinned, err := pinPublishedDirectory(t.Context(), parent, "shm", c.root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pinned.Close() })
	got, err := observeMountedDirectory(int(pinned.Fd()))
	if err != nil || got != c {
		t.Fatalf("wrong mount pinned: %v", err)
	}
	for _, want := range []csiRootIdentity{
		p.root,
		{device: c.root.device, inode: c.root.inode + 1},
		{device: mountDevice{c.root.device.major, c.root.device.minor + 1}, inode: c.root.inode},
	} {
		other, err := pinPublishedDirectory(t.Context(), parent, "shm", want)
		if other != nil || err != ErrUnauthorized {
			if other != nil {
				other.Close()
			}
			t.Fatalf("mismatched root accepted: %v", err)
		}
	}
}
