//go:build linux

package nodefile

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestStagedAndPublishedCSIRoot(t *testing.T) {
	root, w, podParent := csiMetadataFixture(t)
	rel, err := csiStagingParent(w)
	if err != nil || !strings.HasPrefix(rel, "plugins/kubernetes.io/csi/volume.example/") ||
		len(filepath.Base(rel)) != 64 || strings.Contains(rel, w.VolumeHandle) {
		t.Fatalf("unexpected staging location: %q, %v", rel, err)
	}
	for _, invalid := range []string{".", "..", "other/path"} {
		bad := w
		bad.CSIDriver = invalid
		if _, err := csiStagingParent(bad); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("unconfined driver accepted", err)
		}
	}
	stageParent := filepath.Join(root, rel)
	stage, published := filepath.Join(stageParent, "globalmount"), filepath.Join(podParent, "mount")
	for _, dir := range []string{stage, published} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	meta := filepath.Join(stageParent, "vol_data.json")
	const stagedMetadata = `{"volumeHandle":"fixture/handle","driverName":"volume.example"}`
	for name, data := range map[string]string{meta: stagedMetadata, filepath.Join(podParent, "vol_data.json"): csiFixtureMetadata} {
		if err := os.WriteFile(name, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	denied := func() {
		t.Helper()
		f, err := pinCSIStagedAndPublishedRoot(t.Context(), root, w)
		if f != nil {
			f.Close()
		}
		if f != nil || !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("unverified mounts accepted: %v", err)
		}
	}
	denied()
	device := os.Getenv("FUGUE_NODE_FILE_EXT4_DEVICE")
	if device == "" {
		return
	}
	var block unix.Stat_t
	if err := unix.Stat(device, &block); err != nil || block.Mode&unix.S_IFMT != unix.S_IFBLK {
		t.Fatalf("isolated fixture needs a disposable block device: %v", err)
	}
	mount := func(source, target, fsType string, flags uintptr) {
		t.Helper()
		if err := unix.Mount(source, target, fsType, flags, ""); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := unix.Unmount(target, 0); err != nil {
				t.Error(err)
			}
		})
	}
	// Run only in an isolated disposable mount namespace with CAP_SYS_ADMIN.
	mount(device, stage, "ext4", unix.MS_NODEV|unix.MS_NOSUID|unix.MS_NOEXEC)
	denied()
	child := filepath.Join(stage, "not-the-volume-root")
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	mount(child, published, "", unix.MS_BIND)
	denied()
	// The overmount is removed before its predecessor during LIFO cleanup.
	mount(stage, published, "", unix.MS_BIND)
	f, err := pinCSIStagedAndPublishedRoot(t.Context(), root, w)
	if err != nil || f == nil {
		t.Fatalf("exact staged filesystem not pinned: %v", err)
	}
	f.Close()
	if err := os.WriteFile(meta, []byte(strings.Replace(stagedMetadata, "fixture/handle", "another", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	denied()
}
