//go:build linux

package nodefile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/testkit"
	"golang.org/x/sys/unix"
)

const csiFixtureMetadata = `{"specVolID":"volume","volumeHandle":"fixture/handle","driverName":"volume.example","nodeName":"node","volumeLifecycleMode":"Persistent","attachmentID":"csi-a080aa42c63bb1c8bd5fcef054b905d42bbe169d50df51ceb92f0b2b3f1ca936"}`

func csiMetadataFixture(t *testing.T) (string, CRIMountWitness, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	testkit.NoErr(t, err)
	parent := filepath.Join(root, "pods", "pod-uid", "volumes", "kubernetes.io~csi", "volume")
	witness := CRIMountWitness{VolumeAdmission: VolumeAdmission{
		Target: Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns", PodUID: "pod-uid",
			ContainerID: "containerd://" + strings.Repeat("a", 64), ContainerName: "workload"},
		VolumeName: "volume", VolumeHandle: "fixture/handle", CSIDriver: "volume.example",
	}, RuntimeSource: filepath.Join(parent, "mount")}
	return root, witness, parent
}

func TestCSIEvidenceComparesDerivedPathAndOpaqueIdentity(t *testing.T) {
	root, w, _ := csiMetadataFixture(t)
	if _, err := csiPodVolumeParent(root, w); err != nil {
		t.Fatal(err)
	}
	testkit.NoErr(t, matchKubeletCSIMetadata([]byte(csiFixtureMetadata), w))
	for _, alter := range []func(*CRIMountWitness){
		func(q *CRIMountWitness) { q.RuntimeSource = root + "/elsewhere" },
		func(q *CRIMountWitness) { q.RuntimeSource += "/subdir" },
		func(q *CRIMountWitness) { q.Target.PodUID = ".." },
		func(q *CRIMountWitness) { q.VolumeName = "." },
		func(q *CRIMountWitness) { q.VolumeName = "volume/foreign" },
	} {
		changed := w
		alter(&changed)
		if _, err := csiPodVolumeParent(root, changed); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("different runtime path or identity accepted: %v", err)
		}
	}
	for _, raw := range []string{
		strings.Replace(csiFixtureMetadata, "fixture/handle", "fixture/another", 1),
		strings.Replace(csiFixtureMetadata, "volume.example", "another.example", 1),
		strings.Replace(csiFixtureMetadata, `"node"`, `"other-node"`, 1),
		strings.Replace(csiFixtureMetadata, "Persistent", "Ephemeral", 1),
		strings.Replace(csiFixtureMetadata, `"specVolID":"volume"`, `"specVolID":"another","specVolID":"volume"`, 1),
		strings.Replace(csiFixtureMetadata, `"attachmentID":"csi-`, `"attachmentID":"wrong-`, 1),
		strings.Replace(csiFixtureMetadata, `"volumeLifecycleMode":"Persistent"`, `"volumeLifecycleMode":null`, 1),
		csiFixtureMetadata + " {}",
	} {
		if err := matchKubeletCSIMetadata([]byte(raw), w); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("ambiguous or mismatched metadata accepted: %v", err)
		}
	}
}

func TestCSIEvidenceReadsOnlyPinnedRootOwnedMetadata(t *testing.T) {
	root, w, parent := csiMetadataFixture(t)
	testkit.NoErr(t, os.MkdirAll(parent, 0700))
	meta := filepath.Join(parent, "vol_data.json")
	check := func(want error) {
		t.Helper()
		if err := checkKubeletCSIMetadata(t.Context(), root, w); !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	check(ErrUnauthorized)
	testkit.NoErr(t, unix.Mkfifo(meta, 0600))
	check(ErrUnauthorized)
	testkit.NoErr(t, os.Remove(meta))
	other := filepath.Join(root, "other.json")
	testkit.NoErr(t, os.WriteFile(other, []byte(csiFixtureMetadata), 0600))
	for _, link := range []func(string, string) error{os.Symlink, os.Link} {
		testkit.NoErr(t, link(other, meta))
		check(ErrUnauthorized)
		testkit.NoErr(t, os.Remove(meta))
	}
	testkit.NoErr(t, os.Rename(other, meta))
	if os.Geteuid() == 0 {
		check(nil)
	} else {
		check(ErrUnauthorized)
	}
	testkit.NoErr(t, os.Chmod(meta, 0666))
	check(ErrUnauthorized)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := checkKubeletCSIMetadata(ctx, root, w); !errors.Is(err, ErrUnauthorized) {
		t.Fatal(err)
	}
}
