//go:build linux

package nodefile

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type csiVolumeSourceFunc func(context.Context, Target, string) (CSILiveVolume, error)

func (f csiVolumeSourceFunc) ObserveNodeFileVolume(ctx context.Context, target Target, mount string) (CSILiveVolume, error) {
	return f(ctx, target, mount)
}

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
	testCSIResolverOnMountedFixture(t, root, published)
	if err := os.WriteFile(meta, []byte(strings.Replace(stagedMetadata, "fixture/handle", "another", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	denied()
}

func testCSIResolverOnMountedFixture(t *testing.T, root, published string) {
	t.Helper()
	e, pod, claim, pv := nodeFileVolumeFixture()
	runtime := containerStatusFunc(func(_ context.Context, req *cri.ContainerStatusRequest) (*cri.ContainerStatusResponse, error) {
		return &cri.ContainerStatusResponse{Status: &cri.ContainerStatus{
			Id: req.ContainerId, State: cri.ContainerState_CONTAINER_RUNNING,
			Metadata: &cri.ContainerMetadata{Name: e.Target.ContainerName},
			Labels: map[string]string{"io.kubernetes.pod.uid": e.Target.PodUID,
				"io.kubernetes.pod.namespace": e.Target.Namespace, "io.kubernetes.pod.name": e.PodName},
			Mounts: []*cri.Mount{{ContainerPath: e.ContainerPath, HostPath: published}},
		}}, nil
	})
	for _, tc := range []struct {
		name   string
		change func(*CSILiveVolume) error
	}{
		{name: "same evidence"},
		{name: "lookup failed", change: func(*CSILiveVolume) error { return errors.New("lookup unavailable") }},
		{name: "attachment replaced", change: func(v *CSILiveVolume) error { v.Attachment.UID = "replacement"; return nil }},
		{name: "attachment detached", change: func(v *CSILiveVolume) error { v.Attachment.Status.Attached = false; return nil }},
		{name: "driver replaced", change: func(v *CSILiveVolume) error { v.Driver.UID = "replacement"; return nil }},
		{name: "container replaced", change: func(v *CSILiveVolume) error {
			v.Pod.Status.ContainerStatuses[0].ContainerID = "containerd://" + strings.Repeat("b", 64)
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh := CSILiveVolume{Enrollment: e, Pod: pod.DeepCopy(), Claim: claim, Volume: pv,
				Driver: &storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{UID: "driver-uid", Name: e.CSIDriver}},
				Attachment: &storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{UID: "attached-uid", Name: csiAttachmentName(VolumeAdmission{Target: e.Target, CSIDriver: e.CSIDriver, VolumeHandle: e.VolumeHandle})},
					Spec: storagev1.VolumeAttachmentSpec{Attacher: e.CSIDriver, NodeName: e.Target.Node,
						Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &e.VolumeName}},
					Status: storagev1.VolumeAttachmentStatus{Attached: true},
				}}
			calls := 0
			source := csiVolumeSourceFunc(func(ctx context.Context, target Target, mount string) (CSILiveVolume, error) {
				calls++
				if _, ok := ctx.Deadline(); !ok || target != e.Target || mount != e.MountID {
					t.Fatal("expected a bounded, exact observation")
				}
				if calls == 2 && tc.change != nil {
					err := tc.change(&fresh)
					return fresh, err
				}
				return fresh, nil
			})
			resolver := CSIReadMountResolver{Node: e.Target.Node, KubeletRoot: root, Runtime: runtime, Source: source}
			fd, err := resolver.OpenReadMount(t.Context(), Binding{Target: e.Target, MountID: e.MountID, MountPath: e.ContainerPath, PodName: e.PodName})
			if fd != nil {
				defer fd.Close()
			}
			if calls != 2 {
				t.Fatalf("expected proof before and after pinning, got %d observations: %v", calls, err)
			}
			if tc.change == nil && (fd == nil || err != nil) ||
				tc.change != nil && (fd != nil || !errors.Is(err, ErrUnauthorized)) {
				t.Fatalf("unexpected mount result: %v, %v", fd, err)
			}
			if tc.change == nil {
				testMountedReadService(t, resolver, fresh, published)
			}
		})
	}
}

// This combines the TLS listener and signed-grant checks with a real ext4
// mount. Kubernetes and CRI identities are fixtures, not proof about a live CSI driver.
func testMountedReadService(t *testing.T, resolver CSIReadMountResolver, live CSILiveVolume, published string) {
	t.Helper()
	const api, node, keyID = "files-api.fixture.invalid", "files-node.fixture.invalid", "fixture"
	const marker = "node file mount witness\n"
	if err := os.WriteFile(filepath.Join(published, "receipt"), []byte(marker), 0600); err != nil {
		t.Fatal(err)
	}
	pub, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	enrollment := live.Enrollment
	doc, err := json.Marshal(csiEnrollmentDocument{Schema: csiEnrollmentVersion, Claim: live.Claim.Name, Volume: enrollment})
	if err != nil {
		t.Fatal(err)
	}
	policy := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: "control", UID: "fixture-policy", ResourceVersion: "1"},
		Data:       map[string]string{csiEnrollmentDataKey: string(doc)},
	}
	var revoked, replaced atomic.Bool
	resolver.Source = volumeSourceFunc(func(context.Context, Target, string) (CSILiveVolume, error) {
		seen := live
		if replaced.Load() {
			seen.Pod = live.Pod.DeepCopy()
			seen.Pod.Status.ContainerStatuses[0].ContainerID = "containerd://" + strings.Repeat("b", 64)
		}
		return seen, nil
	})
	s := CSIReadService{Node: enrollment.Target.Node, Identity: node, ClientIdentity: api,
		SigningKeyID: keyID, SigningKey: pub, Parallel: 1, Resolver: resolver,
		Enrollment: ExactCSIVolumeEnrollment{Namespace: policy.Namespace, Name: policy.Name, UID: policy.UID,
			Policies: filePolicyGetFunc(func(context.Context, string, metav1.GetOptions) (*corev1.ConfigMap, error) {
				if revoked.Load() {
					return nil, ErrUnauthorized
				}
				return policy, nil
			}),
		},
	}
	roots, issue := fileTLSFixture(t)
	server, err := s.HTTPServer(&tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
		Certificates: []tls.Certificate{issue(2, node, x509.ExtKeyUsageServerAuth)}})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		<-done
	})
	client, err := NewFileClient(listener.Addr().String(), node, &tls.Config{
		RootCAs: roots, Certificates: []tls.Certificate{issue(3, api, x509.ExtKeyUsageClientAuth)}})
	if err != nil {
		t.Fatal(err)
	}
	request := Request{Operation: Read, Path: "receipt", Options: Options{ReadMaxBytes: 9}}
	grant, err := SignGrant(private, keyID, node, Binding{Target: enrollment.Target, MountID: enrollment.MountID, MountPath: enrollment.ContainerPath, PodName: enrollment.PodName, Request: request}, time.Now(), MaxGrantLifetime)
	if err != nil {
		t.Fatal(err)
	}
	envelope := FileEnvelope{Grant: grant, Request: request}
	raw, err := client.Execute(t.Context(), envelope)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := DecodeReadReceipt(raw, request.Options.ReadMaxBytes)
	if err != nil || string(receipt.Content) != marker[:9] || receipt.Size != int64(len(marker)) || !receipt.Truncated {
		t.Fatalf("unexpected mounted file receipt: %+v, %v", receipt, err)
	}
	replaced.Store(true)
	if raw, err := client.Execute(t.Context(), envelope); len(raw) != 0 || !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("replaced container kept file access: %d bytes, %v", len(raw), err)
	}
	replaced.Store(false)
	revoked.Store(true)
	if raw, err := client.Execute(t.Context(), envelope); len(raw) != 0 || !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("revoked enrollment kept file access: %d bytes, %v", len(raw), err)
	}
}
