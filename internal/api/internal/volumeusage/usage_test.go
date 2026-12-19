package volumeusage

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestPlanPersistentVolumeUsagePoliciesClassifiesLocalPath(t *testing.T) {
	t.Parallel()
	observed := map[string]observedPersistentVolumeClaim{claimKey("tenant", "local-data"): {nodes: map[string]struct{}{"node-a": {}}}, claimKey("tenant", "lvm-data"): {nodes: map[string]struct{}{"node-b": {}}}}
	localVolume := persistentVolumeForClaim("tenant", "local-data", legacyLocalPathProvisioner)
	localVolume.Metadata.Annotations[legacyLocalPathSelectedNodeAnnotation] = "node-a"
	localVolume.Spec.Local = &struct {
		Path string `json:"path,omitempty"`
	}{Path: "/var/lib/rancher/k3s/storage/pvc-local"}
	lvmVolume := persistentVolumeForClaim("tenant", "lvm-data", "local.csi.openebs.io")
	policies, targets := planPersistentVolumeUsagePolicies(observed, []Volume{localVolume, lvmVolume})
	if policy := policies[claimKey("tenant", "local-data")]; policy.useKubelet || policy.usedBytes != nil {
		t.Fatalf("expected local-path directory policy before measurement, got %#v", policy)
	}
	if policy := policies[claimKey("tenant", "lvm-data")]; !policy.useKubelet {
		t.Fatalf("expected dedicated LVM volume to use kubelet stats, got %#v", policy)
	}
	testkit.Requiref(t, !(len(targets["node-a"]) != 1 || targets["node-a"][0].hostPath != "/var/lib/rancher/k3s/storage/pvc-local"), "unexpected local-path measurement targets: %#v", targets)
}

func TestLegacyLocalPathClassificationSupportsHistoricalMetadata(t *testing.T) {
	t.Parallel()
	for _, annotation := range []string{persistentVolumeProvisionerAnnotation, persistentVolumeStorageAnnotation, persistentVolumeBetaStorageAnnotation} {
		volume := Volume{}
		volume.Metadata.Annotations = map[string]string{annotation: legacyLocalPathProvisioner}
		testkit.Requiref(t, isLegacyLocalPathPersistentVolume(volume), "expected annotation %q to classify local-path volume", annotation)
	}
	volume := Volume{}
	volume.Spec.StorageClassName = legacyLocalPathStorageClass
	volume.Spec.HostPath = &struct {
		Path string `json:"path,omitempty"`
	}{Path: "/var/lib/rancher/k3s/storage/pvc-data"}
	testkit.Require(t, isLegacyLocalPathPersistentVolume(volume), "expected local-path storage class with a directory source to be classified")
}

func TestPlanPersistentVolumeUsagePoliciesIgnoresReleasedVolume(t *testing.T) {
	t.Parallel()
	claimKey := claimKey("tenant", "data")
	observed := map[string]observedPersistentVolumeClaim{claimKey: {nodes: map[string]struct{}{"node-a": {}}}}
	volume := persistentVolumeForClaim("tenant", "data", "local.csi.openebs.io")
	volume.Status.Phase = "Released"
	policies, targets := planPersistentVolumeUsagePolicies(observed, []Volume{volume})
	if _, ok := policies[claimKey]; ok || len(targets) != 0 {
		t.Fatalf("expected released PV to be ignored, policies=%#v targets=%#v", policies, targets)
	}
}

func TestElasticProjectSuppressesFilesystemStatsAndDirectoryWalks(t *testing.T) {
	key := claimKey("tenant", "workspace")
	observed := map[string]observedPersistentVolumeClaim{key: {nodes: map[string]struct{}{"node-a": {}}}}
	volume := persistentVolumeForClaim("tenant", "workspace", "openebs.io/local")
	volume.Spec.StorageClassName = "fugue-elastic-ext4-v1"
	policies, targets := planPersistentVolumeUsagePolicies(observed, []Volume{volume})
	policy, ok := policies[key]
	if !ok || policy.useKubelet || policy.usedBytes != nil || len(targets) != 0 {
		t.Fatalf("untrusted directory measurement exposed: %+v, %+v", policies, targets)
	}
}

func TestPlanPersistentVolumeUsagePoliciesSuppressesSharedNFSFilesystemStats(t *testing.T) {
	t.Parallel()
	claimKey := claimKey("tenant", "shared-workspace")
	observed := map[string]observedPersistentVolumeClaim{claimKey: {nodes: map[string]struct{}{"node-a": {}}}}
	volume := persistentVolumeForClaim("tenant", "shared-workspace", "fugue.pro/nfs-rwx")
	volume.Spec.NFS = &struct {
		Server string `json:"server,omitempty"`
		Path   string `json:"path,omitempty"`
	}{Server: "10.43.0.10", Path: "/tenant/shared-workspace"}
	policies, targets := planPersistentVolumeUsagePolicies(observed, []Volume{volume})
	policy, ok := policies[claimKey]
	testkit.Requiref(t, !(!ok || policy.useKubelet || policy.usedBytes != nil), "expected shared NFS stats to be suppressed, got %#v", policy)
	testkit.Requiref(t, len(targets) == 0, "expected no host directory target for NFS volume, got %#v", targets)
}

func TestMergePersistentVolumeUsagePoliciesKeepsOnlyRecentAccurateValue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	claimKey := claimKey("tenant", "data")
	usedBytes := int64(1234)
	previous := Policies{fingerprint: "same", strict: true, byClaim: map[string]persistentVolumeUsagePolicy{claimKey: {usedBytes: &usedBytes, measuredAt: now.Add(-10 * time.Minute)}}}
	current := Policies{fingerprint: "same", strict: true, byClaim: map[string]persistentVolumeUsagePolicy{claimKey: {}}}
	merged := mergePersistentVolumeUsagePolicies(current, previous, now)
	if merged.byClaim[claimKey].usedBytes == nil || *merged.byClaim[claimKey].usedBytes != usedBytes {
		t.Fatalf("expected recent measured value to survive transient refresh failure, got %#v", merged.byClaim[claimKey])
	}
	current.byClaim[claimKey] = persistentVolumeUsagePolicy{}
	expired := mergePersistentVolumeUsagePolicies(current, previous, now.Add(persistentVolumeUsageCacheMaxStale+time.Second))
	if expired.byClaim[claimKey].usedBytes != nil {
		t.Fatalf("expected stale measured value to expire, got %#v", expired.byClaim[claimKey])
	}
}

func TestPersistentVolumeDirectoryUsageScriptAndParser(t *testing.T) {
	t.Parallel()
	targets := []persistentVolumeDirectoryTarget{{claimKey: "tenant/one", hostPath: "/var/lib/rancher/k3s/storage/pvc-one"}, {claimKey: "tenant/two", hostPath: "/var/lib/rancher/k3s/storage/pvc-'two"}}
	script := buildPersistentVolumeDirectoryUsageScript(targets)
	testkit.ContainsAll(t, script, "chroot /host /bin/sh -lc", "du -x -s -B1", "timeout --kill-after=5s")
	usage := parsePersistentVolumeDirectoryUsage([]byte("0\t123\n1\t456\n1\t400\ninvalid\n2\t999\n"), targets)
	testkit.Requiref(t, !(usage["tenant/one"] != 123 || usage["tenant/two"] != 456 || len(usage) != 2), "unexpected parsed directory usage: %#v", usage)
}

func TestPersistentVolumeDirectoryPathRejectsUnsafeRoots(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"", ".", "/", "relative/path", "/tmp/path\nnext"} {
		volume := Volume{}
		volume.Spec.Local = &struct {
			Path string `json:"path,omitempty"`
		}{Path: raw}
		if path, ok := persistentVolumeDirectoryPath(volume); ok {
			t.Fatalf("expected %q to be rejected, got %q", raw, path)
		}
	}
}

func TestLoaderReusesFreshSnapshotWithoutSharingMutableValues(t *testing.T) {
	var claims ObservedClaims
	claims.Add("tenant", "local", "worker")
	claims.Add("tenant", "dedicated", "worker")
	local := persistentVolumeForClaim("tenant", "local", legacyLocalPathProvisioner)
	local.Spec.Local = &struct {
		Path string `json:"path,omitempty"`
	}{Path: "/var/lib/example/pvc"}
	dedicated := persistentVolumeForClaim("tenant", "dedicated", "dedicated.csi.example")
	source := &usageSourceFixture{volumes: []Volume{local, dedicated}, output: []byte("0\t42\n")}
	opens := 0
	open := func() (Source, error) {
		opens++
		return source, nil
	}
	loader := NewLoader()
	policies := testkit.Must(loader.Load(context.Background(), claims, open, nil))(t)
	if use, bytes := policies.ForClaim(claimKey("tenant", "local")); use || bytes == nil || *bytes != 42 {
		t.Fatalf("local policy: use kubelet = %t, bytes = %v", use, bytes)
	} else {
		*bytes = 0
	}
	var reordered ObservedClaims
	reordered.Add("tenant", "dedicated", "worker")
	reordered.Add("tenant", "local", "worker")
	policies = testkit.Must(loader.Load(context.Background(), reordered, open, nil))(t)
	if use, bytes := policies.ForClaim(claimKey("tenant", "local")); use || bytes == nil || *bytes != 42 {
		t.Fatalf("cached local policy: use kubelet = %t, bytes = %v", use, bytes)
	}
	if use, bytes := policies.ForClaim(claimKey("tenant", "dedicated")); !use || bytes != nil {
		t.Fatalf("dedicated policy: use kubelet = %t, bytes = %v", use, bytes)
	}
	if use, bytes := policies.ForClaim(claimKey("tenant", "unknown")); use || bytes != nil {
		t.Fatalf("unknown claim must fail closed: %t, %v", use, bytes)
	}
	testkit.Requiref(t, !(opens != 1 || source.closed != 1 || source.node != "worker" || !strings.Contains(source.script, "/var/lib/example/pvc")), "unexpected probe lifecycle: opens=%d, closed=%d, node=%q, script=%q", opens, source.closed, source.node, source.script)
	var moved ObservedClaims
	moved.Add("tenant", "local", "other-worker")
	testkit.NoErr(t, testkit.Err(loader.Load(context.Background(), moved, open, nil)))
	testkit.Requiref(t, !(opens != 2 || source.closed != 2 || source.node != "other-worker"), "claim placement change did not refresh: opens=%d, closed=%d, node=%q", opens, source.closed, source.node)
}

func TestLoaderClosesFailedSourceAndDoesNotCacheFailure(t *testing.T) {
	var claims ObservedClaims
	claims.Add("tenant", "data", "worker")
	listErr := errors.New("test volume list failure")
	source := &usageSourceFixture{err: listErr}
	loader := NewLoader()
	open := func() (Source, error) { return source, nil }
	testkit.ErrIs(t, testkit.Err(loader.Load(context.Background(), claims, open, nil)), listErr, "expected list error")
	source.err = nil
	if _, err := loader.Load(context.Background(), claims, open, nil); err != nil || source.closed != 2 {
		t.Fatalf("failed load persisted: err=%v, closes=%d", err, source.closed)
	}
}

type usageSourceFixture struct {
	volumes []Volume
	output  []byte
	err     error
	closed  int
	node    string
	script  string
}

func (s *usageSourceFixture) ListVolumes(context.Context) ([]Volume, error) { return s.volumes, s.err }
func (s *usageSourceFixture) Close()                                        { s.closed++ }
func (s *usageSourceFixture) RunDirectoryProbe(_ context.Context, node, script string) ([]byte, error) {
	s.node, s.script = node, script
	return s.output, nil
}

func persistentVolumeForClaim(namespace, claimName, provisioner string) Volume {
	volume := Volume{}
	volume.Metadata.Name = "pv-" + claimName
	volume.Metadata.Annotations = map[string]string{persistentVolumeProvisionerAnnotation: provisioner}
	volume.Spec.ClaimRef = &struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	}{Name: claimName, Namespace: namespace}
	volume.Status.Phase = "Bound"
	return volume
}
