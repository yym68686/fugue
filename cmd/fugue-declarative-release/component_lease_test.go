package main

import (
	"bytes"
	"context"
	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestComponentLeaseLoadsDefaultKubeconfigAndFailsClosed(t *testing.T) {
	directory := t.TempDir()
	valid := filepath.Join(directory, "config")
	content := []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: production\n  cluster:\n    server: https://127.0.0.1:6443\n    insecure-skip-tls-verify: true\ncontexts:\n- name: production\n  context:\n    cluster: production\n    user: release\ncurrent-context: production\nusers:\n- name: release\n  user:\n    token: test-only-token\n")
	testkit.NoErr(t, os.WriteFile(valid, content, 0o600))
	t.Setenv("KUBECONFIG", valid)
	config, err := loadComponentLeaseClientConfig()
	testkit.Requiref(t, !(err != nil || config.Host != "https://127.0.0.1:6443"), "default kubeconfig loading rules did not select the explicit runner config: host=%q err=%v", config.Host, err)
	t.Setenv("KUBECONFIG", filepath.Join(directory, "missing"))
	testkit.WantErr(t, testkit.Err(loadComponentLeaseClientConfig()), "missing explicit kubeconfig was accepted")
	invalid := filepath.Join(directory, "invalid")
	testkit.NoErr(t, os.WriteFile(invalid, []byte("not: [valid"), 0o600))
	t.Setenv("KUBECONFIG", invalid)
	testkit.WantErr(t, testkit.Err(loadComponentLeaseClientConfig()), "invalid explicit kubeconfig was accepted")
}

func TestComponentLeaseNamesRemainComponentScoped(t *testing.T) {
	want := map[string]string{"api": "fugue-production-api", "controller": "fugue-production-controller", "edge-control-de": "fugue-production-edge-control-de", "telemetry": "fugue-production-telemetry"}
	seen := map[string]bool{}
	for component, leaseName := range want {
		release := declarativerelease.PlanRelease{ComponentID: component, Concurrency: leaseName, Workload: declarativerelease.Workload{Namespace: "fugue-system"}}
		lease := newComponentLease(release, "holder", time.Unix(1, 0))
		testkit.Requiref(t, !(lease.GetName() != leaseName || lease.GetLabels()["fugue.pro/component"] != component || seen[lease.GetName()]), "component lease identity collided or drifted: component=%s lease=%s labels=%v", component, lease.GetName(), lease.GetLabels())
		seen[lease.GetName()] = true
	}
}

func TestComponentLeaseMicroTimeRoundTripsThroughKubernetesCodec(t *testing.T) {
	release := testLeaseRelease()
	now := time.Date(2026, 8, 5, 9, 38, 12, 422221054, time.UTC)
	lease := newComponentLease(release, "holder", now)
	scheme := runtime.NewScheme()
	testkit.NoErr(t, coordinationv1.AddToScheme(scheme))
	codecs := serializer.NewCodecFactory(scheme)
	encoded, err := runtime.Encode(codecs.LegacyCodec(coordinationv1.SchemeGroupVersion), lease)
	testkit.NoErr(t, err)
	for _, field := range []string{`"acquireTime":"2026-08-05T09:38:12.422221Z"`, `"renewTime":"2026-08-05T09:38:12.422221Z"`} {
		testkit.Requiref(t, bytes.Contains(encoded, []byte(field)), "Kubernetes Lease codec did not emit canonical MicroTime %s: %s", field, encoded)
	}
	decodedObject, _, err := codecs.UniversalDeserializer().Decode(encoded, nil, nil)
	testkit.NoErrf(t, err, "Kubernetes Lease codec rejected its Create payload: %v", err)
	decoded, ok := decodedObject.(*coordinationv1.Lease)
	testkit.Requiref(t, !(!ok || decoded.Spec.AcquireTime == nil || decoded.Spec.RenewTime == nil), "decoded Lease times are missing: %T %+v", decodedObject, decodedObject)
	want := now.Truncate(time.Microsecond)
	testkit.Requiref(t, !(!decoded.Spec.AcquireTime.Time.Equal(want) || !decoded.Spec.RenewTime.Time.Equal(want)), "decoded Lease MicroTime drifted: acquire=%v renew=%v want=%v", decoded.Spec.AcquireTime, decoded.Spec.RenewTime, want)
}

func TestComponentLeaseCASRejectsActiveForeignHolderAndReclaimsExpiredLease(t *testing.T) {
	now := time.Date(2026, 8, 5, 0, 0, 0, 0, time.UTC)
	release := testLeaseRelease()
	active := testLeaseObject(release, "github:other/repo:1:1:"+strings.Repeat("a", 40)+":controller", now.Add(-time.Minute))
	client := kubernetesfake.NewSimpleClientset(active)
	coordinator := &componentLeaseCoordinator{client: client.CoordinationV1(), pods: client.CoreV1(), now: func() time.Time { return now }}
	t.Setenv("GITHUB_REPOSITORY", "example/fugue")
	t.Setenv("GITHUB_RUN_ID", "42")
	t.Setenv("GITHUB_RUN_ATTEMPT", "1")
	testkit.ErrContains(t, testkit.Err(coordinator.acquire(context.Background(), release, strings.Repeat("b", 40))), "held by another release", "active foreign holder was not rejected")
	expired := testLeaseObject(release, "github:other/repo:1:1:"+strings.Repeat("a", 40)+":controller", now.Add(-20*time.Minute))
	client = kubernetesfake.NewSimpleClientset(expired)
	coordinator.client = client.CoordinationV1()
	coordinator.pods = client.CoreV1()
	held, err := coordinator.acquire(context.Background(), release, strings.Repeat("b", 40))
	testkit.NoErrf(t, err, "reclaim expired lease: %v", err)
	testkit.Requiref(t, held.Holder == "github:example/fugue:42:1:"+strings.Repeat("b", 40)+":controller", "unexpected held identity: %+v", held)
	testkit.NoErr(t, coordinator.release(context.Background(), held), "release exact lease")
	readback, err := client.CoordinationV1().Leases(release.Workload.Namespace).Get(context.Background(), release.Concurrency, metav1.GetOptions{})
	testkit.NoErr(t, err)
	holder, _, _, err := parseComponentLease(readback)
	testkit.Requiref(t, !(err != nil || holder != ""), "released lease readback is invalid: holder=%q err=%v", holder, err)
}

func TestComponentLeaseAcquiresReleasedLeaseWithoutTimestamps(t *testing.T) {
	now := time.Date(2026, 8, 7, 12, 10, 0, 0, time.UTC)
	release := testLeaseRelease()
	released := testLeaseObject(release, "", now.Add(-time.Hour))
	released.Spec.AcquireTime = nil
	released.Spec.RenewTime = nil
	client := kubernetesfake.NewSimpleClientset(released)
	coordinator := &componentLeaseCoordinator{client: client.CoordinationV1(), pods: client.CoreV1(), now: func() time.Time { return now }}
	t.Setenv("GITHUB_REPOSITORY", "example/fugue")
	t.Setenv("GITHUB_RUN_ID", "31176668421")
	t.Setenv("GITHUB_RUN_ATTEMPT", "1")
	held, err := coordinator.acquire(context.Background(), release, strings.Repeat("c", 40))
	testkit.NoErrf(t, err, "acquire released lease without timestamps: %v", err)
	testkit.Requiref(t, held.Holder == "github:example/fugue:31176668421:1:"+strings.Repeat("c", 40)+":controller", "unexpected holder: %+v", held)
}

func TestComponentLeaseRejectsHeldLeaseWithoutRenewTime(t *testing.T) {
	release := testLeaseRelease()
	held := testLeaseObject(release, "github:other/repo:1:1:"+strings.Repeat("a", 40)+":controller", time.Now().UTC())
	held.Spec.RenewTime = nil
	testkit.WantErr(t, testkit.Err3(parseComponentLease(held)), "held lease without renewTime was accepted")
}

func TestComponentLeaseIdentityIsStrict(t *testing.T) {
	release := testLeaseRelease()
	t.Setenv("GITHUB_REPOSITORY", "example/fugue")
	t.Setenv("GITHUB_RUN_ID", "0042")
	t.Setenv("GITHUB_RUN_ATTEMPT", "1")
	testkit.WantErr(t, testkit.Err(componentLeaseHolder(release, strings.Repeat("a", 40))), "non-canonical run id was accepted")
	t.Setenv("GITHUB_RUN_ID", "42")
	if holder, err := componentLeaseHolder(release, strings.Repeat("a", 40)); err != nil || holder != "github:example/fugue:42:1:"+strings.Repeat("a", 40)+":controller" {
		t.Fatalf("canonical holder was rejected: holder=%q err=%v", holder, err)
	}
}

func TestComponentLeaseGuardianIdentityIsPodAndRecordScoped(t *testing.T) {
	release := testLeaseRelease()
	t.Setenv("FUGUE_COMPONENT_LEASE_OWNER", "guardian")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_POD_UID", "a6b0d605-0bf1-4e18-94c8-937dfd6209cf")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_RECORD_DIGEST", "sha256:"+strings.Repeat("b", 64))
	holder, err := componentLeaseHolder(release, strings.Repeat("a", 40))
	want := "guardian:a6b0d605-0bf1-4e18-94c8-937dfd6209cf:" + strings.Repeat("b", 16) + ":controller"
	testkit.Requiref(t, !(err != nil || holder != want), "Guardian holder=%q want=%q err=%v", holder, want, err)
	t.Setenv("FUGUE_RELEASE_GUARDIAN_RECORD_DIGEST", "sha256:bad")
	testkit.WantErr(t, testkit.Err(componentLeaseHolder(release, strings.Repeat("a", 40))), "invalid Guardian record digest was accepted")
}

func TestComponentLeaseReclaimsOnlyAnAbsentGuardianPodWithExactCAS(t *testing.T) {
	now := time.Date(2026, 8, 11, 3, 30, 0, 0, time.UTC)
	release := testLeaseRelease()
	release.ComponentID = "edge-control-de"
	release.Concurrency = "fugue-production-edge-control-de"
	oldUID := "448e0913-d7ce-4d50-9b94-c6c33b492d5b"
	newUID := "af1fa623-7e9d-413e-bac7-80dd7b145ca0"
	oldHolder := "guardian:" + oldUID + ":" + strings.Repeat("a", 16) + ":edge-control-de"
	lease := testLeaseObject(release, oldHolder, now.Add(-time.Minute))
	requester := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "guardian-new", Namespace: release.Workload.Namespace, UID: types.UID(newUID), Labels: map[string]string{"app.kubernetes.io/component": "release-guardian"}}}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "guardian-old", Namespace: release.Workload.Namespace, UID: types.UID(oldUID)}}
	client := kubernetesfake.NewSimpleClientset(lease, requester, oldPod)
	coordinator := &componentLeaseCoordinator{client: client.CoordinationV1(), pods: client.CoreV1(), now: func() time.Time { return now }}
	t.Setenv("FUGUE_COMPONENT_LEASE_OWNER", "guardian")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_POD_UID", newUID)
	t.Setenv("FUGUE_RELEASE_GUARDIAN_RECORD_DIGEST", "sha256:"+strings.Repeat("b", 64))
	testkit.ErrContains(t, testkit.Err(coordinator.acquire(context.Background(), release, strings.Repeat("c", 40))), "held by another release", "live Guardian holder was reclaimed")
	testkit.NoErr(t, client.CoreV1().Pods(release.Workload.Namespace).Delete(context.Background(), oldPod.Name, metav1.DeleteOptions{}))
	held, err := coordinator.acquire(context.Background(), release, strings.Repeat("c", 40))
	testkit.NoErrf(t, err, "reclaim absent Guardian holder: %v", err)
	want := "guardian:" + newUID + ":" + strings.Repeat("b", 16) + ":edge-control-de"
	testkit.Requiref(t, !(held.Holder != want || held.UID != string(lease.UID)), "reclaimed lease=%+v want holder=%s", held, want)
}

func TestComponentLeaseGuardianOrphanProofFailsClosed(t *testing.T) {
	now := time.Date(2026, 8, 11, 3, 30, 0, 0, time.UTC)
	release := testLeaseRelease()
	oldHolder := "guardian:old-pod:" + strings.Repeat("a", 16) + ":controller"
	lease := testLeaseObject(release, oldHolder, now.Add(-time.Minute))
	client := kubernetesfake.NewSimpleClientset(lease)
	client.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("test")
	})
	coordinator := &componentLeaseCoordinator{client: client.CoordinationV1(), pods: client.CoreV1(), now: func() time.Time { return now }}
	t.Setenv("FUGUE_COMPONENT_LEASE_OWNER", "guardian")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_POD_UID", "new-pod")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_RECORD_DIGEST", "sha256:"+strings.Repeat("b", 64))
	testkit.ErrContains(t, testkit.Err(coordinator.acquire(context.Background(), release, strings.Repeat("c", 40))), "prove Guardian lease holder Pod liveness", "unknown Pod liveness was accepted")
}

func TestComponentLeaseCoversLongestBoundedExecution(t *testing.T) {
	testkit.Requiref(t, componentLeaseDurationSeconds > int64((12*time.Minute)/time.Second), "component lease duration %ds does not cover the 12-minute Edge executor", componentLeaseDurationSeconds)
}

func testLeaseRelease() declarativerelease.PlanRelease {
	return declarativerelease.PlanRelease{ComponentID: "controller", Concurrency: "fugue-production-controller", Workload: declarativerelease.Workload{Namespace: "fugue-system"}}
}

func testLeaseObject(release declarativerelease.PlanRelease, holder string, renew time.Time) *coordinationv1.Lease {
	value := newComponentLease(release, holder, renew)
	value.SetUID(types.UID("lease-uid"))
	value.SetResourceVersion("50")
	return value
}

func TestNativeLeaseUsesRealInvocationAndExactCommit(t *testing.T) {
	t.Setenv("FUGUE_COMPONENT_LEASE_OWNER", "native")
	r := declarativerelease.PlanRelease{ComponentID: "controller"}
	rev := strings.Repeat("a", 40)
	t.Setenv("INVOCATION_ID", "")
	if _, err := componentLeaseHolder(r, rev); err == nil {
		t.Fatal("missing systemd identity accepted")
	}
	id := strings.Repeat("b", 32)
	t.Setenv("INVOCATION_ID", id)
	if h, err := componentLeaseHolder(r, rev); err != nil || h != "native:"+id+":"+rev+":controller" {
		t.Fatalf("unexpected holder %q: %v", h, err)
	}
}
