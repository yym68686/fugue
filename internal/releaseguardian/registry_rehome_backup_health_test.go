package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestRegistryRehomeBackupHealthBindsReadinessAndDurableScan(t *testing.T) {
	const uid = "9efefa77-67f6-4c1b-acb2-fdbd050e11c7"
	now := time.Now().UTC()
	provider := productioncontrol.BackupExecutionObserver{SystemID: "1", Database: "fixture", Role: "observer"}
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}}}}},
		Status: corev1.PodStatus{PodIP: "192.0.2.15", ContainerStatuses: []corev1.ContainerStatus{{
			Name: "worker", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-time.Minute))}},
		}}},
	}
	transfer, scan, podUID := now.Add(-time.Hour), now.Add(-10*time.Second), uid
	before := productioncontrol.BackupExecutionObservation{Provider: provider, Resource: productioncontrol.BackupExecutionQueueResource,
		Owner: "worker", WorkerScanCapable: true, OwnerAt: &transfer, ScanAt: &scan, ScanPodUID: &podUID, ObservedAt: now}
	release := declarativerelease.PlanRelease{Workload: declarativerelease.Workload{Container: "worker"}}
	probe := declarativerelease.HealthProbe{Name: "execution", Port: "metrics", Path: "/readyz", Expected: "ok"}
	for _, mode := range []string{"candidate", "rollback Pod", "wrong Pod", "previous container", "ownership changed", "grant revoked", "wrong database", "old read", "old scan", "readiness failed"} {
		t.Run(mode, func(t *testing.T) {
			observedPod := pod.DeepCopy()
			after := before
			after.ObservedAt = now.Add(time.Millisecond)
			switch mode {
			case "rollback Pod":
				observedPod.UID = "81f89c09-10cf-4412-957c-0d11bb33d819"
				other := string(observedPod.UID)
				after.ScanPodUID = &other
			case "wrong Pod":
				other := "81f89c09-10cf-4412-957c-0d11bb33d819"
				after.ScanPodUID = &other
			case "previous container":
				observedPod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(scan)
			case "ownership changed":
				other := transfer.Add(time.Second)
				after.OwnerAt = &other
			case "grant revoked":
				after.WorkerScanCapable = false
			case "wrong database":
				after.Provider.SystemID = "2"
			case "old read":
				after.ObservedAt = now.Add(-time.Second)
			case "old scan":
				old := now.Add(-3 * time.Minute)
				after.ScanAt = &old
				observedPod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(now.Add(-4 * time.Minute))
			}
			out := registryRehomeHealthEvidence{Route: RegistryRehomeRoute{BackupDatabase: provider}}
			probed := false
			err := readRegistryRehomeBackupReadiness(t.Context(), release, *observedPod, probe,
				func(_ context.Context, addr, host, path, expected string) (string, error) {
					if addr != "192.0.2.15:9090" || host != "" || path != "/readyz" || expected != "ok" {
						t.Fatalf("unexpected probe: %s %s %s %s", addr, host, path, expected)
					}
					probed = true
					if mode == "readiness failed" {
						return "", errors.New("fixture not ready")
					}
					return testDigest, nil
				}, &out, now, before, func(context.Context) (productioncontrol.BackupExecutionObservation, error) {
					if !probed || mode == "readiness failed" {
						t.Fatal("did not stop for the exact Pod readiness response")
					}
					return after, nil
				})
			if mode == "candidate" || mode == "rollback Pod" {
				if err != nil || out.BackupScan == nil || out.BackupScan.PodUID != string(observedPod.UID) ||
					!out.BackupScan.ScanAt.Equal(scan) || len(out.PodHTTP) != 1 || out.PodHTTP[0].PodUID != out.BackupScan.PodUID ||
					out.Dependency.State != HealthHealthy {
					t.Fatalf("unbound witness: %+v (%v)", out, err)
				}
			} else if err == nil || out.BackupScan != nil {
				t.Fatalf("invalid health was witnessed: %+v (%v)", out, err)
			}
		})
	}
}

func TestRegistryRehomeBackupRequiresItsOwnObserverAndReadiness(t *testing.T) {
	provider := productioncontrol.BackupExecutionObserver{SystemID: "1", Database: "fixture", Role: "observer"}
	route := RegistryRehomeRoute{BackupDatabase: provider}
	key := Key{Component: productioncontrol.BackupExecutionReleaseComponent}
	if route.Validate() != nil || !route.matchesComponent(key.Component) || route.matchesComponent("api") ||
		(RegistryRehomeRoute{}).matchesComponent(key.Component) {
		t.Fatal("accepted a health profile for the wrong component")
	}
	mixed := route
	mixed.TLSDatabase = productioncontrol.TLSIssuerProvider{SystemID: "1", Database: "fixture", Role: "observer"}
	if mixed.Validate() == nil {
		t.Fatal("accepted ambiguous private health profiles")
	}
	mixed = route
	mixed.Host = "route.example.test"
	if mixed.Validate() == nil {
		t.Fatal("accepted a public override for private health")
	}
	workload := declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixtures", Name: "backup", Replicas: 1}
	id := recoveryWorkloadKey(workload).resource
	release := declarativerelease.PlanRelease{ComponentID: key.Component, Workload: workload, Health: []declarativerelease.HealthProbe{
		{Type: "deployment", Name: id.Name}, {Type: "pod-http", Name: id.Name, Port: "metrics", Path: "/readyz", Expected: "ok"},
	}}
	if _, _, err := registryRehomeServingProbes(release, key, id); err != nil {
		t.Fatal(err)
	}
	release.Health[1].Path = "/healthz"
	if _, _, err := registryRehomeServingProbes(release, key, id); err == nil {
		t.Fatal("accepted process liveness in place of readiness")
	}
}

func TestRegistryRehomeBackupRetainedReportRequiresLaterScan(t *testing.T) {
	const uid = "9efefa77-67f6-4c1b-acb2-fdbd050e11c7"
	now := time.Now().UTC()
	first := RegistryRehomeServingObservation{Cutover: RegistryRehomeCutoverReadback{
		Baseline:  RegistryRehomeBaseline{Key: Key{Component: productioncontrol.BackupExecutionReleaseComponent}},
		Placement: RegistryRehomePendingObservation{ProviderReadback: rehomePlacement{Pods: []NativeServingPod{{UID: uid}}}},
	}, StartedAt: now.Format(time.RFC3339Nano), FinishedAt: now.Add(time.Second).Format(time.RFC3339Nano),
		registryRehomeHealthEvidence: registryRehomeHealthEvidence{
			Route:      RegistryRehomeRoute{BackupDatabase: productioncontrol.BackupExecutionObserver{SystemID: "1", Database: "fixture", Role: "observer"}},
			Dependency: LayerHealth{State: HealthHealthy, ObservedAt: now.Format(time.RFC3339Nano)},
			PodHTTP:    []RegistryRehomeHTTPObservation{{PodUID: uid}},
			BackupScan: &registryRehomeBackupHealth{PodUID: uid, OwnerAt: now.Add(-time.Hour), ContainerStartedAt: now.Add(-time.Minute),
				ScanAt: now.Add(-10 * time.Second), ReadAt: now},
		}}
	seal := func(report *RegistryRehomeServingObservation) []byte {
		t.Helper()
		if err := report.seal(); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	raw := seal(&first)
	fresh := first
	scan := *first.BackupScan
	fresh.BackupScan = &scan
	fresh.StartedAt, fresh.FinishedAt = now.Add(2*time.Second).Format(time.RFC3339Nano), now.Add(3*time.Second).Format(time.RFC3339Nano)
	fresh.Dependency.ObservedAt = fresh.StartedAt
	scan.ReadAt = now.Add(2 * time.Second)
	seal(&fresh)
	if VerifyRetainedRegistryRehomeServing(raw, first.EvidenceDigest, fresh) == nil {
		t.Fatal("accepted a replay of the same queue scan")
	}
	scan.ScanAt = now.Add(time.Second)
	seal(&fresh)
	if err := VerifyRetainedRegistryRehomeServing(raw, first.EvidenceDigest, fresh); err != nil {
		t.Fatalf("valid later scan changed stable serving state: %v", err)
	}
	first.BackupScan.PodUID = "81f89c09-10cf-4412-957c-0d11bb33d819"
	raw = seal(&first)
	if _, _, err := readRegistryRehomeServingReport(raw); err == nil {
		t.Fatal("retained report accepted a scan from another Pod")
	}
}
