package releaseguardian

import (
	"fmt"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRegistryRehomeTLSHealthRequiresLiveExecution(t *testing.T) {
	now := time.Now().UTC()
	active := now.Add(-time.Second).Unix()
	completed := now.Add(-2 * time.Second).Unix()
	body := func(owner, complete int64) []byte {
		return []byte(fmt.Sprintf("fugue_tls_issuer_store_available 1\nfugue_tls_issuer_owns_execution %d\n"+
			"fugue_tls_issuer_last_active_pass_timestamp_seconds %d\nfugue_tls_issuer_last_completed_pass_timestamp_seconds %d\n", owner, active, complete))
	}
	health, err := readRehomeTLSMetrics(body(1, completed))
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]byte{body(0, completed), body(1, 0), append(body(1, completed), []byte("fugue_tls_issuer_owns_execution 1\n")...)} {
		if _, err := readRehomeTLSMetrics(invalid); err == nil {
			t.Fatal("invalid progress metrics passed")
		}
	}
	transferred := now.Add(-time.Hour).Unix()
	owner := productioncontrol.TLSIssuerObservation{
		State: productioncontrol.TLSIssuerWorkerFenced, Owner: "worker", Fenced: true, PolicyGeneration: 2, TransferUnix: &transferred,
	}
	pod := corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
		Name: "worker", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-time.Minute))}},
	}}}}
	if err := verifyRehomeTLSProgress(health, pod, "worker", owner, now); err != nil {
		t.Fatal(err)
	}
	stale := health
	stale.CompletedPass = now.Add(-81 * time.Second).Unix()
	if err := verifyRehomeTLSProgress(stale, pod, "worker", owner, now); err == nil {
		t.Fatal("expired completion passed")
	}
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(now.Add(-time.Second))
	if err := verifyRehomeTLSProgress(health, pod, "worker", owner, now); err == nil {
		t.Fatal("completion from a previous container passed")
	}
}

func TestRegistryRehomeTLSRequiresItsPrivateHealthContract(t *testing.T) {
	key := Key{Component: productioncontrol.TLSIssuerReleaseComponent}
	workload := declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixtures", Name: "issuer", Replicas: 1}
	id := recoveryWorkloadKey(workload).resource
	release := declarativerelease.PlanRelease{ComponentID: key.Component, Workload: workload, Health: []declarativerelease.HealthProbe{
		{Type: "deployment", Name: id.Name},
		{Type: "pod-http", Name: id.Name, Port: "metrics", Path: "/readyz", Expected: "ok"},
	}}
	validRoute := RegistryRehomeRoute{
		TLSDatabase: productioncontrol.TLSIssuerProvider{SystemID: "1", Database: "fixture", Role: "observer"},
	}
	if validRoute.Validate() != nil || !validRoute.matchesComponent(key.Component) ||
		validRoute.matchesComponent("api") || validRoute.matchesComponent(productioncontrol.DatabaseImportReleaseComponent) {
		t.Fatal("private observer crossed its component boundary")
	}
	if _, _, err := registryRehomeServingProbes(release, key, id); err != nil {
		t.Fatal(err)
	}
	release.Health[1].Path = "/healthz"
	if _, _, err := registryRehomeServingProbes(release, key, id); err == nil {
		t.Fatal("liveness replaced sealed readiness")
	}
}
