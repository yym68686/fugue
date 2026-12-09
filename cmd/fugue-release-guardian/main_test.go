package main

import (
	"testing"
	"time"

	"fugue/internal/releaseguardian"
	"fugue/internal/testkit"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestParseTargetsIsDataDrivenAndGroupScoped(t *testing.T) {
	targets, err := parseTargets("edge-control,edge-pool-a,fugue-system,edge-control-alpha,fugue-fugue;edge-control,edge-pool-b,fugue-system,edge-control-beta,fugue-fugue")
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(len(targets) != 2 || targets[0].Key.String() == targets[1].Key.String()), "targets=%+v", targets)
}

func TestHistoricalArtifactEventsDoNotRequeueRuntimeReconciliation(t *testing.T) {
	for _, fixture := range []struct {
		name    string
		manager string
		want    bool
	}{
		{"fugue-route-bundle-record-edge-pool-a-deadbeef", "fugue-release-guardian", true},
		{"fugue-guardian-record-api-global-deadbeef", "fugue-release-guardian", true},
		{"fugue-guardian-execution-api-global-12", "fugue-release-guardian", true},
		{"fugue-release-record-api-deadbeef", "fugue-declarative-release", true},
		{"fugue-desired-release-api-global", "fugue-release-guardian", false},
		{"fugue-current-authority-edge-pool-a", "fugue-release-guardian", false},
	} {
		object := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fixture.name, Labels: map[string]string{"app.kubernetes.io/managed-by": fixture.manager}}}
		if got := isHistoricalArtifactEvent(object); got != fixture.want {
			t.Fatalf("name=%s manager=%s got=%t want=%t", fixture.name, fixture.manager, got, fixture.want)
		}
	}
}

func TestParseArtifactRetentionConfigIsBoundedAndDataDriven(t *testing.T) {
	t.Setenv("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_AGE", "36h")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_HISTORY", "48")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_ARTIFACT_MAXIMUM_DELETES", "256")
	t.Setenv("FUGUE_RELEASE_GUARDIAN_ARTIFACT_PRUNE_INTERVAL", "2m")
	config, err := parseArtifactRetentionConfig()
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(config.Policy.MinimumAge != 36*time.Hour || config.Policy.MinimumHistory != 48 || config.Policy.MaximumDeletes != 256 || config.Interval != 2*time.Minute), "config=%+v", config)
	for name, value := range map[string]string{
		"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_AGE":     "30m",
		"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MINIMUM_HISTORY": "7",
		"FUGUE_RELEASE_GUARDIAN_ARTIFACT_MAXIMUM_DELETES": "1025",
		"FUGUE_RELEASE_GUARDIAN_ARTIFACT_PRUNE_INTERVAL":  "10s",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, value)
			if _, err := parseArtifactRetentionConfig(); err == nil {
				t.Fatalf("accepted %s=%s", name, value)
			}
		})
	}
}

func TestParseCanaryRejectsUnboundedOrMalformedInput(t *testing.T) {
	if _, err := parseProbe("edge-control,edge-pool-a,192.0.2.1:443,platform.example,/healthz,ok,10"); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{
		"edge-control,edge-pool-a,192.0.2.1:443,platform.example,/healthz,ok,1",
		"edge-control,edge-pool-a,192.0.2.1:443,platform.example,healthz,ok,10",
		"edge-control,edge-pool-a,192.0.2.1:443,platform.example,/healthz,ok\nleak,10",
	} {
		if _, err := parseProbe(value); err == nil {
			t.Fatalf("accepted %q", value)
		}
	}
}

func TestParseCanariesIsDataDrivenAndRejectsDuplicateTargets(t *testing.T) {
	probes, err := parseProbes("edge-control-de,de,192.0.2.1:443,platform.example,/healthz,ok,10;edge-worker-de,de,192.0.2.1:443,platform.example,/healthz,ok,10")
	testkit.Requiref(t, !(err != nil || len(probes) != 2 || probes[0].Key == probes[1].Key), "probes=%+v err=%v", probes, err)
	if _, err := parseProbes("edge-control-de,de,192.0.2.1:443,platform.example,/healthz,ok,10;edge-control-de,de,192.0.2.1:443,platform.example,/healthz,ok,10"); err == nil {
		t.Fatal("duplicate canary target was accepted")
	}
}

func TestGuardianEventFilterIgnoresUnrelatedNamespaceChurnAndRoutesTargets(t *testing.T) {
	apiKey := releaseguardian.Key{Component: "api", Group: "global"}
	workerKey := releaseguardian.Key{Component: "worker-alpha", Group: "alpha"}
	f := &guardianEventFilter{
		keys:             []releaseguardian.Key{apiKey, workerKey},
		monitorToKeys:    map[string][]releaseguardian.Key{"fugue-release-monitor-api": {apiKey}},
		depServiceToKeys: map[string][]releaseguardian.Key{"svc-api-dep": {apiKey}},
		workloadToKeys: map[string][]releaseguardian.Key{
			"svc-api-deploy":    {apiKey},
			"svc-worker-daemon": {workerKey},
		},
		workloadKnown:   true,
		authorityGroups: map[string]struct{}{"edge-pool-a": {}},
	}

	// Unrelated Pod / Deployment / Warning Event / EndpointSlice do not match any target or authority.
	if keys, auth := f.matchPodOrEventObject("unrelated-job-pod-123", nil); len(keys) != 0 || auth {
		t.Fatalf("unrelated pod matched keys=%v auth=%t", keys, auth)
	}
	if keys := f.matchWorkloadName("unrelated-deploy"); len(keys) != 0 {
		t.Fatalf("unrelated deployment matched keys=%v", keys)
	}

	// Managed workload and Pod route strictly to the owning target key.
	if keys, auth := f.matchPodOrEventObject("svc-api-deploy-abc123", nil); len(keys) != 1 || keys[0] != apiKey || auth {
		t.Fatalf("api pod routed to keys=%v auth=%t", keys, auth)
	}
	if keys, auth := f.matchPodOrEventObject("svc-worker-daemon-xyz", map[string]string{"fugue.io/edge-group-id": "edge-pool-a"}); len(keys) != 1 || keys[0] != workerKey || !auth {
		t.Fatalf("worker pod routed to keys=%v auth=%t", keys, auth)
	}

	// Unchanged Deployment/DaemonSet/Pod/Lease updates are filtered as no-ops.
	depA := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "svc-api-deploy", Generation: 3}, Status: appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}}
	depB := depA.DeepCopy()
	depB.ResourceVersion = "999"
	testkit.Require(t, !deploymentMateriallyChanged(depA, depB), "resourceVersion-only Deployment update treated as material change")
	depB.Status.ReadyReplicas = 1
	testkit.Require(t, deploymentMateriallyChanged(depA, depB), "ReadyReplicas change missed")

	podA := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "svc-api-deploy-1"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	podB := podA.DeepCopy()
	podB.ResourceVersion = "1000"
	testkit.Require(t, !podMateriallyChanged(podA, podB), "resourceVersion-only Pod update treated as material change")
	podB.Status.Conditions[0].Status = corev1.ConditionFalse
	testkit.Require(t, podMateriallyChanged(podA, podB), "Pod readiness change missed")

	holder := "holder-a"
	trans := int32(2)
	leaseA := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "fugue-authority-edge-pool-a"}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseTransitions: &trans}}
	leaseB := leaseA.DeepCopy()
	now := metav1.NewMicroTime(time.Now().UTC())
	leaseB.Spec.RenewTime = &now
	testkit.Require(t, !leaseOwnershipChanged(leaseA, leaseB), "routine Lease renew treated as ownership change")
	nextHolder := "holder-b"
	leaseB.Spec.HolderIdentity = &nextHolder
	testkit.Require(t, leaseOwnershipChanged(leaseA, leaseB), "Lease holder change missed")

	ready := true
	slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "svc-api-dep-1", Labels: map[string]string{discoveryv1.LabelServiceName: "svc-api-dep"}}, Endpoints: []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}}}}
	if got := endpointSliceReadyCount(slice); got != 1 {
		t.Fatalf("endpointSliceReadyCount=%d want 1", got)
	}
}
