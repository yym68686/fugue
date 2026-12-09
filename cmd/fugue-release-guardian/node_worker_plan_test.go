package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/releaseguardian"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestOverlapRetirementUsesTheSameProbeAndClaimFence(t *testing.T) {
	ctx := context.Background()
	a, client, j := nodeWorkerRuntimeFixture(t)
	j.FixedTransport = false
	j.ProbeServiceUID = "00000000-0000-4000-8000-000000000006"
	var err error
	j, err = j.Seal()
	testkit.NoErr(t, err)
	p := workerRetirementPlan{workerRetirementSchema, j.Digest, "old-slot", "old-controller", 8}
	raw, err := json.Marshal(p)
	testkit.NoErr(t, err)
	immutable := true
	_, err = client.CoreV1().ConfigMaps(a.config.Namespace).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: retirementName("retirement", j), UID: "input-uid", ResourceVersion: "1",
			Labels: map[string]string{"fugue.pro/group": j.Recipient.Group, "fugue.pro/authority-kind": "node-worker-retirement"}},
		Immutable: &immutable, Data: map[string]string{"retirement.json": string(raw)},
	}, metav1.CreateOptions{})
	testkit.NoErr(t, err)
	plan, err := a.buildNodeWorkerPlan(ctx, j, nodeWorkerRuntime{}, "", "")
	testkit.Requiref(t, !(err != nil || plan.Scope != releaseguardian.NodeWorkerScopeShared || plan.Retirement == nil || plan.Retirement.DaemonSet != p.DaemonSet), "wrong overlap retirement plan: %+v %v", plan, err)
	withoutProbe := j
	withoutProbe.ProbeServiceUID = ""
	if _, err := a.loadWorkerRetirement(ctx, withoutProbe); err == nil {
		t.Fatal("accepted retirement without an independent ingress")
	}
	store, err := releaseguardian.NewAuthorityStore(client, a.config.Namespace)
	testkit.NoErr(t, err)
	testkit.NoErr(t, store.CreateNodeWorkerPlan(ctx, j, plan))
	fence := releaseguardian.NodeWorkerFence{Journal: j}
	if _, err := a.reconcileNodeWorkerDrain(ctx, store, fence, releaseguardian.NodeWorkerResult{}); err == nil ||
		!strings.Contains(err.Error(), "exact claimed mutation plan") {
		t.Fatalf("missing plan did not stop retirement: %v", err)
	}
}

func TestNodeWorkerPlanFencesTransportNotOtherNodeReadiness(t *testing.T) {
	ctx := context.Background()
	a, client, j := nodeWorkerRuntimeFixture(t)
	r, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	testkit.NoErr(t, err)
	plan, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	testkit.Requiref(t, !(err != nil || plan.Scope != releaseguardian.NodeWorkerScopeLocal || plan.Retirement != nil), "wrong local plan: %+v %v", plan, err)
	r.nodeRV = "unrelated-status"
	r.service.ResourceVersion = "new-status"
	r.service.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{Hostname: "example.test"}}
	newPlan, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	testkit.Require(t, !(err != nil || newPlan != plan), "irrelevant revision churn changed the immutable transport plan")
	r.service.Spec.Selector["changed"] = "true"
	newPlan, err = a.buildNodeWorkerPlan(ctx, j, r, "", "")
	testkit.Require(t, !(err != nil || newPlan.TransportDigest == plan.TransportDigest), "changed target transport was not detected")
	// Another node being unready cannot change the transport plan of this
	// target. The separate legacy peer check is not bypassed by this plan.
	if _, err := client.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "other-node", Labels: map[string]string{"fugue.io/edge-group-id": j.Recipient.Group}},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	r, err = a.observeNodeWorkerRuntime(ctx, j, true, true)
	testkit.NoErr(t, err)
	unchanged, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	testkit.Requiref(t, !(err != nil || unchanged != plan || !strings.HasPrefix(unchanged.TransportDigest, "sha256:")), "peer affected local plan: %+v %v", unchanged, err)
}
