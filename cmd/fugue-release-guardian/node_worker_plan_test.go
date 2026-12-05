package main

import (
	"context"
	"strings"
	"testing"

	"fugue/internal/releaseguardian"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestNodeWorkerPlanFencesTransportNotOtherNodeReadiness(t *testing.T) {
	ctx := context.Background()
	a, client, j := nodeWorkerRuntimeFixture(t)
	r, err := a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	if err != nil || plan.Scope != releaseguardian.NodeWorkerScopeLocal || plan.Retirement != nil {
		t.Fatalf("wrong local plan: %+v %v", plan, err)
	}
	r.nodeRV = "unrelated-status"
	r.service.ResourceVersion = "new-status"
	r.service.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{Hostname: "example.test"}}
	newPlan, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	if err != nil || newPlan != plan {
		t.Fatal("irrelevant revision churn changed the immutable transport plan")
	}
	r.service.Spec.Selector["changed"] = "true"
	newPlan, err = a.buildNodeWorkerPlan(ctx, j, r, "", "")
	if err != nil || newPlan.TransportDigest == plan.TransportDigest {
		t.Fatal("changed target transport was not detected")
	}
	// Another node being unready cannot change the transport plan of this
	// target. The separate legacy peer check is not bypassed by this plan.
	if _, err := client.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "other-node", Labels: map[string]string{"fugue.io/edge-group-id": j.Recipient.Group}},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	r, err = a.observeNodeWorkerRuntime(ctx, j, true, true)
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := a.buildNodeWorkerPlan(ctx, j, r, "", "")
	if err != nil || unchanged != plan || !strings.HasPrefix(unchanged.TransportDigest, "sha256:") {
		t.Fatalf("peer affected local plan: %+v %v", unchanged, err)
	}
}
