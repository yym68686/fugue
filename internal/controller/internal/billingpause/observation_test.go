package billingpause

import (
	"slices"
	"testing"

	"fugue/internal/model"
)

func TestBillingPauseObservationKeepsTerminatingNodesUntilQuiescence(t *testing.T) {
	pods := []PodEvidence{
		{Node: "b", Phase: "Running", Terminating: true, Ready: true},
		{Node: "a", Phase: "Running"},
		{Node: "b", Phase: "Pending"},
		{Node: "other", Phase: "Succeeded", Ready: true},
	}
	if got := ObservePods(slices.Values(pods)); !got.Running || got.Ready || !slices.Equal(got.Nodes, []string{"a", "b"}) {
		t.Fatalf("terminating or pending Pods cannot prove readiness: %+v", got)
	}
	pods[1].Ready = true
	if got := ObservePods(slices.Values(pods)); !got.Running || !got.Ready {
		t.Fatalf("a live, ready Pod should allow observation: %+v", got)
	}
	if got := ObservePods(slices.Values(pods[3:])); got.Running || got.Ready || len(got.Nodes) != 0 {
		t.Fatalf("completed Pods cannot keep a workload running: %+v", got)
	}
	previous := []string{"b", "z"}
	if kept := MergeNodes(previous, []string{"b", "a"}); !slices.Equal(kept, []string{"a", "b", "z"}) || !slices.Equal(previous, []string{"b", "z"}) {
		t.Fatalf("node evidence was lost or changed in place: %v / %v", kept, previous)
	}
}

func TestBillingPauseBlocksOperationsThatCanStartWorkloads(t *testing.T) {
	positive, zero := 1, 0
	live := model.App{Spec: model.AppSpec{Replicas: 1}}
	for _, tt := range []struct {
		name string
		app  model.App
		op   model.Operation
		want bool
	}{
		{"start deployment", model.App{}, model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &model.AppSpec{Replicas: 1}}, true},
		{"disabled import", model.App{}, model.Operation{Type: model.OperationTypeImport, DesiredSpec: &model.AppSpec{}}, false},
		{"scale out", model.App{}, model.Operation{Type: model.OperationTypeScale, DesiredReplicas: &positive}, true},
		{"scale to zero", live, model.Operation{Type: model.OperationTypeScale, DesiredReplicas: &zero}, false},
		{"live resize", live, model.Operation{Type: model.OperationTypeAppMemoryResize}, true},
		{"stopped failover", model.App{}, model.Operation{Type: model.OperationTypeFailover}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := OperationStartsWorkload(tt.app, tt.op); got != tt.want {
				t.Fatalf("would start workload = %v, want %v", got, tt.want)
			}
		})
	}
}
