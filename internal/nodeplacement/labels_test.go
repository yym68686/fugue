package nodeplacement

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestMachineJoinTaintsSkipMixedEdgeNode(t *testing.T) {
	t.Parallel()

	mixed := model.Machine{Policy: model.MachinePolicy{
		AllowAppRuntime: true,
		AllowEdge:       true,
		AllowDNS:        true,
	}}
	if got := MachineTaints(mixed); len(got) != 0 {
		t.Fatalf("expected mixed app+edge join to avoid dedicated taints, got %#v", got)
	}

	dedicated := model.Machine{Policy: model.MachinePolicy{
		AllowEdge: true,
		AllowDNS:  true,
	}}
	if got := MachineTaints(dedicated); len(got) != 1 || got[0] != runtime.DedicatedTaintKey+"="+runtime.DedicatedEdgeValue+":NoSchedule" {
		t.Fatalf("expected pure edge join to keep dedicated edge taint, got %#v", got)
	}
}
