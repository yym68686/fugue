package store

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"path/filepath"
	"testing"
)

func TestEdgeNodeControlProjectsOnlyTheSelectedNodeToInstances(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, filepath.Join(t.TempDir(), "edge-control"))
	group := "edge-group-country-us"
	selected := healthyEdgeTestInstance("edge-control-selected", group, model.EdgeSlotB, "pod-selected", "test-epoch")
	unrelated := healthyEdgeTestInstance("edge-control-unrelated", group, model.EdgeSlotB, "pod-unrelated", "test-epoch")
	for _, instance := range []model.EdgeNodeInstance{selected, unrelated} {
		testkit.NoErr(t, testkit.Err2(s.UpdateEdgeHeartbeat(instance.Node)))
		for i := 0; i < 2; i++ {
			testkit.NoErr(t, testkit.Err(s.UpdateEdgeInstanceHeartbeat(instance)))
		}
	}
	updated, _, err := s.UpdateEdgeNodeControlState(selected.EdgeID, model.EdgeNode{Draining: true, CanaryState: model.EdgeCanaryStateDrained})
	testkit.Requiref(t, !(err != nil || !updated.Draining), "apply control: draining=%v, err=%v", updated.Draining, err)
	// This instance prepared a healthy report before the drain.
	delayed := testkit.Must(s.UpdateEdgeInstanceHeartbeat(selected))(t)
	if !delayed.Node.Draining || delayed.EffectiveHealthy {
		t.Fatalf("late instance heartbeat reversed drain: %+v", delayed)
	}
	instances, _, err := s.ListEdgeNodeInstances(group)
	testkit.Requiref(t, !(err != nil || len(instances) != 2), "read both instances: count=%d err=%v", len(instances), err)
	for _, instance := range instances {
		switch instance.EdgeID {
		case selected.EdgeID:
			testkit.Checkf(t, !(!instance.Node.Draining || instance.Node.CanaryState != model.EdgeCanaryStateDrained || instance.EffectiveHealthy || instance.ConsecutiveHealthy != 0), "selected instance did not receive the control patch: %+v", instance)
		case unrelated.EdgeID:
			testkit.Checkf(t, !(instance.Node.Draining || !instance.EffectiveHealthy), "the control patch changed an unrelated instance: %+v", instance)
		default:
			t.Errorf("unexpected instance %q", instance.EdgeID)
		}
	}
}

func TestEdgeGroupExistsDoesNotRequireEdgeNodeInventory(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err2(s.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-group-exists", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthUnknown})), "create edge group")
	exists, err := s.EdgeGroupExists("edge-group-country-us")
	testkit.Requiref(t, !(err != nil || !exists), "expected existing edge group, exists=%v err=%v", exists, err)
	exists = testkit.Must(s.EdgeGroupExists("edge-group-missing"))(t)
	testkit.Require(t, !exists, "missing edge group reported as existing")
}

func TestEdgeNodeControlStateSurvivesHeartbeat(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err2(s.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-jp-1", EdgeGroupID: "edge-group-country-jp", WorkloadMode: model.EdgeWorkloadModeDynamic, CanaryState: model.EdgeCanaryStateJoined, PublicIPv4: "203.0.113.44", Status: model.EdgeHealthHealthy, Healthy: true, CaddyRouteCount: 1, TLSStatus: model.EdgeTLSStatusReady})), "create dynamic edge heartbeat")
	testkit.NoErr(t, testkit.Err2(s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{Draining: true, CanaryState: model.EdgeCanaryStateDrained})), "drain dynamic edge")
	heartbeat, _ := testkit.Must2(s.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-jp-1", EdgeGroupID: "edge-group-country-jp", WorkloadMode: model.EdgeWorkloadModeDynamic, PublicIPv4: "203.0.113.44", Status: model.EdgeHealthHealthy, Healthy: true, Draining: false, CaddyRouteCount: 1, TLSStatus: model.EdgeTLSStatusReady}))(t)
	testkit.Requiref(t, !(!heartbeat.Draining || heartbeat.CanaryState != model.EdgeCanaryStateDrained), "expected control-plane drain to survive heartbeat, got %+v", heartbeat)
	undrained, _ := testkit.Must2(s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{Draining: false, CanaryState: model.EdgeCanaryStateCanary, CanaryWeight: 1}))(t)
	testkit.Requiref(t, !(undrained.Draining || undrained.CanaryState != model.EdgeCanaryStateCanary || undrained.CanaryWeight != 1), "expected explicit undrain to restore canary, got %+v", undrained)
	// A heartbeat prepared before undrain completes can arrive afterwards.
	heartbeat.CanaryWeight = 42
	delayed, _ := testkit.Must2(s.UpdateEdgeHeartbeat(heartbeat))(t)
	if delayed.Draining || delayed.CanaryState != model.EdgeCanaryStateCanary || delayed.CanaryWeight != 1 {
		t.Fatalf("late heartbeat reversed undrain: %+v", delayed)
	}

}

func TestEdgeNodePassingProbeClearsPreviousError(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err2(s.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-jp-1", EdgeGroupID: "edge-group-country-jp", WorkloadMode: model.EdgeWorkloadModeDynamic, Status: model.EdgeHealthHealthy, Healthy: true, CaddyRouteCount: 1, TLSStatus: model.EdgeTLSStatusReady, PublicProbeStatus: model.EdgePublicProbeStatusFailing, PublicProbeLastError: "tls443=remote error"})), "create dynamic edge heartbeat")
	updated, _ := testkit.Must2(s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{PublicProbeStatus: model.EdgePublicProbeStatusPassing}))(t)
	testkit.Requiref(t, !(updated.PublicProbeStatus != model.EdgePublicProbeStatusPassing || updated.PublicProbeLastError != ""), "expected passing probe to clear stale error, got %+v", updated)
}
