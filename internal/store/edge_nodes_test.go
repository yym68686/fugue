package store

import (
	"path/filepath"
	"testing"

	"fugue/internal/model"
)

func TestEdgeNodeControlProjectsOnlyTheSelectedNodeToInstances(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, filepath.Join(t.TempDir(), "edge-control"))
	group := "edge-group-country-us"
	selected := healthyEdgeTestInstance("edge-control-selected", group, model.EdgeSlotB, "pod-selected", "test-epoch")
	unrelated := healthyEdgeTestInstance("edge-control-unrelated", group, model.EdgeSlotB, "pod-unrelated", "test-epoch")
	for _, instance := range []model.EdgeNodeInstance{selected, unrelated} {
		if _, _, err := s.UpdateEdgeHeartbeat(instance.Node); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
				t.Fatal(err)
			}
		}
	}
	updated, _, err := s.UpdateEdgeNodeControlState(selected.EdgeID, model.EdgeNode{
		Draining: true, CanaryState: model.EdgeCanaryStateDrained,
	})
	if err != nil || !updated.Draining {
		t.Fatalf("apply control: draining=%v, err=%v", updated.Draining, err)
	}
	instances, _, err := s.ListEdgeNodeInstances(group)
	if err != nil || len(instances) != 2 {
		t.Fatalf("read both instances: count=%d err=%v", len(instances), err)
	}
	for _, instance := range instances {
		switch instance.EdgeID {
		case selected.EdgeID:
			if !instance.Node.Draining || instance.Node.CanaryState != model.EdgeCanaryStateDrained ||
				instance.EffectiveHealthy || instance.ConsecutiveHealthy != 0 {
				t.Errorf("selected instance did not receive the control patch: %+v", instance)
			}
		case unrelated.EdgeID:
			if instance.Node.Draining || !instance.EffectiveHealthy {
				t.Errorf("the control patch changed an unrelated instance: %+v", instance)
			}
		default:
			t.Errorf("unexpected instance %q", instance.EdgeID)
		}
	}
}

func TestEdgeGroupExistsDoesNotRequireEdgeNodeInventory(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}
	if _, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-group-exists", EdgeGroupID: "edge-group-country-us", Status: model.EdgeHealthUnknown}); err != nil {
		t.Fatalf("create edge group: %v", err)
	}
	exists, err := s.EdgeGroupExists("edge-group-country-us")
	if err != nil || !exists {
		t.Fatalf("expected existing edge group, exists=%v err=%v", exists, err)
	}
	exists, err = s.EdgeGroupExists("edge-group-missing")
	if err != nil {
		t.Fatalf("check missing edge group: %v", err)
	}
	if exists {
		t.Fatal("missing edge group reported as existing")
	}
}

func TestEdgeNodeControlStateSurvivesHeartbeat(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	if _, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{
		ID:              "edge-jp-1",
		EdgeGroupID:     "edge-group-country-jp",
		WorkloadMode:    model.EdgeWorkloadModeDynamic,
		CanaryState:     model.EdgeCanaryStateJoined,
		PublicIPv4:      "203.0.113.44",
		Status:          model.EdgeHealthHealthy,
		Healthy:         true,
		CaddyRouteCount: 1,
		TLSStatus:       model.EdgeTLSStatusReady,
	}); err != nil {
		t.Fatalf("create dynamic edge heartbeat: %v", err)
	}

	if _, _, err := s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{
		Draining:    true,
		CanaryState: model.EdgeCanaryStateDrained,
	}); err != nil {
		t.Fatalf("drain dynamic edge: %v", err)
	}

	heartbeat, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{
		ID:              "edge-jp-1",
		EdgeGroupID:     "edge-group-country-jp",
		WorkloadMode:    model.EdgeWorkloadModeDynamic,
		PublicIPv4:      "203.0.113.44",
		Status:          model.EdgeHealthHealthy,
		Healthy:         true,
		Draining:        false,
		CaddyRouteCount: 1,
		TLSStatus:       model.EdgeTLSStatusReady,
	})
	if err != nil {
		t.Fatalf("heartbeat after drain: %v", err)
	}
	if !heartbeat.Draining || heartbeat.CanaryState != model.EdgeCanaryStateDrained {
		t.Fatalf("expected control-plane drain to survive heartbeat, got %+v", heartbeat)
	}

	undrained, _, err := s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{
		Draining:     false,
		CanaryState:  model.EdgeCanaryStateCanary,
		CanaryWeight: 1,
	})
	if err != nil {
		t.Fatalf("undrain dynamic edge: %v", err)
	}
	if undrained.Draining || undrained.CanaryState != model.EdgeCanaryStateCanary || undrained.CanaryWeight != 1 {
		t.Fatalf("expected explicit undrain to restore canary, got %+v", undrained)
	}
}

func TestEdgeNodePassingProbeClearsPreviousError(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}

	if _, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{
		ID:                   "edge-jp-1",
		EdgeGroupID:          "edge-group-country-jp",
		WorkloadMode:         model.EdgeWorkloadModeDynamic,
		Status:               model.EdgeHealthHealthy,
		Healthy:              true,
		CaddyRouteCount:      1,
		TLSStatus:            model.EdgeTLSStatusReady,
		PublicProbeStatus:    model.EdgePublicProbeStatusFailing,
		PublicProbeLastError: "tls443=remote error",
	}); err != nil {
		t.Fatalf("create dynamic edge heartbeat: %v", err)
	}

	updated, _, err := s.UpdateEdgeNodeControlState("edge-jp-1", model.EdgeNode{
		PublicProbeStatus: model.EdgePublicProbeStatusPassing,
	})
	if err != nil {
		t.Fatalf("mark probe passing: %v", err)
	}
	if updated.PublicProbeStatus != model.EdgePublicProbeStatusPassing || updated.PublicProbeLastError != "" {
		t.Fatalf("expected passing probe to clear stale error, got %+v", updated)
	}
}
