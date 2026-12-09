package store

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeInstanceFencingIncidentSequence(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	createEdgeInstanceControl(t, s, "edge-de-1", "edge-group-country-de")

	putEdgeTestEpoch(t, s, "edge-group-country-de", model.EdgeSlotA, "release-a", 1, 1)
	heartbeatEdgeInstanceTwice(t, s, healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotA, "pod-a", "release-a"))
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-a", true)

	// B may become healthy before the control plane switches the central fence.
	// It must remain ineligible while A is the exact active epoch.
	heartbeatEdgeInstanceTwice(t, s, healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotB, "pod-b", "release-b"))
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-a", true)

	putEdgeTestEpoch(t, s, "edge-group-country-de", model.EdgeSlotB, "release-b", 2, 1)
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-b", true)

	// The incident's late inactive-A unhealthy heartbeats cannot overwrite B.
	lateA := healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotA, "pod-a", "release-a")
	lateA.Node.Healthy = false
	lateA.Node.Status = model.EdgeHealthUnhealthy
	for i := 0; i < 8; i++ {
		if _, err := s.UpdateEdgeInstanceHeartbeat(lateA); err != nil {
			t.Fatalf("late A heartbeat %d: %v", i, err)
		}
	}
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-b", true)

	// A stale B release cannot move the central fence, even with a higher
	// heartbeat timestamp or a caller claiming healthy.
	staleB := healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotB, "pod-b-old", "release-b-old")
	heartbeatEdgeInstanceTwice(t, s, staleB)
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-b", true)

	currentB := healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotB, "pod-b", "release-b")
	currentB.Node.Healthy = false
	currentB.Node.Status = model.EdgeHealthUnhealthy
	testkit.NoErr(t, testkit.Err(s.UpdateEdgeInstanceHeartbeat(currentB)), "first transient B failure")
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-b", true)
	testkit.NoErr(t, testkit.Err(s.UpdateEdgeInstanceHeartbeat(currentB)), "second B failure")
	assertOnlyActiveEdge(t, s, "edge-group-country-de", "release-b", false)
}

func TestEdgeInstanceHardFailuresBypassHysteresis(t *testing.T) {
	t.Parallel()
	for _, failureClass := range []string{model.EdgeInstanceFailureSignatureInvalid, model.EdgeInstanceFailureMaxStaleExceeded, model.EdgeInstanceFailureIdentityDrift} {
		failureClass := failureClass
		t.Run(failureClass, func(t *testing.T) {
			t.Parallel()
			s := newEdgeInstanceTestStore(t)
			createEdgeInstanceControl(t, s, "edge-us-1", "edge-group-country-us")
			putEdgeTestEpoch(t, s, "edge-group-country-us", model.EdgeSlotB, "release-b", 1, 1)
			instance := healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotB, "pod-b", "release-b")
			heartbeatEdgeInstanceTwice(t, s, instance)
			instance.FailureClass = failureClass
			testkit.NoErr(t, testkit.Err(s.UpdateEdgeInstanceHeartbeat(instance)), "hard-failure heartbeat")
			assertOnlyActiveEdge(t, s, "edge-group-country-us", "release-b", false)
		})
	}
}

func TestEdgeInstanceConcurrentReplicasCannotOverwriteActiveEpoch(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	createEdgeInstanceControl(t, s, "edge-shared-1", "edge-group-country-us")
	putEdgeTestEpoch(t, s, "edge-group-country-us", model.EdgeSlotB, "release-b", 2, 1)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			instance := healthyEdgeTestInstance("edge-shared-1", "edge-group-country-us", model.EdgeSlotB, "pod-b", "release-b")
			for attempt := 0; attempt < 2; attempt++ {
				if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
					t.Errorf("B instance %d heartbeat: %v", index, err)
				}
			}
		}(i)
	}
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			instance := healthyEdgeTestInstance("edge-shared-1", "edge-group-country-us", model.EdgeSlotA, "pod-a", "release-a")
			instance.Node.Healthy = false
			instance.Node.Status = model.EdgeHealthUnhealthy
			if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
				t.Errorf("A instance %d heartbeat: %v", index, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	assertOnlyActiveEdge(t, s, "edge-group-country-us", "release-b", true)
	instances, _ := testkit.Must2(s.ListEdgeNodeInstances("edge-group-country-us"))(t)
	for _, instance := range instances {
		testkit.Requiref(t, !(instance.Slot == model.EdgeSlotB && instance.InstanceUID == "pod-b" && instance.ConsecutiveHealthy != 64), "concurrent replica writes lost observations: %+v", instance)
	}
}

func TestEdgeInstanceCrashReopenAndFenceRollover(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	createEdgeInstanceControl(t, s, "edge-us-1", "edge-group-country-us")
	putEdgeTestEpoch(t, s, "edge-group-country-us", model.EdgeSlotA, "release-a", 7, 1)
	a := healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotA, "pod-a", "release-a")
	heartbeatEdgeInstanceTwice(t, s, a)
	a.Node.Healthy = false
	a.Node.Status = model.EdgeHealthUnhealthy
	testkit.NoErr(t, testkit.Err(s.UpdateEdgeInstanceHeartbeat(a)), "first transient failure before restart")

	reopened := newStoreTestDatabase(t, path)
	assertOnlyActiveEdge(t, reopened, "edge-group-country-us", "release-a", true)
	testkit.NoErr(t, testkit.Err(reopened.UpdateEdgeInstanceHeartbeat(a)), "second transient failure after restart")
	assertOnlyActiveEdge(t, reopened, "edge-group-country-us", "release-a", false)
	a.Node.Healthy = true
	a.Node.Status = model.EdgeHealthHealthy
	heartbeatEdgeInstanceTwice(t, reopened, a)
	if _, err := reopened.PutEdgeActiveEpoch(model.EdgeActiveEpoch{EdgeGroupID: "edge-group-country-us", Slot: model.EdgeSlotB, ReleaseEpoch: "release-b", FenceSequence: 6}); !errors.Is(err, ErrConflict) {
		t.Fatalf("older fence sequence must conflict, got %v", err)
	}
	// A higher fence sequence permits an explicit centrally fenced rollback.
	heartbeatEdgeInstanceTwice(t, reopened, healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotB, "pod-b", "release-b"))
	putEdgeTestEpoch(t, reopened, "edge-group-country-us", model.EdgeSlotB, "release-b", 8, 1)
	assertOnlyActiveEdge(t, reopened, "edge-group-country-us", "release-b", true)
}

func TestEdgeInstanceMinimumHealthyIsExactActiveEpochNOfM(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	for _, edgeID := range []string{"edge-us-1", "edge-us-2"} {
		createEdgeInstanceControl(t, s, edgeID, "edge-group-country-us")
	}
	putEdgeTestEpoch(t, s, "edge-group-country-us", model.EdgeSlotB, "release-b", 1, 2)
	one := healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotB, "pod-b-1", "release-b")
	two := healthyEdgeTestInstance("edge-us-2", "edge-group-country-us", model.EdgeSlotB, "pod-b-2", "release-b")
	heartbeatEdgeInstanceTwice(t, s, one)
	two.Node.Healthy = false
	two.Node.Status = model.EdgeHealthUnhealthy
	heartbeatEdgeInstanceTwice(t, s, two)
	nodes, _ := testkit.Must2(s.ListActiveEdgeNodes("edge-group-country-us"))(t)
	for _, node := range nodes {
		testkit.Requiref(t, !node.Healthy, "1-of-2 must fail closed for every route candidate: %+v", nodes)
	}
	two.Node.Healthy = true
	two.Node.Status = model.EdgeHealthHealthy
	heartbeatEdgeInstanceTwice(t, s, two)
	nodes, _ = testkit.Must2(s.ListActiveEdgeNodes("edge-group-country-us"))(t)
	testkit.Requiref(t, !(len(nodes) != 2 || !nodes[0].Healthy || !nodes[1].Healthy), "2-of-2 stable active instances must recover: %+v", nodes)
}

func TestActiveEdgeInventoryIgnoresUnactivatedLegacyGroups(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	for _, legacy := range []struct {
		edgeID  string
		groupID string
	}{{edgeID: "edge-hk-legacy", groupID: "edge-group-country-hk"}, {edgeID: "edge-jp-legacy", groupID: "edge-group-country-jp"}} {
		if _, _, err := s.CreateEdgeNodeToken(model.EdgeNode{ID: legacy.edgeID, EdgeGroupID: legacy.groupID, Status: model.EdgeHealthUnknown}); err != nil {
			t.Fatalf("create legacy control %s: %v", legacy.edgeID, err)
		}
		if _, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{ID: legacy.edgeID, EdgeGroupID: legacy.groupID, Status: model.EdgeHealthHealthy, Healthy: true}); err != nil {
			t.Fatalf("write legacy heartbeat %s: %v", legacy.edgeID, err)
		}
	}
	mustNoErr(t, s.Init())

	state := testkit.Must(s.GetEdgeActivationState())(t)
	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseShadow, nil, nil, "")
	activeInstances := []model.EdgeNodeInstance{
		healthyEdgeTestInstance("edge-us-active", "edge-group-country-us", model.EdgeSlotA, "pod-us", "release-current"),
		healthyEdgeTestInstance("edge-de-active", "edge-group-country-de", model.EdgeSlotA, "pod-de", "release-current"),
	}
	expected := make([]model.EdgeExpectedInstance, 0, len(activeInstances))
	epochs := make([]model.EdgeActiveEpoch, 0, len(activeInstances))
	for index, instance := range activeInstances {
		createEdgeInstanceControl(t, s, instance.EdgeID, instance.EdgeGroupID)
		heartbeatEdgeInstanceTwice(t, s, instance)
		expected = append(expected, model.EdgeExpectedInstance{EdgeID: instance.EdgeID, EdgeGroupID: instance.EdgeGroupID, Slot: instance.Slot, InstanceUID: instance.InstanceUID, ReleaseEpoch: instance.ReleaseEpoch})
		epochs = append(epochs, model.EdgeActiveEpoch{EdgeGroupID: instance.EdgeGroupID, Slot: instance.Slot, ReleaseEpoch: instance.ReleaseEpoch, FenceSequence: uint64(index + 1), MinHealthyInstances: 1})
	}
	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseFenced, expected, epochs, "")
	_ = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseActive, expected, nil, "api-generation-mixed-inventory")

	nodes, _ := testkit.Must2(s.ListActiveEdgeNodes(""))(t)
	testkit.Requiref(t, len(nodes) == len(activeInstances), "expected only active epoch nodes, got %+v", nodes)
	for _, node := range nodes {
		testkit.Requiref(t, !(!node.Healthy || node.ID == "edge-hk-legacy" || node.ID == "edge-jp-legacy"), "legacy migration row entered active route inventory: %+v", nodes)
	}
}

func newEdgeInstanceTestStore(t *testing.T) *Store {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	return s
}

func createEdgeInstanceControl(t *testing.T, s *Store, edgeID, groupID string) {
	t.Helper()
	testkit.NoErr(t, testkit.Err2(s.UpdateEdgeHeartbeat(model.EdgeNode{ID: edgeID, EdgeGroupID: groupID, Status: model.EdgeHealthUnknown})), "create edge control identity")
}

func healthyEdgeTestInstance(edgeID, groupID, slot, uid, epoch string) model.EdgeNodeInstance {
	return model.EdgeNodeInstance{
		EdgeID: edgeID, EdgeGroupID: groupID, Slot: slot, InstanceUID: uid, ReleaseEpoch: epoch,
		Node: model.EdgeNode{
			ID: edgeID, EdgeGroupID: groupID, Status: model.EdgeHealthHealthy, Healthy: true,
			RouteBundleVersion: "routegen-current", ServingGeneration: "routegen-current", CaddyRouteCount: 1,
			TLSStatus: model.EdgeTLSStatusReady,
		},
	}
}

func heartbeatEdgeInstanceTwice(t *testing.T, s *Store, instance model.EdgeNodeInstance) {
	t.Helper()
	for i := 0; i < 2; i++ {
		if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
			t.Fatalf("instance heartbeat %d: %v", i, err)
		}
	}
}

func assertOnlyActiveEdge(t *testing.T, s *Store, groupID, expectedEpoch string, healthy bool) {
	t.Helper()
	nodes, _ := testkit.Must2(s.ListActiveEdgeNodes(groupID))(t)
	testkit.Requiref(t, !(len(nodes) != 1 || nodes[0].Healthy != healthy), "expected one active edge healthy=%v, got %+v", healthy, nodes)
	instances, epochs := testkit.Must2(s.ListEdgeNodeInstances(groupID))(t)
	testkit.Requiref(t, !(len(epochs) != 1 || epochs[0].ReleaseEpoch != expectedEpoch), "active epoch drifted: epochs=%+v instances=%+v", epochs, instances)
}

func TestEdgeInstanceServerTimeIgnoresCallerClock(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	createEdgeInstanceControl(t, s, "edge-us-1", "edge-group-country-us")
	instance := healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotB, "pod-b", "release-b")
	callerTime := time.Date(2001, 8, 1, 0, 0, 0, 0, time.UTC)
	before := time.Now().Add(-time.Second)
	stored := testkit.Must(s.updateEdgeInstanceHeartbeatAt(instance, callerTime))(t)
	testkit.Requiref(t, !(stored.LastHeartbeatAt.Before(before) || stored.LastHeartbeatAt.After(time.Now().Add(time.Second)) ||
		stored.Node.LastHeartbeatAt == nil || !stored.Node.LastHeartbeatAt.Equal(stored.LastHeartbeatAt)), "heartbeat must bind the store clock: %+v", stored)
}

func TestEdgeInstanceSameEpochPodReplacementFencesLateOldUID(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	createEdgeInstanceControl(t, s, "edge-de-1", "edge-group-country-de")
	base := time.Date(2026, 8, 1, 8, 0, 0, 0, time.UTC)
	old := healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotB, "pod-old", "release-b")
	old.Node.RouteBundleVersion = "route-old"
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(old, base)))
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(old, base.Add(time.Second))))
	putEdgeTestEpoch(t, s, old.EdgeGroupID, old.Slot, old.ReleaseEpoch, 1, 1)

	replacement := healthyEdgeTestInstance(old.EdgeID, old.EdgeGroupID, old.Slot, "pod-new", old.ReleaseEpoch)
	replacement.Node.RouteBundleVersion = "route-new"
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(replacement, base.Add(2*time.Second))))
	nodes, _, err := s.ListActiveEdgeNodes(old.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || nodes[0].RouteBundleVersion != "route-old" || !nodes[0].Healthy), "one replacement observation must preserve the mature old UID: nodes=%+v err=%v", nodes, err)
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(replacement, base.Add(3*time.Second))))
	nodes, _, err = s.ListActiveEdgeNodes(old.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || nodes[0].RouteBundleVersion != "route-new" || !nodes[0].Healthy), "stable same-epoch replacement did not take authority: nodes=%+v err=%v", nodes, err)
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(old, base.Add(4*time.Second))))
	nodes, _, err = s.ListActiveEdgeNodes(old.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || nodes[0].RouteBundleVersion != "route-new"), "late old UID retook authority: nodes=%+v err=%v", nodes, err)

	replacement.Node.Healthy = false
	replacement.Node.Status = model.EdgeHealthUnhealthy
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(replacement, base.Add(5*time.Second))))
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(replacement, base.Add(6*time.Second))))
	wrong := healthyEdgeTestInstance(old.EdgeID, old.EdgeGroupID, model.EdgeSlotA, "pod-wrong", "release-wrong")
	wrong.Node.RouteBundleVersion = "route-wrong"
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(wrong, base.Add(7*time.Second))))
	testkit.NoErr(t, testkit.Err(s.updateEdgeInstanceHeartbeatAt(wrong, base.Add(8*time.Second))))
	nodes, _, err = s.ListActiveEdgeNodes(old.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || nodes[0].RouteBundleVersion != "route-new" || nodes[0].Healthy), "wrong slot/release replacement bypassed active epoch or old UID was revived: nodes=%+v err=%v", nodes, err)
}
