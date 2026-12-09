package store

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeRoutePolicyExclusionPostgresCAS(t *testing.T) {
	databaseURL := requireEdgePostgresTestURL(t)
	pg := New(databaseURL)
	mustNoErr(t, pg.Init())

	suffix := model.NewID("edgeexclusionpg")
	tenant := mustCreateTenant(t, pg, "edge exclusion "+suffix)
	project := mustCreateProject(t, pg, tenant.ID, "edge exclusion", "")
	app, err := pg.CreateAppWithRoute(tenant.ID, project.ID, "edge exclusion", "", model.AppSpec{Image: "example.invalid/test:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, model.AppRoute{Hostname: suffix + ".example.test", BaseDomain: "example.test", PublicURL: "https://" + suffix + ".example.test", ServicePort: 8080})
	mustNoErr(t, err)
	edgeID, groupID := "edge-"+suffix, "edge-group-"+suffix
	if _, _, err := pg.UpdateEdgeHeartbeat(model.EdgeNode{ID: edgeID, EdgeGroupID: groupID, Status: model.EdgeHealthUnknown}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		resetPostgresEdgeActivationTestState(t, pg, groupID)
		_, _ = pg.db.Exec(`DELETE FROM fugue_tenants WHERE id = $1`, tenant.ID)
	})

	now, err := pg.EdgeRoutePolicyTime()
	mustNoErr(t, err)
	expires := now.Add(30 * time.Minute)
	input := model.EdgeRoutePolicy{Hostname: app.Route.Hostname, AppID: app.ID, TenantID: tenant.ID, ExcludedEdgeGroupIDs: []string{groupID}, ExclusionReason: "signature failure", ExclusionOwnerDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", ExclusionExpiresAt: &expires, MinHealthyEdgeNodes: 1, RoutePolicy: model.EdgeRoutePolicyEnabled}
	pgCreated, err := pg.PutEdgeRoutePolicyCAS(input, 0, "")
	mustNoErr(t, err)

	testkit.Requiref(t, !(pgCreated.ExclusionScope != model.EdgeExclusionScopeEdgeGroup || pgCreated.ExclusionGeneration != 1 ||
		pgCreated.ExclusionOwnerDigest != input.ExclusionOwnerDigest || pgCreated.ExclusionReason != input.ExclusionReason), "unexpected initial exclusion: %+v", pgCreated)

	second := New(databaseURL)
	mustNoErr(t, second.Init())
	clockA, err := pg.EdgeRoutePolicyTime()
	mustNoErr(t, err)
	clockB, err := second.EdgeRoutePolicyTime()
	mustNoErr(t, err)
	if delta := clockA.Sub(clockB); delta < -2*time.Second || delta > 2*time.Second {
		t.Fatalf("database lifecycle clocks diverged: %s vs %s", clockA, clockB)
	}

	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			candidate := pgCreated
			candidate.ExclusionReason = fmt.Sprintf("writer-%d", index)
			if _, err := second.PutEdgeRoutePolicyCAS(candidate, pgCreated.ExclusionGeneration, pgCreated.ExclusionFence); err == nil {
				wins.Add(1)
			} else if !errors.Is(err, ErrConflict) {
				t.Errorf("unexpected PG CAS error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("PG CAS wins = %d, want 1", wins.Load())
	}
	stored, err := pg.GetEdgeRoutePolicy(input.Hostname)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stored.ExclusionGeneration != 2 || stored.ExclusionFence == pgCreated.ExclusionFence), "PG CAS did not advance: %+v", stored)
	if _, err := pg.DeleteEdgeRoutePolicyCAS(input.Hostname, pgCreated.ExclusionGeneration, pgCreated.ExclusionFence); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale PG delete = %v", err)
	}
	active := healthyEdgeTestInstance(edgeID, groupID, model.EdgeSlotB, "pod-b", "release-b")
	state, err := pg.GetEdgeActivationState()
	mustNoErr(t, err)
	state = advanceEdgeActivationTest(t, pg, state, model.EdgeActivationPhaseShadow, nil, nil, "")
	heartbeatEdgeInstanceTwice(t, pg, active)
	expected := []model.EdgeExpectedInstance{{EdgeID: edgeID, EdgeGroupID: groupID, Slot: active.Slot, InstanceUID: active.InstanceUID, ReleaseEpoch: active.ReleaseEpoch}}
	epochs := []model.EdgeActiveEpoch{{EdgeGroupID: groupID, Slot: active.Slot, ReleaseEpoch: active.ReleaseEpoch, FenceSequence: 1, MinHealthyInstances: 1}}
	state = advanceEdgeActivationTest(t, pg, state, model.EdgeActivationPhaseFenced, expected, epochs, "")
	state = advanceEdgeActivationTest(t, pg, state, model.EdgeActivationPhaseActive, expected, nil, "api-generation-edge-exclusion")
	_ = advanceEdgeActivationTest(t, pg, state, model.EdgeActivationPhaseEnforced, expected, nil, "api-generation-edge-exclusion")
	stored, err = pg.GetEdgeRoutePolicy(input.Hostname)
	mustNoErr(t, err)
	cleared := stored
	cleared.EdgeGroupID = groupID
	cleared.ExcludedEdgeGroupIDs = nil
	cleared, err = pg.PutEdgeRoutePolicyCAS(cleared, stored.ExclusionGeneration, stored.ExclusionFence)
	mustNoErr(t, err)
	testkit.Requiref(t, !(model.EdgeRoutePolicyHasExclusions(cleared) || cleared.ExclusionGeneration != stored.ExclusionGeneration+1), "PG clear did not preserve CAS semantics: %+v", cleared)
}
