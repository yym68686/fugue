package edgeactivation

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeInventoryFencesLateOldPodAndEnforcesGroupMinimum(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	epoch := model.EdgeActiveEpoch{
		EdgeGroupID: "edge-group", Slot: model.EdgeSlotA, ReleaseEpoch: "active", FenceSequence: 3, MinHealthyInstances: 1,
	}
	makeInstance := func(uid, bundle string, age, heartbeat time.Duration) model.EdgeNodeInstance {
		return model.EdgeNodeInstance{
			EdgeID: "edge-1", EdgeGroupID: epoch.EdgeGroupID, Slot: epoch.Slot, InstanceUID: uid, ReleaseEpoch: epoch.ReleaseEpoch,
			CreatedAt: start.Add(age), HealthStateSince: start.Add(age + time.Second), LastHeartbeatAt: start.Add(heartbeat),
			EffectiveHealthy: true,
			Node: model.EdgeNode{ID: "edge-1", EdgeGroupID: epoch.EdgeGroupID, Status: model.EdgeHealthHealthy,
				RouteBundleVersion: bundle, TokenHash: "must-not-leak"},
		}
	}
	rows := []model.EdgeNodeInstance{
		makeInstance("pod-old", "stale-bundle", 0, 5*time.Second),
		makeInstance("pod-new", "current-bundle", 2*time.Second, 4*time.Second),
	}
	nodes, groups, err := AggregateActiveNodes(rows, []model.EdgeActiveEpoch{epoch}, nil, epoch.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || len(groups) != 1), "aggregate: nodes=%d groups=%d err=%v", len(nodes), len(groups), err)
	if node := nodes[0]; node.RouteBundleVersion != "current-bundle" || node.TokenHash != "" || !node.Healthy || groups[0].HealthyNodeCount != 1 {
		t.Fatalf("late heartbeat displaced the mature replacement or the view was not redacted: %+v", node)
	}
	epoch.MinHealthyInstances = 2
	nodes, groups, err = AggregateActiveNodes(rows, []model.EdgeActiveEpoch{epoch}, nil, epoch.EdgeGroupID)
	testkit.Requiref(t, !(err != nil || len(nodes) != 1 || len(groups) != 1 || nodes[0].Healthy || groups[0].HealthyNodeCount != 0), "physical replicas of one control identity must not satisfy a two-node minimum: nodes=%+v groups=%+v err=%v", nodes, groups, err)
	if _, _, err := AggregateActiveNodes(rows, nil, nil, epoch.EdgeGroupID); !errors.Is(err, ErrNotReady) {
		t.Fatalf("a missing active epoch must fail closed: %v", err)
	}
}
