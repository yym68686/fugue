package planning

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"strconv"
	"testing"
	"time"
)

func TestObserverBudgetRetainsCooldownAndCapacityUntilExpiry(t *testing.T) {
	var budget Budget
	now := time.Now()
	testkit.Require(t, !(!budget.Reserve("same", now) || budget.Reserve("same", now.Add(29*time.Second)) || !budget.Reserve("same", now.Add(30*time.Second))), "per-observer cooldown drifted")
	for i := range 127 {
		testkit.Requiref(t, budget.Reserve(strconv.Itoa(i), now), "identity %d did not fit", i)
	}
	testkit.Require(t, !(budget.Reserve("extra", now.Add(4*time.Minute)) || !budget.Reserve("extra", now.Add(5*time.Minute))), "observer capacity or expiry drifted")
	budget.mu.Lock()
	defer budget.mu.Unlock()
	testkit.Require(t, !budget.Reserve("contended", now.Add(5*time.Minute)), "a contended request must fail closed")
}

func TestClientProbePlanRequiresPerHostServingProofBeforeAdmittingTargets(t *testing.T) {
	nodes := []model.EdgeNode{{ID: "edge-a", EdgeGroupID: "group-a"}, {ID: "edge-b", EdgeGroupID: "group-a"}, {ID: "edge-c", EdgeGroupID: "group-b"}}
	for _, failure := range []string{"unavailable", "excluded", "foreign_identity"} {
		ready, proofs := ReadyCandidates(context.Background(), nodes, func(ctx context.Context, node model.EdgeNode) (routeprobe.Proof, error) {
			proof := routeprobe.Proof{EdgeID: node.ID, GroupID: node.EdgeGroupID}
			if node.ID == "edge-c" {
				switch failure {
				case "unavailable":
					return proof, errors.New("route not serving")
				case "excluded":
					proof.State = "excluded"
				case "foreign_identity":
					proof.EdgeID = "edge-other"
				}
			}
			return proof, nil
		})
		testkit.Require(t, !(len(ready) != 2 || len(proofs) != 2 || ready[0].ID != "edge-a" || ready[1].ID != "edge-b"), "unavailable service candidate blocked valid comparison or became a probe target", failure, ready)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ready, _ := ReadyCandidates(ctx, nodes, func(context.Context, model.EdgeNode) (routeprobe.Proof, error) {
		t.Fatal("cancelled plan issued a route proof request")
		return routeprobe.Proof{}, nil
	})
	testkit.Require(t, len(ready) == 0, ready)
}

func TestPlanProbesOverlapWithoutReorderingOrAdmittingLateResults(t *testing.T) {
	nodes := make([]model.EdgeNode, 8)
	for i := range nodes {
		nodes[i] = model.EdgeNode{ID: strconv.Itoa(i), EdgeGroupID: "group"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	entered := make(chan string, len(nodes))
	release := make(chan struct{})
	done := make(chan struct{})
	var ready []model.EdgeNode
	var proofs []routeprobe.Proof
	go func() {
		defer close(done)
		ready, proofs = ReadyCandidates(ctx, nodes, func(ctx context.Context, node model.EdgeNode) (routeprobe.Proof, error) {
			entered <- node.ID
			select {
			case <-ctx.Done():
				return routeprobe.Proof{}, ctx.Err()
			case <-release:
			}
			if node.ID == "2" {
				return routeprobe.Proof{}, errors.New("not ready")
			}
			return routeprobe.Proof{EdgeID: node.ID, GroupID: node.EdgeGroupID}, nil
		})
	}()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("independent route proofs waited on one stalled edge")
		}
	}
	select {
	case id := <-entered:
		t.Fatalf("probe %s exceeded four in flight", id)
	default:
	}
	close(release)
	<-done
	if len(ready) != 7 || len(proofs) != 7 {
		t.Fatalf("ready=%d proofs=%d", len(ready), len(proofs))
	}
	for i, want := range []string{"0", "1", "3", "4", "5", "6", "7"} {
		if ready[i].ID != want || proofs[i].EdgeID != want {
			t.Fatal("concurrent results lost the node-to-proof binding", i)
		}
	}
	canceled, stop := context.WithCancel(context.Background())
	got, _ := ReadyCandidates(canceled, nodes[:1], func(_ context.Context, node model.EdgeNode) (routeprobe.Proof, error) {
		stop()
		return routeprobe.Proof{EdgeID: node.ID, GroupID: node.EdgeGroupID}, nil
	})
	if len(got) != 0 {
		t.Fatal("accepted a canceled probe")
	}
}
