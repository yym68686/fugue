package dynamicquality

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestEvidenceInputsAndPublicationSnapshotsCannotChangeStoredState(t *testing.T) {
	now := time.Unix(10_000, 0)
	policy := model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}
	var state State
	entry := Entry{ContextDigest: "digest", Compiled: CompiledSelection{
		Selection: &model.DNSPhysicalSelection{CapturedAt: now, OrderedEdgeIDs: []string{"edge-a"}},
		Evidence:  json.RawMessage(`{"id":1}`),
	}}
	state.Finished("key", entry, policy, now)
	entry.Compiled.Selection.OrderedEdgeIDs[0] = "unowned"
	entry.Compiled.Evidence[0] = '!'
	snapshot, _, why := state.UsableSelection("key", "digest", nil, policy, now)
	testkit.Requiref(t, !(why != "" || snapshot.Selection.OrderedEdgeIDs[0] != "edge-a" || !json.Valid(snapshot.Evidence)), "caller mutated cached inputs: %+v %s", snapshot, why)
	snapshot.Selection.OrderedEdgeIDs[0] = "unowned"
	snapshot.Evidence[0] = '!'
	snapshot, _, why = state.UsableSelection("key", "digest", nil, policy, now)
	testkit.Requiref(t, !(why != "" || snapshot.Selection.OrderedEdgeIDs[0] != "edge-a" || !json.Valid(snapshot.Evidence)), "caller mutated cached outputs: %+v %s", snapshot, why)
}

func TestRestoreKeepsFresherCacheAndOriginalAttempt(t *testing.T) {
	now := time.Unix(10_000, 0)
	policy := model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}
	var state State
	state.Finished("key", Entry{Attempted: now, ContextDigest: "old", Compiled: CompiledSelection{
		Selection: &model.DNSPhysicalSelection{CapturedAt: now.Add(-30 * time.Second)},
	}}, policy, now)
	requested := map[string]Job{"key": {Route: platformconfig.PhysicalQualityRoute{Policy: policy}}}
	record := func(at time.Time) map[string]Entry {
		return map[string]Entry{"key": {ContextDigest: "restored", Compiled: CompiledSelection{
			Selection: &model.DNSPhysicalSelection{CapturedAt: at},
		}}}
	}
	clock := func() time.Time { return now }
	state.Restore(context.Background(), record(now.Add(-time.Minute)), requested, clock)
	if _, _, why := state.UsableSelection("key", "old", nil, policy, now); why != "" {
		t.Fatal("an older restored receipt overwrote the live receipt", why)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	state.Restore(ctx, record(now), requested, clock)
	if _, _, why := state.UsableSelection("key", "old", nil, policy, now); why != "" {
		t.Fatal("a cancelled restoration overwrote the live receipt", why)
	}
	state.Restore(context.Background(), record(now), requested, clock)
	if _, attempted, why := state.UsableSelection("key", "restored", nil, policy, now); why != "" || !attempted || !state.Attempt("key").At.Equal(now) {
		t.Fatalf("restoring newer evidence changed scheduling history: attempted=%v reason=%q", attempted, why)
	}
}

func TestObservationPlanDoesNotExposeStoredJobsOrConsumers(t *testing.T) {
	now := time.Unix(10_000, 0)
	var state State
	jobs := []Job{{Key: "job", EvidenceHostnames: []string{"service.test"}}}
	consumers := []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", A: []string{"192.0.2.1"}}}
	state.RememberPlan("scope", "binding", now, now, time.Minute, jobs, consumers, func(Job) (string, error) { return "context", nil })
	plan := state.PendingPlan("scope", "binding", now)
	testkit.Require(t, plan != nil, "observations were not retained")
	jobs[0].EvidenceHostnames[0] = "input.test"
	consumers[0].A[0] = "192.0.2.2"
	plan.Jobs()[0].EvidenceHostnames[0] = "output.test"
	plan.Consumers()[0].A[0] = "192.0.2.3"
	testkit.Require(t, !(plan.Jobs()[0].EvidenceHostnames[0] != "service.test" || plan.Consumers()[0].A[0] != "192.0.2.1" || plan.ContextFor("job") != "context"), "external mutation altered the frozen observation plan")
}
