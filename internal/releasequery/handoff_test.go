//go:build !windows

package releasequery

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"fugue/internal/testkit"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestMissingHandoffCannotProveNoWrite(t *testing.T) {
	rev := strings.Repeat("a", 40)
	report := map[string]any{
		"schema":        "fugue.node-worker-handoff-evidence/v2",
		"source_commit": rev, "declaration_digest": "sha256:" + strings.Repeat("b", 64),
		"evidence_protocol": releaseguardian.NodeWorkerProbeIndependent,
		"guardian":          releaseguardian.NodeWorkerStatus{Phase: "not_found"},
	}
	marshal := func() []byte {
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	v, err := readHandoff(marshal(), rev)
	if err != nil || v.FirstUnmet != "claim" || v.Attempt.CommitState != "unknown" {
		t.Fatalf("absent checkpoint: %+v, %v", v, err)
	}
	if _, err := readHandoff(marshal(), strings.Repeat("c", 40)); err == nil {
		t.Fatal("different revision accepted")
	}
	report["submitted_journal_digest"] = "sha256:" + strings.Repeat("e", 64)
	if _, err := readHandoff(marshal(), rev); err == nil {
		t.Fatal("missing submitted journal was ignored")
	}
	delete(report, "guardian")
	if _, err := readHandoff(marshal(), rev); err == nil {
		t.Fatal("Actions job alone cannot attest to Guardian result")
	}
}

func TestHandoffSeparatesSelectionDrainAndTraffic(t *testing.T) {
	observed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	result := &releaseguardian.NodeWorkerResult{Outcome: "verified", DrainStart: &observed, Witness: &releaseguardian.NodeWorkerWitness{ObservedAt: observed}}
	status := releaseguardian.NodeWorkerStatus{Phase: "claimed", Result: result}
	// Projection only. Real sealed status transitions are exercised with the Guardian store.
	view := func() Explanation {
		t.Helper()
		v, err := handoffProgress(status, "rev")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	v := view()
	if v.Stages[2].State != "confirmed" || v.Stages[3].State != "waiting" || v.Stages[4].State != "unverified" {
		t.Fatalf("wrong pending evidence: %+v", v)
	}
	status.FrontDrain = &releaseguardian.NodeWorkerFrontDrain{ObservedAt: observed.Add(time.Hour)}
	v = view()
	if v.Stages[3].State != "confirmed" || v.Stages[4].State != "unverified" {
		t.Fatal("a measured drain cannot establish customer traffic")
	}
	status.FrontDrain = nil
	status.Result = &releaseguardian.NodeWorkerResult{Outcome: "expired_without_cutover"}
	v = view()
	if v.Attempt.ObservedAt != "" || v.Attempt.CommitState != "not_committed" || v.Stages[2].State != "blocked" {
		t.Fatal("expiry misreported as a new activation")
	}
}

func TestGuardianReadbackRejectsUnboundOrMissingHistory(t *testing.T) {
	for _, v := range []Explanation{{}, {EvidenceSource: "github_actions_node_worker_handoff", Attempt: Attempt{RecordDigest: "sha256:" + strings.Repeat("a", 64), Group: "edge-group-test"}}} {
		if _, err := v.GuardianReadback(releaseguardian.NodeWorkerStatus{Phase: "not_found"}); err == nil {
			t.Fatal("missing submission became a live readback")
		}
	}
}

func TestSameWorkerReadbackCanCompleteDrainButCannotRewriteCutover(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	digest := func(c string) string { return "sha256:" + strings.Repeat(c, 64) }
	uid := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	j, err := (edgegroupfront.NodeWorkerJournal{
		Schema: edgegroupfront.NodeWorkerJournalSchema, FixedTransport: true,
		Recipient: edgegroupfront.NativeRecipient{PodUID: uid(1), Node: "pilot", Group: "edge-group-test", Incarnation: digest("a")},
		NodeUID:   uid(2), ServiceUID: uid(3), ProbeServiceUID: uid(4), PredecessorWorkerUID: uid(5), CandidateWorkerUID: uid(6),
		PredecessorProcess: digest("e"), CandidateProcess: digest("f"), CandidateComponent: "test-candidate", ReleaseDigest: digest("d"), CreatedAt: now,
		Expected: edgegroupfront.ActivationState{
			Schema: edgegroupfront.ActivationStateSchemaV1, GroupID: "edge-group-test", Generation: 8, ActiveSlot: "b",
			BundleGeneration: "previous.p45.r1", WorkerSourceCommit: strings.Repeat("b", 40), WorkerImageDigest: digest("b"),
			Authority: edgegroupfront.ActivationAuthority, Operation: edgegroupfront.ActivationOperationInit, UpdatedAt: now.Add(-time.Minute), Reason: "initial selection",
		},
		Candidate: edgegroupfront.ActivationRepairRelease{Slot: "a", BundleGeneration: "current.p46.r1", WorkerSourceCommit: strings.Repeat("c", 40), WorkerImageDigest: digest("c")},
	}).Seal()
	if err != nil {
		t.Fatal(err)
	}
	plan := releaseguardian.NodeWorkerPlan{
		Schema: releaseguardian.NodeWorkerPlanSchema, JournalDigest: j.Digest, SourceCommit: strings.Repeat("1", 40),
		DeclarationDigest: digest("2"), TransportDigest: digest("3"), Scope: releaseguardian.NodeWorkerScopeLocal, ProbeProtocol: releaseguardian.NodeWorkerProbeIndependent,
	}
	on := j.Expected
	on.Generation = 9
	on.Operation, on.Reason = edgegroupfront.ActivationOperationPromote, "advance node Worker using journal "+j.Digest
	on.PreviousSlot, on.ActiveSlot, on.BundleGeneration = j.Expected.ActiveSlot, j.Candidate.Slot, j.Candidate.BundleGeneration
	on.WorkerSourceCommit, on.WorkerImageDigest = j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest
	on.UpdatedAt = now.Add(time.Second)
	held := releaseguardian.NodeWorkerConnection{FrontUID: uid(1), ID: "retained", Slot: "b", Target: "192.0.2.7:28443", StartedAt: now}
	fresh := releaseguardian.NodeWorkerConnection{FrontUID: uid(1), ID: "public", Slot: "a", Target: "192.0.2.7:18443", StartedAt: now.Add(2 * time.Second)}
	probe := fresh
	probe.ID = "probe"
	start := now.Add(4 * time.Second)
	status := releaseguardian.NodeWorkerStatus{
		JournalDigest: j.Digest, Phase: "claimed", Journal: &j, Plan: &plan, RetainedOnNode: true,
		Result: &releaseguardian.NodeWorkerResult{Schema: "edge-node-worker-result/v1", JournalDigest: j.Digest, Activation: on, Outcome: "verified", DrainStart: &start,
			Witness: &releaseguardian.NodeWorkerWitness{Schema: releaseguardian.NodeWorkerWitnessSchema, JournalDigest: j.Digest, Held: held, Fresh: fresh, ProbeFresh: &probe, ObservedAt: now.Add(3 * time.Second)}},
	}
	report := map[string]any{"schema": "fugue.node-worker-handoff-evidence/v2", "source_commit": plan.SourceCommit, "declaration_digest": plan.DeclarationDigest,
		"submitted_journal_digest": j.Digest, "evidence_protocol": plan.ProbeProtocol, "guardian": status}
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	original, err := readHandoff(raw, plan.SourceCommit)
	if err != nil || original.FirstUnmet != "connection_drain" || original.ObservedGeneration != on.Generation {
		t.Fatalf("pending selection misreported: %v %+v", err, original)
	}
	// Create the same durable records Guardian would leave across a restart.
	// Only the fixture writer can mutate the store. The diagnostic path
	// must resolve this submission by name even when the drain arrives later.
	ctx := t.Context()
	const ns = "test-system"
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		cm.UID, cm.ResourceVersion = types.UID("fixture-"+cm.Name), "1"
		return false, nil, nil
	})
	store := testkit.Must(releaseguardian.NewAuthorityStore(client, ns))(t)
	testkit.NoErr(t, store.ReserveNodeWorkerSubmission(ctx, j, plan.SourceCommit, plan.DeclarationDigest))
	fence := testkit.Must(store.ClaimPlannedNodeWorker(ctx, j, plan))(t)
	testkit.NoErr(t, store.RecordNodeWorkerDrainStart(ctx, fence, on, *status.Result.Witness, start))
	grant := testkit.Must(store.ProjectNodeWorkerDrain(ctx, fence, start))(t)
	testkit.NoErr(t, store.RecordNodeWorkerFrontDrain(ctx, fence, grant, 0, start.Add(10*time.Second)))
	status = testkit.Must(store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, plan.DeclarationDigest))(t)
	client.ClearActions()
	if _, err := original.ReadGuardian(ctx, client, "another-system"); err == nil {
		t.Fatal("used receipts outside the selected namespace")
	}
	final, err := original.ReadGuardian(ctx, client, ns)
	for _, a := range client.Actions() {
		if a.GetVerb() != "get" || a.GetResource().Resource != "configmaps" {
			t.Fatalf("diagnostic issued %s on %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	if err != nil || final.FirstUnmet != "traffic" || final.LastConfirmed != "connection_drain" || original.FirstUnmet != "connection_drain" {
		t.Fatalf("later receipt must settle the drain only: %v %+v", err, final)
	}
	report["guardian"] = status
	raw, err = json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	settled, err := readHandoff(raw, plan.SourceCommit)
	if err != nil {
		t.Fatal(err)
	}
	status.FrontDrain.ObservedAt = status.FrontDrain.ObservedAt.Add(time.Second)
	if _, err := settled.GuardianReadback(status); err == nil {
		t.Fatal("rewrote an immutable drain timestamp")
	}
	status.Result.Witness.Fresh.ID = "another-public-connection"
	if _, err := original.GuardianReadback(status); err == nil {
		t.Fatal("accepted another cutover with the same revision and generation")
	}
}
