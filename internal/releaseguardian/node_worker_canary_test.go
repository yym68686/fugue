package releaseguardian

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestIndependentNodeWorkerEvidenceCannotBeReplayedOrDowngraded(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		obj := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		obj.UID, obj.ResourceVersion = types.UID("api-"+obj.Name), "1"
		return false, nil, nil
	})
	store, _ := NewAuthorityStore(client, "test-system")
	j := nodeWorkerFenceFixture(t)
	j.ProbeServiceUID = "00000000-0000-4000-8000-000000000007"
	j.FixedTransport = true
	j, err := j.Seal()
	if err != nil {
		t.Fatal(err)
	}
	d := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	plan := NodeWorkerPlan{Schema: NodeWorkerPlanSchema, JournalDigest: j.Digest,
		SourceCommit: strings.Repeat("1", 40), DeclarationDigest: d("2"), TransportDigest: d("3"), Scope: NodeWorkerScopeLocal}
	legacy, err := store.ClaimPlannedNodeWorker(ctx, j, plan)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte(strings.Repeat("k", 32))
	pub, _ := CandidateCanaryPublicKey(key)
	verifier := CandidateCanaryVerifier{KeyID: "canary-key", Key: pub}
	held := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "retained", Slot: "b", Target: "192.0.2.7:28443", StartedAt: j.CreatedAt}
	base := NodeWorkerCanaryEvidence{KeyID: verifier.KeyID, Group: j.Recipient.Group, JournalDigest: j.Digest, RouteDigest: d("4")}
	arm := base
	arm.Arm = &NodeWorkerArm{Schema: NodeWorkerArmSchema, JournalDigest: j.Digest, Held: held, OpenedAt: j.CreatedAt, Deadline: j.CreatedAt.Add(time.Minute)}
	signFor := func(e NodeWorkerCanaryEvidence, f NodeWorkerFence) NodeWorkerCanaryEvidence {
		t.Helper()
		e.FenceUID, e.PlanDigest = string(f.UID), f.PlanDigest
		e, err := SignNodeWorkerCanaryEvidence(e, f, key)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	if err := store.CreateNodeWorkerCanaryEvidence(ctx, legacy, signFor(arm, legacy)); err == nil {
		t.Fatal("legacy protocol unexpectedly inherited independent evidence")
	}
	// A genuinely separate operation and group, using the same observer key.
	j.Recipient.Group, j.Expected.GroupID = "edge-group-new", "edge-group-new"
	j, err = j.Seal()
	if err != nil {
		t.Fatal(err)
	}
	plan.ProbeProtocol, plan.JournalDigest = NodeWorkerProbeIndependent, j.Digest
	if err := store.ReserveNodeWorkerSubmission(ctx, j, plan.SourceCommit, plan.DeclarationDigest); err != nil {
		t.Fatal(err)
	}
	status, err := store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, plan.DeclarationDigest)
	if err != nil || status.Phase != "reserved" || status.JournalDigest != j.Digest || status.Result != nil {
		t.Fatalf("reservation did not bind exactly one operation before claim: %+v %v", status, err)
	}
	changed := j
	changed.CreatedAt = j.CreatedAt.Add(time.Second)
	changed, err = changed.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveNodeWorkerSubmission(ctx, changed, plan.SourceCommit, plan.DeclarationDigest); err == nil {
		t.Fatal("a different journal reused the existing release submission")
	}
	if _, err := store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, d("9")); err == nil {
		t.Fatal("a different declaration reused the existing release submission")
	}
	fence, err := store.ClaimPlannedNodeWorker(ctx, j, plan)
	if err != nil {
		t.Fatal(err)
	}
	base.JournalDigest, base.Group = j.Digest, j.Recipient.Group
	arm.JournalDigest, arm.Group, arm.Arm.JournalDigest = j.Digest, j.Recipient.Group, j.Digest
	arm = signFor(arm, fence)
	if err := store.CreateNodeWorkerCanaryEvidence(ctx, fence, arm); err != nil {
		t.Fatal(err)
	}
	restarted, _ := NewAuthorityStore(client, "test-system")
	status, err = restarted.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, plan.DeclarationDigest)
	if err != nil || status.Phase != "claimed" || status.JournalDigest != j.Digest || status.Plan == nil {
		t.Fatalf("claim readback after restart did not match the reservation: %+v %v", status, err)
	}
	loaded, found, err := restarted.ReadNodeWorkerCanaryEvidence(ctx, fence, verifier, true)
	if err != nil || !found || loaded.Signature != arm.Signature {
		t.Fatalf("lost independent arm on restart: %+v, %t, %v", loaded, found, err)
	}
	if _, found, err := restarted.ReadNodeWorkerArm(ctx, j, j.CreatedAt); err != nil || found {
		t.Fatalf("independent evidence leaked into an old reader: found=%t err=%v", found, err)
	}
	if err := arm.Verify(legacy, verifier); err == nil {
		t.Fatal("proof from another operation was accepted")
	}
	wrongFence := fence
	wrongFence.UID = "replacement"
	if err := arm.Verify(wrongFence, verifier); err == nil {
		t.Fatal("proof for an earlier Kubernetes fence UID was accepted")
	}
	altered := arm
	altered.RouteDigest = d("5")
	if err := altered.Verify(fence, verifier); err == nil {
		t.Fatal("modified proof was accepted")
	}
	if err := arm.Verify(fence, CandidateCanaryVerifier{KeyID: "wrong-key", Key: pub}); err == nil {
		t.Fatal("proof with another signer ID was accepted")
	}
	on := j.Expected
	on.Generation++
	on.PreviousSlot, on.ActiveSlot, on.BundleGeneration = j.Expected.ActiveSlot, j.Candidate.Slot, j.Candidate.BundleGeneration
	on.WorkerSourceCommit, on.WorkerImageDigest = j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest
	on.Operation, on.Reason = edgegroupfront.ActivationOperationPromote, "advance node Worker using journal "+j.Digest
	on.UpdatedAt = j.CreatedAt.Add(time.Second)
	fresh := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "fresh-public", Slot: "a", Target: "192.0.2.7:18443", StartedAt: on.UpdatedAt.Add(time.Second)}
	probe := fresh
	probe.ID = "fresh-independent"
	witness := NodeWorkerWitness{Schema: NodeWorkerWitnessSchema, JournalDigest: j.Digest, Held: held,
		Fresh: fresh, ProbeFresh: &probe, ObservedAt: on.UpdatedAt.Add(2 * time.Second)}
	base.Witness = &witness
	sealed := signFor(base, fence)
	if err := sealed.ValidateCutover(fence, loaded, on, witness.ObservedAt); err != nil {
		t.Fatal(err)
	}
	if err := sealed.ValidateCutover(fence, loaded, on, loaded.Arm.Deadline); err == nil {
		t.Fatal("expired observations verified a cutover")
	}
	for _, change := range []func(*NodeWorkerCanaryEvidence){
		func(e *NodeWorkerCanaryEvidence) { e.RouteDigest = d("6") },
		func(e *NodeWorkerCanaryEvidence) { e.RoutePublicationProofDigest = d("6") },
		func(e *NodeWorkerCanaryEvidence) { e.Witness.Held.ID = "reconnected" },
		func(e *NodeWorkerCanaryEvidence) { e.Witness.ProbeFresh = &e.Witness.Fresh },
		func(e *NodeWorkerCanaryEvidence) { e.Witness.Fresh.StartedAt = j.CreatedAt },
	} {
		copyWitness := witness
		untrusted := base
		untrusted.Witness = &copyWitness
		change(&untrusted)
		signed := signFor(untrusted, fence)
		if err := signed.ValidateCutover(fence, loaded, on, witness.ObservedAt); err == nil {
			t.Fatal("even a signed witness must preserve the armed route and socket identities")
		}
	}
}
