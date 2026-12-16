package releaseguardian

import (
	"context"
	"errors"
	"fugue/internal/edgegroupfront"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"strings"
	"testing"
	"time"
)

func TestIndependentNodeWorkerEvidenceCannotBeReplayedOrDowngraded(t *testing.T) {
	t.Run("quiet", func(t *testing.T) { exerciseIndependentDrain(t, 0) })
	t.Run("deadline", func(t *testing.T) { exerciseIndependentDrain(t, 3) })
}

func exerciseIndependentDrain(t *testing.T, forced uint64) {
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
	mustNoErr(t, err)
	d := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	plan := NodeWorkerPlan{Schema: NodeWorkerPlanSchema, JournalDigest: j.Digest, SourceCommit: strings.Repeat("1", 40), DeclarationDigest: d("2"), TransportDigest: d("3"), Scope: NodeWorkerScopeLocal}
	legacy, err := store.ClaimPlannedNodeWorker(ctx, j, plan)
	mustNoErr(t, err)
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
		e = testkit.Must(SignNodeWorkerCanaryEvidence(e, f, key))(t)
		return e
	}
	testkit.Require(t, store.CreateNodeWorkerCanaryEvidence(ctx, legacy, signFor(arm, legacy)) != nil, "legacy protocol unexpectedly inherited independent evidence")
	// A genuinely separate operation and group, using the same observer key.
	j.Recipient.Group, j.Expected.GroupID = "edge-group-new", "edge-group-new"
	j, err = j.Seal()
	mustNoErr(t, err)
	plan.ProbeProtocol, plan.JournalDigest = NodeWorkerProbeIndependent, j.Digest
	mustNoErr(t, store.ReserveNodeWorkerSubmission(ctx, j, plan.SourceCommit, plan.DeclarationDigest))
	status, err := store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, plan.DeclarationDigest)
	testkit.Requiref(t, !(err != nil || status.Phase != "reserved" || status.JournalDigest != j.Digest || status.Result != nil), "reservation did not bind exactly one operation before claim: %+v %v", status, err)
	changed := j
	changed.CreatedAt = j.CreatedAt.Add(time.Second)
	changed, err = changed.Seal()
	mustNoErr(t, err)
	testkit.Require(t, store.ReserveNodeWorkerSubmission(ctx, changed, plan.SourceCommit, plan.DeclarationDigest) != nil, "a different journal reused the existing release submission")
	testkit.WantErr(t, testkit.Err(store.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, d("9"))), "a different declaration reused the existing release submission")
	fence, err := store.ClaimPlannedNodeWorker(ctx, j, plan)
	mustNoErr(t, err)
	base.JournalDigest, base.Group = j.Digest, j.Recipient.Group
	arm.JournalDigest, arm.Group, arm.Arm.JournalDigest = j.Digest, j.Recipient.Group, j.Digest
	arm = signFor(arm, fence)
	mustNoErr(t, store.CreateNodeWorkerCanaryEvidence(ctx, fence, arm))
	object, err := client.CoreV1().ConfigMaps("test-system").Get(ctx, "fugue-node-worker-canary-arm-"+j.Digest[7:39], metav1.GetOptions{})
	mustNoErr(t, err)
	notice, ok := NodeWorkerCanaryNotice(object)
	testkit.Require(t, ok && notice.Verify(fence, verifier) == nil, "immutable arm addition was not recognized as signed wake evidence")
	mutable := object.DeepCopy()
	mutable.Immutable = nil
	_, ok = NodeWorkerCanaryNotice(mutable)
	testkit.Require(t, !ok, "mutable ConfigMap could wake node Worker reconciliation")
	renamed := object.DeepCopy()
	renamed.Name += "-other"
	_, ok = NodeWorkerCanaryNotice(renamed)
	testkit.Require(t, !ok, "mismatched ConfigMap name could wake node Worker reconciliation")
	restarted, _ := NewAuthorityStore(client, "test-system")
	status, err = restarted.ReadNodeWorkerSubmissionStatus(ctx, j.Recipient.Group, plan.SourceCommit, plan.DeclarationDigest)
	testkit.Requiref(t, !(err != nil || status.Phase != "claimed" || status.JournalDigest != j.Digest || status.Plan == nil), "claim readback after restart did not match the reservation: %+v %v", status, err)
	loaded, found, err := restarted.ReadNodeWorkerCanaryEvidence(ctx, fence, verifier, true)
	testkit.Requiref(t, !(err != nil || !found || loaded.Signature != arm.Signature), "lost independent arm on restart: %+v, %t, %v", loaded, found, err)
	if _, found, err := restarted.ReadNodeWorkerArm(ctx, j, j.CreatedAt); err != nil || found {
		t.Fatalf("independent evidence leaked into an old reader: found=%t err=%v", found, err)
	}
	testkit.Require(t, arm.Verify(legacy, verifier) != nil, "proof from another operation was accepted")
	wrongFence := fence
	wrongFence.UID = "replacement"
	testkit.Require(t, arm.Verify(wrongFence, verifier) != nil, "proof for an earlier Kubernetes fence UID was accepted")
	altered := arm
	altered.RouteDigest = d("5")
	testkit.Require(t, altered.Verify(fence, verifier) != nil, "modified proof was accepted")
	testkit.Require(t, arm.Verify(fence, CandidateCanaryVerifier{KeyID: "wrong-key", Key: pub}) != nil, "proof with another signer ID was accepted")
	on := j.Expected
	on.Generation++
	on.PreviousSlot, on.ActiveSlot, on.BundleGeneration = j.Expected.ActiveSlot, j.Candidate.Slot, j.Candidate.BundleGeneration
	on.WorkerSourceCommit, on.WorkerImageDigest = j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest
	on.Operation, on.Reason = edgegroupfront.ActivationOperationPromote, "advance node Worker using journal "+j.Digest
	on.UpdatedAt = j.CreatedAt.Add(time.Second)
	fresh := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "fresh-public", Slot: "a", Target: "192.0.2.7:18443", StartedAt: on.UpdatedAt.Add(time.Second)}
	probe := fresh
	probe.ID = "fresh-independent"
	witness := NodeWorkerWitness{Schema: NodeWorkerWitnessSchema, JournalDigest: j.Digest, Held: held, Fresh: fresh, ProbeFresh: &probe, ObservedAt: on.UpdatedAt.Add(2 * time.Second)}
	base.Witness = &witness
	sealed := signFor(base, fence)
	mustNoErr(t, sealed.ValidateCutover(fence, loaded, on, witness.ObservedAt))
	testkit.Require(t, sealed.ValidateCutover(fence, loaded, on, loaded.Arm.Deadline) != nil, "expired observations verified a cutover")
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
		testkit.Require(t, signed.ValidateCutover(fence, loaded, on, witness.ObservedAt) != nil, "even a signed witness must preserve the armed route and socket identities")
	}

	// The independent plan retains the old Worker. Refreshing serving
	// health after a restart must not issue a new force-close permission.
	start := witness.ObservedAt.Add(time.Second)
	mustNoErr(t, store.RecordNodeWorkerDrainStart(ctx, fence, on, witness, start))
	first, err := store.ProjectNodeWorkerDrain(ctx, fence, start)
	mustNoErr(t, err)
	for _, observed := range []time.Time{first.Deadline, first.Deadline.Add(time.Hour)} {
		after, err := restarted.ProjectNodeWorkerDrain(ctx, fence, observed)
		mustNoErr(t, err)
		if after != first || !after.HealthyAt.Equal(start) {
			t.Fatalf("retained handoff renewed forced closure at %v, original witness %v", after.HealthyAt, start)
		}
	}
	pending, err := restarted.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	mustNoErr(t, err)
	mustNoErr(t, pending.ValidateSubmission(plan.SourceCommit, plan.DeclarationDigest))
	if pending.Phase != "claimed" || pending.FrontDrain != nil {
		t.Fatal("elapsed time cannot replace the Front drain receipt")
	}
	testkit.WantErr(t, restarted.RetainNodeWorker(ctx, legacy), "legacy plan released the group")
	group := j.Recipient.Group
	failDelete := FrontRepairFenceName(group)
	interrupted := errors.New("delete interrupted")
	client.PrependReactor("delete", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.(ktesting.DeleteAction).GetName() == failDelete {
			failDelete = ""
			return true, nil, interrupted
		}
		return false, nil, nil
	})
	if err := restarted.RetainNodeWorker(ctx, fence); !errors.Is(err, interrupted) {
		t.Fatalf("expected group release to fail after archive: %v", err)
	}
	restarted, err = NewAuthorityStore(client, "test-system")
	mustNoErr(t, err)
	remaining, found, err := restarted.LoadNodeWorker(ctx, group)
	if err != nil || !found || remaining.Journal != j {
		t.Fatalf("lost the original group fence after interrupted handoff: %v", err)
	}
	mustNoErr(t, restarted.RetainNodeWorker(ctx, remaining))
	if _, ok, err := restarted.LoadNodeWorker(ctx, group); err != nil || ok {
		t.Fatalf("verified retained sockets still own the group: %v", err)
	}
	detached, err := restarted.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest)
	mustNoErr(t, err)
	mustNoErr(t, detached.ValidateSubmission(plan.SourceCommit, plan.DeclarationDigest))
	if detached.Phase != "claimed" || !detached.RetainedOnNode || detached.FrontDrain != nil || detached.Result.Activation != on {
		t.Fatal("committed selection lost pending drain status")
	}
	other := j
	other.CreatedAt = other.CreatedAt.Add(time.Hour)
	other = testkit.Must(other.Seal())(t)
	commit := strings.Repeat("7", 40)
	testkit.WantErr(t, store.ReserveNodeWorkerSubmission(ctx, other, commit, plan.DeclarationDigest), "reserved protected slot")
	if _, found, err := store.ReadNodeWorkerSubmission(ctx, group, commit, plan.DeclarationDigest); err != nil || found {
		t.Fatalf("protected node consumed an independent submission: %v", err)
	}
	testkit.WantErr(t, testkit.Err(store.ClaimNodeWorker(ctx, other)), "reused protected slot")
	other.Recipient.Node = "other"
	other.NodeUID = "00000000-0000-4000-8000-000000000008"
	other = testkit.Must(other.Seal())(t)
	otherFence := testkit.Must(store.ClaimNodeWorker(ctx, other))(t)
	mustNoErr(t, store.RecordNodeWorkerResult(ctx, otherFence, other.Expected, "expired_without_cutover", nil))
	mustNoErr(t, store.FinalizeNodeWorker(ctx, otherFence))
	recovered, _, err := store.NextRetainedDrain(ctx, group, "")
	mustNoErr(t, err)
	if recovered == nil || recovered.Recorded() || recovered.Journal != j || recovered.Grant != first {
		t.Fatal("retained drain did not survive an unrelated transition and restart")
	}
	stale := *recovered
	stale.rv = "different"
	testkit.WantErr(t, store.CompleteRetainedDrain(ctx, stale, 0, first.Deadline), "superseded guard completed")
	failDelete = NodeWorkerRetainedName(group, j.Recipient.Node)
	testkit.WantErr(t, store.RenewRetainedDrain(ctx, stale, first.Deadline), "superseded guard authorized a closure")
	testkit.WantErr(t, store.RenewRetainedDrain(ctx, *recovered, first.Deadline.Add(-time.Nanosecond)), "authorized before deadline")
	testkit.WantErr(t, store.CompleteRetainedDrain(ctx, *recovered, 1, first.Deadline), "accepted forced count with only a stale projection")
	renewed := recovered
	observed := first.Deadline
	if forced != 0 {
		observed = observed.Add(3 * time.Second)
		mustNoErr(t, store.RenewRetainedDrain(ctx, *recovered, first.Deadline))
		testkit.WantErr(t, store.RenewRetainedDrain(ctx, *recovered, first.Deadline.Add(time.Minute)), "replayed stale observation")
		testkit.WantErr(t, store.CompleteRetainedDrain(ctx, *recovered, 0, first.Deadline), "recorded stale projection")
		renewed, _, err = restarted.NextRetainedDrain(ctx, group, "")
		mustNoErr(t, err)
		want := first
		want.HealthyAt = first.Deadline
		if renewed == nil || renewed.Grant != want || renewed.Recorded() {
			t.Fatal("witness renewal changed the deadline or replaced actual completion")
		}
	}
	if err := store.CompleteRetainedDrain(ctx, *renewed, forced, observed); !errors.Is(err, interrupted) {
		t.Fatalf("expected node guard cleanup to fail after receipt: %v", err)
	}
	testkit.WantErr(t, store.requireIdleNode(ctx, j), "lost node fence on failed cleanup")
	cleanup, _, err := restarted.NextRetainedDrain(ctx, group, "")
	mustNoErr(t, err)
	if cleanup == nil || !cleanup.Recorded() {
		t.Fatal("cleanup attempted to replace an existing drain receipt")
	}
	testkit.WantErr(t, restarted.RenewRetainedDrain(ctx, *renewed, first.Deadline.Add(time.Minute)), "refreshed an already recorded operation")
	mustNoErr(t, restarted.CompleteRetainedDrain(ctx, *cleanup, 0, first.Deadline.Add(time.Minute)))
	archived, err := store.ReadNodeWorkerStatus(ctx, group, j.Digest)
	mustNoErr(t, err)
	mustNoErr(t, archived.ValidateSubmission(plan.SourceCommit, plan.DeclarationDigest))
	for name, change := range map[string]func(*NodeWorkerStatus){
		"wrong journal":         func(s *NodeWorkerStatus) { s.JournalDigest = d("9") },
		"missing plan":          func(s *NodeWorkerStatus) { s.Plan = nil },
		"different declaration": func(s *NodeWorkerStatus) { s.Plan.DeclarationDigest = d("9") },
		"unclaimed result":      func(s *NodeWorkerStatus) { s.Phase = "reserved" },
		"missing receipt":       func(s *NodeWorkerStatus) { s.Result = nil },
		"reconnected witness":   func(s *NodeWorkerStatus) { s.Result.Witness.Held.ID = s.Result.Witness.Fresh.ID },
		"different generation":  func(s *NodeWorkerStatus) { s.FrontDrain.Generation++ },
		"drain still retained":  func(s *NodeWorkerStatus) { s.RetainedOnNode = true },
	} {
		t.Run(name, func(t *testing.T) {
			readback := testkit.Must(store.ReadNodeWorkerSubmissionStatus(ctx, group, plan.SourceCommit, plan.DeclarationDigest))(t)
			change(&readback)
			if readback.ValidateSubmission(plan.SourceCommit, plan.DeclarationDigest) == nil {
				t.Fatal("inconsistent archived handoff was accepted")
			}
		})
	}
	if archived.Phase != "archived" || archived.RetainedOnNode || archived.FrontDrain == nil || archived.FrontDrain.Forced != forced || !archived.FrontDrain.ObservedAt.Equal(observed) {
		t.Fatal("missing measured drain receipt after node guard release")
	}
	mustNoErr(t, store.requireIdleNode(ctx, j))
}
