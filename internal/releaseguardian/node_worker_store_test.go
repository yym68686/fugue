package releaseguardian

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/edgegroupfront"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"strings"
	"testing"
	"time"
)

func nodeWorkerFenceFixture(t *testing.T) edgegroupfront.NodeWorkerJournal {
	t.Helper()
	now := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	digest := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	uid := func(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
	j := testkit.Must((edgegroupfront.NodeWorkerJournal{
		Schema:    edgegroupfront.NodeWorkerJournalSchema,
		Recipient: edgegroupfront.NativeRecipient{PodUID: uid(1), Node: "pilot", Group: "edge-group-test", Incarnation: digest("a")},
		NodeUID:   uid(2), ServiceUID: uid(3), PredecessorWorkerUID: uid(4), CandidateWorkerUID: uid(5),
		PredecessorProcess: digest("e"), CandidateProcess: digest("f"), CandidateComponent: "test-candidate",
		Expected:      edgegroupfront.ActivationState{Schema: edgegroupfront.ActivationStateSchemaV1, GroupID: "edge-group-test", Generation: 912, ActiveSlot: "b", BundleGeneration: "previous.p45.r1", WorkerSourceCommit: strings.Repeat("b", 40), WorkerImageDigest: digest("b"), Authority: edgegroupfront.ActivationAuthority, Operation: edgegroupfront.ActivationOperationInit, UpdatedAt: now, Reason: "verified physical predecessor"},
		Candidate:     edgegroupfront.ActivationRepairRelease{Slot: "a", BundleGeneration: "current.p46.r1", WorkerSourceCommit: strings.Repeat("c", 40), WorkerImageDigest: digest("c")},
		ReleaseDigest: digest("d"), CreatedAt: now.Add(time.Second),
	}).Seal())(t)
	return j
}

func TestNodeWorkerFenceRetainsItsOnlyOwnerAcrossGuardianRestart(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		object.UID, object.ResourceVersion = "api-node-fence", "23"
		return false, nil, nil
	})
	const ns = "fugue-system"
	store, err := NewAuthorityStore(client, ns)
	mustNoErr(t, err)
	j := nodeWorkerFenceFixture(t)
	if _, found, err := store.LoadNodeWorker(ctx, j.Recipient.Group); err != nil || found {
		t.Fatalf("unexpected preexisting node fence: %v", err)
	}
	fence, err := store.ClaimNodeWorker(ctx, j)
	testkit.Requiref(t, !(err != nil || fence.UID == "" || fence.Journal.Digest != j.Digest), "failed to claim the exact node journal: %+v err=%v", fence, err)
	restarted, _ := NewAuthorityStore(client, ns)
	resumed, found, err := restarted.LoadNodeWorker(ctx, j.Recipient.Group)
	testkit.Requiref(t, !(err != nil || !found || resumed != fence), "restart lost the immutable projection: %+v err=%v", resumed, err)
	if replay, err := restarted.ClaimNodeWorker(ctx, j); err != nil || replay != resumed {
		t.Fatalf("create replay did not recover the same owner: %+v, %v", replay, err)
	}
	status, err := restarted.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	testkit.Requiref(t, !(err != nil || status.Phase != "claimed" || status.Journal == nil || *status.Journal != j || status.Result != nil), "claimed journal did not survive process restart: %+v %v", status, err)
	for _, id := range []struct{ group, digest string }{{j.Recipient.Group, "sha256:" + strings.Repeat("9", 64)}, {"edge-group-other", "sha256:" + strings.Repeat("9", 64)}} {
		if status, err := restarted.ReadNodeWorkerStatus(ctx, id.group, id.digest); err != nil || status.Phase != "not_found" || status.Journal != nil {
			t.Fatalf("unrelated operation was selected: %+v %v", status, err)
		}
	}
	testkit.ErrIs(t, RequireNoFrontRepair(ctx, client, ns, j.Recipient.Group), ErrNodeWorkerInProgress, "ordinary mutation was not fenced")
	other := j
	other.Recipient.Node = "different-node"
	other = testkit.Must(other.Seal())(t)
	testkit.WantErr(t, testkit.Err(restarted.ClaimNodeWorker(ctx, other)), "another node was allowed to take over the existing group mutation")
}

func TestPlannedNodeWorkerFenceRejectsLostOrReplacedPlan(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		object.UID, object.ResourceVersion = "api-node-fence", "23"
		return false, nil, nil
	})
	const ns = "fugue-system"
	store, _ := NewAuthorityStore(client, ns)
	j := nodeWorkerFenceFixture(t)
	plan := NodeWorkerPlan{Schema: NodeWorkerPlanSchema, JournalDigest: j.Digest, SourceCommit: strings.Repeat("1", 40), DeclarationDigest: "sha256:" + strings.Repeat("2", 64), TransportDigest: "sha256:" + strings.Repeat("3", 64), Scope: NodeWorkerScopeLocal}
	fence, err := store.ClaimPlannedNodeWorker(ctx, j, plan)
	testkit.Requiref(t, !(err != nil || fence.PlanDigest == ""), "claim lacks plan binding: %+v %v", fence, err)
	restart, _ := NewAuthorityStore(client, ns)
	status, err := restart.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	testkit.Requiref(t, !(err != nil || status.Plan == nil || *status.Plan != plan), "restart lost the plan: %+v %v", status, err)
	replaced := plan
	replaced.DeclarationDigest = "sha256:" + strings.Repeat("4", 64)
	testkit.WantErr(t, testkit.Err(restart.ClaimPlannedNodeWorker(ctx, j, replaced)), "a different release declaration reused the same journal")
	cms := client.CoreV1().ConfigMaps(ns)
	mustNoErr(t, cms.Delete(ctx, nodeWorkerInputName("plan", j.Digest), metav1.DeleteOptions{}))
	testkit.WantErr(t, testkit.Err(restart.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)), "lost plan downgraded to an unplanned live claim")
	mustNoErr(t, restart.CreateNodeWorkerPlan(ctx, j, replaced))
	testkit.WantErr(t, testkit.Err2(restart.RequireNodeWorkerPlan(ctx, fence)), "different plan was accepted after replacement of the ConfigMap")
}

func TestNodeWorkerFenceRejectsActivatedGroupTransitionAndMalformedProjection(t *testing.T) {
	ctx := context.Background()
	j := nodeWorkerFenceFixture(t)
	const ns = "fugue-system"
	object := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: transitionActivatedJournalName(j.Recipient.Group)}}
	client := fake.NewSimpleClientset(object)
	store, _ := NewAuthorityStore(client, ns)
	testkit.WantErr(t, testkit.Err(store.ClaimNodeWorker(ctx, j)), "node writer proceeded while ordinary activated journal was still present")
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: FrontRepairFenceName(j.Recipient.Group), Labels: map[string]string{"fugue.pro/group": j.Recipient.Group, "fugue.pro/authority-kind": nodeWorkerJournalKind}}, Data: map[string]string{"journal.json": "{invalid}"}}
	testkit.NoErr(t, testkit.Err(client.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{})))
	if _, found, err := store.LoadNodeWorker(ctx, j.Recipient.Group); found || err == nil {
		t.Fatal("Guardian resumed a malformed journal")
	}
	testkit.ErrIs(t, RequireNoFrontRepair(ctx, client, ns, j.Recipient.Group), ErrNodeWorkerInProgress, "invalid node projection allowed ordinary mutation")
}

func TestNodeWorkerResultRequiresARealHandoffAndSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	j := nodeWorkerFenceFixture(t)
	clock := j.CreatedAt.Add(2 * time.Second)
	activation := j.Expected
	activation.Generation++
	activation.PreviousSlot, activation.ActiveSlot = j.Expected.ActiveSlot, j.Candidate.Slot
	activation.BundleGeneration, activation.WorkerSourceCommit, activation.WorkerImageDigest = j.Candidate.BundleGeneration, j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest
	activation.Operation, activation.Reason = edgegroupfront.ActivationOperationPromote, "advance node Worker using journal "+j.Digest
	activation.UpdatedAt = clock
	held := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "old-connection", Slot: j.Expected.ActiveSlot, Target: "192.0.2.7:28443", StartedAt: j.Expected.UpdatedAt}
	fresh := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "new-connection", Slot: j.Candidate.Slot, Target: "192.0.2.7:38443", StartedAt: clock.Add(time.Second)}
	arm := NodeWorkerArm{NodeWorkerArmSchema, j.Digest, held, j.CreatedAt, j.CreatedAt.Add(time.Minute)}
	w := NodeWorkerWitness{Schema: NodeWorkerWitnessSchema, JournalDigest: j.Digest, Held: held, Fresh: fresh, ObservedAt: clock.Add(2 * time.Second)}
	now := clock.Add(3 * time.Second)
	mustNoErr(t, arm.Validate(j, now))
	mustNoErr(t, w.Validate(j, arm, activation, now))
	for _, change := range []func(*NodeWorkerWitness){
		func(w *NodeWorkerWitness) { w.Held.ID = "reopened" },
		func(w *NodeWorkerWitness) { w.Fresh.StartedAt = j.Expected.UpdatedAt },
		func(w *NodeWorkerWitness) { w.Fresh.Target = w.Held.Target },
		func(w *NodeWorkerWitness) { w.ObservedAt = arm.Deadline },
	} {
		other := w
		change(&other)
		testkit.Require(t, other.Validate(j, arm, activation, now) != nil, "invalid handoff witness was accepted")
	}
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		object.UID, object.ResourceVersion = types.UID("api-"+object.Name), "23"
		return false, nil, nil
	})
	store, _ := NewAuthorityStore(client, "fugue-system")
	f, err := store.ClaimNodeWorker(ctx, j)
	mustNoErr(t, err)
	testkit.Require(t, store.RecordNodeWorkerResult(ctx, f, j.Expected, "verified", &w) != nil, "positive receipt without a durable activation")
	testkit.Require(t, store.RecordNodeWorkerResult(ctx, f, activation, "verified", nil) != nil, "positive receipt without connection witness")
	mustNoErr(t, store.RecordNodeWorkerResult(ctx, f, activation, "verified", &w))
	restarted, _ := NewAuthorityStore(client, "fugue-system")
	got, exists, err := restarted.ReadNodeWorkerResult(ctx, j)
	testkit.Requiref(t, !(err != nil || !exists || got.Outcome != "verified" || got.Activation != activation || got.Witness == nil || !got.Witness.Fresh.Same(fresh)), "lost handoff result on restart: %+v %v", got, err)
	mustNoErr(t, restarted.EnsureNodeWorkerProjection(ctx, f))
	name := NodeWorkerProjectionName(j.Recipient.Group, j.Recipient.Node)
	configs := client.CoreV1().ConfigMaps("fugue-system")
	projection, err := configs.Get(ctx, name, metav1.GetOptions{})
	testkit.Requiref(t, !(err != nil || projection.Immutable != nil && *projection.Immutable || projection.Data["journal.json"] == ""), "live Front could not reload a mutable projection: %+v %v", projection, err)
	var failOnce = true
	client.PrependReactor("delete", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		del := action.(ktesting.DeleteAction)
		testkit.Requiref(t, del.GetName() == FrontRepairFenceName(j.Recipient.Group), "refusing to delete unexpected object: %s", del.GetName())
		p := del.GetDeleteOptions().Preconditions
		testkit.Require(t, !(p == nil || *p.UID != f.UID || *p.ResourceVersion != f.RV), "terminal fence deletion was not bound to the exact object")
		if failOnce {
			failOnce = false
			return true, nil, errors.New("fixture simulates a dropped delete request")
		}
		return false, nil, nil
	})
	testkit.ErrContains(t, restarted.FinalizeNodeWorker(ctx, f), "fixture simulates a dropped delete request", "retirement did not reach the expected fenced deletion")
	if mode, err := restarted.NodeWorkerMode(ctx, j.Recipient.Group); err != nil || !mode {
		t.Fatalf("legacy writers were not fenced before retirement: %t %v", mode, err)
	}
	indexObject, err := configs.Get(ctx, NodeWorkerIndexName(j.Recipient.Group), metav1.GetOptions{})
	mustNoErr(t, err)
	index, err := ReadNodeWorkerIndex(indexObject, j.Recipient.Group)
	if want := (NodeWorkerIndexHead{JournalDigest: j.Digest, Generation: activation.Generation}); err != nil || index.Nodes[j.NodeUID] != want {
		t.Fatalf("committed head does not bind the outcome: %+v %v", index, err)
	}
	mustNoErr(t, restarted.FinalizeNodeWorker(ctx, f))
	if _, err := configs.Get(ctx, FrontRepairFenceName(j.Recipient.Group), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("completed transaction still owns the group: %v", err)
	}
	cleared, err := configs.Get(ctx, name, metav1.GetOptions{})
	testkit.Requiref(t, !(err != nil || cleared.UID != projection.UID || len(cleared.Data) != 0), "retirement did not preserve and empty the volume object: %+v %v", cleared, err)
	testkit.ErrIs(t, RequireNoFrontRepair(ctx, client, "fugue-system", j.Recipient.Group), ErrNodeWorkerGroupMode, "legacy writer could touch the mixed group")
	testkit.ErrIs(t, testkit.Err2(restarted.LoadTransitionJournal(ctx, j.Recipient.Group)), ErrNodeWorkerGroupMode, "legacy authority reconciler ignored node mode")
	testkit.WantErr(t, testkit.Err(restarted.ClaimNodeWorker(ctx, j)), "terminal pilot claim was replayed")
	other := j
	other.Recipient.Node = "other-node"
	other = testkit.Must(other.Seal())(t)
	g := testkit.Must(restarted.ClaimNodeWorker(ctx, other))(t)
	testkit.Require(t, restarted.FinalizeNodeWorker(ctx, g) != nil, "a new node's journal was retired without a result")
	mustNoErr(t, restarted.EnsureNodeWorkerProjection(ctx, g))
	if got, err := configs.Get(ctx, name, metav1.GetOptions{}); err != nil || len(got.Data) != 0 {
		t.Fatalf("second node touched first node's projection: %+v %v", got, err)
	}
}

func TestNodeWorkerUnarmedExpiryKeepsLegacyWritesAvailable(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		object.UID, object.ResourceVersion = types.UID("api-"+object.Name), "23"
		return false, nil, nil
	})
	const ns = "fugue-system"
	store, _ := NewAuthorityStore(client, ns)
	j := nodeWorkerFenceFixture(t)
	f := testkit.Must(store.ClaimNodeWorker(ctx, j))(t)
	mustNoErr(t, store.EnsureNodeWorkerProjection(ctx, f))
	publication := "sha256:" + strings.Repeat("a", 64)
	until := j.CreatedAt.Add(edgegroupfront.PublicationPreparationLifetime)
	testkit.WantErr(t, store.PublishWorkerPreparation(ctx, f, "", until), "empty publication accepted")
	mustNoErr(t, store.PublishWorkerPreparation(ctx, f, publication, until))
	stale := f
	stale.UID = "replaced"
	testkit.WantErr(t, testkit.Err(store.PreparedWorkerPublication(ctx, stale, j.CreatedAt)), "different operation reused the preparation")
	testkit.Require(t, testkit.Must(store.PreparedWorkerPublication(ctx, f, j.CreatedAt))(t) == publication, "preparation lost before arm")
	mustNoErr(t, store.RecordNodeWorkerResult(ctx, f, j.Expected, "expired_without_cutover", nil))
	mustNoErr(t, store.FinalizeNodeWorker(ctx, f))
	mustNoErr(t, RequireNoFrontRepair(ctx, client, ns, j.Recipient.Group))
	cm := testkit.Must(client.CoreV1().ConfigMaps(ns).Get(ctx, NodeWorkerProjectionName(j.Recipient.Group, j.Recipient.Node), metav1.GetOptions{}))(t)
	if cm.Annotations[preparedPublication] != "" || cm.Annotations[preparationExpiry] != "" {
		t.Fatal("retired journal left a reusable preparation")
	}
}
