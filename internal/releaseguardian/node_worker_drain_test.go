package releaseguardian

import (
	"context"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestNodeWorkerGrantRequiresVerifiedProbeAndKeepsDeadlineAcrossRestart(t *testing.T) {
	ctx := context.Background()
	j := nodeWorkerFenceFixture(t)
	j.ProbeServiceUID = "00000000-0000-4000-8000-000000000006"
	j, err := j.Seal()
	mustNoErr(t, err)
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		cm.UID, cm.ResourceVersion = types.UID("api-"+cm.Name), "1"
		return false, nil, nil
	})
	store, _ := NewAuthorityStore(client, "test-system")
	f, err := store.ClaimNodeWorker(ctx, j)
	mustNoErr(t, err)
	start := j.CreatedAt.Add(3 * time.Second)
	if _, err := store.ProjectNodeWorkerDrain(ctx, f, start); err == nil {
		t.Fatal("projected an authorization without the cutover checkpoint")
	}
	active := j.Expected
	active.Generation++
	active.PreviousSlot, active.ActiveSlot = active.ActiveSlot, j.Candidate.Slot
	active.BundleGeneration = j.Candidate.BundleGeneration
	active.WorkerSourceCommit, active.WorkerImageDigest = j.Candidate.WorkerSourceCommit, j.Candidate.WorkerImageDigest
	active.UpdatedAt, active.Operation, active.Reason = j.CreatedAt, edgegroupfront.ActivationOperationPromote, "advance node Worker using journal "+j.Digest
	old := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "old", Slot: j.Expected.ActiveSlot, Target: "192.0.2.7:28443", StartedAt: j.Expected.UpdatedAt}
	new := NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "new", Slot: active.ActiveSlot, Target: "192.0.2.7:38443", StartedAt: j.CreatedAt.Add(time.Second)}
	w := NodeWorkerWitness{Schema: NodeWorkerWitnessSchema, JournalDigest: j.Digest, Held: old, Fresh: new, ObservedAt: start.Add(-time.Second)}
	for _, invalid := range []*NodeWorkerConnection{nil, &new} {
		w.ProbeFresh = invalid
		if err := store.RecordNodeWorkerDrainStart(ctx, f, active, w, start); err == nil {
			t.Fatal("accepted missing or reused probe connection")
		}
	}
	p := new
	p.ID = "probe"
	w.ProbeFresh = &p
	mustNoErr(t, store.RecordNodeWorkerDrainStart(ctx, f, active, w, start))
	if err := store.RecordNodeWorkerDrainStart(ctx, f, active, w, start.Add(time.Second)); err == nil {
		t.Fatal("cutover start was rewritten")
	}
	first, err := store.ProjectNodeWorkerDrain(ctx, f, start)
	mustNoErr(t, err)
	restarted, _ := NewAuthorityStore(client, "test-system")
	now := start.Add(time.Minute)
	fresh, err := restarted.ProjectNodeWorkerDrain(ctx, f, now)
	testkit.Requiref(t, !(err != nil || fresh.Start != first.Start || fresh.Deadline != first.Deadline || fresh.HealthyAt != now ||
		first.Previous != j.Expected || first.Serving != active || !first.Deadline.Equal(start.Add(10*time.Minute))), "wrong grant after restart: first=%+v refreshed=%+v err=%v", first, fresh, err)
	if _, err := restarted.ProjectNodeWorkerDrain(ctx, f, start); err == nil {
		t.Fatal("older health overwrote a fresh witness")
	}
	status, err := restarted.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	testkit.Requiref(t, !(err != nil || status.Phase != "claimed" || status.Result == nil || status.FrontDrain != nil), "verified cutover was conflated with completed drain: %+v, %v", status, err)
	for _, invalid := range []edgegroupfront.WorkerDrainGrant{
		{Serving: fresh.Serving, FrontUID: "another-front", Deadline: fresh.Deadline},
		{Serving: fresh.Serving, FrontUID: fresh.FrontUID, Deadline: fresh.Deadline.Add(time.Second)},
	} {
		if err := restarted.RecordNodeWorkerFrontDrain(ctx, f, invalid, 0, now); err == nil {
			t.Fatal("accepted a drain observation from a different Front or deadline")
		}
	}
	if err := restarted.RecordNodeWorkerFrontDrain(ctx, f, fresh, 2, now); err == nil {
		t.Fatal("accepted a forced drain before the deadline")
	}
	mustNoErr(t, restarted.RecordNodeWorkerFrontDrain(ctx, f, fresh, 2, fresh.Deadline))
	mustNoErr(t, restarted.RecordNodeWorkerFrontDrain(ctx, f, fresh, 2, fresh.Deadline.Add(time.Second)))
	if err := restarted.RecordNodeWorkerFrontDrain(ctx, f, fresh, 0, fresh.Deadline.Add(time.Second)); err == nil {
		t.Fatal("rewrote the verified forced count")
	}
	mustNoErr(t, restarted.FinalizeNodeWorker(ctx, f))
	status, err = restarted.ReadNodeWorkerStatus(ctx, j.Recipient.Group, j.Digest)
	testkit.Requiref(t, !(err != nil || status.Phase != "archived" || status.FrontDrain == nil ||
		status.FrontDrain.Forced != 2 || !status.FrontDrain.ObservedAt.Equal(fresh.Deadline)), "drain evidence was lost or rewritten after archival: %+v, %v", status, err)
}
