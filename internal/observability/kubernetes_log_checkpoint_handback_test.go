//go:build linux || darwin

package observability

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestHybridIncumbentDrainsWithoutReadingOrAdvancingItsCheckpoint(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	api, predecessor, _, binding := cohortSeedFixture(t, now)
	journal := filepath.Join(predecessor.directory, "journal")
	const maxBytes = 8 << 20
	// Drain mode must reopen the existing journal; it cannot invent a replacement.
	if err := os.Mkdir(journal, 0700); err != nil {
		t.Fatal(err)
	}
	prior, err := openLogSpool(journal, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(prior.append([]byte("[]")), prior.close()); err != nil {
		t.Fatal(err)
	}
	store, err := newLogCheckpoint(api, "system", predecessor.name)
	if err != nil {
		t.Fatal(err)
	}
	store.directory = predecessor.directory
	p := NewPipeline(Config{
		KubernetesLogOtherNodesViaAPI: true, KubernetesLogSpoolDrainOnly: true,
		KubernetesLogSpoolDirectory: journal, KubernetesLogSpoolMaxBytes: maxBytes,
	}, nil)
	p.kubernetesLogDiscoveryComplete.Store(1)
	t.Cleanup(func() { _ = p.releaseLogSpool() })
	c := &kubernetesLogCollector{pipeline: p, checkpoint: store, deliveries: &logDeliveryTracker{}}
	var loaded bool
	if outcome, err := c.collectCheckpointedCycle(ctx, &loaded); err != nil || outcome != "draining" ||
		!loaded || c.podInventory != nil || p.kubernetesLogDiscoveryComplete.Load() != 0 ||
		p.logSpoolPendingBatches.Load() != 1 || api.lease.Annotations[logCheckpointPointerAnnotation] != binding.Pointer {
		t.Fatalf("hybrid drain must preserve committed progress and existing journal: outcome=%s error=%v", outcome, err)
	}
}

func TestLogHandbackFencesReceiverBeforeRestoringSelection(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	parentAPI, parent, _, b := cohortSeedFixture(t, now)
	if err := parent.stageCohortSeed(ctx, b); err != nil {
		t.Fatal(err)
	}
	seed, err := parent.readStagedCohortSeed(b)
	if err != nil {
		t.Fatal(err)
	}
	empty := ""
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "handback-receiver", UID: "receiver-uid", ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}}
	api := multiCohortLease{checkpointLeaseAPI: receiverAPI, parent: parentAPI, parentName: parent.name}
	receiver, err := newLogCheckpoint(api, "system", receiverAPI.lease.Name)
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: b.NodeName, UID: b.NodeUID}}
	nodes := seedNodeLookup(func() *corev1.Node { return node.DeepCopy() })
	receiver.directory, receiver.nodeName, receiver.nodes, receiver.requireReceiver = t.TempDir(), b.NodeName, nodes, true
	sourceView, receiverView := *parent, *receiver
	sourceView.directory, receiverView.directory = "", ""
	uid := receiverAPI.lease.UID
	for _, step := range []func() error{
		func() error { return receiver.prepareImportedCohort(ctx, &sourceView, nodes, uid, b, seed) },
		func() error { return parent.withdrawRemoteCohort(ctx, &receiverView, nodes, uid, b) },
		func() error { return receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, b) },
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	state, ok, err := receiver.acquire(ctx, now)
	if err != nil || !ok {
		t.Fatalf("receiver not selected: %v", err)
	}
	newKey := logCheckpointKey("new receiver source")
	state.Sources[newKey] = logCheckpointPosition{Time: now.Add(time.Second).UnixNano(), Visited: now.Unix()}
	if err := receiver.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	restarted, err := newLogCheckpoint(parentAPI, "system", parent.name)
	if err != nil {
		t.Fatal(err)
	}
	restarted.directory = parent.directory
	parentState, ok, err := restarted.acquire(ctx, now)
	if err != nil || !ok {
		t.Fatalf("incumbent not selected for other cohorts: %v", err)
	}
	otherKey := logCheckpointKey("incumbent source")
	parentState.Sources[otherKey] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := restarted.save(ctx, parentState, now, true); err != nil {
		t.Fatal(err)
	}
	lastReceiver := receiverAPI.lease
	journal := privateLogSpoolDir(t)
	const budget = 1 << 20
	store, err := openLogSpool(journal, budget)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.append([]byte("[]")); err != nil {
		t.Fatal(err)
	}
	if err := store.close(); err != nil {
		t.Fatal(err)
	}
	drainer, err := newLogCheckpoint(api, "system", receiver.name)
	if err != nil {
		t.Fatal(err)
	}
	drainer.directory, drainer.nodeName, drainer.nodes, drainer.requireReceiver = receiver.directory, b.NodeName, nodes, true
	p := NewPipeline(Config{
		KubernetesLogSpoolDrainOnly: true, KubernetesLogSpoolDirectory: journal, KubernetesLogSpoolMaxBytes: budget,
	}, nil)
	t.Cleanup(func() { _ = p.releaseLogSpool() })
	// No Pod client or filesystem reader is configured on this collector.
	// Any discovery/read instead of drain-only would fail this test.
	draining := &kubernetesLogCollector{pipeline: p, checkpoint: drainer, deliveries: &logDeliveryTracker{}}
	loaded := false
	if outcome, err := draining.collectCheckpointedCycle(ctx, &loaded); err != nil || outcome != "draining" || !loaded ||
		p.logSpoolPendingBatches.Load() != 1 || p.logSpool.Load() == nil {
		t.Fatalf("did not open only the authorized journal: %q, %v", outcome, err)
	}
	if err := draining.saveCheckpoint(ctx, true); err != nil {
		t.Fatal(err)
	}
	if receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] != lastReceiver.Annotations[logCheckpointPointerAnnotation] {
		t.Fatal("journal-only shutdown changed the data frontier")
	}
	if err := p.releaseLogSpool(); err != nil {
		t.Fatal(err)
	}
	lastReceiver = receiverAPI.lease
	returning := handbackBinding(string(uid), lastReceiver.ResourceVersion, lastReceiver.Annotations[logCheckpointPointerAnnotation], b.NodeName, string(b.NodeUID))
	retire := func() error { return receiver.retireForHandback(ctx, &sourceView, nodes, returning, journal, budget) }
	rev := receiverAPI.revision
	if err := retire(); err == nil || receiverAPI.revision != rev {
		t.Fatal("retirement accepted a non-empty spool")
	}
	store, err = openLogSpool(journal, budget)
	if err != nil {
		t.Fatal(err)
	}
	head, _, err := store.head()
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(store.ack(head), store.close()); err != nil {
		t.Fatal(err)
	}
	receiverAPI.updateErr = errors.New("retirement CAS interrupted")
	if err := retire(); !errors.Is(err, receiverAPI.updateErr) {
		t.Fatalf("did not report interrupted retirement: %v", err)
	}
	receiverAPI.updateErr = nil
	capsule, err := receiver.readStagedCohortSeed(returning)
	if err != nil {
		t.Fatal(err)
	}
	restore := func() error { return parent.restoreHandback(ctx, &receiverView, nodes, returning, capsule) }
	if err := restore(); err == nil {
		t.Fatal("seed alone restored ownership before confirmed retirement")
	}
	if err := retire(); err != nil {
		t.Fatal(err)
	}
	if _, acquired, err := receiver.acquire(ctx, now); acquired || !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("retired receiver could reacquire: %v", err)
	}
	if err := receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, b); err == nil {
		t.Fatal("original grant accepted after receiver retirement")
	}
	parentAPI.updateErr = errors.New("restore CAS interrupted")
	if err := restore(); !errors.Is(err, parentAPI.updateErr) || parentAPI.lease.Annotations[cohortLeaseKey(b.NodeName)] == "" {
		t.Fatalf("interrupted restore did not retain the exclusion: %v", err)
	}
	parentAPI.updateErr = nil
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	got, err := parent.readCommittedCheckpoint(parentAPI.lease)
	if err != nil || len(got.Cohorts) != 0 || got.Sources[newKey].Time != state.Sources[newKey].Time ||
		got.Sources[otherKey].Time != parentState.Sources[otherKey].Time {
		t.Fatalf("handback did not preserve both frontiers: %v", err)
	}
	parentRev, receiverRev := parentAPI.revision, receiverAPI.revision
	if err := errors.Join(retire(), restore()); err != nil || parentAPI.revision != parentRev || receiverAPI.revision != receiverRev {
		t.Fatalf("exact handback retry was not read-only: %v", err)
	}
}

func TestLogHandbackMergePreservesCompactedRecoveryFloor(t *testing.T) {
	contested, compacted, identical := logCheckpointKey("contested"), logCheckpointKey("compacted"), logCheckpointKey("identical")
	parent := logCheckpointState{Version: 2, Sources: map[string]logCheckpointPosition{
		contested: {Time: 50, Visited: 3, Complete: true},
		compacted: {Time: 40, Visited: 3, Complete: true},
		identical: {Time: 20, Visited: 3, Complete: true},
	}}
	final := logCheckpointState{Version: 2, Sources: map[string]logCheckpointPosition{
		contested: {Time: 30, Visited: 4, Complete: true},
		identical: {Time: 20, Visited: 4, Complete: true},
	}, ReplayFloor: 10, ReplayFilter: make([]byte, logCheckpointFilterBytes)}
	logCheckpointMembership(final.ReplayFilter, compacted, true)
	got, err := mergeHandbackCheckpoint(parent, final)
	if err != nil || got.ReplayFloor != 10 || got.Sources[contested].Time != 30 || got.Sources[contested].Complete ||
		got.Sources[compacted].Time != 10 || !got.Sources[compacted].Unproven ||
		!got.Sources[identical].Complete || got.Sources[identical].Visited != 4 ||
		parent.Sources[compacted].Time != 40 {
		t.Fatalf("handback lost a conservative frontier: %v", err)
	}
}
