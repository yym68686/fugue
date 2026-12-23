//go:build linux || darwin

package observability

import (
	"errors"
	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHybridIncumbentDrainsWithoutReadingOrAdvancingItsCheckpoint(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	api, predecessor, _, binding := cohortSeedFixture(t, now)
	journal := filepath.Join(predecessor.directory, "journal")
	const maxBytes = 8 << 20
	// Drain mode must reopen the existing journal; it cannot invent a replacement.
	mustNoErr(t, os.Mkdir(journal, 0700))
	prior := testkit.Must(openLogSpool(journal, maxBytes))(t)
	mustNoErr(t, errors.Join(prior.append([]byte("[]")), prior.close()))
	store := testkit.Must(newLogCheckpoint(api, "system", predecessor.name))(t)
	store.directory = predecessor.directory
	p := NewPipeline(Config{KubernetesLogOtherNodesViaAPI: true, KubernetesLogSpoolDrainOnly: true, KubernetesLogSpoolDirectory: journal, KubernetesLogSpoolMaxBytes: maxBytes}, nil)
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
	mustNoErr(t, parent.stageCohortSeed(ctx, b))
	seed, err := parent.readStagedCohortSeed(b)
	mustNoErr(t, err)
	empty := ""
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "handback-receiver", UID: "receiver-uid", ResourceVersion: "1"}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &empty}}}
	api := multiCohortLease{checkpointLeaseAPI: receiverAPI, parent: parentAPI, parentName: parent.name}
	receiver, err := newLogCheckpoint(api, "system", receiverAPI.lease.Name)
	mustNoErr(t, err)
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
		mustNoErr(t, step())
	}
	state, ok, err := receiver.acquire(ctx, now)
	testkit.Requiref(t, !(err != nil || !ok), "receiver not selected: %v", err)
	newKey := logCheckpointKey("new receiver source")
	state.Sources[newKey] = logCheckpointPosition{Time: now.Add(time.Second).UnixNano(), Visited: now.Unix()}
	mustNoErr(t, receiver.save(ctx, state, now, true))
	restarted, err := newLogCheckpoint(parentAPI, "system", parent.name)
	mustNoErr(t, err)
	restarted.directory = parent.directory
	parentState, ok, err := restarted.acquire(ctx, now)
	testkit.Requiref(t, !(err != nil || !ok), "incumbent not selected for other cohorts: %v", err)
	otherKey := logCheckpointKey("incumbent source")
	parentState.Sources[otherKey] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	mustNoErr(t, restarted.save(ctx, parentState, now, true))
	lastReceiver := receiverAPI.lease
	journal := privateLogSpoolDir(t)
	const budget = 1 << 20
	store, err := openLogSpool(journal, budget)
	mustNoErr(t, err)
	mustNoErr(t, store.append([]byte("[]")))
	mustNoErr(t, store.close())
	drainer, err := newLogCheckpoint(api, "system", receiver.name)
	mustNoErr(t, err)
	drainer.directory, drainer.nodeName, drainer.nodes, drainer.requireReceiver = receiver.directory, b.NodeName, nodes, true
	p := NewPipeline(Config{KubernetesLogSpoolDrainOnly: true, KubernetesLogSpoolDirectory: journal, KubernetesLogSpoolMaxBytes: budget}, nil)
	t.Cleanup(func() { _ = p.releaseLogSpool() })
	// No Pod client or filesystem reader is configured on this collector.
	// Any discovery/read instead of drain-only would fail this test.
	draining := &kubernetesLogCollector{pipeline: p, checkpoint: drainer, deliveries: &logDeliveryTracker{}}
	loaded := false
	if outcome, err := draining.collectCheckpointedCycle(ctx, &loaded); err != nil || outcome != "draining" || !loaded ||
		p.logSpoolPendingBatches.Load() != 1 || p.logSpool.Load() == nil {
		t.Fatalf("did not open only the authorized journal: %q, %v", outcome, err)
	}
	mustNoErr(t, draining.saveCheckpoint(ctx, true))
	testkit.Require(t, receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] == lastReceiver.Annotations[logCheckpointPointerAnnotation], "journal-only shutdown changed the data frontier")
	mustNoErr(t, p.releaseLogSpool())
	lastReceiver = receiverAPI.lease
	returning := handbackBinding(string(uid), lastReceiver.ResourceVersion, lastReceiver.Annotations[logCheckpointPointerAnnotation], b.NodeName, string(b.NodeUID))
	retire := func() error { return receiver.retireForHandback(ctx, &sourceView, nodes, returning, journal, budget) }
	rev := receiverAPI.revision
	if err := retire(); err == nil || receiverAPI.revision != rev {
		t.Fatal("retirement accepted a non-empty spool")
	}
	store, err = openLogSpool(journal, budget)
	mustNoErr(t, err)
	head, _, err := store.head()
	mustNoErr(t, err)
	mustNoErr(t, errors.Join(store.ack(head), store.close()))
	receiverAPI.updateErr = errors.New("retirement CAS interrupted")
	testkit.ErrIs(t, retire(), receiverAPI.updateErr, "did not report interrupted retirement")
	receiverAPI.updateErr = nil
	capsule, err := receiver.readStagedCohortSeed(returning)
	mustNoErr(t, err)
	restore := func() error { return parent.restoreHandback(ctx, &receiverView, nodes, returning, capsule) }
	testkit.Require(t, restore() != nil, "seed alone restored ownership before confirmed retirement")
	mustNoErr(t, retire())
	if _, acquired, err := receiver.acquire(ctx, now); acquired || !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("retired receiver could reacquire: %v", err)
	}
	testkit.Require(t, receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, b) != nil, "original grant accepted after receiver retirement")
	parentAPI.updateErr = errors.New("restore CAS interrupted")
	if err := restore(); !errors.Is(err, parentAPI.updateErr) || parentAPI.lease.Annotations[cohortLeaseKey(b.NodeName)] == "" {
		t.Fatalf("interrupted restore did not retain the exclusion: %v", err)
	}
	parentAPI.updateErr = nil
	mustNoErr(t, restore())
	got, err := parent.readCommittedCheckpoint(parentAPI.lease)
	testkit.Requiref(t, !(err != nil || len(got.Cohorts) != 0 || got.Sources[newKey].Time != state.Sources[newKey].Time || got.Sources[otherKey].Time != parentState.Sources[otherKey].Time), "handback did not preserve both frontiers: %v", err)
	parentRev, receiverRev := parentAPI.revision, receiverAPI.revision
	if err := errors.Join(retire(), restore()); err != nil || parentAPI.revision != parentRev || receiverAPI.revision != receiverRev {
		t.Fatalf("exact handback retry was not read-only: %v", err)
	}
}

func TestLogHandbackMergePreservesCompactedRecoveryFloor(t *testing.T) {
	contested, compacted, identical := logCheckpointKey("contested"), logCheckpointKey("compacted"), logCheckpointKey("identical")
	parent := logCheckpointState{Version: 2, Sources: map[string]logCheckpointPosition{contested: {Time: 50, Visited: 3, Complete: true}, compacted: {Time: 40, Visited: 3, Complete: true}, identical: {Time: 20, Visited: 3, Complete: true}}}
	final := logCheckpointState{Version: 2, Sources: map[string]logCheckpointPosition{contested: {Time: 30, Visited: 4, Complete: true}, identical: {Time: 20, Visited: 4, Complete: true}}, ReplayFloor: 10, ReplayFilter: make([]byte, logCheckpointFilterBytes)}
	logCheckpointMembership(final.ReplayFilter, compacted, true)
	got, err := mergeHandbackCheckpoint(parent, final)
	testkit.Requiref(t, !(err != nil || got.ReplayFloor != 10 || got.Sources[contested].Time != 30 || got.Sources[contested].Complete || got.Sources[compacted].Time != 10 || !got.Sources[compacted].Unproven || !got.Sources[identical].Complete || got.Sources[identical].Visited != 4 || parent.Sources[compacted].Time != 40), "handback lost a conservative frontier: %v", err)
}

func TestLogHandbackRequiresBothAcknowledgementsAtSameFrontier(t *testing.T) {
	key := logCheckpointKey("source")
	state := func(confirmed bool) logCheckpointState {
		return logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{
			key: {Time: 20, Visited: 4, Delivered: confirmed, Boundary: map[string]int{logCheckpointKey("seen"): 1}},
		}}
	}
	for _, left := range []bool{false, true} {
		for _, right := range []bool{false, true} {
			got, err := mergeHandbackCheckpoint(state(left), state(right))
			mustNoErr(t, err)
			pos := got.Sources[key]
			if pos.Delivered != (left && right) || len(pos.Boundary) != 1 || pos.Time != 20 {
				t.Fatalf("handback left=%v right=%v got %+v", left, right, pos)
			}
		}
	}
}
