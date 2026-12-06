//go:build linux || darwin

package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type multiCohortLease struct {
	*checkpointLeaseAPI
	parent     *checkpointLeaseAPI
	parentName string
}

func (m multiCohortLease) Get(ctx context.Context, name string, opts metav1.GetOptions) (*coordinationv1.Lease, error) {
	if name == m.parentName {
		return m.parent.Get(ctx, name, opts)
	}
	return m.checkpointLeaseAPI.Get(ctx, name, opts)
}

func TestScopedLogCohortOnlyWithdrawsNamedNamespacesOnItsNode(t *testing.T) {
	for _, invalid := range []string{",fg-a", "fg-a,", "fg-b,fg-a", "fg-a,fg-a", "fg-", "fg-a,*", "fg-a, FG-b"} {
		if validLogCohortScope(invalid) {
			t.Fatalf("accepted invalid scope %q", invalid)
		}
	}
	local, newNamespace, remote := runningLogPod("local"), runningLogPod("newns"), runningLogPod("remote")
	local.Namespace, local.Spec.NodeName = "fg-a", "node"
	newNamespace.Namespace, newNamespace.Spec.NodeName = "fg-a-new", "node"
	remote.Namespace, remote.Spec.NodeName = "fg-a", "another-node"
	c, _ := coverageCollector(t, Config{KubernetesLogOtherNodesViaAPI: true, KubernetesLogNamespacePrefixes: []string{"fg-"}},
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/pods" {
				t.Errorf("unexpected discovery path: %s", r.URL.Path)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{local, newNamespace, remote}})
		})
	cohort := logCheckpointCohort{NodeName: "node", NodeUID: "node-uid", PredecessorName: "before", PredecessorUID: "pre-uid",
		ReceiverName: "receiver", ReceiverUID: "receiver-uid", Seed: strings.Repeat("a", 64), Scope: "fg-a,fg-b"}
	c.cohorts = map[string]logCheckpointCohort{"node": cohort}
	targets, inv, ok := c.kubernetesLogTargets(t.Context(), "")
	if !ok || inv.matchedPods != 2 || len(targets) != 2 || targets[0].pod.Name != "newns" || targets[1].pod.Name != "remote" {
		t.Fatalf("scoped delegation lost unrelated coverage or selected both sides: targets=%d inventory=%+v complete=%t", len(targets), inv, ok)
	}
	checkpoint := logCheckpointState{Version: 2, Sources: map[string]logCheckpointPosition{}, Cohorts: c.cohorts}
	if checkpoint.validCohortFormat() {
		t.Fatal("scoped ownership was hidden in a v2 checkpoint")
	}
	checkpoint.Version = 3
	if !checkpoint.validCohortFormat() || checkpoint.canAddCohort(logCheckpointCohort{}) {
		t.Fatal("scoped ownership allowed a downgrade to whole-node exclusions")
	}
}

func TestCohortActivationFencesBeforeGrantAndResumesPartialCommit(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ctx := t.Context()
	parent, predecessor, oldState, binding := cohortSeedFixture(t, now)
	const uid types.UID = "cohort-receiver-uid"
	empty := ""
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-receiver", UID: uid, ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}}
	api := multiCohortLease{checkpointLeaseAPI: receiverAPI, parent: parent, parentName: predecessor.name}
	receiver, err := newLogCheckpoint(api, "system", receiverAPI.lease.Name)
	if err != nil {
		t.Fatal(err)
	}
	receiver.directory, receiver.nodeName = t.TempDir(), binding.NodeName
	receiver.requireReceiver = true
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: binding.NodeName, UID: binding.NodeUID}}
	nodes := seedNodeLookup(func() *corev1.Node { return node.DeepCopy() })
	receiver.nodes = nodes
	if err := predecessor.stageCohortSeed(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := receiver.prepareCohortReceiver(ctx, predecessor, nodes, uid, binding); err != nil {
		t.Fatal(err)
	}
	activate := func() error { return receiver.activateCohort(ctx, predecessor, nodes, uid, binding) }
	parent.updateErr = errors.New("predecessor CAS unavailable")
	if err := activate(); !errors.Is(err, parent.updateErr) {
		t.Fatalf("unexpected predecessor CAS result: %v", err)
	}
	if !binding.matchesReleasedLease(parent.lease) || receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] != "" {
		t.Fatal("failed predecessor CAS changed ownership")
	}
	parent.updateErr = nil
	receiverAPI.updateErr = errors.New("receiver CAS unavailable")
	if err := activate(); !errors.Is(err, receiverAPI.updateErr) {
		t.Fatalf("unexpected receiver CAS result: %v", err)
	}
	if parent.lease.Annotations[cohortLeaseKey(binding.NodeName)] == "" ||
		receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] != "" {
		t.Fatal("partial commit did not fence predecessor while keeping receiver inactive")
	}
	if _, allowed, err := receiver.acquire(ctx, now); err != nil || allowed {
		t.Fatalf("only prepared receiver may not collect: allowed=%t err=%v", allowed, err)
	}
	if err := predecessor.restoreToLease(ctx, now); err == nil {
		t.Fatal("legacy restoration bypassed the cohort fence")
	}
	parentRaw, err := predecessor.readDiskCheckpoint(parent.lease.Annotations[logCheckpointPointerAnnotation])
	if err != nil || !strings.HasPrefix(string(parentRaw), `{"v":2,`) {
		t.Fatalf("predecessor can be read by a version-1 collector: %v", err)
	}
	// A newly started predecessor can already resume unrelated cohorts.
	p := checkpointStore(t, parent)
	p.directory = predecessor.directory
	got, allowed, err := p.acquire(ctx, now)
	if err != nil || !allowed || got.Cohorts[binding.NodeName].ReceiverUID != uid {
		t.Fatalf("predecessor cannot resume its remaining selection: %+v allowed=%t err=%v", got.Cohorts, allowed, err)
	}
	if err := p.save(ctx, oldState, now, false); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("a regular save can remove the exclusion: %v", err)
	}
	receiverAPI.updateErr = nil
	if err := activate(); err != nil {
		t.Fatalf("activation cannot resume while unrelated collection is healthy: %v", err)
	}
	rv := receiverAPI.lease.ResourceVersion
	if err := activate(); err != nil || rv != receiverAPI.lease.ResourceVersion {
		t.Fatalf("activation cannot read back a committed result: %v", err)
	}
	receiver.nodeName = "different-node"
	if _, allowed, err := receiver.acquire(ctx, now); err == nil || allowed {
		t.Fatal("receiver acquired with a broad or wrong node selection")
	}
	receiver.nodeName = binding.NodeName
	node.UID = "replacement-node"
	if _, allowed, err := receiver.acquire(ctx, now); err == nil || allowed {
		t.Fatal("receiver acquired with a replacement node")
	}
	node.UID = binding.NodeUID
	received, allowed, err := receiver.acquire(ctx, now)
	if err != nil || !allowed || !reflect.DeepEqual(received.Sources, oldState.Sources) ||
		received.ReplayFloor != oldState.ReplayFloor || !reflect.DeepEqual(received.ReplayFilter, oldState.ReplayFilter) {
		t.Fatalf("activated receiver changed its exact or compacted progress: allowed=%t err=%v", allowed, err)
	}
	if err := p.save(ctx, got, now, true); err != nil {
		t.Fatal(err)
	}
	if err := receiver.save(ctx, received, now, true); err != nil {
		t.Fatal(err)
	}
	if err := receiver.cancelPreparedCohort(ctx, predecessor, uid, binding); err == nil || parent.lease.Annotations[cohortLeaseKey(binding.NodeName)] == "" {
		t.Fatal("ungranted cancellation reinstated a node after active collection")
	}
	delete(parent.lease.Annotations, cohortLeaseKey(binding.NodeName))
	if err := receiver.save(ctx, received, now, false); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("would start a read after losing predecessor authority: %v", err)
	}
}

func TestDedicatedLogCollectorCannotAcquireIncumbentCheckpoint(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	parent, predecessor, state, _ := cohortSeedFixture(t, now)
	candidate := checkpointStore(t, parent)
	candidate.directory, candidate.requireReceiver = predecessor.directory, true
	rev := parent.revision
	if _, allowed, err := candidate.acquire(ctx, now); allowed || !errors.Is(err, errLogCheckpointOwnership) || parent.revision != rev {
		t.Fatalf("node collector took over legacy incumbent checkpoint: %v", err)
	}
	state.Version = 2
	next, err := predecessor.stageCheckpointState(parent.lease, predecessor.lease.Annotations[logCheckpointPointerAnnotation], state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parent.Update(ctx, next, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	rev = parent.revision
	if _, allowed, err := candidate.acquire(ctx, now); allowed || !errors.Is(err, errLogCheckpointOwnership) || parent.revision != rev {
		t.Fatalf("node collector took over v2 predecessor checkpoint: %v", err)
	}
}

func TestCohortCancelFencesAnUngrantedReceiverBeforeReinstatingParent(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ctx := t.Context()
	parent, predecessor, original, binding := cohortSeedFixture(t, now)
	const uid types.UID = "reserved-receiver-uid"
	empty := ""
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-receiver", UID: uid, ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}}
	receiver, err := newLogCheckpoint(receiverAPI, "system", receiverAPI.lease.Name)
	if err != nil {
		t.Fatal(err)
	}
	receiver.directory = t.TempDir()
	nodes := seedNodeLookup(func() *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: binding.NodeName, UID: binding.NodeUID}}
	})
	if err := predecessor.stageCohortSeed(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := receiver.prepareCohortReceiver(ctx, predecessor, nodes, uid, binding); err != nil {
		t.Fatal(err)
	}
	activate := func() error { return receiver.activateCohort(ctx, predecessor, nodes, uid, binding) }
	cancel := func() error { return receiver.cancelPreparedCohort(ctx, predecessor, uid, binding) }
	receiverAPI.updateErr = errors.New("receiver initially unavailable")
	if err := activate(); !errors.Is(err, receiverAPI.updateErr) {
		t.Fatalf("failed to exercise partial activation: %v", err)
	}
	receiverAPI.updateErr = nil
	parent.updateErr = errors.New("parent initially unavailable")
	if err := cancel(); !errors.Is(err, parent.updateErr) {
		t.Fatalf("failed to exercise partial cancellation: %v", err)
	}
	if receiverAPI.lease.Annotations[logCheckpointCohortCancelled] == "" || parent.lease.Annotations[cohortLeaseKey(binding.NodeName)] == "" {
		t.Fatal("failed cancellation did not persist its fail-closed boundary")
	}
	if _, err := receiver.readDiskCheckpoint(receiverAPI.lease.Annotations[logCheckpointSeedPointerAnnotation]); err == nil ||
		receiverAPI.lease.Annotations[logCheckpointSeedOriginAnnotation] != "" {
		t.Fatal("a release without knowledge of the cancellation marker can still consume the seed")
	}
	if err := activate(); err == nil {
		t.Fatal("exact activation can re-enable a cancelled receiver")
	}
	parent.updateErr = nil
	if err := cancel(); err != nil {
		t.Fatalf("cannot resume cancellation: %v", err)
	}
	after := parent.lease.ResourceVersion
	if err := cancel(); err != nil || after != parent.lease.ResourceVersion {
		t.Fatalf("already cancelled is not a stable outcome: %v", err)
	}
	p := checkpointStore(t, parent)
	p.directory = predecessor.directory
	state, allowed, err := p.acquire(ctx, now)
	if err != nil || !allowed || len(state.Cohorts) != 0 || state.Version != 2 ||
		!reflect.DeepEqual(state.Sources, original.Sources) || state.ReplayFloor != original.ReplayFloor ||
		!reflect.DeepEqual(state.ReplayFilter, original.ReplayFilter) {
		t.Fatalf("predecessor did not recover its durable progress: allowed=%t err=%v", allowed, err)
	}
}

func TestRemoteCohortRequiresPreparedReceiptAndExclusiveWithdrawal(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	parentAPI, predecessor, original, b := cohortSeedFixture(t, now)
	seed, err := predecessor.makeCohortSeed(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if err := predecessor.stageCohortSeed(ctx, b); err != nil {
		t.Fatal(err)
	}
	empty := ""
	const uid types.UID = "remote-cohort-receiver-uid"
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "remote-receiver", UID: uid, ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}}
	api := multiCohortLease{checkpointLeaseAPI: receiverAPI, parent: parentAPI, parentName: predecessor.name}
	receiver, err := newLogCheckpoint(api, "system", receiverAPI.lease.Name)
	if err != nil {
		t.Fatal(err)
	}
	receiver.directory, receiver.nodeName = t.TempDir(), b.NodeName
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: b.NodeName, UID: b.NodeUID}}
	nodes := seedNodeLookup(func() *corev1.Node { return node.DeepCopy() })
	receiver.nodes = nodes
	sourceView, receiverView := *predecessor, *receiver
	sourceView.directory, receiverView.directory = "", ""
	withdraw := func() error { return predecessor.withdrawRemoteCohort(ctx, &receiverView, nodes, uid, b) }
	grant := func() error { return receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, b) }
	if err := withdraw(); err == nil || !b.matchesReleasedLease(parentAPI.lease) {
		t.Fatal("withdrew without a durable receiver reservation")
	}
	if err := receiver.prepareImportedCohort(ctx, &sourceView, nodes, uid, b, seed); err != nil {
		t.Fatal(err)
	}
	if err := grant(); err == nil || receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] != "" {
		t.Fatal("granted before withdrawal")
	}
	prepared := receiverAPI.lease.Annotations[logCheckpointSeedPointerAnnotation]
	receiverAPI.lease.Annotations[logCheckpointSeedPointerAnnotation] = "b:" + prepared[2:]
	if err := withdraw(); err == nil || !b.matchesReleasedLease(parentAPI.lease) {
		t.Fatal("withdrew on a mismatched receipt")
	}
	receiverAPI.lease.Annotations[logCheckpointSeedPointerAnnotation] = prepared
	if err := withdraw(); err != nil {
		t.Fatal(err)
	}
	if _, acquired, err := receiver.acquire(ctx, now); err != nil || acquired {
		t.Fatal("withdrawal independently enabled receiver")
	}
	node.UID = "replacement"
	if err := grant(); err == nil || receiverAPI.lease.Annotations[logCheckpointPointerAnnotation] != "" {
		t.Fatal("granted to a replaced node")
	}
	node.UID = b.NodeUID
	receiverAPI.updateErr = errors.New("receiver CAS interrupted")
	if err := grant(); !errors.Is(err, receiverAPI.updateErr) {
		t.Fatalf("did not report the interrupted grant: %v", err)
	}
	receiverAPI.updateErr = nil
	if err := grant(); err != nil {
		t.Fatal(err)
	}
	sourceRev, receiverRev := parentAPI.revision, receiverAPI.revision
	if err := withdraw(); err != nil || parentAPI.revision != sourceRev {
		t.Fatalf("withdraw retry was not an exact readback: %v", err)
	}
	if err := grant(); err != nil || receiverAPI.revision != receiverRev {
		t.Fatalf("grant retry was not an exact readback: %v", err)
	}
	got, allowed, err := receiver.acquire(ctx, now)
	if err != nil || !allowed || !reflect.DeepEqual(got.Sources, original.Sources) || got.ReplayFloor != original.ReplayFloor ||
		!reflect.DeepEqual(got.ReplayFilter, original.ReplayFilter) {
		t.Fatalf("remote grant changed or failed to authorize the saved progress: %t, %v", allowed, err)
	}
	got.Sources[logCheckpointKey("new-source")] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := receiver.save(ctx, got, now, true); err != nil {
		t.Fatal(err)
	}
	if err := grant(); err != nil {
		t.Fatalf("grant readback failed after receiver replaced the seed slot: %v", err)
	}
	other := b
	other.ResourceVersion += "-stale"
	if err := receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, other); err == nil {
		t.Fatal("accepted a different binding as a readback of the active grant")
	}
	if err := receiverView.cancelCohort(ctx, predecessor, uid, b, true); err == nil {
		t.Fatal("cancel accepted after a receiver acquired and advanced its cursor")
	}
}

func TestRemoteCohortCancellationRecoversAfterSourceCASWithoutReceiverDisk(t *testing.T) {
	ctx, now := t.Context(), time.Now().UTC()
	parentAPI, source, original, b := cohortSeedFixture(t, now)
	seed, err := source.makeCohortSeed(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.stageCohortSeed(ctx, b); err != nil {
		t.Fatal(err)
	}
	empty := ""
	const uid types.UID = "remote-cancellation-uid"
	receiverAPI := &checkpointLeaseAPI{revision: 1, lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "remote-cancel", UID: uid, ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}}
	receiver, err := newLogCheckpoint(receiverAPI, "system", receiverAPI.lease.Name)
	if err != nil {
		t.Fatal(err)
	}
	receiver.directory = t.TempDir()
	nodes := seedNodeLookup(func() *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: b.NodeName, UID: b.NodeUID}}
	})
	sourceView, receiverView := *source, *receiver
	sourceView.directory, receiverView.directory = "", ""
	if err := receiver.prepareImportedCohort(ctx, &sourceView, nodes, uid, b, seed); err != nil {
		t.Fatal(err)
	}
	if err := source.withdrawRemoteCohort(ctx, &receiverView, nodes, uid, b); err != nil {
		t.Fatal(err)
	}
	cancel := func() error { return receiverView.cancelCohort(ctx, source, uid, b, true) }
	parentAPI.updateErr = errors.New("source CAS interrupted")
	if err := cancel(); !errors.Is(err, parentAPI.updateErr) {
		t.Fatalf("did not report partial cancellation: %v", err)
	}
	if receiverAPI.lease.Annotations[logCheckpointCohortCancelled] == "" ||
		parentAPI.lease.Annotations[cohortLeaseKey(b.NodeName)] == "" {
		t.Fatal("partial cancellation did not fence receiver before restoring source")
	}
	if err := receiver.grantRemoteCohort(ctx, &sourceView, nodes, uid, b); err == nil {
		t.Fatal("cancelled receiver could still race a grant")
	}
	parentAPI.updateErr = nil
	if err := cancel(); err != nil {
		t.Fatal(err)
	}
	restored, err := source.readCommittedCheckpoint(parentAPI.lease)
	if err != nil || len(restored.Cohorts) != 0 || !reflect.DeepEqual(restored.Sources, original.Sources) ||
		restored.ReplayFloor != original.ReplayFloor || !reflect.DeepEqual(restored.ReplayFilter, original.ReplayFilter) {
		t.Fatalf("cancellation did not restore exact incumbent progress: %v", err)
	}
	parentRev, receiverRev := parentAPI.revision, receiverAPI.revision
	if err := cancel(); err != nil || parentAPI.revision != parentRev || receiverAPI.revision != receiverRev {
		t.Fatalf("cancel retry was not a readback: %v", err)
	}
}

func TestCohortCheckpointCannotHideAuthorityInLegacyFormat(t *testing.T) {
	c := logCheckpointCohort{
		NodeName: "node", NodeUID: "node-uid", PredecessorName: "parent", PredecessorUID: "parent-uid",
		ReceiverName: "receiver", ReceiverUID: "receiver-uid", Seed: checkpointPayloadDigest([]byte("seed")),
	}
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}, Cohorts: map[string]logCheckpointCohort{"node": c}}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeLogCheckpoint(string(raw)); err == nil {
		t.Fatal("accepted a legacy checkpoint with a cohort authority")
	}
	state.Version = 2
	state.Receiver = &c
	raw, err = json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeLogCheckpoint(string(raw)); err == nil {
		t.Fatal("accepted a receiver that could also act as an incumbent")
	}
}

func TestDelegatedNodeDoesNotEnterPredecessorLogInventory(t *testing.T) {
	delegated := runningLogPod("delegated")
	delegated.Spec.NodeName = "delegated-node"
	delegated.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{}
	remaining := runningLogPod("remaining")
	c, _ := coverageCollector(t, Config{Enabled: true}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/pods" {
			t.Errorf("inventory unexpectedly read log data: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{delegated, remaining}})
	})
	c.cohorts = map[string]logCheckpointCohort{delegated.Spec.NodeName: {NodeName: delegated.Spec.NodeName}}
	targets, inventory, complete := c.kubernetesLogTargets(t.Context(), "")
	if !complete || inventory.matchedPods != 1 || len(targets) != 1 || targets[0].pod.Name != remaining.Name {
		t.Fatalf("predecessor selected a delegated current or previous stream: count=%d complete=%t", len(targets), complete)
	}
}
