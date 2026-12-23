package observability

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const logCheckpointHandbackBinding = "fugue.pro/log-handback-binding"

// RetireKubernetesLogCheckpointReceiver stages the final receiver frontier
// on its private volume and irrevocably closes its Lease. This command does
// not re-enable the predecessor. Run it on the receiver's original volume
// and with its original spool configuration, after orderly shutdown.
func RetireKubernetesLogCheckpointReceiver(ctx context.Context, cfg Config, predecessorName, receiverUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	r := cfg.LogCheckpointDirectory
	if r == "" || cfg.KubernetesLogSpoolDirectory == "" ||
		filepath.Dir(cfg.KubernetesLogSpoolDirectory) != r {
		return errors.New("log handback requires the original receiver directory and journal")
	}
	parent, receiver, core, err := openKubernetesLogCohort(cfg.LogCheckpointNamespace, predecessorName, "", cfg.LogCheckpointName, r)
	if err != nil {
		return err
	}
	b := handbackBinding(receiverUID, revision, pointer, nodeName, nodeUID)
	if err := b.setScope(scope); err != nil {
		return err
	}
	return receiver.retireForHandback(ctx, parent, core.Nodes(), b, cfg.KubernetesLogSpoolDirectory, cfg.KubernetesLogSpoolMaxBytes)
}

// RestoreKubernetesLogCheckpointCohort imports the exact privately transferred
// final frontier. A failure after receiver retirement stays unselected until
// the same handback can be resumed. The input directory is not a volume alias.
func RestoreKubernetesLogCheckpointCohort(ctx context.Context, cfg Config, receiverName, seedDirectory, receiverUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	b := handbackBinding(receiverUID, revision, pointer, nodeName, nodeUID)
	if err := b.setScope(scope); err != nil {
		return err
	}
	if err := b.validate(); err != nil {
		return err
	}
	if cfg.LogCheckpointDirectory == "" || cfg.LogCheckpointDirectory == seedDirectory {
		return errors.New("log handback needs the predecessor volume and a separate private import directory")
	}
	if err := validateLogCheckpointDirectory(seedDirectory); err != nil {
		return err
	}
	root, err := os.OpenRoot(seedDirectory)
	if err != nil {
		return err
	}
	defer root.Close()
	seed, err := readPrivateCohortSeed(root, cohortSeedFilename(b))
	if err != nil {
		return err
	}
	parent, receiver, core, err := openKubernetesLogCohort(cfg.LogCheckpointNamespace, cfg.LogCheckpointName, cfg.LogCheckpointDirectory, receiverName, "")
	if err != nil {
		return err
	}
	return parent.restoreHandback(ctx, receiver, core.Nodes(), b, seed)
}

func handbackBinding(receiverUID, revision, pointer, nodeName, nodeUID string) logCheckpointSeedBinding {
	return logCheckpointSeedBinding{LeaseUID: types.UID(receiverUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
}

func handbackBindingMatches(c logCheckpointCohort, parent, receiver string, b logCheckpointSeedBinding) bool {
	return c.valid() && c.PredecessorName == parent && c.ReceiverName == receiver &&
		c.ReceiverUID == b.LeaseUID && c.NodeName == b.NodeName && c.NodeUID == b.NodeUID && c.Scope == b.Scope
}

func retiredForHandback(l *coordinationv1.Lease, c logCheckpointCohort, b logCheckpointSeedBinding) bool {
	return l != nil && l.UID == b.LeaseUID && l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == "" &&
		l.Annotations[logCheckpointPointerAnnotation] == b.Pointer &&
		l.Annotations[logCheckpointAnnotation] == "" &&
		l.Annotations[logCheckpointCohortAnnotation] == logCohortFormat(c.version()) &&
		l.Annotations[logCheckpointCohortCancelled] == c.authorityDigest() &&
		l.Annotations[logCheckpointHandbackBinding] == cohortSeedFilename(b)
}

func (r *logCheckpoint) retireForHandback(ctx context.Context, parent *logCheckpoint, nodes checkpointSeedNodeReader, b logCheckpointSeedBinding, spoolDirectory string, spoolBytes int64) error {
	if err := b.validate(); err != nil {
		return err
	}
	unlock, err := r.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	live, err := r.client.Get(ctx, r.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if live == nil || live.UID != b.LeaseUID || live.Annotations[logCheckpointPointerAnnotation] != b.Pointer {
		return errors.New("log handback no longer identifies the committed receiver checkpoint")
	}
	raw, err := r.readDiskCheckpoint(b.Pointer)
	if err != nil {
		return err
	}
	state, err := decodeLogCheckpoint(string(raw))
	if err != nil || state.Receiver == nil || !handbackBindingMatches(*state.Receiver, parent.name, r.name, b) {
		return errors.New("log handback does not match the receiver authority")
	}
	c := *state.Receiver
	if retiredForHandback(live, c, b) {
		existing, err := r.readStagedCohortSeed(b)
		if err != nil {
			return err
		}
		expected, err := encodeCohortSeed(b, raw)
		if err != nil || !bytes.Equal(existing, expected) {
			return errors.New("retired receiver has no exact handback seed")
		}
		return nil
	}
	matches := func(l *coordinationv1.Lease) bool {
		return b.matchesReleasedLease(l) && l.Annotations[logCheckpointCohortAnnotation] == logCohortFormat(c.version()) &&
			l.Annotations[logCheckpointHandbackBinding] == "" && l.Annotations[logCheckpointCohortCancelled] == ""
	}
	if !matches(live) {
		return errors.New("log handback requires the exact explicitly released receiver")
	}
	// The journal lock also rules out a still-running spool drainer. Never
	// consider a missing, unreadable or nonempty journal to be delivered.
	spool, err := openLogSpool(spoolDirectory, spoolBytes)
	if err != nil {
		return err
	}
	defer spool.close()
	if len(spool.batch) != 0 {
		return errors.New("log handback is blocked by unconfirmed receiver journal batches")
	}
	if err := remoteCohortNode(ctx, nodes, b); err != nil {
		return err
	}
	incumbent, err := parent.client.Get(ctx, parent.name, metav1.GetOptions{})
	if err != nil || !remoteCohortParentExcludes(incumbent, c) {
		return errors.New("log handback receiver lacks a matching predecessor exclusion")
	}
	seed, err := encodeCohortSeed(b, raw)
	if err != nil {
		return err
	}
	if err := r.persistCohortSeedLocked(ctx, b, seed, matches); err != nil {
		return err
	}
	next := live.DeepCopy()
	// Every v2 reader already rejects the cancellation marker before
	// considering the pointer. Keeping the pointer lets operators retry the
	// exact transfer after a lost response without discarding the old bytes.
	next.Annotations[logCheckpointCohortCancelled] = c.authorityDigest()
	next.Annotations[logCheckpointHandbackBinding] = cohortSeedFilename(b)
	updated, err := r.client.Update(ctx, next, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if !retiredForHandback(updated, c, b) {
		return errors.New("log handback retirement has no matching readback")
	}
	return nil
}

func (p *logCheckpoint) restoreHandback(ctx context.Context, r *logCheckpoint, nodes checkpointSeedNodeReader, b logCheckpointSeedBinding, seed []byte) error {
	final, err := decodeCohortSeed(seed, b)
	if err != nil || final.Receiver == nil || !handbackBindingMatches(*final.Receiver, p.name, r.name, b) {
		return errors.New("log handback seed does not match the retired receiver")
	}
	c := *final.Receiver
	unlock, err := p.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	receiver, err := r.client.Get(ctx, r.name, metav1.GetOptions{})
	if err != nil || !retiredForHandback(receiver, c, b) {
		return errors.New("log handback requires the committed receiver retirement")
	}
	live, err := p.client.Get(ctx, p.name, metav1.GetOptions{})
	if err != nil || live == nil || live.UID != c.PredecessorUID {
		return errors.New("log handback predecessor Lease no longer matches")
	}
	state, err := p.readCommittedCheckpoint(live)
	if err != nil {
		return err
	}
	if err := p.verifyCohortCheckpoint(ctx, live, state); err != nil || state.Receiver != nil {
		return errors.New("cannot verify log handback predecessor authority")
	}
	key := cohortLeaseKey(c.NodeName)
	receipt := key + "-ret"
	if state.Cohorts[c.NodeName] == (logCheckpointCohort{}) && live.Annotations[key] == "" &&
		live.Annotations[receipt] == cohortSeedFilename(b) {
		return nil
	}
	if !remoteCohortParentExcludes(live, c) || state.Cohorts[c.NodeName] != c ||
		live.Spec.HolderIdentity == nil || *live.Spec.HolderIdentity != "" {
		return errors.New("log handback needs the explicitly released predecessor with the exact exclusion")
	}
	if err := remoteCohortNode(ctx, nodes, b); err != nil {
		return err
	}
	state.Cohorts = maps.Clone(state.Cohorts)
	delete(state.Cohorts, c.NodeName)
	state, err = mergeHandbackCheckpoint(state, final)
	if err != nil {
		return err
	}
	next, err := p.stageCheckpointState(live, live.Annotations[logCheckpointPointerAnnotation], state)
	if err != nil {
		return err
	}
	delete(next.Annotations, key)
	next.Annotations[receipt] = cohortSeedFilename(b)
	updated, err := p.client.Update(ctx, next, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if updated == nil || updated.UID != c.PredecessorUID || updated.Annotations[key] != "" ||
		updated.Annotations[receipt] != cohortSeedFilename(b) ||
		updated.Annotations[logCheckpointPointerAnnotation] != next.Annotations[logCheckpointPointerAnnotation] {
		return errors.New("log handback predecessor commit has no matching readback")
	}
	return nil
}

// The original seed is cluster-wide, and hashes do not attribute deleted
// containers to a node. An exact cursor on either side can therefore be
// stale. Merge in linear time and retain the earlier inclusive lower bound
// when they disagree; reset ambiguous boundary witnesses so their replay or
// retention gap is visible. Compaction keeps the merged frontier bounded.
func mergeHandbackCheckpoint(parent, final logCheckpointState) (logCheckpointState, error) {
	sources := maps.Clone(parent.Sources)
	for key, other := range final.Sources {
		if pos, exists := sources[key]; exists {
			if pos.Time != other.Time || pos.Drained != other.Drained || pos.Complete != other.Complete ||
				pos.Unproven != other.Unproven || !maps.Equal(pos.Boundary, other.Boundary) {
				sources[key] = logCheckpointPosition{Time: min(pos.Time, other.Time), Visited: max(pos.Visited, other.Visited), Unproven: true}
			} else {
				pos.Delivered = pos.Delivered && other.Delivered
				pos.Visited = max(pos.Visited, other.Visited)
				sources[key] = pos
			}
		} else {
			sources[key] = other
		}
	}
	for key, pos := range sources {
		at := pos.Time
		replayed := false
		for _, checkpoint := range []logCheckpointState{parent, final} {
			if _, exact := checkpoint.Sources[key]; !exact && checkpoint.ReplayFloor > 0 && logCheckpointMembership(checkpoint.ReplayFilter, key, false) {
				at, replayed = min(at, checkpoint.ReplayFloor), true
			}
		}
		if replayed {
			sources[key] = logCheckpointPosition{Time: at, Visited: pos.Visited, Unproven: true}
		}
	}
	parent.Sources = sources
	parent.ReplayFloor = earlierCheckpointNanos(parent.ReplayFloor, final.ReplayFloor)
	if parent.ReplayFloor > 0 {
		filter := make([]byte, logCheckpointFilterBytes)
		copy(filter, parent.ReplayFilter)
		for i, b := range final.ReplayFilter {
			filter[i] |= b
		}
		parent.ReplayFilter = filter
	}
	return compactLogCheckpoint(parent)
}
