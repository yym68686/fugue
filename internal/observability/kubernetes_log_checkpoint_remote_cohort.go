package observability

import (
	"context"
	"errors"
	"maps"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const logCheckpointRemoteGrantBinding = "fugue.pro/log-remote-grant-binding"

// WithdrawKubernetesLogCheckpointSource commits the source half of a
// handoff when the two retained volumes cannot be mounted together.
func WithdrawKubernetesLogCheckpointSource(ctx context.Context, namespace, predecessorName, sourceDirectory, receiverName, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if sourceDirectory == "" {
		return errors.New("cohort withdrawal requires the predecessor volume")
	}
	source, receiver, core, err := openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, "")
	if err != nil {
		return err
	}
	b := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := b.setScope(scope); err != nil {
		return err
	}
	return source.withdrawRemoteCohort(ctx, receiver, core.Nodes(), types.UID(receiverUID), b)
}

// GrantKubernetesLogCheckpointReceiver commits the receiver half. The normal
// acquire and pre-read save also independently verify the live exclusion.
func GrantKubernetesLogCheckpointReceiver(ctx context.Context, namespace, predecessorName, receiverName, receiverDirectory, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if receiverDirectory == "" {
		return errors.New("cohort grant requires the receiver volume")
	}
	source, receiver, core, err := openKubernetesLogCohort(namespace, predecessorName, "", receiverName, receiverDirectory)
	if err != nil {
		return err
	}
	b := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := b.setScope(scope); err != nil {
		return err
	}
	return receiver.grantRemoteCohort(ctx, source, core.Nodes(), types.UID(receiverUID), b)
}

func newRemoteCohort(source, receiver *logCheckpoint, uid types.UID, b logCheckpointSeedBinding, seed []byte) (logCheckpointCohort, error) {
	c := logCheckpointCohort{
		NodeName: b.NodeName, NodeUID: b.NodeUID, PredecessorName: source.name, PredecessorUID: b.LeaseUID,
		ReceiverName: receiver.name, ReceiverUID: uid, Seed: checkpointPayloadDigest(seed), Scope: b.Scope,
	}
	if !c.valid() {
		return c, errors.New("invalid remote log cohort identities")
	}
	return c, nil
}

func remoteCohortNode(ctx context.Context, nodes checkpointSeedNodeReader, b logCheckpointSeedBinding) error {
	node, err := nodes.Get(ctx, b.NodeName, metav1.GetOptions{})
	if err != nil || !logCohortNodeMatches(node, b) || ctx.Err() != nil {
		return errors.New("cannot verify the remote log cohort node incarnation")
	}
	return nil
}

func remoteCohortParentExcludes(l *coordinationv1.Lease, c logCheckpointCohort) bool {
	return l != nil && l.UID == c.PredecessorUID &&
		l.Annotations[logCheckpointCohortAnnotation] == logCohortFormat(c.version()) &&
		l.Annotations[cohortLeaseKey(c.NodeName)] == c.authorityDigest()
}

func remoteCohortReservation(l *coordinationv1.Lease, c logCheckpointCohort, b logCheckpointSeedBinding) bool {
	if l == nil || l.UID != c.ReceiverUID || l.ResourceVersion == "" ||
		l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != "" ||
		l.Annotations[logCheckpointAnnotation] != "" || l.Annotations[logCheckpointPointerAnnotation] != "" ||
		l.Annotations[logCheckpointCohortAnnotation] != "" || l.Annotations[logCheckpointCohortCancelled] != "" ||
		l.Annotations[logCheckpointSeedOriginAnnotation] != c.Seed {
		return false
	}
	slot, digest, err := logCheckpointSlot(l.Annotations[logCheckpointSeedPointerAnnotation])
	_, expected, _ := logCheckpointSlot(b.Pointer)
	return err == nil && slot == "a" && digest == expected
}

func (s *logCheckpoint) withdrawRemoteCohort(ctx context.Context, r *logCheckpoint, nodes checkpointSeedNodeReader, uid types.UID, b logCheckpointSeedBinding) error {
	if err := b.validate(); err != nil {
		return err
	}
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	seed, err := s.readStagedCohortSeed(b)
	if err != nil {
		return err
	}
	state, err := decodeCohortSeed(seed, b)
	if err != nil || state.Receiver != nil {
		return errors.New("cannot withdraw a cohort without the verified predecessor seed")
	}
	c, err := newRemoteCohort(s, r, uid, b, seed)
	if err != nil {
		return err
	}
	parent, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if remoteCohortParentExcludes(parent, c) {
		current, err := s.readCommittedCheckpoint(parent)
		if err != nil || current.Cohorts[b.NodeName] != c || current.Receiver != nil {
			return errors.New("remote log exclusion has no matching disk checkpoint")
		}
		return nil
	}
	if !b.matchesReleasedLease(parent) || !state.canAddCohort(c) || state.Cohorts[b.NodeName] != (logCheckpointCohort{}) || parent.Annotations[cohortLeaseKey(b.NodeName)] != "" {
		return errors.New("remote log withdrawal requires the exact released predecessor")
	}
	if err := s.verifyCohortCheckpoint(ctx, parent, state); err != nil {
		return err
	}
	state.Cohorts = maps.Clone(state.Cohorts)
	if state.Cohorts == nil {
		state.Cohorts = make(map[string]logCheckpointCohort)
	}
	state.Version = c.version()
	state.Cohorts[b.NodeName] = c
	next, err := s.stageCheckpointState(parent, b.Pointer, state)
	if err != nil {
		return err
	}
	next.Annotations[cohortLeaseKey(b.NodeName)] = c.authorityDigest()
	ready, err := r.client.Get(ctx, r.name, metav1.GetOptions{})
	if err != nil || !remoteCohortReservation(ready, c, b) {
		return errors.New("remote log withdrawal requires the exact prepared receiver receipt")
	}
	if err := remoteCohortNode(ctx, nodes, b); err != nil {
		return err
	}
	updated, err := s.client.Update(ctx, next, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if !remoteCohortParentExcludes(updated, c) || updated.Annotations[logCheckpointPointerAnnotation] != next.Annotations[logCheckpointPointerAnnotation] ||
		updated.Spec.HolderIdentity == nil || *updated.Spec.HolderIdentity != "" {
		return errors.New("remote log withdrawal has no matching readback")
	}
	return nil
}

func (r *logCheckpoint) grantRemoteCohort(ctx context.Context, s *logCheckpoint, nodes checkpointSeedNodeReader, uid types.UID, b logCheckpointSeedBinding) error {
	if err := b.validate(); err != nil {
		return err
	}
	unlock, err := r.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	current, err := r.client.Get(ctx, r.name, metav1.GetOptions{})
	if err != nil || current == nil || current.UID != uid {
		return errors.New("cannot verify the remote log receiver Lease")
	}
	if current.Annotations[logCheckpointCohortCancelled] != "" {
		return errors.New("remote log receiver has been retired or cancelled")
	}
	// The binding is recorded atomically with the grant. A restarted or
	// running collector may already have overwritten the original seed slot.
	bindingID := cohortSeedFilename(b)
	if current.Annotations[logCheckpointCohortAnnotation] == logCohortFormat(logCohortVersion(b.Scope)) {
		active, err := r.readCommittedCheckpoint(current)
		if err != nil || active.Receiver == nil || current.Annotations[logCheckpointRemoteGrantBinding] != bindingID {
			return errors.New("remote log receiver already has different authority")
		}
		c := *active.Receiver
		if c.NodeName != b.NodeName || c.NodeUID != b.NodeUID || c.PredecessorName != s.name ||
			c.PredecessorUID != b.LeaseUID || c.ReceiverName != r.name || c.ReceiverUID != uid || c.Scope != b.Scope {
			return errors.New("committed remote log grant is bound to another target")
		}
		if err := remoteCohortNode(ctx, nodes, b); err != nil {
			return err
		}
		parent, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
		if err != nil || !remoteCohortParentExcludes(parent, c) {
			return errors.New("committed grant no longer has its predecessor exclusion")
		}
		return nil
	}
	// The prepared slot is not reused while this reservation is unowned.
	// Reconstruct the canonical envelope from the pinned cursor, without
	// trusting an identity from the transfer service or a release log.
	_, digest, _ := logCheckpointSlot(b.Pointer)
	progress, err := r.readDiskCheckpoint("a:" + digest)
	if err != nil {
		return err
	}
	seed, err := encodeCohortSeed(b, progress)
	if err != nil {
		return err
	}
	state, err := decodeCohortSeed(seed, b)
	if err != nil || state.Receiver != nil {
		return errors.New("cannot grant a remote cohort without exact local progress")
	}
	c, err := newRemoteCohort(s, r, uid, b, seed)
	if err != nil {
		return err
	}
	if !remoteCohortReservation(current, c, b) || current.Annotations[logCheckpointRemoteGrantBinding] != "" {
		return errors.New("remote log receiver is not the exact prepared, unowned reservation")
	}
	state.Version, state.Cohorts, state.Receiver = c.version(), nil, &c
	next, err := r.stageCheckpointState(current, "a:"+digest, state)
	if err != nil {
		return err
	}
	if err := remoteCohortNode(ctx, nodes, b); err != nil {
		return err
	}
	parent, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil || !remoteCohortParentExcludes(parent, c) {
		return errors.New("remote log receiver requires a committed predecessor exclusion")
	}
	delete(next.Annotations, logCheckpointSeedOriginAnnotation)
	delete(next.Annotations, logCheckpointSeedPointerAnnotation)
	next.Annotations[logCheckpointRemoteGrantBinding] = bindingID
	updated, err := r.client.Update(ctx, next, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if updated == nil || updated.UID != uid || updated.Spec.HolderIdentity == nil || *updated.Spec.HolderIdentity != "" ||
		updated.Annotations[logCheckpointPointerAnnotation] != next.Annotations[logCheckpointPointerAnnotation] ||
		updated.Annotations[logCheckpointCohortAnnotation] != logCohortFormat(c.version()) ||
		updated.Annotations[logCheckpointRemoteGrantBinding] != bindingID {
		return errors.New("remote log grant has no matching readback")
	}
	return nil
}
