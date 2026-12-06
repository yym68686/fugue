package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const cancelledLogCheckpointSeed = "cancelled"

// CancelWithdrawnKubernetesLogCheckpointSource uses only the predecessor's
// retained volume. The receiver Lease CAS authoritatively fences a racing
// grant; restoring selection never relies on receiver disk availability.
func CancelWithdrawnKubernetesLogCheckpointSource(ctx context.Context, namespace, predecessorName, sourceDirectory, receiverName, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if sourceDirectory == "" {
		return errors.New("cohort cancellation requires the predecessor volume")
	}
	predecessor, receiver, _, err := openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, "")
	if err != nil {
		return err
	}
	binding := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	return receiver.cancelCohort(ctx, predecessor, types.UID(receiverUID), binding, true)
}

func (s *logCheckpoint) cancelPreparedCohort(ctx context.Context, predecessor *logCheckpoint, receiverUID types.UID, binding logCheckpointSeedBinding) error {
	if s.directory == "" || predecessor.directory == "" || s.directory == predecessor.directory {
		return errors.New("log cohort cancellation requires distinct retained directories")
	}
	return s.cancelCohort(ctx, predecessor, receiverUID, binding, false)
}

func (s *logCheckpoint) cancelCohort(ctx context.Context, predecessor *logCheckpoint, receiverUID types.UID, binding logCheckpointSeedBinding, split bool) error {
	if err := binding.validate(); err != nil {
		return err
	}
	unlock, err := predecessor.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	if !split {
		unlockReceiver, err := s.lockCheckpointDirectory()
		if err != nil {
			return err
		}
		defer unlockReceiver()
	}
	seed, err := predecessor.readStagedCohortSeed(binding)
	if err != nil {
		return err
	}
	if _, err := decodeCohortSeed(seed, binding); err != nil {
		return err
	}
	c := logCheckpointCohort{
		NodeName: binding.NodeName, NodeUID: binding.NodeUID,
		PredecessorName: predecessor.name, PredecessorUID: binding.LeaseUID,
		ReceiverName: s.name, ReceiverUID: receiverUID, Seed: checkpointPayloadDigest(seed), Scope: binding.Scope,
	}
	if !c.valid() {
		return errors.New("log cohort cancellation identity is invalid")
	}
	parent, err := predecessor.client.Get(ctx, predecessor.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if parent == nil || parent.UID != c.PredecessorUID || parent.ResourceVersion == "" ||
		parent.Spec.HolderIdentity == nil || *parent.Spec.HolderIdentity != "" {
		return errors.New("log cohort cancellation requires the explicitly released predecessor")
	}
	parentState, err := predecessor.readCommittedCheckpoint(parent)
	if err != nil {
		return err
	}
	if err := predecessor.verifyCohortCheckpoint(ctx, parent, parentState); err != nil || parentState.Receiver != nil {
		return errors.New("log cohort cancellation could not verify predecessor authority")
	}
	tag := parent.Annotations[cohortLeaseKey(c.NodeName)]
	if existing, ok := parentState.Cohorts[c.NodeName]; (ok && (existing != c || tag != c.authorityDigest())) || (!ok && tag != "") {
		return errors.New("predecessor has a different cohort binding")
	}
	receiver, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if receiver == nil || receiver.UID != c.ReceiverUID || receiver.ResourceVersion == "" ||
		receiver.Spec.HolderIdentity == nil || *receiver.Spec.HolderIdentity != "" ||
		receiver.Annotations[logCheckpointPointerAnnotation] != "" || receiver.Annotations[logCheckpointAnnotation] != "" ||
		receiver.Annotations[logCheckpointCohortAnnotation] != "" {
		return errors.New("receiver may have owned this cohort; latest cursor handback is required")
	}
	cancelled := receiver.Annotations[logCheckpointCohortCancelled]
	if cancelled == "" {
		if tag == "" && !binding.matchesReleasedLease(parent) {
			return errors.New("cohort cancellation does not match the released predecessor")
		}
		if !s.cancellableReservation(receiver, c, binding, seed, split) {
			return errors.New("cannot cancel a different receiver reservation")
		}
		receiver.Annotations[logCheckpointCohortCancelled] = c.authorityDigest()
		// Releases that do not recognize the cancellation marker must also
		// reject it: invalidate both the old seed identity and disk pointer.
		delete(receiver.Annotations, logCheckpointSeedOriginAnnotation)
		receiver.Annotations[logCheckpointSeedPointerAnnotation] = cancelledLogCheckpointSeed
		// Invalidate the reservation before reinstating the predecessor.
		// Retries can prove this exact cancellation after a lost CAS reply.
		receiver, err = s.client.Update(ctx, receiver, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
	} else if cancelled != c.authorityDigest() {
		return errors.New("receiver already cancelled a different reservation")
	}
	if receiver == nil || receiver.UID != c.ReceiverUID || receiver.Annotations[logCheckpointCohortCancelled] != c.authorityDigest() ||
		receiver.Spec.HolderIdentity == nil || *receiver.Spec.HolderIdentity != "" || receiver.Annotations[logCheckpointPointerAnnotation] != "" ||
		receiver.Annotations[logCheckpointAnnotation] != "" || receiver.Annotations[logCheckpointCohortAnnotation] != "" ||
		receiver.Annotations[logCheckpointSeedOriginAnnotation] != "" ||
		receiver.Annotations[logCheckpointSeedPointerAnnotation] != cancelledLogCheckpointSeed {
		return errors.New("receiver cancellation has no matching readback")
	}
	if tag == "" {
		return nil
	}
	parentState.Cohorts = maps.Clone(parentState.Cohorts)
	delete(parentState.Cohorts, c.NodeName)
	// Keep the v2 floor even when the last exclusion is removed. The
	// predecessor's latest checkpoint may have advanced unrelated sources.
	next, err := predecessor.stageCheckpointState(parent, parent.Annotations[logCheckpointPointerAnnotation], parentState)
	if err != nil {
		return err
	}
	delete(next.Annotations, cohortLeaseKey(c.NodeName))
	parent, err = predecessor.client.Update(ctx, next, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if parent == nil || parent.UID != c.PredecessorUID ||
		parent.Annotations[logCheckpointPointerAnnotation] != next.Annotations[logCheckpointPointerAnnotation] ||
		parent.Annotations[cohortLeaseKey(c.NodeName)] != "" {
		return errors.New("predecessor cancellation has no matching readback")
	}
	return nil
}

func (s *logCheckpoint) cancellableReservation(receiver *coordinationv1.Lease, c logCheckpointCohort, binding logCheckpointSeedBinding, seed []byte, split bool) bool {
	if split {
		return remoteCohortReservation(receiver, c, binding)
	}
	var prepared logCheckpointSeed
	if err := json.Unmarshal(seed, &prepared); err != nil {
		return false
	}
	raw, err := s.readDiskCheckpoint(receiver.Annotations[logCheckpointSeedPointerAnnotation])
	return err == nil && receiver.Annotations[logCheckpointSeedOriginAnnotation] == c.Seed && bytes.Equal(raw, prepared.Progress)
}
