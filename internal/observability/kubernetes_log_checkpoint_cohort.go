package observability

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

const (
	logCheckpointCohortAnnotation = "fugue.pro/log-cohort-format"
	logCheckpointCohortCancelled  = "fugue.pro/log-cohort-cancelled"
	logCheckpointCohortFormat     = "v2-exclusive"
	logCheckpointScopedFormat     = "v3-namespace-exclusive"
	logCheckpointMaxCohorts       = 32
)

type logCheckpointCohort struct {
	NodeName        string    `json:"node_name"`
	NodeUID         types.UID `json:"node_uid"`
	PredecessorName string    `json:"predecessor_name"`
	PredecessorUID  types.UID `json:"predecessor_uid"`
	ReceiverName    string    `json:"receiver_name"`
	ReceiverUID     types.UID `json:"receiver_uid"`
	Seed            string    `json:"seed"`
	Scope           string    `json:"namespace_scope,omitempty"`
}

func (c logCheckpointCohort) valid() bool {
	seed, err := hex.DecodeString(c.Seed)
	return err == nil && len(seed) == 32 && validLogCohortScope(c.Scope) &&
		len(validation.IsDNS1123Subdomain(c.NodeName)) == 0 &&
		len(validation.IsDNS1123Subdomain(c.PredecessorName)) == 0 &&
		len(validation.IsDNS1123Subdomain(c.ReceiverName)) == 0 &&
		c.PredecessorName != c.ReceiverName &&
		len(c.NodeUID) > 0 && len(c.NodeUID) <= 128 &&
		len(c.PredecessorUID) > 0 && len(c.PredecessorUID) <= 128 &&
		len(c.ReceiverUID) > 0 && len(c.ReceiverUID) <= 128 && c.PredecessorUID != c.ReceiverUID
}

// A comparable canonical scope preserves exact binding equality throughout
// the seed, grant, cancel and handback CAS paths. Empty is legacy (all node
// namespaces), never a wildcard in the new checkpoint format.
func validLogCohortScope(scope string) bool {
	if scope == "" {
		return true
	}
	if len(scope) > 2047 {
		return false
	}
	prev, count := "", 0
	for name := range strings.SplitSeq(scope, ",") {
		count++
		if count > 32 || name <= prev || len(validation.IsDNS1123Label(name)) != 0 {
			return false
		}
		prev = name
	}
	return true
}

func (c logCheckpointCohort) includesNamespace(namespace string) bool {
	if c.Scope == "" {
		return true
	}
	// Search for a whole name without allocating or constructing a per-Pod
	// slice from the persisted scope. Namespace names cannot contain commas.
	for name := range strings.SplitSeq(c.Scope, ",") {
		if name >= namespace {
			return name == namespace
		}
	}
	return false
}

func (c logCheckpointCohort) version() int {
	return logCohortVersion(c.Scope)
}

func logCohortVersion(scope string) int {
	if scope == "" {
		return 2
	}
	return 3
}

func logCohortFormat(version int) string {
	switch version {
	case 2:
		return logCheckpointCohortFormat
	case 3:
		return logCheckpointScopedFormat
	default:
		return ""
	}
}

func (s logCheckpointState) canAddCohort(c logCheckpointCohort) bool {
	return len(s.Cohorts) == 0 && s.Version <= c.version() || s.Version == c.version()
}

func (s logCheckpointState) validCohortFormat() bool {
	if s.Version == 1 {
		return len(s.Cohorts) == 0 && s.Receiver == nil
	}
	if logCohortFormat(s.Version) == "" || len(s.Cohorts) > logCheckpointMaxCohorts {
		return false
	}
	if s.Receiver != nil {
		return len(s.Cohorts) == 0 && s.Receiver.valid() && s.Receiver.version() == s.Version
	}
	for name, c := range s.Cohorts {
		if name != c.NodeName || !c.valid() || c.version() != s.Version {
			return false
		}
	}
	return true
}

func (s logCheckpointState) sameCohortAuthority(other logCheckpointState) bool {
	if s.Version != other.Version || !maps.Equal(s.Cohorts, other.Cohorts) {
		return false
	}
	if s.Receiver == nil || other.Receiver == nil {
		return s.Receiver == other.Receiver
	}
	return *s.Receiver == *other.Receiver
}

func (s *logCheckpoint) verifyCohortCheckpoint(ctx context.Context, lease *coordinationv1.Lease, state logCheckpointState) error {
	if s.requireReceiver && state.Receiver == nil {
		return errors.New("dedicated node collector requires an activated receiver checkpoint")
	}
	if state.Version == 1 && lease.Annotations[logCheckpointCohortAnnotation] == "" {
		return nil
	}
	if logCohortFormat(state.Version) == "" || lease.Annotations[logCheckpointCohortAnnotation] != logCohortFormat(state.Version) ||
		lease.Annotations[logCheckpointPointerAnnotation] == "" || s.directory == "" || s.writeLease {
		return errors.New("log cohort requires the committed versioned disk checkpoint")
	}
	if state.Receiver == nil {
		for _, cohort := range state.Cohorts {
			if cohort.PredecessorName != s.name || cohort.PredecessorUID != lease.UID ||
				lease.Annotations[cohortLeaseKey(cohort.NodeName)] != cohort.authorityDigest() {
				return errors.New("log cohort names a different predecessor")
			}
		}
		return nil
	}
	c := *state.Receiver
	if c.ReceiverName != s.name || c.ReceiverUID != lease.UID || c.NodeName != s.nodeName || s.nodes == nil {
		return errors.New("log cohort receiver is not restricted to its assigned node and Lease")
	}
	if c.Scope != s.namespaceScope || c.Scope != "" && s.labelSelector != "" {
		return errors.New("log cohort receiver configuration does not cover the exact assigned namespaces")
	}
	node, err := s.nodes.Get(ctx, c.NodeName, metav1.GetOptions{})
	if err != nil || node == nil || node.Name != c.NodeName || node.UID != c.NodeUID || node.DeletionTimestamp != nil {
		return errors.New("log cohort receiver cannot prove the assigned node incarnation")
	}
	parent, err := s.client.Get(ctx, c.PredecessorName, metav1.GetOptions{})
	if err != nil || !remoteCohortParentExcludes(parent, c) {
		return errors.New("log cohort receiver cannot prove the predecessor exclusion")
	}
	return ctx.Err()
}

func logReceiverScope(namespaces []string) string {
	names := slices.Clone(namespaces)
	slices.Sort(names)
	return strings.Join(names, ",")
}

// A bounded key avoids Kubernetes' length limit for unusually long node names.
func cohortLeaseKey(node string) string {
	return "fugue.pro/log-cohort-" + checkpointPayloadDigest([]byte(node))[:48]
}

func (c logCheckpointCohort) authorityDigest() string {
	raw, _ := json.Marshal(c) // All fields are strings.
	return checkpointPayloadDigest(raw)
}

// ActivateKubernetesLogCheckpointReceiver is a maintenance operation. Both
// collectors must be stopped before invocation. It first withdraws source
// ownership in the predecessor, then activates the exact reserved receiver.
// If the second CAS fails, resume or cancel the exact ungranted reservation.
func ActivateKubernetesLogCheckpointReceiver(ctx context.Context, namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if sourceDirectory == "" || sourceDirectory == receiverDirectory {
		return errors.New("cohort activation requires distinct retained directories")
	}
	predecessor, receiver, core, err := openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory)
	if err != nil {
		return err
	}
	binding := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	return receiver.activateCohort(ctx, predecessor, core.Nodes(), types.UID(receiverUID), binding)
}

// CancelKubernetesLogCheckpointReceiver can unwind a released predecessor's
// exclusion only if the receiver never obtained collection authority.
func CancelKubernetesLogCheckpointReceiver(ctx context.Context, namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if sourceDirectory == "" || sourceDirectory == receiverDirectory {
		return errors.New("cohort cancellation requires distinct retained directories")
	}
	predecessor, receiver, _, err := openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory)
	if err != nil {
		return err
	}
	binding := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	return receiver.cancelPreparedCohort(ctx, predecessor, types.UID(receiverUID), binding)
}

func openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory string) (*logCheckpoint, *logCheckpoint, coreclient.CoreV1Interface, error) {
	if namespace == "" || predecessorName == receiverName || receiverDirectory == "" && sourceDirectory == "" ||
		sourceDirectory != "" && sourceDirectory == receiverDirectory {
		return nil, nil, nil, errors.New("log cohort needs separate predecessor and receiver custody")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, nil, err
	}
	coordination, err := coordinationclient.NewForConfig(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	core, err := coreclient.NewForConfig(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	leases := coordination.Leases(namespace)
	predecessor, err := newLogCheckpoint(leases, namespace, predecessorName)
	if err != nil {
		return nil, nil, nil, err
	}
	receiver, err := newLogCheckpoint(leases, namespace, receiverName)
	if err != nil {
		return nil, nil, nil, err
	}
	predecessor.directory, receiver.directory = sourceDirectory, receiverDirectory
	return predecessor, receiver, core, nil
}

func (s *logCheckpoint) activateCohort(ctx context.Context, predecessor *logCheckpoint, nodes checkpointSeedNodeReader, receiverUID types.UID, binding logCheckpointSeedBinding) error {
	if err := binding.validate(); err != nil {
		return err
	}
	if s.directory == "" || predecessor.directory == "" || s.directory == predecessor.directory {
		return errors.New("cohort activation requires distinct retained directories")
	}
	unlockSource, err := predecessor.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlockSource()
	unlockReceiver, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlockReceiver()
	seed, err := predecessor.readStagedCohortSeed(binding)
	if err != nil {
		return err
	}
	state, err := decodeCohortSeed(seed, binding)
	if err != nil {
		return err
	}
	c := logCheckpointCohort{
		NodeName: binding.NodeName, NodeUID: binding.NodeUID,
		PredecessorName: predecessor.name, PredecessorUID: binding.LeaseUID,
		ReceiverName: s.name, ReceiverUID: receiverUID, Seed: checkpointPayloadDigest(seed), Scope: binding.Scope,
	}
	if !c.valid() || state.Receiver != nil {
		return errors.New("invalid log cohort activation identities")
	}
	nodeMatches := func() bool {
		node, err := nodes.Get(ctx, c.NodeName, metav1.GetOptions{})
		return err == nil && node != nil && node.Name == c.NodeName && node.UID == c.NodeUID && node.DeletionTimestamp == nil && ctx.Err() == nil
	}
	if !nodeMatches() {
		return errors.New("log cohort node no longer matches its declared incarnation")
	}
	source, err := predecessor.client.Get(ctx, predecessor.name, metav1.GetOptions{})
	if err != nil || source == nil || source.UID != c.PredecessorUID {
		return errors.New("could not verify the predecessor Lease")
	}
	receiver, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil || receiver == nil || receiver.UID != receiverUID || receiver.ResourceVersion == "" {
		return errors.New("could not verify the receiver Lease")
	}
	checkSource := func(l *coordinationv1.Lease) bool {
		if !remoteCohortParentExcludes(l, c) {
			return false
		}
		committed, err := predecessor.readCommittedCheckpoint(l)
		return err == nil && committed.Version == c.version() && committed.Receiver == nil && committed.Cohorts[c.NodeName] == c
	}
	sourceWithdrawn := checkSource(source)
	if receiver.Annotations[logCheckpointCohortAnnotation] == logCohortFormat(c.version()) {
		committed, err := s.readCommittedCheckpoint(receiver)
		if sourceWithdrawn && err == nil && committed.Receiver != nil && *committed.Receiver == c {
			return nil
		}
		return errors.New("log cohort receiver already contains different activation state")
	}
	staged := receiver.Annotations[logCheckpointSeedPointerAnnotation]
	if receiver.Spec.HolderIdentity == nil || *receiver.Spec.HolderIdentity != "" ||
		receiver.Annotations[logCheckpointAnnotation] != "" || receiver.Annotations[logCheckpointPointerAnnotation] != "" ||
		receiver.Annotations[logCheckpointCohortAnnotation] != "" || receiver.Annotations[logCheckpointSeedOriginAnnotation] != c.Seed ||
		receiver.Annotations[logCheckpointCohortCancelled] != "" || staged == "" {
		return errors.New("log cohort receiver is not the exact prepared, unowned reservation")
	}
	var envelope logCheckpointSeed
	if err := json.Unmarshal(seed, &envelope); err != nil {
		return err
	}
	raw, err := s.readDiskCheckpoint(staged)
	if err != nil || !bytes.Equal(raw, envelope.Progress) {
		return errors.New("log cohort receiver's prepared bytes changed")
	}
	// Validate and durably stage the inactive receiver slot first. A failed
	// predecessor CAS leaves both committed frontiers and selections intact.
	receiverState := state
	receiverState.Version, receiverState.Cohorts, receiverState.Receiver = c.version(), nil, &c
	nextReceiver, err := s.stageCheckpointState(receiver, staged, receiverState)
	if err != nil {
		return err
	}
	if !sourceWithdrawn {
		if !binding.matchesReleasedLease(source) || !state.canAddCohort(c) || state.Cohorts[c.NodeName] != (logCheckpointCohort{}) ||
			source.Annotations[cohortLeaseKey(c.NodeName)] != "" {
			return errors.New("predecessor must be unchanged and explicitly released")
		}
		sourceState := state
		sourceState.Version, sourceState.Cohorts = c.version(), maps.Clone(state.Cohorts)
		if sourceState.Cohorts == nil {
			sourceState.Cohorts = make(map[string]logCheckpointCohort)
		}
		sourceState.Cohorts[c.NodeName] = c
		// Compaction is not needed here: if the authority cannot fit without
		// modifying the exact progress, continue running the predecessor.
		nextSource, err := predecessor.stageCheckpointState(source, binding.Pointer, sourceState)
		if err != nil {
			return err
		}
		nextSource.Annotations[cohortLeaseKey(c.NodeName)] = c.authorityDigest()
		if !nodeMatches() {
			return errors.New("node incarnation changed before source withdrawal")
		}
		updated, err := predecessor.client.Update(ctx, nextSource, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		if !checkSource(updated) {
			return errors.New("predecessor withdrawal has no matching readback")
		}
	}
	if !nodeMatches() {
		return errors.New("node incarnation changed before receiver activation")
	}
	current, err := predecessor.client.Get(ctx, predecessor.name, metav1.GetOptions{})
	if err != nil || !checkSource(current) {
		return errors.New("predecessor no longer proves the receiver exclusion")
	}
	delete(nextReceiver.Annotations, logCheckpointSeedOriginAnnotation)
	delete(nextReceiver.Annotations, logCheckpointSeedPointerAnnotation)
	updated, err := s.client.Update(ctx, nextReceiver, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if updated == nil || updated.UID != c.ReceiverUID || updated.Spec.HolderIdentity == nil || *updated.Spec.HolderIdentity != "" ||
		updated.Annotations[logCheckpointPointerAnnotation] != nextReceiver.Annotations[logCheckpointPointerAnnotation] ||
		updated.Annotations[logCheckpointCohortAnnotation] != logCohortFormat(c.version()) {
		return errors.New("receiver activation has no matching readback")
	}
	return nil
}

func (s *logCheckpoint) stageCheckpointState(lease *coordinationv1.Lease, previous string, state logCheckpointState) (*coordinationv1.Lease, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if _, err := decodeLogCheckpoint(string(raw)); err != nil {
		return nil, err
	}
	next := lease.DeepCopy()
	next.Annotations[logCheckpointPointerAnnotation] = previous
	pointer, err := s.stageDiskCheckpoint(next, raw)
	if err != nil {
		return nil, err
	}
	next.Annotations[logCheckpointPointerAnnotation] = pointer
	next.Annotations[logCheckpointCohortAnnotation] = logCohortFormat(state.Version)
	return next, nil
}
