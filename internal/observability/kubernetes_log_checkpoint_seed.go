package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
)

// A staged seed is inert. It conveys progress, never permission to read.
// Activation must independently prove that the predecessor removed the cohort
// from its selection and that a rollout cannot re-enable it on both sides.
type logCheckpointSeedBinding struct {
	LeaseUID        types.UID `json:"lease_uid"`
	ResourceVersion string    `json:"resource_version"`
	Pointer         string    `json:"pointer"`
	NodeName        string    `json:"node_name"`
	NodeUID         types.UID `json:"node_uid"`
	Scope           string    `json:"namespace_scope,omitempty"`
}

type logCheckpointSeed struct {
	Version  int                      `json:"version"`
	Binding  logCheckpointSeedBinding `json:"binding"`
	Progress json.RawMessage          `json:"progress"`
}

const (
	logCheckpointSeedLimit             = logCheckpointMaximumDiskBytes + 4096
	logCheckpointSeedFile              = "cohort-seed.json"
	logCheckpointSeedOriginAnnotation  = "fugue.pro/log-seed-identity"
	logCheckpointSeedPointerAnnotation = "fugue.pro/log-seed-pointer"
)

// PrepareKubernetesLogCheckpointReceiver installs the staged frontier in an
// empty, explicitly reserved receiver Lease. It does not authorize or start
// collection. The orchestration must keep both collectors from starting
// until it commits the exclusive source selection.
func PrepareKubernetesLogCheckpointReceiver(ctx context.Context, namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	if namespace == "" || predecessorName == receiverName || sourceDirectory == "" || receiverDirectory == "" || sourceDirectory == receiverDirectory {
		return errors.New("cohort preparation needs separate predecessor and receiver custody")
	}
	binding := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	predecessor, receiver, core, err := openKubernetesLogCohort(namespace, predecessorName, sourceDirectory, receiverName, receiverDirectory)
	if err != nil {
		return err
	}
	return receiver.prepareCohortReceiver(ctx, predecessor, core.Nodes(), types.UID(receiverUID), binding)
}

// ImportKubernetesLogCheckpointReceiver prepares a local receiver from a
// privately transferred seed. Its provenance is the live released Lease and
// its committed progress digest, not the transport or the supplied filename.
// The importer never mounts the predecessor volume or modifies its Lease.
func ImportKubernetesLogCheckpointReceiver(ctx context.Context, namespace, predecessorName, receiverName, receiverDirectory, seedDirectory, receiverUID, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	binding := logCheckpointSeedBinding{LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer, NodeName: nodeName, NodeUID: types.UID(nodeUID)}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	if err := binding.validate(); err != nil {
		return err
	}
	if err := validateLogCheckpointDirectory(seedDirectory); err != nil {
		return err
	}
	root, err := os.OpenRoot(seedDirectory)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readPrivateCohortSeed(root, cohortSeedFilename(binding))
	if err != nil {
		return err
	}
	predecessor, receiver, core, err := openKubernetesLogCohort(namespace, predecessorName, "", receiverName, receiverDirectory)
	if err != nil {
		return err
	}
	return receiver.prepareImportedCohort(ctx, predecessor, core.Nodes(), types.UID(receiverUID), binding, raw)
}

type checkpointSeedNodeReader interface {
	Get(context.Context, string, metav1.GetOptions) (*corev1.Node, error)
}

func (s *logCheckpoint) prepareCohortReceiver(ctx context.Context, predecessor *logCheckpoint, nodes checkpointSeedNodeReader, receiverUID types.UID, binding logCheckpointSeedBinding) error {
	if err := binding.validate(); err != nil {
		return err
	}
	if predecessor.directory == "" || s.directory == predecessor.directory {
		return errors.New("cohort preparation needs separate predecessor and receiver custody")
	}
	// Pin both directory locks while verifying and committing. A mount alias
	// also fails closed: the second lock cannot succeed on the same file.
	unlockSource, err := predecessor.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlockSource()
	seed, err := predecessor.readStagedCohortSeed(binding)
	if err != nil {
		return err
	}
	return s.prepareImportedCohort(ctx, predecessor, nodes, receiverUID, binding, seed)
}

func (s *logCheckpoint) prepareImportedCohort(ctx context.Context, predecessor *logCheckpoint, nodes checkpointSeedNodeReader, receiverUID types.UID, binding logCheckpointSeedBinding, seed []byte) error {
	if s.name == predecessor.name || s.directory == "" || s.directory == predecessor.directory ||
		len(receiverUID) == 0 || len(receiverUID) > 128 || receiverUID == binding.LeaseUID {
		return errors.New("cohort receiver Lease or volume is not distinct and reserved")
	}
	if _, err := decodeCohortSeed(seed, binding); err != nil {
		return err
	}
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	var payload logCheckpointSeed
	if err := json.Unmarshal(seed, &payload); err != nil {
		return err
	}
	verifyPredecessor := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		node, err := nodes.Get(ctx, binding.NodeName, metav1.GetOptions{})
		if !logCohortNodeMatches(node, binding) || err != nil {
			return errors.New("log cohort node no longer matches the declared incarnation")
		}
		lease, err := predecessor.client.Get(ctx, predecessor.name, metav1.GetOptions{})
		if err != nil || !binding.matchesReleasedLease(lease) {
			return errors.New("log cohort predecessor no longer matches the explicitly released checkpoint")
		}
		return ctx.Err()
	}
	if err := verifyPredecessor(); err != nil {
		return err
	}
	receiver, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if receiver == nil || receiver.UID != receiverUID || receiver.ResourceVersion == "" ||
		receiver.Spec.HolderIdentity == nil || *receiver.Spec.HolderIdentity != "" ||
		receiver.Annotations[logCheckpointCohortCancelled] != "" ||
		receiver.Annotations[logCheckpointAnnotation] != "" || receiver.Annotations[logCheckpointPointerAnnotation] != "" {
		return errors.New("log cohort receiver is not the declared unowned Lease")
	}
	seedIdentity := checkpointPayloadDigest(seed)
	committed := receiver.Annotations[logCheckpointSeedPointerAnnotation]
	if committed != "" || receiver.Annotations[logCheckpointSeedOriginAnnotation] != "" {
		if receiver.Annotations[logCheckpointSeedOriginAnnotation] != seedIdentity || committed == "" {
			return errors.New("log cohort receiver already contains different progress")
		}
		raw, err := s.readDiskCheckpoint(committed)
		if err != nil || !bytes.Equal(raw, payload.Progress) {
			return errors.New("log cohort receiver has no matching committed seed")
		}
		return nil // Read back an already committed preparation; no write.
	}
	if _, err := os.Lstat(filepath.Join(s.directory, "positions-b.json")); !errors.Is(err, os.ErrNotExist) {
		return errors.New("reserved receiver contains an unexpected checkpoint slot")
	}
	pointer := "a:" + checkpointPayloadDigest(payload.Progress)
	if _, err := os.Lstat(filepath.Join(s.directory, "positions-a.json")); errors.Is(err, os.ErrNotExist) {
		pointer, err = s.stageDiskCheckpoint(receiver, payload.Progress)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if raw, err := s.readDiskCheckpoint(pointer); err != nil || !bytes.Equal(raw, payload.Progress) {
		return errors.New("reserved receiver would overwrite different on-disk progress")
	}
	if err := verifyPredecessor(); err != nil {
		return err
	}
	if receiver.Annotations == nil {
		receiver.Annotations = map[string]string{}
	}
	// Never publish the normal checkpoint pointer yet. This also fails
	// closed with a release that predates knowledge of seed reservations.
	receiver.Annotations[logCheckpointSeedPointerAnnotation] = pointer
	receiver.Annotations[logCheckpointSeedOriginAnnotation] = seedIdentity
	// An empty holder remains empty; this is a cursor commit, not a renewal.
	// Do not accept an apparently empty receiver on rerun if it was acquired
	// in the meantime: the CAS and saved pointer are both independently checked.
	updated, err := s.client.Update(ctx, receiver, metav1.UpdateOptions{})
	if err != nil {
		return err
	}
	if updated == nil || updated.UID != receiverUID || updated.Annotations[logCheckpointSeedPointerAnnotation] != pointer ||
		updated.Annotations[logCheckpointPointerAnnotation] != "" || updated.Annotations[logCheckpointAnnotation] != "" ||
		updated.Annotations[logCheckpointSeedOriginAnnotation] != seedIdentity ||
		updated.Spec.HolderIdentity == nil || *updated.Spec.HolderIdentity != "" {
		return errors.New("log cohort receiver preparation has no matching readback")
	}
	return nil
}

func logCohortNodeMatches(node *corev1.Node, binding logCheckpointSeedBinding) bool {
	return node != nil && node.Name == binding.NodeName && node.UID == binding.NodeUID && node.DeletionTimestamp == nil
}

func readPrivateCohortSeed(root *os.Root, name string) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() <= 0 || info.Size() > logCheckpointSeedLimit {
		return nil, errors.New("staged cohort seed has unexpected file metadata")
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, errors.New("staged cohort seed changed during open")
	}
	raw, err := io.ReadAll(io.LimitReader(f, logCheckpointSeedLimit+1))
	if err != nil || int64(len(raw)) != info.Size() {
		return nil, errors.New("staged cohort seed could not be read exactly")
	}
	return raw, nil
}

func cohortSeedFilename(binding logCheckpointSeedBinding) string {
	raw, _ := json.Marshal(binding) // All fields are strings.
	return "cohort-seed-" + checkpointPayloadDigest(raw) + ".json"
}

func (s *logCheckpoint) readStagedCohortSeed(binding logCheckpointSeedBinding) ([]byte, error) {
	root, err := os.OpenRoot(s.directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	raw, err := readPrivateCohortSeed(root, cohortSeedFilename(binding))
	if errors.Is(err, os.ErrNotExist) {
		// Support an exact seed created before per-cohort slots existed.
		return readPrivateCohortSeed(root, logCheckpointSeedFile)
	}
	return raw, err
}

// StageKubernetesLogCheckpointCohortSeed is a maintenance operation. It
// neither changes ownership nor starts a collector. Store the result on the
// retained volume, not stdout or a shared artifact store.
func StageKubernetesLogCheckpointCohortSeed(ctx context.Context, namespace, name, directory, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	return stageKubernetesLogCheckpointCohortSeed(ctx, Config{
		LogCheckpointNamespace: namespace, LogCheckpointName: name, LogCheckpointDirectory: directory,
	}, false, leaseUID, revision, pointer, nodeName, nodeUID, scope...)
}

// StageDrainedKubernetesLogCheckpointCohortSeed also requires an exclusive
// readback of the original retained journal. The running collector's gauges
// are useful diagnostics but cannot prove that this released frontier has no
// unconfirmed durable batches.
func StageDrainedKubernetesLogCheckpointCohortSeed(ctx context.Context, cfg Config, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	return stageKubernetesLogCheckpointCohortSeed(ctx, cfg, true, leaseUID, revision, pointer, nodeName, nodeUID, scope...)
}

func stageKubernetesLogCheckpointCohortSeed(ctx context.Context, cfg Config, requireDrained bool, leaseUID, revision, pointer, nodeName, nodeUID string, scope ...string) error {
	namespace, name, directory := cfg.LogCheckpointNamespace, cfg.LogCheckpointName, cfg.LogCheckpointDirectory
	if directory == "" {
		return errors.New("staging a cohort seed requires the retained checkpoint directory")
	}
	if requireDrained && !validLogHandoffSpool(directory, cfg.KubernetesLogSpoolDirectory, cfg.KubernetesLogSpoolMaxBytes) {
		return errors.New("staging a drained cohort seed requires the original retained journal")
	}
	binding := logCheckpointSeedBinding{
		LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer,
		NodeName: nodeName, NodeUID: types.UID(nodeUID),
	}
	if err := binding.setScope(scope); err != nil {
		return err
	}
	if err := binding.validate(); err != nil {
		return err
	}
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := coordinationclient.NewForConfig(restConfig)
	if err != nil {
		return err
	}
	store, err := newLogCheckpoint(client.Leases(namespace), namespace, name)
	if err != nil {
		return err
	}
	store.directory = directory
	if requireDrained {
		return store.stageDrainedCohortSeed(ctx, binding, cfg.KubernetesLogSpoolDirectory, cfg.KubernetesLogSpoolMaxBytes)
	}
	return store.stageCohortSeed(ctx, binding)
}

func (s *logCheckpoint) stageCohortSeed(ctx context.Context, binding logCheckpointSeedBinding) error {
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	return s.stageCohortSeedLocked(ctx, binding)
}

func (s *logCheckpoint) stageDrainedCohortSeed(ctx context.Context, binding logCheckpointSeedBinding, journal string, budget int64) error {
	if !validLogHandoffSpool(s.directory, journal, budget) {
		return errors.New("staging a drained cohort seed requires the original retained journal")
	}
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	spool, err := openLogSpool(journal, budget)
	if err != nil {
		return fmt.Errorf("verify predecessor journal drain: %w", err)
	}
	defer spool.close()
	// Keep both locks until publication. A restart also needs to renew the
	// released Lease before opening the journal, invalidating this binding.
	if len(spool.batch) != 0 {
		return errors.New("cannot stage a log cohort with unconfirmed predecessor journal batches")
	}
	return s.stageCohortSeedLocked(ctx, binding)
}

func validLogHandoffSpool(directory, journal string, budget int64) bool {
	return directory != "" && journal != "" && filepath.IsAbs(journal) &&
		filepath.Clean(journal) == journal && filepath.Dir(journal) == directory &&
		budget >= 8<<20 && budget <= 8<<30
}

func (s *logCheckpoint) stageCohortSeedLocked(ctx context.Context, binding logCheckpointSeedBinding) error {
	seed, err := s.makeCohortSeedLocked(ctx, binding)
	if err != nil {
		return err
	}
	return s.persistCohortSeedLocked(ctx, binding, seed, binding.matchesReleasedLease)
}

func (s *logCheckpoint) persistCohortSeedLocked(ctx context.Context, binding logCheckpointSeedBinding, seed []byte, matches func(*coordinationv1.Lease) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.directory)
	if err != nil {
		return err
	}
	defer root.Close()
	name := cohortSeedFilename(binding)
	// Bound retained manifests even when a node is gone. A staged slot is
	// immutable; only an exact binding can consume or read back its progress.
	if err := checkCohortSeedSlots(root, name); err != nil {
		return err
	}
	// A stale scratch file was never published; only the lock owner may
	// discard it and try again.
	const scratchName = ".cohort-seed.next"
	if err := root.Remove(scratchName); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	scratch, err := root.OpenFile(scratchName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(scratchName)
	_, err = scratch.Write(seed)
	if err == nil {
		err = scratch.Sync()
	}
	if err = errors.Join(err, scratch.Close()); err != nil {
		return err
	}
	lease, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil || ctx.Err() != nil || !matches(lease) {
		return errors.New("log checkpoint Lease changed before seed publication")
	}
	// Do not replace a published seed that a receiver might be verifying.
	if err := root.Link(scratchName, name); errors.Is(err, os.ErrExist) {
		// An earlier invocation may have committed before its reply was lost.
		existing, err := readPrivateCohortSeed(root, name)
		if err != nil {
			return err
		}
		if !bytes.Equal(existing, seed) {
			return errors.New("staged cohort seed content does not match its identity")
		}
	} else if err != nil {
		return err
	}
	if err := root.Remove(scratchName); err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func checkCohortSeedSlots(root *os.Root, name string) error {
	if _, err := root.Lstat(name); err == nil {
		return nil // Existing slot still has to pass exact content verification.
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	// The private checkpoint directory contains a constant number of non-seed
	// slots and one spool directory. An unexpected volume fails closed.
	entries, err := dir.Readdirnames(logCheckpointMaxCohorts + 17)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if len(entries) > logCheckpointMaxCohorts+16 {
		return errors.New("log checkpoint directory contains too many entries")
	}
	count := 0
	for _, item := range entries {
		if item == logCheckpointSeedFile || len(item) == len(name) && strings.HasPrefix(item, "cohort-seed-") && strings.HasSuffix(item, ".json") {
			count++
		}
	}
	if count >= logCheckpointMaxCohorts {
		return errors.New("log checkpoint predecessor reached its staged cohort limit")
	}
	return nil
}

func (b logCheckpointSeedBinding) validate() error {
	if !validLogCohortScope(b.Scope) || len(b.LeaseUID) == 0 || len(b.LeaseUID) > 128 || len(b.ResourceVersion) == 0 || len(b.ResourceVersion) > 128 ||
		len(b.NodeUID) == 0 || len(b.NodeUID) > 128 || len(validation.IsDNS1123Subdomain(b.NodeName)) != 0 {
		return errors.New("log checkpoint seed identity is invalid")
	}
	if _, _, err := logCheckpointSlot(b.Pointer); err != nil {
		return err
	}
	return nil
}

func (b *logCheckpointSeedBinding) setScope(args []string) error {
	if len(args) == 0 {
		return nil
	}
	if len(args) != 1 || args[0] == "" || !validLogCohortScope(args[0]) {
		return errors.New("invalid exact log checkpoint namespace scope")
	}
	b.Scope = args[0]
	return nil
}

// makeCohortSeed copies all exact and compacted positions without using a Pod
// listing. It cannot attribute the hashed identities of deleted/undiscovered
// sources to nodes. The same bounded predecessor state is a conservative seed
// for any one declared cohort. Only the eventual reader's selection scopes it.
func (s *logCheckpoint) makeCohortSeed(ctx context.Context, binding logCheckpointSeedBinding) ([]byte, error) {
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return nil, err
	}
	defer unlock()
	return s.makeCohortSeedLocked(ctx, binding)
}

func (b logCheckpointSeedBinding) matchesReleasedLease(l *coordinationv1.Lease) bool {
	return l != nil && l.UID == b.LeaseUID && l.ResourceVersion == b.ResourceVersion &&
		l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == "" &&
		l.Annotations[logCheckpointPointerAnnotation] == b.Pointer && l.Annotations[logCheckpointAnnotation] == ""
}

func (s *logCheckpoint) makeCohortSeedLocked(ctx context.Context, binding logCheckpointSeedBinding) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := binding.validate(); err != nil {
		return nil, err
	}
	if s.directory == "" {
		return nil, errors.New("log checkpoint seed requires the predecessor's retained volume")
	}
	lease, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if !binding.matchesReleasedLease(lease) {
		return nil, errors.New("log checkpoint seed requires the exact explicitly released predecessor")
	}
	raw, err := s.readDiskCheckpoint(binding.Pointer)
	if err != nil {
		return nil, err
	}
	if _, err := decodeLogCheckpoint(string(raw)); err != nil {
		return nil, err
	}
	lease, err = s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil || !binding.matchesReleasedLease(lease) {
		return nil, errors.New("log checkpoint predecessor changed while staging the cohort seed")
	}
	seed, err := encodeCohortSeed(binding, raw)
	if err != nil {
		return nil, err
	}
	if _, err := decodeCohortSeed(seed, binding); err != nil {
		return nil, err
	}
	return seed, nil
}

func encodeCohortSeed(binding logCheckpointSeedBinding, progress []byte) ([]byte, error) {
	return json.Marshal(logCheckpointSeed{Version: 1, Binding: binding, Progress: progress})
}

func decodeCohortSeed(raw []byte, binding logCheckpointSeedBinding) (logCheckpointState, error) {
	var empty logCheckpointState
	if err := binding.validate(); err != nil {
		return empty, err
	}
	if len(raw) == 0 || len(raw) > logCheckpointSeedLimit {
		return empty, errors.New("log checkpoint seed exceeds its bounds")
	}
	var seed logCheckpointSeed
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&seed); err != nil || decoder.Decode(new(any)) != io.EOF ||
		seed.Version != 1 || seed.Binding != binding {
		return empty, errors.New("log checkpoint seed does not match the declared predecessor and cohort")
	}
	// Accept only canonical bytes produced by the staging function. Do not
	// accept ambiguous duplicate fields or a second JSON representation.
	canonical, err := json.Marshal(seed)
	if err != nil || !bytes.Equal(canonical, raw) {
		return empty, errors.New("log checkpoint seed is not canonical")
	}
	_, digest, _ := logCheckpointSlot(binding.Pointer)
	if checkpointPayloadDigest(seed.Progress) != digest {
		return empty, errors.New("log checkpoint seed progress checksum mismatch")
	}
	return decodeLogCheckpoint(string(seed.Progress))
}
