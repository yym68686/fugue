package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	coordinationv1 "k8s.io/api/coordination/v1"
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
}

type logCheckpointSeed struct {
	Version  int                      `json:"version"`
	Binding  logCheckpointSeedBinding `json:"binding"`
	Progress json.RawMessage          `json:"progress"`
}

const (
	logCheckpointSeedLimit = logCheckpointLimit + 2048
	logCheckpointSeedFile  = "cohort-seed.json"
)

// StageKubernetesLogCheckpointCohortSeed is a maintenance operation. It
// neither changes ownership nor starts a collector. Store the result on the
// retained volume, not stdout or a shared artifact store.
func StageKubernetesLogCheckpointCohortSeed(ctx context.Context, namespace, name, directory, leaseUID, revision, pointer, nodeName, nodeUID string) error {
	if directory == "" {
		return errors.New("staging a cohort seed requires the retained checkpoint directory")
	}
	binding := logCheckpointSeedBinding{
		LeaseUID: types.UID(leaseUID), ResourceVersion: revision, Pointer: pointer,
		NodeName: nodeName, NodeUID: types.UID(nodeUID),
	}
	if err := binding.validate(); err != nil {
		return err
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := coordinationclient.NewForConfig(cfg)
	if err != nil {
		return err
	}
	store, err := newLogCheckpoint(client.Leases(namespace), namespace, name)
	if err != nil {
		return err
	}
	store.directory = directory
	return store.stageCohortSeed(ctx, binding)
}

func (s *logCheckpoint) stageCohortSeed(ctx context.Context, binding logCheckpointSeedBinding) error {
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return err
	}
	defer unlock()
	seed, err := s.makeCohortSeedLocked(ctx, binding)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.directory)
	if err != nil {
		return err
	}
	defer root.Close()
	// One slot per incumbent volume bounds storage. A stale scratch file was
	// never published; only the lock owner may discard it and try again.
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
	if err != nil || ctx.Err() != nil || !binding.matchesReleasedLease(lease) {
		return errors.New("log checkpoint predecessor changed before seed publication")
	}
	// Do not replace a published seed that a receiver might be verifying.
	if err := root.Link(scratchName, logCheckpointSeedFile); errors.Is(err, os.ErrExist) {
		// An earlier invocation may have committed before its reply was lost.
		info, err := root.Lstat(logCheckpointSeedFile)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() != int64(len(seed)) {
			return errors.New("staged cohort seed has unexpected file metadata")
		}
		f, err := root.Open(logCheckpointSeedFile)
		if err != nil {
			return err
		}
		existing, readErr := io.ReadAll(io.LimitReader(f, logCheckpointSeedLimit+1))
		if err := errors.Join(readErr, f.Close()); err != nil {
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

func (b logCheckpointSeedBinding) validate() error {
	if len(b.LeaseUID) == 0 || len(b.LeaseUID) > 128 || len(b.ResourceVersion) == 0 || len(b.ResourceVersion) > 128 ||
		len(b.NodeUID) == 0 || len(b.NodeUID) > 128 || len(validation.IsDNS1123Subdomain(b.NodeName)) != 0 {
		return errors.New("log checkpoint seed identity is invalid")
	}
	if _, _, err := logCheckpointSlot(b.Pointer); err != nil {
		return err
	}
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
	seed, err := json.Marshal(logCheckpointSeed{Version: 1, Binding: binding, Progress: raw})
	if err != nil {
		return nil, err
	}
	if _, err := decodeCohortSeed(seed, binding); err != nil {
		return nil, err
	}
	return seed, nil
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
