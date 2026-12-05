package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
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

const logCheckpointSeedLimit = logCheckpointLimit + 2048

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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := binding.validate(); err != nil {
		return nil, err
	}
	if s.directory == "" {
		return nil, errors.New("log checkpoint seed requires the predecessor's retained volume")
	}
	unlock, err := s.lockCheckpointDirectory()
	if err != nil {
		return nil, err
	}
	defer unlock()
	lease, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	released := func(l *coordinationv1.Lease) bool {
		return l != nil && l.UID == binding.LeaseUID && l.ResourceVersion == binding.ResourceVersion &&
			l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == "" &&
			l.Annotations[logCheckpointPointerAnnotation] == binding.Pointer && l.Annotations[logCheckpointAnnotation] == ""
	}
	if !released(lease) {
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
	if ctx.Err() != nil || !released(lease) {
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
