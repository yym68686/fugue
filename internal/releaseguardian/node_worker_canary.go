package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/edgegroupfront"
	corev1 "k8s.io/api/core/v1"
)

// NodeWorkerCanaryEvidence is a separate signature domain from a group
// promotion. It binds one arm or witness to one immutable live claim.
// The Guardian must still validate live socket and activation facts.
type NodeWorkerCanaryEvidence struct {
	KeyID         string `json:"key_id"`
	Group         string `json:"group"`
	FenceUID      string `json:"fence_uid"`
	PlanDigest    string `json:"plan_digest"`
	JournalDigest string `json:"journal_digest"`
	RouteDigest   string `json:"route_digest"`
	// Normalized, exact route proof including TrafficRelease. Older
	// operations keep verifying their original signed bytes if this is absent.
	RoutePublicationProofDigest string             `json:"route_publication_proof_digest,omitempty"`
	Arm                         *NodeWorkerArm     `json:"arm,omitempty"`
	Witness                     *NodeWorkerWitness `json:"witness,omitempty"`
	Signature                   string             `json:"signature,omitempty"`
}

func (e NodeWorkerCanaryEvidence) signingBytes(fence NodeWorkerFence) ([]byte, error) {
	if e.Group != fence.Journal.Recipient.Group || !groupPattern.MatchString(e.Group) ||
		e.FenceUID != string(fence.UID) || e.FenceUID == "" ||
		e.PlanDigest != fence.PlanDigest || !digestPattern.MatchString(e.PlanDigest) ||
		e.JournalDigest != fence.Journal.Digest || !digestPattern.MatchString(e.JournalDigest) ||
		!digestPattern.MatchString(e.RouteDigest) ||
		e.RoutePublicationProofDigest != "" && !digestPattern.MatchString(e.RoutePublicationProofDigest) ||
		(Key{Component: e.KeyID}).Validate() != nil ||
		(e.Arm == nil) == (e.Witness == nil) {
		return nil, errors.New("node Worker canary evidence binds another operation")
	}
	if e.Arm != nil && e.Arm.Validate(fence.Journal, e.Arm.OpenedAt) != nil ||
		e.Witness != nil && (e.Witness.Schema != NodeWorkerWitnessSchema || e.Witness.JournalDigest != e.JournalDigest ||
			e.Witness.ProbeFresh == nil || e.Witness.ObservedAt.Before(fence.Journal.CreatedAt)) {
		return nil, errors.New("node Worker canary evidence has an invalid phase")
	}
	e.Signature = ""
	return declarativerelease.CanonicalJSON(struct {
		Domain   string                   `json:"domain"`
		Evidence NodeWorkerCanaryEvidence `json:"evidence"`
	}{"fugue-node-worker-canary-evidence/v1", e})
}

func SignNodeWorkerCanaryEvidence(e NodeWorkerCanaryEvidence, fence NodeWorkerFence, material []byte) (NodeWorkerCanaryEvidence, error) {
	raw, err := e.signingBytes(fence)
	if err != nil {
		return NodeWorkerCanaryEvidence{}, err
	}
	key, err := candidateCanaryPrivateKey(material)
	if err != nil {
		return NodeWorkerCanaryEvidence{}, err
	}
	e.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, raw))
	return e, nil
}

func (e NodeWorkerCanaryEvidence) Verify(fence NodeWorkerFence, verifier CandidateCanaryVerifier) error {
	raw, err := e.signingBytes(fence)
	if err != nil {
		return err
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(e.Signature)
	if err != nil || e.KeyID != verifier.KeyID || len(verifier.Key) != ed25519.PublicKeySize ||
		!ed25519.Verify(ed25519.PublicKey(verifier.Key), raw, sig) {
		return errors.New("node Worker canary signature is invalid")
	}
	return nil
}

// ValidateCutover connects the separately signed phases to the exact
// activation. This does not substitute for proving the sockets still live.
func (e NodeWorkerCanaryEvidence) ValidateCutover(fence NodeWorkerFence, arm NodeWorkerCanaryEvidence, state edgegroupfront.ActivationState, now time.Time) error {
	if e.Witness == nil || arm.Arm == nil || !now.Before(arm.Arm.Deadline) || e.RouteDigest != arm.RouteDigest ||
		e.RoutePublicationProofDigest != arm.RoutePublicationProofDigest ||
		e.Group != arm.Group || e.FenceUID != arm.FenceUID || e.PlanDigest != arm.PlanDigest ||
		e.JournalDigest != arm.JournalDigest || e.KeyID != arm.KeyID {
		return errors.New("node Worker canary did not preserve the armed operation and route")
	}
	return e.Witness.Validate(fence.Journal, *arm.Arm, state, now)
}

func (e NodeWorkerCanaryEvidence) record() (phase, kind string) {
	if e.Arm != nil {
		return "canary-arm", "node-worker-canary-arm"
	}
	return "canary-witness", "node-worker-canary-witness"
}

// NodeWorkerCanaryNotice recognizes immutable informer additions only. The
// consumer must verify the signature against the active fence before waking.
// Reconciliation reads the authoritative records again under the group lease.
func NodeWorkerCanaryNotice(cm *corev1.ConfigMap) (NodeWorkerCanaryEvidence, bool) {
	if cm == nil || cm.Data["canary.json"] == "" {
		return NodeWorkerCanaryEvidence{}, false
	}
	var e NodeWorkerCanaryEvidence
	group, kind := cm.Labels["fugue.pro/group"], cm.Labels["fugue.pro/authority-kind"]
	if decodeNodeWorkerRecord(cm, group, kind, "canary.json", false, &e) != nil {
		return NodeWorkerCanaryEvidence{}, false
	}
	phase, wantKind := e.record()
	return e, group == e.Group && kind == wantKind && e.Signature != "" &&
		cm.Name != "" && cm.Name == nodeWorkerInputName(phase, e.JournalDigest)
}

// CreateNodeWorkerCanaryEvidence does not authorize any mutation. The reader
// verifies the pinned public key; neither labels nor write access prove origin.
func (store *AuthorityStore) CreateNodeWorkerCanaryEvidence(ctx context.Context, fence NodeWorkerFence, e NodeWorkerCanaryEvidence) error {
	if _, err := e.signingBytes(fence); err != nil || e.Signature == "" {
		return errors.Join(errors.New("node Worker canary evidence is not sealed"), err)
	}
	if err := store.requireNodeWorkerFence(ctx, fence); err != nil {
		return err
	}
	plan, found, err := store.RequireNodeWorkerPlan(ctx, fence)
	if err != nil || !found || plan.ProbeProtocol != NodeWorkerProbeIndependent {
		return errors.Join(errors.New("node Worker operation did not opt in to independent evidence"), err)
	}
	phase, kind := e.record()
	return store.createImmutable(ctx, nodeWorkerInputName(phase, e.JournalDigest), e.Group, kind, "canary.json", e)
}

func (store *AuthorityStore) ReadNodeWorkerCanaryEvidence(ctx context.Context, fence NodeWorkerFence, verifier CandidateCanaryVerifier, arm bool) (NodeWorkerCanaryEvidence, bool, error) {
	phase, kind := (NodeWorkerCanaryEvidence{}).record()
	if arm {
		phase, kind = (NodeWorkerCanaryEvidence{Arm: &NodeWorkerArm{}}).record()
	}
	var e NodeWorkerCanaryEvidence
	found, err := store.readNodeWorkerInput(ctx, fence.Journal, nodeWorkerInputName(phase, fence.Journal.Digest), kind, "canary.json", &e)
	if err != nil || !found {
		return NodeWorkerCanaryEvidence{}, false, err
	}
	if (e.Arm != nil) != arm {
		return NodeWorkerCanaryEvidence{}, false, errors.New("node Worker canary evidence is in the wrong phase")
	}
	if err := e.Verify(fence, verifier); err != nil {
		return NodeWorkerCanaryEvidence{}, false, err
	}
	return e, true, nil
}
