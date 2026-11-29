package releaseguardian

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
)

// registryRehomeReleaseIntent carries the release and its independently
// verified rollback source in the bytes covered by owner approval.
type registryRehomeReleaseIntent struct {
	Rollback RegistryRehomeRollbackAnchor `json:"registryRehomeRollback"`
	Record   ReleaseRecord                `json:"proposedRecord"`
	Files    map[string][]byte            `json:"files"`
}

type RegistryRehomeSuccessorReview struct {
	Rollback       RegistryRehomeRollbackAnchor        `json:"rollback"`
	Workload       declarativerelease.ResourceIdentity `json:"workload"`
	Forward        declarativerelease.TargetIdentity   `json:"forward"`
	RollbackTarget declarativerelease.TargetIdentity   `json:"rollbackTarget"`
	ExecutionPlan  string                              `json:"executionPlanDigest"`
	Artifact       string                              `json:"artifactReceiptDigest"`
}

// InspectRegistryRehomeSuccessorSubmission decodes the successor's review
// contract. A nil review indicates a release using another contract.
func InspectRegistryRehomeSuccessorSubmission(s productioncontrol.Submission) (*RegistryRehomeSuccessorReview, error) {
	if s.Intent.Operation != productioncontrol.ComponentRelease {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(s.Payload, &fields); err != nil {
		// Other release contracts historically allow opaque payload bytes.
		return nil, nil
	}
	if _, exists := fields["registryRehomeRollback"]; !exists {
		return nil, nil
	}
	payload, bundle, err := decodeRegistryRehomeReleaseIntent(s)
	if err != nil {
		return nil, err
	}
	return &RegistryRehomeSuccessorReview{Rollback: payload.Rollback, Workload: bundle.Prepared.Prewrite.Primary,
		Forward: bundle.Prepared.Forward, RollbackTarget: bundle.Prepared.LKG, ExecutionPlan: bundle.Prepared.PlanDigest,
		Artifact: bundle.Artifact.ReceiptDigest}, nil
}

func decodeRegistryRehomeReleaseIntent(s productioncontrol.Submission) (registryRehomeReleaseIntent, ExecutionBundle, error) {
	var payload registryRehomeReleaseIntent
	intent := s.Intent
	if intent.Operation != productioncontrol.ComponentRelease || intent.VerifyPayload(s.Payload) != nil || decodeStrict(s.Payload, &payload) != nil {
		return registryRehomeReleaseIntent{}, ExecutionBundle{}, errors.New("invalid registry rehome successor submission")
	}
	a := payload.Rollback
	if a.Version.Generation != intent.Generation || a.Version.Digest != intent.CurrentDigest || a.Version.Digest != intent.RollbackDigest ||
		!digestPattern.MatchString(a.AppliedProof) || !digestPattern.MatchString(a.BundleDigest) || !digestPattern.MatchString(a.IntentDigest) {
		return registryRehomeReleaseIntent{}, ExecutionBundle{}, errors.New("registry rehome successor has an invalid rollback anchor")
	}
	bundle, err := DecodeExecutionBundle(payload.Files, payload.Record.Key())
	if err != nil {
		return registryRehomeReleaseIntent{}, ExecutionBundle{}, err
	}
	record, err := bundle.ReleaseRecord(payload.Record.Key(), a.Version.Digest)
	if err != nil || record != payload.Record || intent.TargetDigest != record.RecordDigest ||
		intent.ResourceID != nativeKubernetesResourceID(bundle.Prepared.Prewrite.Primary) {
		return registryRehomeReleaseIntent{}, ExecutionBundle{}, errors.Join(errors.New("registry rehome successor differs from the bound workload and candidate"), err)
	}
	payload.Files = bundle.Files
	canonical, err := declarativerelease.CanonicalJSON(payload)
	if err != nil || !bytes.Equal(s.Payload, canonical) {
		return registryRehomeReleaseIntent{}, ExecutionBundle{}, errors.New("registry rehome successor payload is not canonical")
	}
	return payload, bundle, nil
}

// DraftSuccessor assembles the bytes for owner review using the prepared
// execution files and the currently settled production journal head.
func (v VerifiedRegistryRehomeBaseline) DraftSuccessor(ctx context.Context, journal *productioncontrol.Journal, request string, files map[string][]byte) (productioncontrol.Submission, error) {
	if err := v.CheckPreparationHead(ctx, journal); err != nil {
		return productioncontrol.Submission{}, err
	}
	bundle, err := DecodeExecutionBundle(files, v.Baseline.Key)
	if err != nil {
		return productioncontrol.Submission{}, err
	}
	if err := validateRegistryRehomeSuccessorFreshness(bundle); err != nil {
		return productioncontrol.Submission{}, err
	}
	payload, err := v.successorIntentPayload(bundle)
	if err != nil {
		return productioncontrol.Submission{}, err
	}
	raw, err := declarativerelease.CanonicalJSON(payload)
	if err != nil {
		return productioncontrol.Submission{}, err
	}
	scope, previous := v.Baseline.Scope, payload.Rollback.Version
	intent, err := productioncontrol.NewIntent(scope.ClusterID, scope.ResourceID, request, productioncontrol.ComponentRelease,
		previous.Generation, previous.Digest, payload.Record.RecordDigest, previous.Digest, raw)
	if err != nil {
		return productioncontrol.Submission{}, err
	}
	if err := v.CheckPreparationHead(ctx, journal); err != nil {
		return productioncontrol.Submission{}, err
	}
	return productioncontrol.Submission{Intent: intent, Payload: raw}, nil
}

func (v VerifiedRegistryRehomeBaseline) successorIntentPayload(bundle ExecutionBundle) (registryRehomeReleaseIntent, error) {
	anchor := v.RollbackAnchor()
	if !digestPattern.MatchString(anchor.AppliedProof) || v.state.LastVerified != anchor.Version || anchor.Version.Generation > math.MaxInt64-2 {
		return registryRehomeReleaseIntent{}, errors.New("successor requires an applied registry rehome baseline")
	}
	if _, err := shadowRegistryRehomeSuccessor(v.verified, v.Baseline, bundle); err != nil {
		return registryRehomeReleaseIntent{}, err
	}
	record, err := bundle.ReleaseRecord(v.Baseline.Key, anchor.Version.Digest)
	if err != nil {
		return registryRehomeReleaseIntent{}, err
	}
	return registryRehomeReleaseIntent{Rollback: anchor, Record: record, Files: bundle.Files}, nil
}

type RegistryRehomeSuccessorRollback struct {
	Anchor   RegistryRehomeRollbackAnchor            `json:"anchor"`
	Target   declarativerelease.TargetIdentity       `json:"target"`
	Artifact declarativerelease.RegistryVerification `json:"artifact"`
	Manifest []byte                                  `json:"-"`
}

// ReadSuccessorRollback resolves a recorded release's rollback from the signed
// settlement and independent registry. An open claim must belong to this
// intent. Read access keeps recovery material inspectable after approval
// expiry. Provider writes require a separate authority check.
func (v VerifiedRegistryRehomeBaseline) ReadSuccessorRollback(ctx context.Context, journal *productioncontrol.Journal, intentDigest string,
	registry *IndependentRegistry) (RegistryRehomeSuccessorRollback, error) {
	var none RegistryRehomeSuccessorRollback
	if journal == nil || !digestPattern.MatchString(intentDigest) {
		return none, errors.New("successor rollback requires a recorded release intent")
	}
	intent, raw, err := journal.ReadIntent(ctx, intentDigest)
	if err != nil {
		return none, err
	}
	scope := v.Baseline.Scope
	anchor := v.RollbackAnchor()
	actualDigest, err := intent.Digest()
	if err != nil || intentDigest != actualDigest || intent.VerifyPayload(raw) != nil || intent.Operation != productioncontrol.ComponentRelease ||
		intent.ClusterID != scope.ClusterID || intent.ResourceID != scope.ResourceID || intent.Generation != anchor.Version.Generation ||
		intent.CurrentDigest != anchor.Version.Digest || intent.RollbackDigest != anchor.Version.Digest {
		return none, errors.New("recorded release does not use the applied registry rehome baseline")
	}
	submitted, bundle, err := decodeRegistryRehomeReleaseIntent(productioncontrol.Submission{Intent: intent, Payload: raw})
	if err != nil {
		return none, err
	}
	if submitted.Rollback != anchor || submitted.Record.Key() != v.Baseline.Key {
		return none, errors.New("recorded release does not bind the exact verified rollback")
	}
	if _, err := shadowRegistryRehomeSuccessor(v.verified, v.Baseline, bundle); err != nil {
		return none, err
	}
	check := func() error {
		if v.state.Pending != "" {
			if v.state.Pending != intentDigest {
				return productioncontrol.ErrResourceBusy
			}
			claim, result, err := journal.ReadExecution(ctx, scope, intentDigest)
			if err != nil || result != nil || claim.Fence != v.state.LastFence {
				return errors.Join(productioncontrol.ErrStaleFence, err)
			}
		}
		state, err := journal.ReadResource(ctx, scope)
		if err != nil || state != v.state {
			return errors.Join(productioncontrol.ErrStaleFence, err)
		}
		return nil
	}
	if err := check(); err != nil {
		return none, err
	}
	image, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	if err := check(); err != nil {
		return none, err
	}
	return RegistryRehomeSuccessorRollback{Anchor: anchor, Target: v.Baseline.Current.Target, Artifact: image,
		Manifest: append([]byte(nil), bundle.LKG...)}, nil
}
