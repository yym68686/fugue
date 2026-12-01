package releaseguardian

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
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
	Restore  *registryRehomeRestore       `json:"restoreVerified,omitempty"`
	Record   ReleaseRecord                `json:"proposedRecord"`
	Files    map[string][]byte            `json:"files"`
}

type registryRehomeRestore struct {
	Anchor RegistryRehomeRollbackAnchor      `json:"anchor"`
	Target declarativerelease.TargetIdentity `json:"target"`
}

type RegistryRehomeSuccessorReview struct {
	Rollback       RegistryRehomeRollbackAnchor        `json:"rollback"`
	Restore        *registryRehomeRestore              `json:"restoreVerified,omitempty"`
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
	return &RegistryRehomeSuccessorReview{Rollback: payload.Rollback, Restore: payload.Restore, Workload: bundle.Prepared.Prewrite.Primary,
		Forward: bundle.Prepared.Forward, RollbackTarget: bundle.Prepared.LKG, ExecutionPlan: bundle.Prepared.PlanDigest,
		Artifact: bundle.Prepared.ArtifactDigest}, nil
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
	var target *declarativerelease.TargetIdentity
	if restore := payload.Restore; restore != nil {
		r := restore.Anchor
		if r.Version.Generation < 1 || r.Version.Generation >= a.Version.Generation || r.Version.Digest == a.Version.Digest ||
			!digestPattern.MatchString(r.Version.Digest) || !digestPattern.MatchString(r.IntentDigest) ||
			r.BundleDigest != a.BundleDigest || !digestPattern.MatchString(r.AppliedProof) {
			return registryRehomeReleaseIntent{}, ExecutionBundle{}, errors.New("invalid verified restore anchor")
		}
		target = &restore.Target
	}
	bundle, err := decodeRegistryRehomeExecutionBundle(payload.Files, payload.Record.Key(), target)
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
	bundle, err := decodeRegistryRehomeExecutionBundle(files, v.Baseline.Key, nil)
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
	return v.draftSuccessorIntent(ctx, journal, request, payload)
}

func (v VerifiedRegistryRehomeBaseline) draftSuccessorIntent(ctx context.Context, journal *productioncontrol.Journal, request string,
	payload registryRehomeReleaseIntent) (productioncontrol.Submission, error) {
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
	if !digestPattern.MatchString(anchor.AppliedProof) || !v.matchesBaseline(anchor.Version) || anchor.Version.Generation > math.MaxInt64-2 {
		return registryRehomeReleaseIntent{}, errors.New("successor requires an applied registry rehome baseline")
	}
	if err := v.checkSuccessorBundle(bundle); err != nil {
		return registryRehomeReleaseIntent{}, err
	}
	record, err := bundle.ReleaseRecord(v.Baseline.Key, anchor.Version.Digest)
	if err != nil {
		return registryRehomeReleaseIntent{}, err
	}
	return registryRehomeReleaseIntent{Rollback: anchor, Record: record, Files: bundle.Files}, nil
}

type RegistryRehomeSuccessorRollback struct {
	Anchor              RegistryRehomeRollbackAnchor            `json:"anchor"`
	LastVerifiedVersion productioncontrol.Version               `json:"lastVerifiedVersion"`
	Target              declarativerelease.TargetIdentity       `json:"target"`
	Artifact            declarativerelease.RegistryVerification `json:"artifact"`
	Manifest            []byte                                  `json:"-"`
}

// ReadRegistryRehomeSuccessorRollback resolves a release's rollback from the
// signed settlement and independent registry. A completed execution retains
// access to its rollback even after the verified head advances. The returned
// version describes an observation and confers no provider write authority.
func ReadRegistryRehomeSuccessorRollback(ctx context.Context, journal *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, recoveryRaw []byte, bundlePin, intentDigest string, registry *IndependentRegistry,
	witnesses productioncontrol.WitnessReader) (RegistryRehomeSuccessorRollback, error) {
	verified, err := loadAppliedRegistryRehomeBaseline(ctx, journal, scope, observer, recoveryRaw, bundlePin)
	if err != nil {
		return RegistryRehomeSuccessorRollback{}, err
	}
	verified.witnesses = witnesses
	return verified.readSuccessorRollback(ctx, journal, intentDigest, registry)
}

func (v VerifiedRegistryRehomeBaseline) readSuccessorRollback(ctx context.Context, journal *productioncontrol.Journal, intentDigest string,
	registry *IndependentRegistry) (RegistryRehomeSuccessorRollback, error) {
	var none RegistryRehomeSuccessorRollback
	release, err := v.readSuccessor(ctx, journal, intentDigest)
	if err != nil {
		return none, err
	}
	intent, bundle := release.intent, release.bundle
	scope := v.Baseline.Scope
	version := productioncontrol.Version{Generation: intent.Generation, Digest: intent.CurrentDigest}
	prior, err := v.withVersion(ctx, journal, version)
	if err != nil {
		return none, err
	}
	anchor := prior.rollbackAnchor(version)
	check := func() error {
		claim, result, err := journal.ReadExecution(ctx, scope, intentDigest)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		state, err := journal.ReadResource(ctx, scope)
		if err != nil || state != v.state {
			return errors.Join(productioncontrol.ErrStaleFence, err)
		}
		if result != nil && claim.Fence <= state.LastFence && state.Pending != intentDigest {
			return nil
		}
		if state.LastVerified != anchor.Version {
			return productioncontrol.ErrStaleFence
		}
		switch state.Pending {
		case "":
			if claim.Fence != 0 {
				return productioncontrol.ErrStaleFence
			}
		case intentDigest:
			if result != nil || claim.Fence != state.LastFence {
				return productioncontrol.ErrStaleFence
			}
		default:
			return productioncontrol.ErrResourceBusy
		}
		return nil
	}
	if err := check(); err != nil {
		return none, err
	}
	image, err := prior.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	if err := check(); err != nil {
		return none, err
	}
	_, target, _, _, _ := prior.currentRelease()
	return RegistryRehomeSuccessorRollback{Anchor: anchor, LastVerifiedVersion: v.state.LastVerified, Target: target, Artifact: image,
		Manifest: append([]byte(nil), bundle.LKG...)}, nil
}

type recordedRegistryRehomeSuccessor struct {
	intent  productioncontrol.Intent
	raw     []byte
	restore *registryRehomeRestore
	bundle  ExecutionBundle
}

func (v VerifiedRegistryRehomeBaseline) readSuccessor(ctx context.Context, journal *productioncontrol.Journal, intentDigest string) (recordedRegistryRehomeSuccessor, error) {
	var none recordedRegistryRehomeSuccessor
	if journal == nil || !digestPattern.MatchString(intentDigest) {
		return none, errors.New("successor requires a recorded release intent")
	}
	intent, raw, err := journal.ReadIntent(ctx, intentDigest)
	if err != nil {
		return none, err
	}
	scope := v.Baseline.Scope
	version := productioncontrol.Version{Generation: intent.Generation, Digest: intent.CurrentDigest}
	actualDigest, err := intent.Digest()
	if err != nil || intentDigest != actualDigest || intent.VerifyPayload(raw) != nil || intent.Operation != productioncontrol.ComponentRelease ||
		intent.ClusterID != scope.ClusterID || intent.ResourceID != scope.ResourceID || version.Generation > math.MaxInt64-2 ||
		intent.RollbackDigest != version.Digest {
		return none, errors.New("recorded release does not bind a valid predecessor in the enrolled journal scope")
	}
	submitted, bundle, err := decodeRegistryRehomeReleaseIntent(productioncontrol.Submission{Intent: intent, Payload: raw})
	if err != nil {
		return none, err
	}
	prior, err := v.withVersion(ctx, journal, version)
	if err != nil {
		return none, err
	}
	if err := prior.validateBoundSuccessor(ctx, journal, submitted, bundle); err != nil {
		return none, err
	}
	return recordedRegistryRehomeSuccessor{intent: intent, raw: raw, restore: submitted.Restore, bundle: bundle}, nil
}

func (v VerifiedRegistryRehomeBaseline) validateBoundSuccessor(ctx context.Context, journal *productioncontrol.Journal,
	submitted registryRehomeReleaseIntent, bundle ExecutionBundle) error {
	if submitted.Rollback != v.rollbackAnchor(submitted.Rollback.Version) || submitted.Record.Key() != v.Baseline.Key {
		return errors.New("recorded release does not bind the exact verified rollback")
	}
	if submitted.Restore != nil {
		return v.validateVerifiedRollback(ctx, journal, *submitted.Restore, bundle)
	}
	return v.checkSuccessorBundle(bundle)
}

func (v VerifiedRegistryRehomeBaseline) checkSuccessorBundle(bundle ExecutionBundle) error {
	source, target, manifest, _, _ := v.currentRelease()
	if _, err := checkRegistryRehomeSuccessorBundle(v.Baseline, source, manifest, target, bundle); err != nil {
		return err
	}
	_, err := v.bindStaticCompanions(bundle.Prepared, bundle.Forward, bundle.LKG)
	return err
}
