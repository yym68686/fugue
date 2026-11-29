package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"errors"
	"math"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
)

// RegistryRehomeSuccessorRecovery is the verified current release and its
// immediate verified predecessor after a release from the relocated baseline.
// Its manifests are intended for exact, read-only recovery planning.
type RegistryRehomeSuccessorRecovery struct {
	Claim                productioncontrol.Claim                 `json:"claim"`
	CurrentVersion       productioncontrol.Version               `json:"currentVersion"`
	CurrentRecord        ReleaseRecord                           `json:"currentRecord"`
	CurrentTarget        declarativerelease.TargetIdentity       `json:"currentTarget"`
	CurrentArtifact      declarativerelease.RegistryVerification `json:"currentArtifact"`
	RollbackAnchor       RegistryRehomeRollbackAnchor            `json:"rollbackAnchor"`
	RollbackTarget       declarativerelease.TargetIdentity       `json:"rollbackTarget"`
	RollbackArtifact     declarativerelease.RegistryVerification `json:"rollbackArtifact"`
	ServingEvidence      string                                  `json:"servingEvidenceDigest"`
	WriteClosureEvidence string                                  `json:"writeClosureEvidenceDigest"`
	TerminalWitness      string                                  `json:"terminalWitnessDigest"`
	CurrentManifest      []byte                                  `json:"-"`
	RollbackManifest     []byte                                  `json:"-"`
}

func (v VerifiedRegistryRehomeBaseline) withVersion(ctx context.Context, j *productioncontrol.Journal,
	version productioncontrol.Version) (VerifiedRegistryRehomeBaseline, error) {
	v.applied = nil
	if v.matchesBaseline(version) {
		return v, nil
	}
	if v.witnesses == nil || version.Generation <= v.Baseline.Version().Generation {
		return VerifiedRegistryRehomeBaseline{}, errors.New("release version lacks its independent settlement evidence")
	}
	ref, err := j.ReadAppliedReleaseIntent(ctx, v.Baseline.Scope, version)
	if err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	intent, raw, err := j.ReadIntent(ctx, ref)
	if err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	payload, bundle, err := decodeRegistryRehomeReleaseIntent(productioncontrol.Submission{Intent: intent, Payload: raw})
	root := v.Baseline
	if err != nil || intent.ClusterID != root.Scope.ClusterID || intent.ResourceID != root.Scope.ResourceID || intent.Generation == math.MaxInt64 ||
		payload.Rollback.BundleDigest != root.RecoveryBundle || payload.Rollback.Version.Generation < root.Version().Generation ||
		payload.Record.Key() != root.Key || bundle.Prepared.Prewrite.Primary != root.Workload || intent.TargetDigest != version.Digest {
		return VerifiedRegistryRehomeBaseline{}, errors.Join(errors.New("settled release does not descend from the enrolled registry rehome"), err)
	}
	if bundle.Artifact.ReceiptDigest == "" && (payload.Restore == nil || bundle.Prepared.Forward != root.Current.Target ||
		bundle.Prepared.ArtifactDigest != root.Current.Artifact.SourceReceiptDigest) {
		return VerifiedRegistryRehomeBaseline{}, errors.New("settled release does not match the independently imported artifact")
	}
	claim, result, err := j.ReadExecution(ctx, root.Scope, ref)
	if err != nil || result == nil || result.Outcome != productioncontrol.Applied ||
		result.Verified != (productioncontrol.Version{Generation: intent.Generation + 1, Digest: intent.TargetDigest}) ||
		result.Verified.Generation > version.Generation {
		return VerifiedRegistryRehomeBaseline{}, errors.Join(errors.New("release does not have an exact applied journal result"), err)
	}
	proof, err := j.VerifyRetainedReleaseWitness(ctx, claim, *result, v.witnesses, "provider-observer", v.observer)
	if err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	if err := j.VerifyReleaseLaunch(ctx, claim); err != nil {
		return VerifiedRegistryRehomeBaseline{}, err
	}
	payload.Files = nil
	v.applied = &journalReleasePredecessor{claim: claim, result: *result, payload: payload, bundle: bundle, witness: proof}
	return v, nil
}

// ReadRegistryRehomeSuccessorRecovery restores the exact approved bytes of
// a settled current release and independently verifies its two images.
// An open later claim does not displace the last verified release.
func ReadRegistryRehomeSuccessorRecovery(ctx context.Context, j *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, recoveryRaw []byte, bundlePin, appliedIntent string, witnesses productioncontrol.WitnessReader,
	registry *IndependentRegistry) (RegistryRehomeSuccessorRecovery, error) {
	var none RegistryRehomeSuccessorRecovery
	v, err := LoadRegistryRehomeReleaseHead(ctx, j, scope, observer, recoveryRaw, bundlePin, witnesses)
	if err != nil {
		return none, err
	}
	if v.applied == nil || v.applied.claim.IntentDigest != appliedIntent {
		return none, errors.New("journal does not retain this applied release as its last verified content")
	}
	current := v.applied
	submitted, bundle := current.payload, current.bundle
	prior, err := v.withVersion(ctx, j, submitted.Rollback.Version)
	if err != nil {
		return none, err
	}
	if err := prior.validateBoundSuccessor(ctx, j, submitted, bundle); err != nil {
		return none, err
	}
	forward, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	rollback, err := prior.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	head, err := j.ReadResource(ctx, scope)
	if err != nil || head != v.state {
		return none, errors.Join(errors.New("verified release head changed while recovering its artifacts"), err)
	}
	return RegistryRehomeSuccessorRecovery{
		Claim: current.claim, CurrentVersion: head.LastVerified, CurrentRecord: submitted.Record, CurrentTarget: bundle.Prepared.Forward,
		CurrentArtifact: forward, CurrentManifest: bundle.Forward, RollbackAnchor: submitted.Rollback, RollbackTarget: bundle.Prepared.LKG,
		RollbackArtifact: rollback, RollbackManifest: bundle.LKG, ServingEvidence: current.witness.ObservationDigest,
		WriteClosureEvidence: current.witness.AuthorityDigest, TerminalWitness: current.result.EvidenceDigest,
	}, nil
}
