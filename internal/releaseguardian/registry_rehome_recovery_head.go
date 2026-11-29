package releaseguardian

import (
	"context"
	"crypto/ed25519"
	"errors"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
)

// RegistryRehomeSuccessorRecovery is the verified current release and its
// historical rollback after the first successful release from the relocated
// baseline. Its manifests are intended for exact, read-only recovery planning.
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

// ReadRegistryRehomeSuccessorRecovery restores the exact approved bytes of
// a settled current release from the journal and independently verifies the
// two images. It only accepts the first successor contract. An open later
// claim does not invalidate the last verified release.
func ReadRegistryRehomeSuccessorRecovery(ctx context.Context, j *productioncontrol.Journal, scope productioncontrol.Scope,
	observer ed25519.PublicKey, recoveryRaw []byte, bundlePin, appliedIntent string, witnesses productioncontrol.WitnessReader,
	registry *IndependentRegistry) (RegistryRehomeSuccessorRecovery, error) {
	var none RegistryRehomeSuccessorRecovery
	v, err := loadAppliedRegistryRehomeBaseline(ctx, j, scope, observer, recoveryRaw, bundlePin)
	if err != nil {
		return none, err
	}
	intent, payload, bundle, err := v.readSuccessor(ctx, j, appliedIntent)
	if err != nil {
		return none, err
	}
	claim, result, err := j.ReadExecution(ctx, scope, appliedIntent)
	current := productioncontrol.Version{Generation: intent.Generation + 1, Digest: intent.TargetDigest}
	if err != nil || result == nil || result.Outcome != productioncontrol.Applied || result.Verified != current ||
		v.state.LastVerified.Digest != current.Digest || v.state.LastVerified.Generation < current.Generation {
		return none, errors.Join(errors.New("journal does not retain this applied release as its last verified content"), err)
	}
	proof, err := j.VerifyRetainedReleaseWitness(ctx, claim, *result, witnesses, "provider-observer", observer)
	if err != nil {
		return none, err
	}
	if err := j.VerifyReleaseLaunch(ctx, claim); err != nil {
		return none, err
	}
	forward, err := registry.VerifyRuntimeArtifact(ctx, bundle.Artifact)
	if err != nil {
		return none, err
	}
	rollback, err := v.VerifyCurrentArtifact(ctx, registry)
	if err != nil {
		return none, err
	}
	submitted, _, err := decodeRegistryRehomeReleaseIntent(productioncontrol.Submission{Intent: intent, Payload: payload})
	if err != nil {
		return none, err
	}
	head, err := j.ReadResource(ctx, scope)
	if err != nil || head != v.state {
		return none, errors.Join(errors.New("verified release head changed while recovering its artifacts"), err)
	}
	return RegistryRehomeSuccessorRecovery{
		Claim: claim, CurrentVersion: head.LastVerified, CurrentRecord: submitted.Record, CurrentTarget: bundle.Prepared.Forward,
		CurrentArtifact: forward, CurrentManifest: bundle.Forward, RollbackAnchor: submitted.Rollback, RollbackTarget: bundle.Prepared.LKG,
		RollbackArtifact: rollback, RollbackManifest: bundle.LKG, ServingEvidence: proof.ObservationDigest,
		WriteClosureEvidence: proof.AuthorityDigest, TerminalWitness: result.EvidenceDigest,
	}, nil
}
