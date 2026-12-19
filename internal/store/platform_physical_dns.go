package store

import (
	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func validateProducerPhysicalDNSInputs(state *storeProjection, previous, next platformproducer.Policy, keys bundleauth.Keyring) error {
	return validateProducerQualityInputs(state, previous, next, keys, false)
}

func validateProducerQualityInputs(state *storeProjection, previous, next platformproducer.Policy, keys bundleauth.Keyring, dynamic bool) error {
	validate := platformproducer.ValidatePhysicalDNSOptIn
	if dynamic {
		validate = platformproducer.ValidateDynamicQualityUpdate
	}
	return validateProducerDNSInputChange(state, previous, next, keys, validate)
}

func verifiedProducerInput(read dnsRouteSourceReader, id, digest, kind, scope string, keys bundleauth.Keyring) (model.PlatformArtifact, error) {
	artifact, err := read.artifact(id)
	if err != nil || artifact.ID != id || artifact.ContentHash != digest || artifact.ArtifactKind != kind || artifact.ScopeKey != scope ||
		artifact.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(artifact, keys).Pass {
		return model.PlatformArtifact{}, ErrConflict
	}
	return artifact, nil
}

func validateProducerDNSInputChange(state *storeProjection, previous, next platformproducer.Policy, keys bundleauth.Keyring, validate func(platformproducer.Policy, platformproducer.Policy, model.PlatformArtifact, model.PlatformArtifact, model.PlatformArtifact) error) error {
	read := stateDNSRouteSourceReader(state)
	static, err := verifiedProducerInput(read, previous.StaticIntentArtifactID, previous.StaticIntentDigest, model.PlatformArtifactKindPlatformIntent, previous.TargetScope, keys)
	if err != nil {
		return err
	}
	oldDNS, err := verifiedProducerInput(read, previous.DNSPolicyArtifactID, previous.DNSPolicyDigest, model.PlatformArtifactKindPolicySnapshot, previous.TargetScope, keys)
	if err != nil {
		return err
	}
	newDNS, err := verifiedProducerInput(read, next.DNSPolicyArtifactID, next.DNSPolicyDigest, model.PlatformArtifactKindPolicySnapshot, previous.TargetScope, keys)
	if err != nil {
		return err
	}
	if validate(previous, next, static, oldDNS, newDNS) != nil {
		return ErrConflict
	}
	return nil
}

func validatePhysicalDNSGrayBaseline(state *storeProjection, policy platformproducer.Policy, full model.PlatformArtifactRelease, operation string) error {
	laneKey := platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, policy.TargetScope, "gray")
	lane, found := platformReleaseLaneByKey(state.PlatformReleaseLanes, laneKey)
	if !found {
		return nil
	}
	if lane.Frozen {
		return ErrConflict
	}
	if lane.ActiveReleaseID == "" {
		return nil
	}
	index := platformArtifactReleaseIndex(state.PlatformArtifactReleases, lane.ActiveReleaseID)
	if index < 0 {
		return ErrConflict
	}
	gray := state.PlatformArtifactReleases[index]
	if gray.Status != model.PlatformArtifactReleaseStatusActive || gray.FencingToken != lane.FencingToken {
		return ErrConflict
	}
	// A failed gray still means the new policy reached serving readers.
	if gray.ReleasedAt.After(full.ReleasedAt) && (operation == maintenanceRecovery || gray.VerificationState != model.PlatformArtifactVerificationStateFailed) {
		return ErrConflict
	}
	return nil
}
