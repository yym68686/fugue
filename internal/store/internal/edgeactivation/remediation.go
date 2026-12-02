package edgeactivation

import (
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

const edgeRemediationHeartbeatMaxAge = 60 * time.Second

func NextRemediation(current model.EdgeActivationState, advance model.EdgeRemediationAdvance, instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch, now time.Time) (model.EdgeActivationState, error) {
	if current.RouteAuthority != model.EdgeRouteAuthorityActiveEpoch || (current.Phase != model.EdgeActivationPhaseActive && current.Phase != model.EdgeActivationPhaseEnforced) || current.PlanDigest == "" || current.ReleaseID == "" {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	if advance.ToPhase != model.EdgeRemediationPhaseRollbackPending {
		if err := verifyActiveEpochsForRemediation(instances, epochs, now); err != nil {
			return model.EdgeActivationState{}, err
		}
	}
	latestSequence := uint64(0)
	if current.Remediation != nil {
		latestSequence = current.Remediation.Sequence
	}
	if advance.ExpectedActionSequence != latestSequence {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	next := current
	switch advance.ToPhase {
	case model.EdgeRemediationPhasePrepared:
		if current.Remediation != nil && current.Remediation.Phase != model.EdgeRemediationPhaseVerified {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
		if err := verifyInactiveRemediationTarget(advance.Target, instances, epochs); err != nil {
			return model.EdgeActivationState{}, err
		}
		if current.Remediation != nil && current.Remediation.Nonce == advance.Nonce {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
		for _, previous := range current.RemediationHistory {
			if previous.Nonce == advance.Nonce {
				return model.EdgeActivationState{}, contract.ErrConflict
			}
		}
		if current.Remediation != nil {
			next.RemediationHistory = append(next.RemediationHistory, *current.Remediation)
			if len(next.RemediationHistory) > 64 {
				next.RemediationHistory = append([]model.EdgeRemediationAction(nil), next.RemediationHistory[len(next.RemediationHistory)-64:]...)
			}
		}
		next.Remediation = &model.EdgeRemediationAction{
			Schema: model.EdgeRemediationSchemaV1, Sequence: latestSequence + 1, Phase: model.EdgeRemediationPhasePrepared,
			Nonce: advance.Nonce, ReleaseFence: advance.ReleaseFence, AuthorizationDigest: advance.AuthorizationDigest,
			AuthorizationKeyID: advance.AuthorizationKeyID, AuthorizationKeyGeneration: advance.AuthorizationKeyGeneration, AuthorizationRunnerObservedSecretUID: advance.AuthorizationRunnerObservedSecretUID, AuthorizationRunnerObservedSecretVersion: advance.AuthorizationRunnerObservedSecretVersion,
			ActivationGeneration: current.Generation, PlanDigest: current.PlanDigest, ReleaseID: current.ReleaseID,
			ActiveEvidenceDigest: advance.ActiveEvidenceDigest, PlatformEvidenceDigest: advance.PlatformEvidenceDigest, KubernetesDigest: advance.KubernetesDigest,
			Target: advance.Target, Actor: advance.Actor, CreatedAt: now, UpdatedAt: now,
		}
	case model.EdgeRemediationPhaseCommitted, model.EdgeRemediationPhaseVerified, model.EdgeRemediationPhaseRollbackPending:
		wantCurrent := model.EdgeRemediationPhasePrepared
		if advance.ToPhase == model.EdgeRemediationPhaseVerified || advance.ToPhase == model.EdgeRemediationPhaseRollbackPending {
			wantCurrent = model.EdgeRemediationPhaseCommitted
		}
		if current.Remediation == nil || current.Remediation.Phase != wantCurrent || current.Remediation.Nonce != advance.Nonce || current.Remediation.ReleaseFence != advance.ReleaseFence || current.Remediation.Target != advance.Target || current.Remediation.ActiveEvidenceDigest != advance.ActiveEvidenceDigest || current.Remediation.PlatformEvidenceDigest != advance.PlatformEvidenceDigest || current.Remediation.KubernetesDigest != advance.KubernetesDigest {
			return model.EdgeActivationState{}, contract.ErrConflict
		}
		committed := *current.Remediation
		committed.Phase = advance.ToPhase
		committed.AuthorizationDigest = advance.AuthorizationDigest
		committed.AuthorizationKeyID = advance.AuthorizationKeyID
		committed.AuthorizationKeyGeneration = advance.AuthorizationKeyGeneration
		committed.AuthorizationRunnerObservedSecretUID = advance.AuthorizationRunnerObservedSecretUID
		committed.AuthorizationRunnerObservedSecretVersion = advance.AuthorizationRunnerObservedSecretVersion
		committed.UpdatedAt = now
		next.Remediation = &committed
	default:
		return model.EdgeActivationState{}, contract.ErrInvalidInput
	}
	next.Generation++
	next.UpdatedAt = now
	return next, nil
}

func verifyActiveEpochsForRemediation(instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch, now time.Time) error {
	if len(epochs) == 0 {
		return ErrNotReady
	}
	for _, epoch := range epochs {
		eligible := 0
		for _, instance := range instances {
			if !MatchesEpoch(instance, epoch) {
				continue
			}
			if instance.LastHeartbeatAt.IsZero() || instance.LastHeartbeatAt.After(now.Add(5*time.Second)) || now.Sub(instance.LastHeartbeatAt) > edgeRemediationHeartbeatMaxAge || !instance.EffectiveHealthy || instance.ConsecutiveHealthy < HealthyObservationsRequired || HardFailure(instance) || instance.Node.Draining || model.NormalizeEdgeTLSStatus(instance.Node.TLSStatus) != model.EdgeTLSStatusReady {
				continue
			}
			eligible++
		}
		if epoch.MinHealthyInstances <= 0 || eligible < epoch.MinHealthyInstances {
			return fmt.Errorf("%w: active epoch is not fresh and healthy", ErrNotReady)
		}
	}
	return nil
}

func verifyInactiveRemediationTarget(target model.EdgeRemediationTarget, instances []model.EdgeNodeInstance, epochs []model.EdgeActiveEpoch) error {
	var groupEpoch *model.EdgeActiveEpoch
	for index := range epochs {
		if epochs[index].EdgeGroupID == target.EdgeGroupID {
			if groupEpoch != nil {
				return contract.ErrConflict
			}
			copy := epochs[index]
			groupEpoch = &copy
		}
	}
	if groupEpoch == nil || (target.Slot == groupEpoch.Slot && target.ReleaseEpoch == groupEpoch.ReleaseEpoch) {
		return fmt.Errorf("%w: remediation target is active or has no active peer", contract.ErrConflict)
	}
	if target.FailureClass == model.EdgeRemediationReasonCrashLoop {
		return nil
	}
	for _, instance := range instances {
		if instance.EdgeID == target.EdgeID && instance.EdgeGroupID == target.EdgeGroupID && instance.Slot == target.Slot && instance.InstanceUID == target.InstanceUID && instance.ReleaseEpoch == target.ReleaseEpoch && instance.FailureClass == target.FailureClass && HardFailure(instance) {
			return nil
		}
	}
	return fmt.Errorf("%w: inactive hard-failure evidence is absent", ErrNotReady)
}

func NormalizeRemediation(advance model.EdgeRemediationAdvance) (model.EdgeRemediationAdvance, error) {
	advance.ToPhase = strings.TrimSpace(strings.ToLower(advance.ToPhase))
	advance.ActiveEvidenceDigest = NormalizeEvidenceDigest(advance.ActiveEvidenceDigest)
	advance.PlatformEvidenceDigest = NormalizeEvidenceDigest(advance.PlatformEvidenceDigest)
	advance.KubernetesDigest = NormalizeEvidenceDigest(advance.KubernetesDigest)
	advance.ReleaseFence = NormalizeToken(advance.ReleaseFence, 512)
	advance.Nonce = NormalizeEvidenceDigest(advance.Nonce)
	advance.AuthorizationDigest = NormalizeEvidenceDigest(advance.AuthorizationDigest)
	advance.AuthorizationKeyID = NormalizeToken(advance.AuthorizationKeyID, 128)
	advance.AuthorizationKeyGeneration = NormalizeToken(advance.AuthorizationKeyGeneration, 128)
	advance.AuthorizationRunnerObservedSecretUID = NormalizeToken(advance.AuthorizationRunnerObservedSecretUID, 128)
	advance.AuthorizationRunnerObservedSecretVersion = NormalizeToken(advance.AuthorizationRunnerObservedSecretVersion, 128)
	advance.Actor = strings.TrimSpace(advance.Actor)
	target := &advance.Target
	target.EdgeID = NormalizeID(target.EdgeID)
	target.EdgeGroupID = NormalizeGroupID(target.EdgeGroupID)
	target.Slot = NormalizeSlot(target.Slot, false)
	target.InstanceUID = NormalizeToken(target.InstanceUID, 128)
	target.ReleaseEpoch = NormalizeToken(target.ReleaseEpoch, 256)
	target.DaemonSetName = NormalizeToken(target.DaemonSetName, 253)
	target.DaemonSetUID = NormalizeToken(target.DaemonSetUID, 128)
	target.DaemonSetVersion = NormalizeToken(target.DaemonSetVersion, 128)
	target.FailureClass = strings.TrimSpace(strings.ToLower(target.FailureClass))
	if advance.ExpectedActivationGeneration == 0 || advance.Actor == "" || advance.ReleaseFence == "" || advance.Nonce == "" || advance.AuthorizationDigest == "" || advance.AuthorizationKeyID == "" || advance.AuthorizationKeyGeneration == "" || advance.AuthorizationRunnerObservedSecretUID == "" || advance.AuthorizationRunnerObservedSecretVersion == "" || advance.ActiveEvidenceDigest == "" || advance.PlatformEvidenceDigest == "" || advance.KubernetesDigest == "" || (advance.ToPhase != model.EdgeRemediationPhasePrepared && advance.ToPhase != model.EdgeRemediationPhaseCommitted && advance.ToPhase != model.EdgeRemediationPhaseVerified && advance.ToPhase != model.EdgeRemediationPhaseRollbackPending) || target.EdgeID == "" || target.EdgeGroupID == "" || target.Slot == "" || target.InstanceUID == "" || target.ReleaseEpoch == "" || target.DaemonSetName == "" || target.DaemonSetUID == "" || target.DaemonSetVersion == "" || !validEdgeRemediationFailure(target.FailureClass) {
		return model.EdgeRemediationAdvance{}, contract.ErrInvalidInput
	}
	return advance, nil
}

func validEdgeRemediationFailure(value string) bool {
	switch value {
	case model.EdgeInstanceFailureSignatureInvalid, model.EdgeInstanceFailureMaxStaleExceeded, model.EdgeInstanceFailureIdentityDrift, model.EdgeRemediationReasonCrashLoop:
		return true
	default:
		return false
	}
}
