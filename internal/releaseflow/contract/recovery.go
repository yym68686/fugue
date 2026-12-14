package contract

import (
	"crypto/sha256"
	"fmt"

	"fugue/internal/model"
)

// The same scoped identity is used before a creation receipt exists and
// when recovering from a crash. It must fit in a Kubernetes label.
func CandidateID(op model.Operation) string {
	digest := sha256.Sum256([]byte(op.TenantID + "\x00" + op.AppID + "\x00" + op.ID))
	return fmt.Sprintf("apprel_op_%x", digest[:24])
}

type RolloutRecovery struct {
	Candidate        model.AppRelease
	Rollback         model.AppRelease
	Weight           int
	AlreadyPromoted  bool
	PromotionPending bool
}

// RecoverSelection validates one consistent observation. It is never a
// substitute for the live transaction and execution checks on promotion.
func RecoverSelection(candidate, rollback model.AppRelease, policy model.AppTrafficPolicy) (*RolloutRecovery, error) {
	if candidate.ID == "" || rollback.ID == "" || candidate.ID == rollback.ID || candidate.AppID != rollback.AppID || candidate.TenantID != rollback.TenantID ||
		rollback.SpecSnapshot == nil || IsRetired(rollback) || rollback.RetiredAt != nil || candidate.RetiredAt != nil {
		return nil, fmt.Errorf("rollout release or rollback target is unavailable")
	}
	if candidate.RollbackTargetID != "" && candidate.RollbackTargetID != rollback.ID {
		return nil, fmt.Errorf("rollout rollback identity differs")
	}
	if candidate.Role != model.AppReleaseRoleCandidate && candidate.Role != model.AppReleaseRoleStable {
		return nil, fmt.Errorf("rollout release is no longer a candidate or stable")
	}
	switch candidate.Status {
	case model.AppReleaseStatusCreating, model.AppReleaseStatusReady, model.AppReleaseStatusServing:
	default:
		return nil, fmt.Errorf("rollout release cannot resume from %s", candidate.Status)
	}
	if policy.AppID != candidate.AppID || policy.TenantID != candidate.TenantID || policy.StableWeight+policy.CandidateWeight != 100 {
		return nil, fmt.Errorf("rollout traffic ownership or weights differ")
	}
	out := &RolloutRecovery{Candidate: candidate, Rollback: rollback}
	selected := Promoted{Policy: policy, Release: candidate}
	if selected.Serving() {
		out.AlreadyPromoted = true
		return out, nil
	}
	canary := policy.Mode == model.AppTrafficModeCanary && policy.CandidateReleaseID == candidate.ID && policy.CandidateWeight > 0 && policy.CandidateWeight < 100
	if policy.StableReleaseID != rollback.ID || (!selected.Single() && !canary) {
		return nil, fmt.Errorf("traffic no longer belongs to the resumed rollout")
	}
	out.Weight = policy.CandidateWeight
	// Legacy split writers could commit the release before traffic. Remove
	// only after those writers are retired and their resumable operations
	// have completed. The caller must still pass a new gate before promotion.
	out.PromotionPending = candidate.Role == model.AppReleaseRoleStable && candidate.Status == model.AppReleaseStatusServing
	return out, nil
}
