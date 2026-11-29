package apprelease

import (
	"strings"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
)

func (s Repository) NormalizeRelease(release model.AppRelease) (model.AppRelease, error) {
	now := time.Now().UTC()
	release.ID = strings.TrimSpace(release.ID)
	if release.ID == "" {
		release.ID = model.NewID("apprel")
	}
	release.TenantID = strings.TrimSpace(release.TenantID)
	release.AppID = strings.TrimSpace(release.AppID)
	release.Role = releasevalues.NormalizeRole(release.Role)
	release.Status = releasevalues.NormalizeStatus(release.Status)
	release.SourceRef = strings.TrimSpace(release.SourceRef)
	release.ResolvedImageRef = strings.TrimSpace(release.ResolvedImageRef)
	release.UpstreamURL = strings.TrimSpace(release.UpstreamURL)
	release.RuntimeID = strings.TrimSpace(release.RuntimeID)
	release.DeploymentName = strings.TrimSpace(release.DeploymentName)
	release.ServiceName = strings.TrimSpace(release.ServiceName)
	release.StatusReason = strings.TrimSpace(release.StatusReason)
	release.RollbackTargetID = strings.TrimSpace(release.RollbackTargetID)
	release.ReleaseMessage = strings.TrimSpace(release.ReleaseMessage)
	if release.TenantID == "" || release.AppID == "" || release.Role == "" || release.Status == "" {
		return model.AppRelease{}, s.invalidInput
	}
	if release.CreatedAt.IsZero() {
		release.CreatedAt = now
	}
	release.UpdatedAt = now
	return release, nil
}

func (s Repository) NormalizeTraffic(policy model.AppTrafficPolicy) (model.AppTrafficPolicy, error) {
	now := time.Now().UTC()
	policy.ID = strings.TrimSpace(policy.ID)
	if policy.ID == "" {
		policy.ID = model.NewID("apptp")
	}
	policy.TenantID = strings.TrimSpace(policy.TenantID)
	policy.AppID = strings.TrimSpace(policy.AppID)
	policy.Mode = normalizeTrafficMode(policy.Mode)
	policy.StableReleaseID = strings.TrimSpace(policy.StableReleaseID)
	policy.CandidateReleaseID = strings.TrimSpace(policy.CandidateReleaseID)
	policy.StickyHeader = strings.TrimSpace(policy.StickyHeader)
	policy.StickyCookie = strings.TrimSpace(policy.StickyCookie)
	policy.UpdatedByType = strings.TrimSpace(policy.UpdatedByType)
	policy.UpdatedByID = strings.TrimSpace(policy.UpdatedByID)
	if policy.TenantID == "" || policy.AppID == "" || policy.Mode == "" {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	if policy.StableWeight < 0 || policy.CandidateWeight < 0 || policy.StableWeight+policy.CandidateWeight != 100 {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	if policy.Mode != model.AppTrafficModeSingle && policy.CandidateWeight > 0 && policy.CandidateReleaseID == "" {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	if policy.StableWeight > 0 && policy.StableReleaseID == "" {
		return model.AppTrafficPolicy{}, s.invalidInput
	}
	if policy.CreatedAt.IsZero() {
		policy.CreatedAt = now
	}
	policy.UpdatedAt = now
	return policy, nil
}

func normalizeTrafficMode(mode string) string {
	switch mode = strings.ToLower(strings.TrimSpace(mode)); mode {
	case model.AppTrafficModeSingle, model.AppTrafficModeCanary, model.AppTrafficModeWeighted, model.AppTrafficModePaused:
		return mode
	default:
		return model.AppTrafficModeSingle
	}
}
