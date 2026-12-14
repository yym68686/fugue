// Package contract defines release and traffic values shared by commands and storage.
package contract

import (
	"strings"
	"time"

	"fugue/internal/model"
)

type Promotion struct {
	InitialStable  *model.AppRelease
	TenantID       string
	AppID          string
	ReleaseID      string
	ActorType      string
	ActorID        string
	Weight         int
	At             time.Time
	RetentionUntil *time.Time
}

type TrafficRestoration struct {
	InitialStable    *model.AppRelease
	TenantID         string
	AppID            string
	ActorType        string
	ActorID          string
	AbortedReleaseID string
	MarkFailed       bool
	Reason           string
}

func IsRetired(release model.AppRelease) bool {
	return release.Status == model.AppReleaseStatusRetired || release.Role == model.AppReleaseRoleRetired
}

func NormalizeRole(role string) string {
	switch role = strings.ToLower(strings.TrimSpace(role)); role {
	case model.AppReleaseRoleStable, model.AppReleaseRoleCandidate, model.AppReleaseRolePrevious, model.AppReleaseRoleRetired:
		return role
	default:
		return ""
	}
}

func NormalizeStatus(status string) string {
	switch status = strings.ToLower(strings.TrimSpace(status)); status {
	case model.AppReleaseStatusCreating, model.AppReleaseStatusReady, model.AppReleaseStatusServing, model.AppReleaseStatusDraining, model.AppReleaseStatusFailed, model.AppReleaseStatusRetired:
		return status
	default:
		return model.AppReleaseStatusReady
	}
}

// Promoted is a single database observation. A split policy has no sole
// serving release and cannot authorize a canonical handoff.
type Promoted struct {
	Policy  model.AppTrafficPolicy
	Release model.AppRelease
}

func (p Promoted) Single() bool {
	policy := p.Policy
	return policy.Mode == model.AppTrafficModeSingle && policy.StableReleaseID != "" &&
		policy.StableWeight == 100 && policy.CandidateWeight == 0 && policy.CandidateReleaseID == ""
}

func (p Promoted) Serving() bool {
	r := p.Release
	return p.Single() && p.Policy.StableReleaseID == r.ID && p.Policy.TenantID == r.TenantID &&
		p.Policy.AppID == r.AppID && r.Role == model.AppReleaseRoleStable &&
		r.Status == model.AppReleaseStatusServing && r.RetiredAt == nil
}

// InvalidTrafficInput carries a safe validation message for the API caller.
type InvalidTrafficInput string

func (e InvalidTrafficInput) Error() string { return string(e) }

type TrafficPatch struct {
	InitialStable      *model.AppRelease
	Mode               string
	StableReleaseID    string
	CandidateReleaseID string
	StableWeight       *int
	CandidateWeight    *int
	StickyHeader       string
	StickyCookie       string
}

// AlignCanonicalStable preserves the executable identity of a bound revision.
// Baseline selection additionally preserves its verified endpoint unchanged.
func AlignCanonicalStable(release, desired model.AppRelease) model.AppRelease {
	if release.RevisionWorkload == nil {
		release.SourceRef = desired.SourceRef
		release.ResolvedImageRef = desired.ResolvedImageRef
		release.RuntimeID = desired.RuntimeID
		release.SpecSnapshot = desired.SpecSnapshot
	}
	if release.Role != model.AppReleaseRoleStable || release.Status == "" || release.Status == model.AppReleaseStatusFailed || release.Status == model.AppReleaseStatusRetired || release.Status == model.AppReleaseStatusDraining {
		release.Status = model.AppReleaseStatusReady
	}
	release.Role = model.AppReleaseRoleStable
	release.UpstreamURL = desired.UpstreamURL
	release.DeploymentName = desired.DeploymentName
	release.ServiceName = desired.ServiceName
	release.StatusReason = ""
	if desired.ReleaseMessage != "" {
		release.ReleaseMessage = desired.ReleaseMessage
	}
	if release.ReadyAt == nil {
		release.ReadyAt = desired.ReadyAt
	}
	return release
}
