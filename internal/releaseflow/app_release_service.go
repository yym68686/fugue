package releaseflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	storecontract "fugue/internal/store/contract"
)

type AppReleaseStore interface {
	CreateAppRelease(model.AppRelease) (model.AppRelease, error)
	PromoteAppRelease(context.Context, releasevalues.Promotion) (model.AppTrafficPolicy, error)
	RestoreAppReleaseTraffic(context.Context, releasevalues.TrafficRestoration) (model.AppTrafficPolicy, error)
	GetAppRelease(tenantID string, platformAdmin bool, releaseID string) (model.AppRelease, error)
	ListAppReleases(model.AppReleaseFilter) ([]model.AppRelease, error)
	GetAppTrafficPolicy(tenantID string, platformAdmin bool, appID string) (model.AppTrafficPolicy, error)
	InitializeAppTrafficPolicy(context.Context, model.AppTrafficPolicy) (model.AppTrafficPolicy, error)
	PatchAppTrafficPolicy(context.Context, model.Principal, model.App, releasevalues.TrafficPatch) (model.AppTrafficPolicy, error)
}

type AppReleaseService struct {
	Store             AppReleaseStore
	Now               func() time.Time
	ServiceURLForApp  func(context.Context, model.App) string
	DefaultStickyName string
}

type CreateReleaseRequest struct {
	Role             string
	SourceRef        string
	ResolvedImageRef string
	UpstreamURL      string
	RuntimeID        string
	DeploymentName   string
	ServiceName      string
	Status           string
	StatusReason     string
	RollbackTargetID string
	ReleaseMessage   string
	RetentionUntil   *time.Time
	SpecSnapshot     *model.AppSpec
}

func (s AppReleaseService) EnsureStableTrafficPolicy(ctx context.Context, principal model.Principal, app model.App) (model.AppTrafficPolicy, error) {
	if s.Store == nil {
		return model.AppTrafficPolicy{}, fmt.Errorf("app release store is nil")
	}
	if policy, err := s.Store.GetAppTrafficPolicy(principal.TenantID, principal.IsPlatformAdmin(), app.ID); err == nil {
		return policy, nil
	} else if !errors.Is(err, storecontract.ErrNotFound) {
		return model.AppTrafficPolicy{}, err
	}
	stable, err := s.EnsureStableRelease(ctx, app)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	stickyCookie := strings.TrimSpace(s.DefaultStickyName)
	if stickyCookie == "" {
		stickyCookie = "Fugue-Release-Stickiness"
	}
	return s.Store.InitializeAppTrafficPolicy(ctx, model.AppTrafficPolicy{
		TenantID:        app.TenantID,
		AppID:           app.ID,
		Mode:            model.AppTrafficModeSingle,
		StableReleaseID: stable.ID,
		StableWeight:    100,
		CandidateWeight: 0,
		StickyCookie:    stickyCookie,
		UpdatedByType:   principal.ActorType,
		UpdatedByID:     principal.ActorID,
	})
}

func (s AppReleaseService) EnsureStableRelease(ctx context.Context, app model.App) (model.AppRelease, error) {
	if s.Store == nil {
		return model.AppRelease{}, fmt.Errorf("app release store is nil")
	}
	releases, err := s.Store.ListAppReleases(model.AppReleaseFilter{
		TenantID:      app.TenantID,
		AppID:         app.ID,
		Role:          model.AppReleaseRoleStable,
		PlatformAdmin: true,
	})
	if err != nil {
		return model.AppRelease{}, err
	}
	if len(releases) > 0 {
		return releases[0], nil
	}
	status := model.AppReleaseStatusReady
	if app.Status.CurrentReplicas <= 0 {
		status = model.AppReleaseStatusCreating
	}
	now := s.now()
	spec := app.Spec
	return s.Store.CreateAppRelease(CanonicalStableTarget(app, model.AppRelease{
		TenantID:         app.TenantID,
		AppID:            app.ID,
		Role:             model.AppReleaseRoleStable,
		SourceRef:        AppReleaseSourceRef(app),
		ResolvedImageRef: app.Spec.Image,
		UpstreamURL:      s.serviceURLForApp(ctx, app),
		RuntimeID:        app.Spec.RuntimeID,
		Status:           status,
		SpecSnapshot:     &spec,
		ReadyAt:          &now,
	}))
}

func (s AppReleaseService) CreateRelease(ctx context.Context, app model.App, req CreateReleaseRequest) (model.AppRelease, error) {
	if s.Store == nil {
		return model.AppRelease{}, fmt.Errorf("app release store is nil")
	}
	role := releasevalues.NormalizeRole(req.Role)
	if role == "" {
		role = model.AppReleaseRoleCandidate
	}
	status := releasevalues.NormalizeStatus(req.Status)
	upstreamURL := strings.TrimSpace(req.UpstreamURL)
	if role == model.AppReleaseRoleStable && upstreamURL == "" {
		upstreamURL = s.serviceURLForApp(ctx, app)
	}
	if status == model.AppReleaseStatusReady && upstreamURL == "" && role == model.AppReleaseRoleCandidate {
		status = model.AppReleaseStatusCreating
	}
	var readyAt *time.Time
	if status == model.AppReleaseStatusReady || status == model.AppReleaseStatusServing {
		now := s.now()
		readyAt = &now
	}
	specSnapshot := req.SpecSnapshot
	if specSnapshot == nil && role == model.AppReleaseRoleStable {
		spec := app.Spec
		specSnapshot = &spec
	}
	return s.Store.CreateAppRelease(CanonicalStableTarget(app, model.AppRelease{
		TenantID:         app.TenantID,
		AppID:            app.ID,
		Role:             role,
		SourceRef:        firstNonEmpty(req.SourceRef, AppReleaseSourceRef(app)),
		ResolvedImageRef: strings.TrimSpace(req.ResolvedImageRef),
		UpstreamURL:      upstreamURL,
		RuntimeID:        firstNonEmpty(req.RuntimeID, app.Spec.RuntimeID),
		DeploymentName:   strings.TrimSpace(req.DeploymentName),
		ServiceName:      strings.TrimSpace(req.ServiceName),
		Status:           status,
		StatusReason:     strings.TrimSpace(req.StatusReason),
		RollbackTargetID: strings.TrimSpace(req.RollbackTargetID),
		ReleaseMessage:   strings.TrimSpace(req.ReleaseMessage),
		RetentionUntil:   req.RetentionUntil,
		SpecSnapshot:     specSnapshot,
		ReadyAt:          readyAt,
	}))
}

func (s AppReleaseService) PatchTrafficPolicy(ctx context.Context, principal model.Principal, app model.App, patch releasevalues.TrafficPatch) (model.AppTrafficPolicy, error) {
	if _, err := s.EnsureStableTrafficPolicy(ctx, principal, app); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return s.Store.PatchAppTrafficPolicy(ctx, principal, app, patch)
}

func (s AppReleaseService) PromoteRelease(ctx context.Context, principal model.Principal, app model.App, release model.AppRelease, candidateWeight int) (model.AppTrafficPolicy, error) {
	if candidateWeight < 0 || candidateWeight > 100 {
		return model.AppTrafficPolicy{}, releasevalues.InvalidTrafficInput("candidate_weight must be between 0 and 100")
	}
	current, err := s.Store.GetAppRelease(app.TenantID, false, release.ID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	if current.AppID != app.ID || releasevalues.IsRetired(current) {
		return model.AppTrafficPolicy{}, storecontract.ErrConflict
	}
	if _, err := s.EnsureStableTrafficPolicy(ctx, principal, app); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	now := s.now()
	return s.Store.PromoteAppRelease(ctx, releasevalues.Promotion{
		TenantID: app.TenantID, AppID: app.ID, ReleaseID: current.ID,
		ActorType: principal.ActorType, ActorID: principal.ActorID,
		Weight: candidateWeight, At: now, RetentionUntil: releaseRetentionUntil(app, now),
	})
}

func (s AppReleaseService) AbortRelease(ctx context.Context, principal model.Principal, app model.App, release model.AppRelease, markFailed bool, reason string) (model.AppTrafficPolicy, error) {
	return s.restoreReleaseTraffic(ctx, principal, app, release.ID, markFailed, reason)
}

func (s AppReleaseService) RestoreStableTraffic(ctx context.Context, principal model.Principal, app model.App) (model.AppTrafficPolicy, error) {
	return s.restoreReleaseTraffic(ctx, principal, app, "", false, "")
}

func (s AppReleaseService) restoreReleaseTraffic(ctx context.Context, principal model.Principal, app model.App, releaseID string, markFailed bool, reason string) (model.AppTrafficPolicy, error) {
	if _, err := s.EnsureStableTrafficPolicy(ctx, principal, app); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return s.Store.RestoreAppReleaseTraffic(ctx, releasevalues.TrafficRestoration{
		TenantID: app.TenantID, AppID: app.ID, AbortedReleaseID: releaseID,
		ActorType: principal.ActorType, ActorID: principal.ActorID, MarkFailed: markFailed, Reason: reason,
	})
}

func AppReleaseSourceRef(app model.App) string {
	if app.Source != nil {
		return firstNonEmpty(app.Source.ImageRef, app.Source.RepoURL, app.Spec.Image)
	}
	return app.Spec.Image
}

func FirstNonNilTime(values ...*time.Time) *time.Time {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (s AppReleaseService) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s AppReleaseService) serviceURLForApp(ctx context.Context, app model.App) string {
	if s.ServiceURLForApp != nil {
		return s.ServiceURLForApp(ctx, app)
	}
	return ""
}

func releaseRetentionUntil(app model.App, now time.Time) *time.Time {
	policy := model.NormalizeAppContinuityPolicy(app.Spec.Continuity)
	if policy == nil || policy.ZeroDowntime == nil || policy.ZeroDowntime.RollbackWindowSeconds <= 0 {
		return nil
	}
	until := now.Add(time.Duration(policy.ZeroDowntime.RollbackWindowSeconds) * time.Second)
	return &until
}
