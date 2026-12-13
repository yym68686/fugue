package store

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/store/internal/apprelease"
)

func (s *Store) appReleases() apprelease.Repository {
	return apprelease.NewRepository(s.db, s.recoveryGuardedTx, mapDBErr, ErrInvalidInput)
}

func (s *Store) pgSyncStableReleaseForCompletedDeployTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, now time.Time) error {
	return s.appReleases().SyncCompletedDeploy(ctx, tx, app, op, now, cloneAppSpec)
}

func (s *Store) CreateAppRelease(release model.AppRelease) (model.AppRelease, error) {
	if release.RevisionWorkload != nil {
		return model.AppRelease{}, ErrInvalidInput
	}
	repository := s.appReleases()
	release, err := repository.NormalizeRelease(release)
	if err != nil {
		return model.AppRelease{}, err
	}
	// Insertion can register an already-retired historical record. It
	// cannot replace a live release; transitions still require retirement.
	return repository.Create(release)
}

func (s *Store) UpdateAppRelease(release model.AppRelease) (model.AppRelease, error) {
	repository := s.appReleases()
	release, err := repository.NormalizeRelease(release)
	if err != nil {
		return model.AppRelease{}, err
	}
	if AppReleaseIsRetired(release) || release.RetiredAt != nil {
		return model.AppRelease{}, ErrConflict
	}
	return repository.Update(release)
}

func (s *Store) PromoteAppRelease(ctx context.Context, promotion releasevalues.Promotion) (model.AppTrafficPolicy, error) {
	return s.appReleases().Promote(ctx, promotion)
}

func (s *Store) RestoreAppReleaseTraffic(ctx context.Context, restoration releasevalues.TrafficRestoration) (model.AppTrafficPolicy, error) {
	return s.appReleases().RestoreTraffic(ctx, restoration)
}

func (s *Store) GetAppRelease(tenantID string, platformAdmin bool, releaseID string) (model.AppRelease, error) {
	releaseID = strings.TrimSpace(releaseID)
	if releaseID == "" {
		return model.AppRelease{}, ErrInvalidInput
	}
	return s.appReleases().Get(tenantID, platformAdmin, releaseID)
}

func (s *Store) ListAppReleases(filter model.AppReleaseFilter) ([]model.AppRelease, error) {
	filter = normalizeAppReleaseFilter(filter)
	return s.appReleases().List(context.Background(), filter, apprelease.FullSpec, nil)
}

// ListAppReleaseMetadata is for runtime evidence readers that never consume
// executable config snapshots. Full release reads remain available for rollback.
func (s *Store) ListAppReleaseMetadata(filter model.AppReleaseFilter) ([]model.AppRelease, error) {
	filter = normalizeAppReleaseFilter(filter)
	return s.appReleases().List(context.Background(), filter, apprelease.NoSpec, nil)
}

// listAppReleaseRetirementState preserves all matching release facts and only
// includes executable configuration for releases awaiting drain. The retirement
// gate needs those complete snapshots; already-retired cleanup only uses the
// immutable workload binding. This view must not be persisted as a full release.
func (s *Store) listAppReleaseRetirementState(ctx context.Context, filter model.AppReleaseFilter) ([]model.AppRelease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	filter = normalizeAppReleaseFilter(filter)
	return s.appReleases().List(ctx, filter, apprelease.DrainSpec, nil)
}

func (s *Store) GetAppTrafficPolicy(tenantID string, platformAdmin bool, appID string) (model.AppTrafficPolicy, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return model.AppTrafficPolicy{}, ErrInvalidInput
	}
	return s.appReleases().GetTrafficPolicy(tenantID, platformAdmin, appID)
}

func (s *Store) ListAppTrafficPolicies(tenantID string, platformAdmin bool) ([]model.AppTrafficPolicy, error) {
	tenantID = strings.TrimSpace(tenantID)
	return s.appReleases().ListTrafficPolicies(context.Background(), tenantID, platformAdmin)
}

func (s *Store) UpsertAppTrafficPolicy(policy model.AppTrafficPolicy) (model.AppTrafficPolicy, error) {
	repository := s.appReleases()
	policy, err := repository.NormalizeTraffic(policy)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return repository.UpsertTrafficPolicy(policy)
}

func AppReleaseIsRetired(release model.AppRelease) bool {
	return releasevalues.IsRetired(release)
}

func normalizeAppReleaseFilter(filter model.AppReleaseFilter) model.AppReleaseFilter {
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.Role = releasevalues.NormalizeRole(filter.Role)
	return filter
}

func findAppReleaseByID(releases []model.AppRelease, id string) int {
	id = strings.TrimSpace(id)
	for idx, release := range releases {
		if strings.TrimSpace(release.ID) == id {
			return idx
		}
	}
	return -1
}

func findAppTrafficPolicyByApp(policies []model.AppTrafficPolicy, appID string) int {
	appID = strings.TrimSpace(appID)
	for idx, policy := range policies {
		if strings.TrimSpace(policy.AppID) == appID {
			return idx
		}
	}
	return -1
}

// Context variants keep runtime observation work within its caller's budget.
func (s *Store) ListAppReleaseMetadataContext(ctx context.Context, filter model.AppReleaseFilter) ([]model.AppRelease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.appReleases().List(ctx, normalizeAppReleaseFilter(filter), apprelease.NoSpec, nil)
}
func (s *Store) ListAppTrafficPoliciesContext(ctx context.Context, tenantID string, platformAdmin bool) ([]model.AppTrafficPolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.appReleases().ListTrafficPolicies(ctx, strings.TrimSpace(tenantID), platformAdmin)
}

func (s *Store) ReadPromotedRelease(ctx context.Context, tenantID, appID string) (releasevalues.Promoted, error) {
	return s.appReleases().ReadPromoted(ctx, tenantID, appID)
}
