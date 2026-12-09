package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/internal/apprelease"
	"fugue/internal/testkit"
)

func TestAppReleaseTrafficPolicyRoundTrip(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	stable := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleStable,
		UpstreamURL: "http://stable.internal",
		Status:      model.AppReleaseStatusReady,
	}))(t)
	candidate := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: "http://candidate.internal",
		Status:      model.AppReleaseStatusReady,
	}))(t)

	policy := testkit.Must(s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID:           tenant.ID,
		AppID:              app.ID,
		Mode:               model.AppTrafficModeCanary,
		StableReleaseID:    stable.ID,
		CandidateReleaseID: candidate.ID,
		StableWeight:       90,
		CandidateWeight:    10,
	}))(t)
	testkit.Requiref(t, !(policy.StableWeight != 90 || policy.CandidateWeight != 10), "unexpected policy weights: %+v", policy)

	listed := testkit.Must(s.ListAppReleases(model.AppReleaseFilter{TenantID: tenant.ID, AppID: app.ID}))(t)
	testkit.Requiref(t, len(listed) == 2, "expected two releases, got %+v", listed)
	got := testkit.Must(s.GetAppTrafficPolicy(tenant.ID, false, app.ID))(t)
	testkit.Requiref(t, !(got.ID != policy.ID || got.CandidateReleaseID != candidate.ID), "unexpected traffic policy: %+v", got)
}

func TestListAppReleasesActiveOnlyFiltersRoutingReleases(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	active := []model.AppRelease{
		{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing},
		{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusReady},
		{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRolePrevious, Status: model.AppReleaseStatusDraining},
	}
	for _, release := range active {
		testkit.NoErr(t, testkit.Err(s.CreateAppRelease(release)), "create active release")
	}
	inactive := []model.AppRelease{
		{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusFailed},
		{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleRetired, Status: model.AppReleaseStatusRetired},
	}
	for _, release := range inactive {
		testkit.NoErr(t, testkit.Err(s.CreateAppRelease(release)), "create inactive release")
	}
	listed := testkit.Must(s.ListAppReleases(model.AppReleaseFilter{TenantID: tenant.ID, AppID: app.ID, ActiveOnly: true}))(t)
	testkit.Requiref(t, len(listed) == len(active), "expected %d active releases, got %+v", len(active), listed)
	for _, release := range listed {
		testkit.Requiref(t, appReleaseActiveForTest(release), "listed inactive release with active filter: %+v", release)
	}
}

func TestAppTrafficPolicyRejectsInvalidWeights(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	_, err := s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		Mode:            model.AppTrafficModeCanary,
		StableReleaseID: "rel_stable",
		StableWeight:    90,
		CandidateWeight: 20,
	})
	testkit.Require(t, err != nil, "expected invalid weights to fail")
}

func TestCompletedDeploySyncsInactiveTrafficStableRelease(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	oldStable := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:         tenant.ID,
		AppID:            app.ID,
		Role:             model.AppReleaseRoleStable,
		SourceRef:        "registry.example/app:old",
		ResolvedImageRef: "registry.example/app:old",
		UpstreamURL:      "http://old-service.internal:8080",
		RuntimeID:        app.Spec.RuntimeID,
		Status:           model.AppReleaseStatusServing,
	}))(t)
	candidate := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: "http://candidate.internal:8080",
		RuntimeID:   app.Spec.RuntimeID,
		Status:      model.AppReleaseStatusCreating,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID:           tenant.ID,
		AppID:              app.ID,
		Mode:               model.AppTrafficModeCanary,
		StableReleaseID:    oldStable.ID,
		CandidateReleaseID: candidate.ID,
		StableWeight:       100,
		CandidateWeight:    0,
	})), "upsert inactive traffic policy")

	nextSpec := app.Spec
	nextSpec.Image = "registry.example/app:new"
	nextSpec.Env = map[string]string{"CORS_ALLOWED_ORIGINS": "https://example.test"}
	deployOp := testkit.Must(s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &nextSpec,
		ExecutionMode: model.ExecutionModeManaged,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationWithResult(deployOp.ID, "/tmp/app.yaml", "deployed", &nextSpec, nil)), "complete deploy operation")

	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	policy := testkit.Must(s.GetAppTrafficPolicy(tenant.ID, false, app.ID))(t)
	testkit.Requiref(t, !(policy.Mode != model.AppTrafficModeSingle || policy.StableWeight != 100 || policy.CandidateWeight != 0 || policy.CandidateReleaseID != ""), "expected single stable traffic after sync, got %+v", policy)
	testkit.Requiref(t, !(policy.StableReleaseID == "" || policy.StableReleaseID == oldStable.ID), "expected traffic policy to point at a new stable release, got %+v", policy)
	testkit.Requiref(t, !(policy.UpdatedByType != model.ActorTypeSystem || policy.UpdatedByID != apprelease.StableSyncActorID), "expected system sync actor, got %+v", policy)

	releases := testkit.Must(s.ListAppReleases(model.AppReleaseFilter{TenantID: tenant.ID, AppID: app.ID, IncludeRetired: true}))(t)
	var syncedStable model.AppRelease
	var oldStableRole string
	for _, release := range releases {
		if release.ID == policy.StableReleaseID {
			syncedStable = release
		}
		if release.ID == oldStable.ID {
			oldStableRole = release.Role
		}
	}
	testkit.Requiref(t, syncedStable.ID != "", "expected synced stable release in %+v", releases)
	testkit.Requiref(t, !(syncedStable.Role != model.AppReleaseRoleStable || syncedStable.Status != model.AppReleaseStatusServing), "unexpected synced stable release: %+v", syncedStable)
	testkit.Requiref(t, !(syncedStable.ResolvedImageRef != nextSpec.Image || syncedStable.UpstreamURL != apprelease.CurrentServiceURL(updatedApp)), "synced stable release does not match current app: %+v app=%+v", syncedStable, updatedApp)
	if syncedStable.SpecSnapshot == nil || syncedStable.SpecSnapshot.Env["CORS_ALLOWED_ORIGINS"] != "https://example.test" {
		t.Fatalf("expected synced release spec snapshot to include deployed env, got %+v", syncedStable.SpecSnapshot)
	}
	testkit.Requiref(t, oldStableRole == model.AppReleaseRolePrevious, "expected old stable to become previous, got %q", oldStableRole)
}

func TestCompletedDeployDoesNotOverrideActiveCanaryTraffic(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	stable := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleStable,
		UpstreamURL: "http://stable.internal:8080",
		RuntimeID:   app.Spec.RuntimeID,
		Status:      model.AppReleaseStatusServing,
	}))(t)
	candidate := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: "http://candidate.internal:8080",
		RuntimeID:   app.Spec.RuntimeID,
		Status:      model.AppReleaseStatusReady,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID:           tenant.ID,
		AppID:              app.ID,
		Mode:               model.AppTrafficModeCanary,
		StableReleaseID:    stable.ID,
		CandidateReleaseID: candidate.ID,
		StableWeight:       90,
		CandidateWeight:    10,
	})), "upsert active traffic policy")

	nextSpec := app.Spec
	nextSpec.Image = "registry.example/app:new"
	deployOp := testkit.Must(s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &nextSpec,
		ExecutionMode: model.ExecutionModeManaged,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationWithResult(deployOp.ID, "/tmp/app.yaml", "deployed", &nextSpec, nil)), "complete deploy operation")

	policy := testkit.Must(s.GetAppTrafficPolicy(tenant.ID, false, app.ID))(t)
	testkit.Requiref(t, !(policy.Mode != model.AppTrafficModeCanary ||
		policy.StableReleaseID != stable.ID ||
		policy.CandidateReleaseID != candidate.ID ||
		policy.StableWeight != 90 ||
		policy.CandidateWeight != 10), "expected active canary policy to remain unchanged, got %+v", policy)
}

func TestCompletedDeployDoesNotAutoSyncStableReleaseForSafeZeroDowntimeApp(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	oldStable := testkit.Must(s.CreateAppRelease(model.AppRelease{
		TenantID:    tenant.ID,
		AppID:       app.ID,
		Role:        model.AppReleaseRoleStable,
		UpstreamURL: "http://stable.internal:8080",
		RuntimeID:   app.Spec.RuntimeID,
		Status:      model.AppReleaseStatusServing,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		Mode:            model.AppTrafficModeSingle,
		StableReleaseID: oldStable.ID,
		StableWeight:    100,
		CandidateWeight: 0,
	})), "upsert traffic policy")

	nextSpec := app.Spec
	nextSpec.Image = "registry.example/app:new"
	nextSpec.Continuity = &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeSafe, Strategy: model.AppZeroDowntimeStrategyStableCandidate}}
	deployOp := testkit.Must(s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &nextSpec,
		ExecutionMode: model.ExecutionModeManaged,
	}))(t)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationWithResult(deployOp.ID, "/tmp/app.yaml", "deployed", &nextSpec, nil)), "complete deploy operation")

	policy := testkit.Must(s.GetAppTrafficPolicy(tenant.ID, false, app.ID))(t)
	testkit.Requiref(t, !(policy.StableReleaseID != oldStable.ID || policy.Mode != model.AppTrafficModeSingle || policy.StableWeight != 100 || policy.CandidateWeight != 0), "expected safe mode to preserve existing stable traffic policy, got %+v", policy)
	releases := testkit.Must(s.ListAppReleases(model.AppReleaseFilter{TenantID: tenant.ID, AppID: app.ID, IncludeRetired: true}))(t)
	testkit.Requiref(t, len(releases) == 1, "expected no implicit stable sync release for safe mode, got %+v", releases)
}

func appReleaseActiveForTest(release model.AppRelease) bool {
	switch release.Role {
	case model.AppReleaseRoleStable, model.AppReleaseRoleCandidate, model.AppReleaseRolePrevious:
	default:
		return false
	}
	switch release.Status {
	case model.AppReleaseStatusReady, model.AppReleaseStatusServing, model.AppReleaseStatusDraining:
		return true
	default:
		return false
	}
}
