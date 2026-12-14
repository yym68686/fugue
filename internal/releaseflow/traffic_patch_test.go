package releaseflow

import (
	"context"
	"testing"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/testkit"
)

// Return the original read to the PATCH caller after another writer has
// committed a promotion. No timing assumptions or sleeps are needed.
type promoteAfterRead struct {
	AppReleaseStore
	promote func()
}

func (s *promoteAfterRead) GetAppTrafficPolicy(tenantID string, admin bool, appID string) (model.AppTrafficPolicy, error) {
	policy, err := s.AppReleaseStore.GetAppTrafficPolicy(tenantID, admin, appID)
	if s.promote != nil {
		promote := s.promote
		s.promote = nil
		promote()
	}
	return policy, err
}

func TestTrafficPatchPreservesInterveningPromotion(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	app := seedReleaseflowApp(t, db, releaseflowTestApp())
	actor := model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "operator"}
	ctx := context.Background()
	service := AppReleaseService{Store: db, ServiceURLForApp: func(context.Context, model.App) string { return "http://stable.internal" }}
	testkit.Must(service.EnsureStableTrafficPolicy(ctx, actor, app))(t)
	candidate := testkit.Must(service.CreateRelease(ctx, app, CreateReleaseRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: "http://candidate.internal", Status: model.AppReleaseStatusReady}))(t)
	patcher := service
	patcher.Store = &promoteAfterRead{AppReleaseStore: db, promote: func() {
		testkit.Must(service.PromoteRelease(ctx, actor, app, candidate, 100))(t)
	}}
	patched := testkit.Must(patcher.PatchTrafficPolicy(ctx, actor, app, releasevalues.TrafficPatch{StickyHeader: "X-Release"}))(t)
	if patched.StableReleaseID != candidate.ID {
		t.Fatalf("header patch rolled stable target back to %q, want %q", patched.StableReleaseID, candidate.ID)
	}
	if patched.StickyHeader != "X-Release" {
		t.Fatalf("sticky header patch was lost: %q", patched.StickyHeader)
	}
}

func TestTrafficInitializationDoesNotReplaceCommittedPolicy(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	app := seedReleaseflowApp(t, db, releaseflowTestApp())
	actor := model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "operator"}
	ctx := context.Background()
	service := AppReleaseService{Store: db, ServiceURLForApp: func(context.Context, model.App) string { return "http://stable.internal" }}
	original := testkit.Must(service.EnsureStableTrafficPolicy(ctx, actor, app))(t)
	candidate := testkit.Must(service.CreateRelease(ctx, app, CreateReleaseRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: "http://candidate.internal", Status: model.AppReleaseStatusReady}))(t)
	promoted := testkit.Must(service.PromoteRelease(ctx, actor, app, candidate, 100))(t)
	selected := testkit.Must(db.InitializeAppTrafficPolicy(ctx, original))(t)
	if selected != promoted {
		t.Fatalf("initialization changed an existing traffic policy: %+v", selected)
	}
}
