package releaseflow

import (
	"context"
	"testing"
	"time"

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

func TestConcurrentFirstTrafficWritesCreateOneStableRelease(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	app := seedReleaseflowApp(t, db, releaseflowTestApp())
	actor := model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "operator"}
	// The address resolver is called only after a missing policy read.
	// Hold both writers here, before either can acquire the app lock.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	service := AppReleaseService{
		Store: db,
		ServiceURLForApp: func(ctx context.Context, _ model.App) string {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return "http://stable.internal"
		},
	}
	type result struct {
		policy model.AppTrafficPolicy
		err    error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			policy, err := service.PatchTrafficPolicy(ctx, actor, app, releasevalues.TrafficPatch{})
			results <- result{policy: policy, err: err}
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case r := <-results:
			t.Fatalf("writer returned before both initial reads: %v", r.err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for the initial reads")
		}
	}
	close(release)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("first traffic writes failed: %v, %v", first.err, second.err)
	}
	if first.policy != second.policy {
		t.Fatalf("concurrent writers selected different policies: %+v, %+v", first.policy, second.policy)
	}
	releases := testkit.Must(db.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, IncludeRetired: true}))(t)
	if len(releases) != 1 || first.policy.StableReleaseID != releases[0].ID || first.policy.Mode != model.AppTrafficModeSingle ||
		first.policy.StableWeight != 100 || first.policy.CandidateWeight != 0 || first.policy.CandidateReleaseID != "" {
		t.Fatalf("concurrent initialization did not commit exactly one stable route: policy=%+v releases=%+v", first.policy, releases)
	}
}

func TestTrafficPatchPreservesInterveningPromotion(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	app := seedReleaseflowApp(t, db, releaseflowTestApp())
	actor := model.Principal{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "operator"}
	ctx := context.Background()
	service := AppReleaseService{Store: db, ServiceURLForApp: func(context.Context, model.App) string { return "http://stable.internal" }}
	testkit.Must(service.PatchTrafficPolicy(ctx, actor, app, releasevalues.TrafficPatch{}))(t)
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
	original := testkit.Must(service.PatchTrafficPolicy(ctx, actor, app, releasevalues.TrafficPatch{}))(t)
	candidate := testkit.Must(service.CreateRelease(ctx, app, CreateReleaseRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: "http://candidate.internal", Status: model.AppReleaseStatusReady}))(t)
	promoted := testkit.Must(service.PromoteRelease(ctx, actor, app, candidate, 100))(t)
	selected := testkit.Must(db.InitializeAppTrafficPolicy(ctx, original))(t)
	if selected != promoted {
		t.Fatalf("initialization changed an existing traffic policy: %+v", selected)
	}
}
