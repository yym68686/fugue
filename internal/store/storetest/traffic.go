package storetest

import (
	"context"
	"errors"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/store"
)

// SetTraffic sets up an isolated release test using the same authorized
// initialization and patch operations as the service.
func SetTraffic(db *store.Store, policy model.AppTrafficPolicy) (model.AppTrafficPolicy, error) {
	ctx := context.Background()
	_, err := db.GetAppTrafficPolicy(policy.TenantID, false, policy.AppID)
	if errors.Is(err, store.ErrNotFound) {
		return db.InitializeAppTrafficPolicy(ctx, policy)
	}
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	app, err := db.GetAppMetadata(policy.AppID)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	actor := model.Principal{TenantID: policy.TenantID, ProjectID: app.ProjectID, ActorType: policy.UpdatedByType, ActorID: policy.UpdatedByID}
	return db.PatchAppTrafficPolicy(ctx, actor, app, releasevalues.TrafficPatch{
		Mode: policy.Mode, StableReleaseID: policy.StableReleaseID, CandidateReleaseID: policy.CandidateReleaseID,
		StableWeight: &policy.StableWeight, CandidateWeight: &policy.CandidateWeight,
		StickyHeader: policy.StickyHeader, StickyCookie: policy.StickyCookie,
	})
}
