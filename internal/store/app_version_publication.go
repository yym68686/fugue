package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

func pgCheckAppVersionPublication(ctx context.Context, tx *sql.Tx, state *storeProjection, parent model.PlatformArtifact, guard *platformProducerReleaseGuard, policy platformproducer.Policy) error {
	binding, err := platformconfig.AppVersionPublicationFromArtifact(parent)
	if err != nil {
		return ErrConflict
	}
	if binding == nil || producerRecoveryPhase(guard) {
		return nil
	}
	if err := validateAppVersionPublicationBaseline(state, parent, guard, policy, *binding, time.Now().UTC()); err != nil {
		return err
	}
	w := AppTrafficShadowWork{TenantID: binding.TenantID, AppID: binding.AppID, Revision: binding.Revision}
	app, runtime, traffic, releases, err := readAppTrafficInputs(ctx, tx, w, true)
	if err != nil {
		return err
	}
	got, err := AppTrafficPublicationInputDigest(app, runtime, traffic, releases)
	if err != nil || got != binding.BusinessDigest || !binding.ValidUntil.After(time.Now()) {
		return fmt.Errorf("%w: app version business state or evidence changed", ErrConflict)
	}
	return nil
}

func validateAppVersionPublicationBaseline(state *storeProjection, parent model.PlatformArtifact, guard *platformProducerReleaseGuard, policy platformproducer.Policy, binding platformconfig.AppVersionPublication, now time.Time) error {
	fail := func() error { return fmt.Errorf("%w: app version predecessor or evidence changed", ErrConflict) }
	if parent.ArtifactKind != model.PlatformArtifactKindReleaseSet || parent.ScopeKey != platformconfig.GlobalScopeKey ||
		policy.TargetScope != parent.ScopeKey || policy.Mode != "serving" || policy.Serving == nil || policy.Serving.SinglePublication ||
		policy.InputSource != "business-static-intent" || policy.PublicationRole != "" {
		return fail()
	}
	lkg := platformLKGSnapshotForScope(state.PlatformLKGSnapshots, parent.ArtifactKind, parent.ScopeKey)
	base := binding.Predecessor
	if lkg == nil || lkg.ID != binding.LKGID || lkg.VerificationEvidenceHash != binding.LKGEvidence ||
		lkg.ArtifactID != base.ArtifactID || lkg.ContentHash != base.ContentHash || lkg.VerifiedByReleaseID != base.ReleaseID ||
		binding.ValidUntil.After(lkg.ExpiresAt) || !binding.ValidUntil.After(now) {
		return fail()
	}
	i := platformArtifactReleaseIndex(state.PlatformArtifactReleases, base.ReleaseID)
	if i < 0 {
		return fail()
	}
	prior := state.PlatformArtifactReleases[i]
	if prior.ArtifactID != base.ArtifactID || prior.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || prior.FencingToken != base.FencingToken ||
		prior.VerificationState != model.PlatformArtifactVerificationStateVerified || prior.VerifiedLKGGeneration != lkg.Generation {
		return fail()
	}
	full, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull)
	if !ok {
		return fail()
	}
	var remaining int
	switch guard.Phase {
	case "", model.PlatformArtifactReleaseChannelGray:
		remaining = policy.Serving.GrayMinSeconds + policy.Serving.FullMinSeconds + 3*policy.IntervalSeconds
		if full.ID != prior.ID {
			return fail()
		}
	case model.PlatformArtifactReleaseChannelFull:
		remaining = policy.Serving.FullMinSeconds + 2*policy.IntervalSeconds
		if full.ID != prior.ID {
			return fail()
		}
	case "verify":
		if full.ArtifactID != parent.ID || full.ID != guard.PreviousFullReleaseID || full.FencingToken <= base.FencingToken {
			return fail()
		}
	default:
		return fail()
	}
	if !binding.ValidUntil.After(now.Add(time.Duration(remaining) * time.Second)) {
		return fail()
	}
	return nil
}
