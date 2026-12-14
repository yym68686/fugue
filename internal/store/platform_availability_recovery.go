package store

import (
	"context"
	"database/sql"
	"reflect"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
)

// A rollback's new fence is not a new positive verification. Configuration
// recovery may use the exact original signed LKG, but must not promote that
// rollback, reset consumer evidence or change the serving lane as a side effect.
func availabilityVerifiedRollbackBaseline(state *storeProjection, parent model.PlatformArtifact, current model.PlatformArtifactRelease, keys bundleauth.Keyring, now time.Time) bool {
	lkg := verifiedPlatformLKGSnapshotFromState(state, model.PlatformArtifactKindReleaseSet, parent.ScopeKey, now, keys)
	if lkg == nil || lkg.ArtifactID != parent.ID || lkg.ContentHash != parent.ContentHash || lkg.Generation != parent.Generation ||
		current.VerificationState != model.PlatformArtifactVerificationStateServingUnverified || current.PinnedRollbackGeneration != parent.Generation || current.RollbackTargetGeneration != parent.Generation || current.VerifiedLKGGeneration != parent.Generation ||
		current.OverrideMode != "" || len(current.BypassedInvariants) != 0 || !producerOwnsPublication(current) || current.ReleasedAt.IsZero() || current.ReleasedAt.After(now) {
		return false
	}
	index := platformArtifactReleaseIndex(state.PlatformArtifactReleases, lkg.VerifiedByReleaseID)
	if index < 0 {
		return false
	}
	verified := state.PlatformArtifactReleases[index]
	if verified.ID == current.ID || verified.ArtifactID != parent.ID || verified.ArtifactKind != parent.ArtifactKind || verified.ScopeKey != parent.ScopeKey || verified.Generation != parent.Generation ||
		verified.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || verified.VerificationState != model.PlatformArtifactVerificationStateVerified || verified.VerifiedLKGGeneration != parent.Generation ||
		verified.OverrideMode != "" || len(verified.BypassedInvariants) != 0 || !producerOwnsPublication(verified) || verified.FencingToken <= 0 || current.FencingToken <= verified.FencingToken || !verified.ReleasedAt.Before(current.ReleasedAt) {
		return false
	}
	for _, message := range state.PlatformReleaseMessages {
		if message.ReleaseID == current.ID && message.MessageType == model.PlatformReleaseMessageTypeRollback && message.ArtifactID == parent.ID && message.ArtifactKind == parent.ArtifactKind && message.ScopeKey == parent.ScopeKey && message.Generation == parent.Generation && message.ReleaseChannel == model.PlatformArtifactReleaseChannelFull && message.CreatedAt.Equal(current.ReleasedAt) {
			return true
		}
	}
	return false
}

// OfflineRollback binds a live rollback to the release that actually earned
// the signed LKG. Only a withdrawal may use this pair. The current release
// remains unverified and still owns all live consumer checks.
type OfflineRollback struct {
	current, baseline model.PlatformArtifactRelease
	lkg               model.PlatformLKGSnapshot
}

func (p OfflineRollback) Baseline() model.PlatformArtifactRelease { return p.baseline }

func (p OfflineRollback) Matches(active model.PlatformArtifactRelease, lkg model.PlatformLKGSnapshot) bool {
	return p.current.ID != "" && reflect.DeepEqual(p.current, active) && reflect.DeepEqual(p.lkg, lkg)
}

func (s *Store) ReadOfflineRollback(ctx context.Context, producer, full model.PlatformPublicationPrecondition) (OfflineRollback, error) {
	var empty OfflineRollback
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	read, keys := pgDNSRouteSourceReader(ctx, tx), s.platformArtifactSigningKeyring()
	if err := validateDNSProducerPolicySelection(read, producer, keys); err != nil {
		return empty, err
	}
	a, r, err := dnsProducerSelection(read, model.PlatformArtifactKindReleaseSet, "global", "full", full, keys)
	if err != nil || a.Metadata[platformproducer.PolicyReleaseMetadata] != producer.ReleaseID {
		return empty, ErrConflict
	}
	lkg, err := read.lkg("global")
	if err != nil || lkg == nil {
		return empty, ErrConflict
	}
	base, err := read.release(lkg.VerifiedByReleaseID)
	if err != nil {
		return empty, err
	}
	message, err := pgGetLatestPlatformReleaseMessage(ctx, tx, r.ID)
	if err != nil {
		return empty, err
	}
	state := storeProjection{PlatformArtifacts: []model.PlatformArtifact{a}, PlatformArtifactReleases: []model.PlatformArtifactRelease{base}, PlatformLKGSnapshots: []model.PlatformLKGSnapshot{*lkg}, PlatformReleaseMessages: []model.PlatformReleaseMessage{message}}
	if !availabilityVerifiedRollbackBaseline(&state, a, r, keys, time.Now().UTC()) {
		return empty, ErrConflict
	}
	if err := tx.Commit(); err != nil {
		return empty, err
	}
	return OfflineRollback{current: r, baseline: base, lkg: *lkg}, nil
}
