package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformsafety"
)

type RouteRecoveryBaseline struct {
	Binding  offlinerecovery.ReleaseBinding  `json:"binding"`
	At       time.Time                       `json:"at"`
	Schedule offlinerecovery.SchedulePreview `json:"schedule"`
}

// PreviewAPIRouteRecovery reads the current legacy scheduler's inputs and
// effective checkpoints in one snapshot. It never consults the Guardian
// projection, takes a writer lease, initializes the store, or claims work.
func PreviewAPIRouteRecovery(parent context.Context, db *sql.DB, keys bundleauth.Keyring, fenced bool) (RouteRecoveryBaseline, error) {
	if db == nil {
		return RouteRecoveryBaseline{}, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	defer tx.Rollback()

	const lane = "policy_snapshot|platform-config-producer|shadow"
	var at time.Time
	var releaseID string
	var fence int64
	err = tx.QueryRowContext(ctx, `
SELECT transaction_timestamp(), l.active_release_id, l.fencing_token
FROM public.fugue_platform_release_lanes l
WHERE l.lane_key=$1 AND l.artifact_kind='policy_snapshot' AND l.scope_key='platform-config-producer'
  AND l.release_channel='shadow' AND NOT l.frozen AND l.active_release_id<>''
  AND NOT EXISTS (
      SELECT FROM public.fugue_platform_artifact_releases r
      WHERE r.artifact_kind=l.artifact_kind AND r.scope_key=l.scope_key AND r.release_channel=l.release_channel
        AND r.status='active' AND r.id<>l.active_release_id
  )`, lane).Scan(&at, &releaseID, &fence)
	if err != nil {
		return RouteRecoveryBaseline{}, mapDBErr(err)
	}
	release, err := pgGetPlatformArtifactRelease(ctx, tx, releaseID, false)
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	if release.LaneKey != lane || fence < 1 || release.FencingToken != fence || release.Version < 1 ||
		release.Status != model.PlatformArtifactReleaseStatusActive || release.ArtifactKind != model.PlatformArtifactKindPolicySnapshot ||
		release.ScopeKey != platformproducer.Scope || release.ReleaseChannel != "shadow" {
		return RouteRecoveryBaseline{}, ErrConflict
	}
	readArtifact := func(ctx context.Context, id string) (model.PlatformArtifact, error) {
		a, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, false)
		if err != nil {
			return model.PlatformArtifact{}, mapDBErr(err)
		}
		if a.ID != id {
			return model.PlatformArtifact{}, ErrConflict
		}
		return a, nil
	}
	verify := func(a model.PlatformArtifact) bool {
		return a.Status == model.PlatformArtifactStatusValidated && platformsafety.EvaluateArtifactIntegrity(a, keys).Pass
	}
	gate, err := readArtifact(ctx, release.ArtifactID)
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	if gate.Generation != release.Generation || !verify(gate) {
		return RouteRecoveryBaseline{}, ErrConflict
	}
	policy, err := platformproducer.Decode(gate)
	if err != nil || policy.TargetScope != "global" || policy.DNSPolicyArtifactID == "" {
		return RouteRecoveryBaseline{}, ErrConflict
	}
	reconciler := offlinerecovery.Reconciler{
		Artifact: readArtifact, VerifyArtifact: verify, ExternalCapacity: true,
		StaticIntent: func(ctx context.Context, id, digest string) (platformproducer.StaticIntentInput, error) {
			a, err := readArtifact(ctx, id)
			if err != nil {
				return platformproducer.StaticIntentInput{}, err
			}
			if a.ContentHash != digest || !verify(a) {
				return platformproducer.StaticIntentInput{}, ErrConflict
			}
			return platformproducer.DecodeStaticIntent(a)
		},
	}
	at = at.UTC()
	schedule, err := reconciler.PreviewAPIRoutes(ctx, policy, at, func(ctx context.Context, key string) ([]byte, error) {
		return readObservationCheckpoint(ctx, tx, key, fenced)
	})
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	if err = tx.Commit(); err != nil {
		return RouteRecoveryBaseline{}, err
	}
	return RouteRecoveryBaseline{
		Binding: offlinerecovery.ReleaseBinding{
			ReleaseID: release.ID, ReleaseVersion: release.Version, ReleaseFence: fence, PolicyID: gate.ID,
			PolicyDigest: gate.ContentHash, DNSPolicyDigest: policy.DNSPolicyDigest, StaticIntentDigest: policy.StaticIntentDigest,
		},
		At: at, Schedule: schedule,
	}, nil
}
