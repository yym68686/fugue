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

	at, release, gate, policy, err := readActiveRouteRecoveryGate(ctx, tx, keys)
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	verify := routeRecoveryArtifactVerifier(keys)
	reconciler := offlinerecovery.Reconciler{
		Artifact: func(ctx context.Context, id string) (model.PlatformArtifact, error) {
			return readExactRouteRecoveryArtifact(ctx, tx, id)
		},
		VerifyArtifact: verify, ExternalCapacity: true,
		StaticIntent: func(ctx context.Context, id, digest string) (platformproducer.StaticIntentInput, error) {
			a, err := readExactRouteRecoveryArtifact(ctx, tx, id)
			if err != nil {
				return platformproducer.StaticIntentInput{}, err
			}
			if a.ContentHash != digest || !verify(a) {
				return platformproducer.StaticIntentInput{}, ErrConflict
			}
			return platformproducer.DecodeStaticIntent(a)
		},
	}
	schedule, err := reconciler.PreviewAPIRoutes(ctx, policy, at, func(ctx context.Context, key string) ([]byte, error) {
		return readObservationCheckpoint(ctx, tx, key, fenced)
	})
	if err != nil {
		return RouteRecoveryBaseline{}, err
	}
	if err = tx.Commit(); err != nil {
		return RouteRecoveryBaseline{}, err
	}
	return RouteRecoveryBaseline{Binding: routeRecoveryBinding(release, gate, policy), At: at, Schedule: schedule}, nil
}

func readActiveRouteRecoveryGate(ctx context.Context, tx *sql.Tx, keys bundleauth.Keyring) (time.Time,
	model.PlatformArtifactRelease, model.PlatformArtifact, platformproducer.Policy, error) {
	fail := func(err error) (time.Time, model.PlatformArtifactRelease, model.PlatformArtifact, platformproducer.Policy, error) {
		return time.Time{}, model.PlatformArtifactRelease{}, model.PlatformArtifact{}, platformproducer.Policy{}, err
	}
	const lane = "policy_snapshot|platform-config-producer|shadow"
	var at time.Time
	var releaseID string
	var fence int64
	err := tx.QueryRowContext(ctx, `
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
		return fail(mapDBErr(err))
	}
	release, err := pgGetPlatformArtifactRelease(ctx, tx, releaseID, false)
	if err != nil {
		return fail(err)
	}
	if release.LaneKey != lane || fence < 1 || release.FencingToken != fence || release.Version < 1 ||
		release.Status != model.PlatformArtifactReleaseStatusActive || release.ArtifactKind != model.PlatformArtifactKindPolicySnapshot ||
		release.ScopeKey != platformproducer.Scope || release.ReleaseChannel != "shadow" {
		return fail(ErrConflict)
	}
	gate, err := readExactRouteRecoveryArtifact(ctx, tx, release.ArtifactID)
	if err != nil {
		return fail(err)
	}
	if gate.Generation != release.Generation || !routeRecoveryArtifactVerifier(keys)(gate) {
		return fail(ErrConflict)
	}
	policy, err := platformproducer.Decode(gate)
	if err != nil || policy.TargetScope != "global" || policy.DNSPolicyArtifactID == "" {
		return fail(ErrConflict)
	}
	return at.UTC(), release, gate, policy, nil
}

func readExactRouteRecoveryArtifact(ctx context.Context, tx *sql.Tx, id string) (model.PlatformArtifact, error) {
	if id == "" {
		return model.PlatformArtifact{}, ErrInvalidInput
	}
	a, err := scanPlatformArtifact(tx.QueryRowContext(ctx, `
SELECT id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence, status, content_hash,
	public.fugue_platform_artifact_body(content_hash, content_json), validation_results_json, compatibility_floor, metadata_json,
	created_by_type, created_by_id, provenance_json, created_at, updated_at
FROM public.fugue_platform_artifacts WHERE id=$1`, id))
	if err != nil {
		return model.PlatformArtifact{}, mapDBErr(err)
	}
	return a, nil
}

func routeRecoveryArtifactVerifier(keys bundleauth.Keyring) func(model.PlatformArtifact) bool {
	return func(a model.PlatformArtifact) bool {
		return a.Status == model.PlatformArtifactStatusValidated && platformsafety.EvaluateArtifactIntegrity(a, keys).Pass
	}
}

func routeRecoveryBinding(release model.PlatformArtifactRelease, gate model.PlatformArtifact, policy platformproducer.Policy) offlinerecovery.ReleaseBinding {
	return offlinerecovery.ReleaseBinding{
		ReleaseID: release.ID, ReleaseVersion: release.Version, ReleaseFence: release.FencingToken, PolicyID: gate.ID,
		PolicyDigest: gate.ContentHash, DNSPolicyDigest: policy.DNSPolicyDigest, StaticIntentDigest: policy.StaticIntentDigest,
	}
}
