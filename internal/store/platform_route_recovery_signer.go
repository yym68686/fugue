package store

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
)

type SignedRouteRecoveryProjection struct {
	Body      []byte `json:"body"`
	Signature []byte `json:"signature"`
}

// SignCurrentRouteRecoveryProjection signs only the requested active release
// from one read-only snapshot. A changed release must be reviewed again;
// the signer may not silently substitute the release that replaced it.
func SignCurrentRouteRecoveryProjection(parent context.Context, db *sql.DB, private ed25519.PrivateKey,
	keys bundleauth.Keyring, releaseID string, version, fence int64) (SignedRouteRecoveryProjection, error) {
	var empty SignedRouteRecoveryProjection
	if db == nil || len(private) != ed25519.PrivateKeySize || len(releaseID) == 0 || len(releaseID) > 128 || version < 1 || fence < 1 {
		return empty, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	at, release, gate, policy, err := readActiveRouteRecoveryGate(ctx, tx, keys)
	if err != nil {
		return empty, err
	}
	if release.ID != releaseID || release.Version != version || release.FencingToken != fence {
		return empty, ErrConflict
	}
	dns, static, err := readRouteRecoveryInputs(ctx, tx, policy)
	if err != nil {
		return empty, err
	}
	body, sig, err := offlinerecovery.SignRouteProjection(private, at, release, gate, dns, static, routeRecoveryArtifactVerifier(keys))
	if err != nil {
		return empty, err
	}
	if err := tx.Commit(); err != nil {
		return empty, err
	}
	return SignedRouteRecoveryProjection{Body: body, Signature: sig}, nil
}

func readRouteRecoveryInputs(ctx context.Context, tx *sql.Tx, policy platformproducer.Policy) (model.PlatformArtifact, model.PlatformArtifact, error) {
	var empty model.PlatformArtifact
	dns, err := readExactRouteRecoveryArtifact(ctx, tx, policy.DNSPolicyArtifactID)
	if err != nil {
		return empty, empty, err
	}
	static, err := readExactRouteRecoveryArtifact(ctx, tx, policy.StaticIntentArtifactID)
	if err != nil {
		return empty, empty, err
	}
	if dns.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || dns.ScopeKey != "global" ||
		static.ArtifactKind != model.PlatformArtifactKindPlatformIntent || static.ScopeKey != "global" {
		return empty, empty, ErrConflict
	}
	return dns, static, nil
}
