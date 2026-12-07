package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/platformproducer/offlinerecovery"
)

// AuthorizeRouteRecoveryProjection verifies and authorizes only the exact
// projection envelope. It neither installs it nor grants any privileges.
func AuthorizeRouteRecoveryProjection(parent context.Context, db *sql.DB, public ed25519.PublicKey,
	keys bundleauth.Keyring, releaseID string, version, fence int64, signed SignedRouteRecoveryProjection) (offlinerecovery.ReleaseBinding, error) {
	var empty offlinerecovery.ReleaseBinding
	if db == nil || len(public) != ed25519.PublicKeySize || !validRouteRecoveryEnvelope(signed) ||
		len(releaseID) == 0 || len(releaseID) > 128 || version < 1 || fence < 1 {
		return empty, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout='250ms'`); err != nil {
		return empty, err
	}
	var acquired bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(
		hashtextextended('fugue/platform-route-projection-authorization/v1',0))`).Scan(&acquired); err != nil {
		return empty, err
	}
	if !acquired {
		return empty, ErrConflict
	}
	at, release, gate, policy, err := readActiveRouteRecoveryGate(ctx, tx, keys)
	if err != nil {
		return empty, err
	}
	if release.ID != releaseID || release.Version != version || release.FencingToken != fence {
		return empty, ErrConflict
	}
	binding := routeRecoveryBinding(release, gate, policy)
	projection, err := offlinerecovery.VerifyRouteProjection(public, at, binding, signed.Body, signed.Signature)
	if err != nil {
		return empty, err
	}
	dns, static, err := readRouteRecoveryInputs(ctx, tx, policy)
	if err != nil {
		return empty, err
	}
	derived, err := offlinerecovery.RouteProjectionBody(projection.IssuedAt, release, gate, dns, static, routeRecoveryArtifactVerifier(keys))
	if err != nil || !bytes.Equal(signed.Body, derived) {
		return empty, ErrConflict
	}
	var source []byte
	if err := tx.QueryRowContext(ctx, `SELECT source_sha FROM fugue_platform_ownership.route_projection_install_source_v1($1,$2,$3)`,
		release.ID, release.Version, release.FencingToken).Scan(&source); err != nil {
		return empty, mapDBErr(err)
	}
	bodyHash, sigHash := sha256.Sum256(signed.Body), sha256.Sum256(signed.Signature)
	var authorized bool
	err = tx.QueryRowContext(ctx, `
INSERT INTO fugue_platform_ownership.route_projection_install_intent AS old
    (singleton,body_sha,signature_sha,source_sha,expires_at)
VALUES (true,$1,$2,$3,clock_timestamp()+interval '90 seconds')
ON CONFLICT (singleton) DO UPDATE SET
    body_sha=excluded.body_sha, signature_sha=excluded.signature_sha, source_sha=excluded.source_sha, expires_at=excluded.expires_at
WHERE old.expires_at <= clock_timestamp() OR
    (old.body_sha=excluded.body_sha AND old.signature_sha=excluded.signature_sha AND old.source_sha=excluded.source_sha)
RETURNING singleton`, bodyHash[:], sigHash[:], source).Scan(&authorized)
	if err != nil {
		return empty, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return empty, mapDBErr(err)
	}
	return binding, nil
}

// InstallAuthorizedRouteRecoveryProjection needs only EXECUTE on the narrow
// installation function, without the signing key or the artifact keyring.
func InstallAuthorizedRouteRecoveryProjection(parent context.Context, db *sql.DB, signed SignedRouteRecoveryProjection) error {
	if db == nil || !validRouteRecoveryEnvelope(signed) {
		return ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// The scoped login defaults to read-only. Opt in for this one CAS.
	if _, err := tx.ExecContext(ctx, `SET TRANSACTION READ WRITE`); err != nil {
		return mapDBErr(err)
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout='250ms'`); err != nil {
		return err
	}
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT fugue_platform_ownership.install_route_projection_v1($1,$2)`, signed.Body, signed.Signature).Scan(&installed); err != nil {
		return mapDBErr(err)
	}
	if !installed {
		return ErrConflict
	}
	return mapDBErr(tx.Commit())
}

func validRouteRecoveryEnvelope(signed SignedRouteRecoveryProjection) bool {
	return len(signed.Signature) == ed25519.SignatureSize && len(signed.Body) > 0 && len(signed.Body) <= 256<<10
}
