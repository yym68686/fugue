package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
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
	if _, err := tx.ExecContext(ctx, `SET TRANSACTION READ WRITE`); err != nil {
		return empty, mapDBErr(err)
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout='250ms'`); err != nil {
		return empty, mapDBErr(err)
	}
	var at time.Time
	var source, raw []byte
	if err := tx.QueryRowContext(ctx, `SELECT observed_at, source_sha, artifacts
		FROM fugue_platform_ownership.read_route_projection_authorization_v1($1,$2,$3)`,
		releaseID, version, fence).Scan(&at, &source, &raw); err != nil {
		return empty, mapDBErr(err)
	}
	var artifacts []model.PlatformArtifact
	if err := json.Unmarshal(raw, &artifacts); err != nil || len(artifacts) != 3 || len(source) != sha256.Size {
		return empty, ErrConflict
	}
	gate, dns, static := artifacts[0], artifacts[1], artifacts[2]
	policy, err := platformproducer.Decode(gate)
	if err != nil {
		return empty, err
	}
	release := model.PlatformArtifactRelease{
		ID: releaseID, Version: version, FencingToken: fence, ArtifactID: gate.ID,
		ArtifactKind: gate.ArtifactKind, ScopeKey: gate.ScopeKey, Generation: gate.Generation,
		ReleaseChannel: "shadow", Status: model.PlatformArtifactReleaseStatusActive,
	}
	binding := routeRecoveryBinding(release, gate, policy)
	projection, err := offlinerecovery.VerifyRouteProjection(public, at, binding, signed.Body, signed.Signature)
	if err != nil {
		return empty, err
	}
	derived, err := offlinerecovery.RouteProjectionBody(projection.IssuedAt, release, gate, dns, static, routeRecoveryArtifactVerifier(keys))
	if err != nil || !bytes.Equal(signed.Body, derived) {
		return empty, ErrConflict
	}
	bodyHash, sigHash := sha256.Sum256(signed.Body), sha256.Sum256(signed.Signature)
	var authorized bool
	if err := tx.QueryRowContext(ctx, `SELECT fugue_platform_ownership.authorize_route_projection_v1($1,$2,$3,$4,$5,$6)`,
		releaseID, version, fence, source, bodyHash[:], sigHash[:]).Scan(&authorized); err != nil {
		return empty, mapDBErr(err)
	}
	if !authorized {
		return empty, ErrConflict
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
