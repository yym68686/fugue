package checkpointpg

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer/offlinerecovery"
)

var ErrProjectionUnavailable = errors.New("current verified route recovery projection is unavailable")

func ReadProjection(ctx context.Context, db Reader, public ed25519.PublicKey, now time.Time) (offlinerecovery.RouteProjection, error) {
	var body, signature []byte
	var binding offlinerecovery.ReleaseBinding
	err := db.QueryRowContext(ctx, `SELECT * FROM fugue_platform_ownership.read_route_projection_v1()`).
		Scan(&body, &signature, &binding.ReleaseID, &binding.ReleaseVersion, &binding.ReleaseFence,
			&binding.PolicyID, &binding.PolicyDigest, &binding.DNSPolicyDigest, &binding.StaticIntentDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return offlinerecovery.RouteProjection{}, ErrProjectionUnavailable
	}
	if err != nil {
		return offlinerecovery.RouteProjection{}, err
	}
	return offlinerecovery.VerifyRouteProjection(public, now, binding, body, signature)
}

func ReadNode(ctx context.Context, db Reader, id string) (model.EdgeNode, error) {
	var n model.EdgeNode
	err := db.QueryRowContext(ctx, `SELECT * FROM fugue_platform_ownership.read_route_node_v1($1)`, id).
		Scan(&n.ID, &n.EdgeGroupID, &n.PublicIPv4, &n.Status, &n.Healthy, &n.Draining,
			&n.CaddyRouteCount, &n.CaddyLastError, &n.LastSeenAt, &n.LastHeartbeatAt)
	return n, err
}

// PreviewLastAttempt reads a single scheduling field for a declaration in
// the active signed projection, before or after checkpoint custody changes.
func PreviewLastAttempt(ctx context.Context, db Reader, key string) (time.Time, error) {
	declaration, ok := Declaration(key)
	if !ok {
		return time.Time{}, errUnregistered
	}
	var raw sql.NullString
	err := db.QueryRowContext(ctx, `SELECT last_attempt FROM fugue_platform_ownership.preview_route_last_attempt_v1($1)`, declaration).Scan(&raw)
	if err != nil || !raw.Valid {
		return time.Time{}, err
	}
	return time.Parse(time.RFC3339Nano, raw.String)
}
