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
