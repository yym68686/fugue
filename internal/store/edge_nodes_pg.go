package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/store/internal/edgeactivationpg"
)

func (s *Store) pgListEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, edge_group_id, workload_mode, canary_state, canary_weight, public_probe_status, public_probe_last_error, public_probe_last_at,
	region, country, public_hostname, public_ipv4, public_ipv6, mesh_ip,
	status, healthy, draining, route_bundle_version, dns_bundle_version, caddy_route_count,
	serving_generation, lkg_generation, caddy_applied_version, caddy_last_error, cache_status,
	tls_status, tls_last_message, tls_ready_at, last_error, token_prefix, token_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_edge_nodes`
	args := []any{}
	if edgeGroupID != "" {
		query += ` WHERE edge_group_id = $1`
		args = append(args, edgeGroupID)
	}
	query += ` ORDER BY edge_group_id ASC, id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("list edge nodes: %w", err)
	}
	defer rows.Close()

	nodes := []model.EdgeNode{}
	for rows.Next() {
		node, err := edgeactivationpg.ScanControlNode(rows)
		if err != nil {
			return nil, nil, err
		}
		nodes = append(nodes, edgeactivation.RedactNode(node))
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate edge nodes: %w", err)
	}
	groups, err := s.pgListEdgeGroups(ctx, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	return nodes, groups, nil
}

func (s *Store) pgEdgeGroupExists(edgeGroupID string) (bool, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (bool, error) {
		var exists bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_edge_groups WHERE id = $1)`, edgeGroupID).Scan(&exists); err != nil {
			return false, fmt.Errorf("check edge group existence: %w", err)
		}
		return exists, nil
	})
}

func (s *Store) pgGetEdgeNode(edgeID string) (model.EdgeNode, model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	node, err := edgeactivationpg.ScanControlNode(s.db.QueryRowContext(ctx, `
SELECT id, edge_group_id, workload_mode, canary_state, canary_weight, public_probe_status, public_probe_last_error, public_probe_last_at,
	region, country, public_hostname, public_ipv4, public_ipv6, mesh_ip,
	status, healthy, draining, route_bundle_version, dns_bundle_version, caddy_route_count,
	serving_generation, lkg_generation, caddy_applied_version, caddy_last_error, cache_status,
	tls_status, tls_last_message, tls_ready_at, last_error, token_prefix, token_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_edge_nodes
WHERE id = $1
`, edgeID))
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, mapDBErr(err)
	}
	groups, err := s.pgListEdgeGroups(ctx, node.EdgeGroupID)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	group := model.EdgeGroup{ID: node.EdgeGroupID}
	if len(groups) > 0 {
		group = groups[0]
	}
	return edgeactivation.RedactNode(node), group, nil
}

func (s *Store) pgCreateEdgeNodeToken(node model.EdgeNode) (model.EdgeNode, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	secret := model.NewSecret("fugue_edge")
	node.TokenPrefix = model.SecretPrefix(secret)
	node.TokenHash = model.HashSecret(secret)
	now := time.Now().UTC()
	if node.CreatedAt.IsZero() {
		node.CreatedAt = now
	}
	node.UpdatedAt = now

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeNode{}, "", fmt.Errorf("begin edge token transaction: %w", err)
	}
	defer tx.Rollback()

	if err := pgUpsertEdgeGroup(ctx, tx, node, now); err != nil {
		return model.EdgeNode{}, "", err
	}
	stored, err := pgUpsertEdgeNode(ctx, tx, node, true)
	if err != nil {
		return model.EdgeNode{}, "", err
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeNode{}, "", fmt.Errorf("commit edge token transaction: %w", err)
	}
	return edgeactivation.RedactNode(stored), secret, nil
}

func (s *Store) pgRecordEdgeRouteSync(edgeID string) error {
	return s.withTimeout(10*time.Second, func(ctx context.Context) error {
		now := time.Now().UTC()
		result, err := s.db.ExecContext(ctx, `
UPDATE fugue_edge_nodes SET last_seen_at = $2, updated_at = $2 WHERE id = $1
`, edgeID, now)
		if err != nil {
			return mapDBErr(err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("check edge route sync activity update: %w", err)
		}
		if affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) pgUpdateEdgeHeartbeat(node model.EdgeNode) (model.EdgeNode, model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	node.LastSeenAt = &now
	node.LastHeartbeatAt = &now
	node.UpdatedAt = now
	if node.CreatedAt.IsZero() {
		node.CreatedAt = now
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, fmt.Errorf("begin edge heartbeat transaction: %w", err)
	}
	defer tx.Rollback()

	if err := pgUpsertEdgeGroup(ctx, tx, node, now); err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	if err := edgeactivationpg.PreserveControl(ctx, tx, &node); err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, mapDBErr(err)
	}
	stored, err := pgUpsertEdgeNode(ctx, tx, node, false)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, fmt.Errorf("commit edge heartbeat transaction: %w", err)
	}
	groups, err := s.pgListEdgeGroups(ctx, stored.EdgeGroupID)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	group := model.EdgeGroup{ID: stored.EdgeGroupID}
	if len(groups) > 0 {
		group = groups[0]
	}
	return edgeactivation.RedactNode(stored), group, nil
}

func fleetDrainPredecessor(node model.EdgeNode, selection hostenrollment.Selection, draining bool) bool {
	if selection.Address == "" || selection.Group == "" || node.PublicIPv4 != selection.Address || node.EdgeGroupID != selection.Group {
		return false
	}
	if node.WorkloadMode != model.EdgeWorkloadModeDynamic || node.CanaryWeight != 1 {
		return false
	}
	if draining {
		return !node.Draining && node.CanaryState == model.EdgeCanaryStateCanary
	}
	return node.Draining && node.CanaryState == model.EdgeCanaryStateDrained
}

func (s *Store) pgUpdateEdgeNodeControlState(edgeID string, patch model.EdgeNode, grant hostenrollment.FleetGrant) (model.EdgeNode, model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, fmt.Errorf("begin edge control-state transaction: %w", err)
	}
	defer tx.Rollback()
	current, err := edgeactivationpg.LockControlNode(ctx, tx, edgeID)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, mapDBErr(err)
	}
	if grant.Active() {
		selection, standalone, err := readBoundHostSelection(ctx, tx, edgeID, grant)
		if err != nil || !standalone || !fleetDrainPredecessor(current, selection, patch.Draining) {
			return model.EdgeNode{}, model.EdgeGroup{}, ErrConflict
		}
	}
	edgeactivation.ApplyNodeControlPatch(&current, patch)
	current.UpdatedAt = time.Now().UTC()
	group := model.EdgeGroup{ID: current.EdgeGroupID}
	stored, err := pgUpsertEdgeNode(ctx, tx, current, false)
	if err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	if err := edgeactivationpg.ApplyNodeControlToInstances(ctx, tx, edgeID, patch, stored.UpdatedAt); err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeNode{}, model.EdgeGroup{}, fmt.Errorf("commit edge control-state transaction: %w", err)
	}
	groups, err := s.pgListEdgeGroups(ctx, stored.EdgeGroupID)
	if err == nil && len(groups) > 0 {
		group = groups[0]
	}
	return edgeactivation.RedactNode(stored), group, nil
}

func pgUpsertEdgeGroup(ctx context.Context, tx *sql.Tx, node model.EdgeNode, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_edge_groups (id, region, country, status, created_at, updated_at)
VALUES ($1, $2, $3, '', $4, $4)
ON CONFLICT (id) DO UPDATE SET
	region = CASE WHEN EXCLUDED.region <> '' THEN EXCLUDED.region ELSE fugue_edge_groups.region END,
	country = CASE WHEN EXCLUDED.country <> '' THEN EXCLUDED.country ELSE fugue_edge_groups.country END,
	updated_at = EXCLUDED.updated_at
`, node.EdgeGroupID, node.Region, node.Country, now); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func pgUpsertEdgeNode(ctx context.Context, tx *sql.Tx, node model.EdgeNode, replaceToken bool) (model.EdgeNode, error) {
	row := tx.QueryRowContext(ctx, `
INSERT INTO fugue_edge_nodes (
	id, edge_group_id, workload_mode, canary_state, canary_weight, public_probe_status, public_probe_last_error, public_probe_last_at,
	region, country, public_hostname, public_ipv4, public_ipv6, mesh_ip,
	status, healthy, draining, route_bundle_version, dns_bundle_version, caddy_route_count,
	serving_generation, lkg_generation, caddy_applied_version, caddy_last_error, cache_status,
	tls_status, tls_last_message, tls_ready_at, last_error, token_prefix, token_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19, $20,
	$21, $22, $23, $24, $25, $26, $27,
	$28, $29, $30, $31, $32, $33, $34, $35
)
ON CONFLICT (id) DO UPDATE SET
	edge_group_id = EXCLUDED.edge_group_id,
	workload_mode = EXCLUDED.workload_mode,
	canary_state = CASE WHEN EXCLUDED.canary_state <> '' THEN EXCLUDED.canary_state ELSE fugue_edge_nodes.canary_state END,
	canary_weight = CASE WHEN EXCLUDED.canary_weight > 0 THEN EXCLUDED.canary_weight ELSE fugue_edge_nodes.canary_weight END,
	public_probe_status = CASE WHEN EXCLUDED.public_probe_status <> '' THEN EXCLUDED.public_probe_status ELSE fugue_edge_nodes.public_probe_status END,
	public_probe_last_error = CASE
		WHEN EXCLUDED.public_probe_status = 'passing' AND EXCLUDED.public_probe_last_error = '' THEN ''
		WHEN EXCLUDED.public_probe_last_error <> '' THEN EXCLUDED.public_probe_last_error
		ELSE fugue_edge_nodes.public_probe_last_error
	END,
	public_probe_last_at = CASE WHEN EXCLUDED.public_probe_last_at IS NOT NULL THEN EXCLUDED.public_probe_last_at ELSE fugue_edge_nodes.public_probe_last_at END,
	region = EXCLUDED.region,
	country = EXCLUDED.country,
	public_hostname = EXCLUDED.public_hostname,
	public_ipv4 = EXCLUDED.public_ipv4,
	public_ipv6 = EXCLUDED.public_ipv6,
	mesh_ip = EXCLUDED.mesh_ip,
	status = EXCLUDED.status,
	healthy = EXCLUDED.healthy,
	draining = EXCLUDED.draining,
	route_bundle_version = EXCLUDED.route_bundle_version,
	dns_bundle_version = EXCLUDED.dns_bundle_version,
	serving_generation = EXCLUDED.serving_generation,
	lkg_generation = EXCLUDED.lkg_generation,
	caddy_route_count = EXCLUDED.caddy_route_count,
	caddy_applied_version = EXCLUDED.caddy_applied_version,
	caddy_last_error = EXCLUDED.caddy_last_error,
	cache_status = EXCLUDED.cache_status,
	tls_status = EXCLUDED.tls_status,
	tls_last_message = EXCLUDED.tls_last_message,
	tls_ready_at = EXCLUDED.tls_ready_at,
	last_error = EXCLUDED.last_error,
	token_prefix = CASE WHEN $36 THEN EXCLUDED.token_prefix ELSE fugue_edge_nodes.token_prefix END,
	token_hash = CASE WHEN $36 THEN EXCLUDED.token_hash ELSE fugue_edge_nodes.token_hash END,
	last_seen_at = EXCLUDED.last_seen_at,
	last_heartbeat_at = EXCLUDED.last_heartbeat_at,
	updated_at = EXCLUDED.updated_at
RETURNING id, edge_group_id, workload_mode, canary_state, canary_weight, public_probe_status, public_probe_last_error, public_probe_last_at,
	region, country, public_hostname, public_ipv4, public_ipv6, mesh_ip,
	status, healthy, draining, route_bundle_version, dns_bundle_version, caddy_route_count,
	serving_generation, lkg_generation, caddy_applied_version, caddy_last_error, cache_status,
	tls_status, tls_last_message, tls_ready_at, last_error, token_prefix, token_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
`, node.ID, node.EdgeGroupID, node.WorkloadMode, node.CanaryState, node.CanaryWeight, node.PublicProbeStatus, node.PublicProbeLastError, node.PublicProbeLastAt,
		node.Region, node.Country, node.PublicHostname, node.PublicIPv4, node.PublicIPv6, node.MeshIP,
		node.Status, node.Healthy, node.Draining, node.RouteBundleVersion, node.DNSBundleVersion, node.CaddyRouteCount,
		node.ServingGeneration, node.LKGGeneration, node.CaddyAppliedVersion, node.CaddyLastError, node.CacheStatus,
		node.TLSStatus, node.TLSLastMessage, node.TLSReadyAt, node.LastError, node.TokenPrefix, node.TokenHash, node.LastSeenAt, node.LastHeartbeatAt, node.CreatedAt, node.UpdatedAt, replaceToken)
	stored, err := edgeactivationpg.ScanControlNode(row)
	if err != nil {
		return model.EdgeNode{}, mapDBErr(err)
	}
	return stored, nil
}

func (s *Store) pgListEdgeGroups(ctx context.Context, edgeGroupID string) ([]model.EdgeGroup, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	query := `
SELECT
	g.id,
	g.region,
	g.country,
	CASE
		WHEN COUNT(n.id) FILTER (WHERE n.healthy AND NOT n.draining AND n.status = $1) > 0 THEN $1
		WHEN COUNT(n.id) > 0 THEN $2
		ELSE COALESCE(NULLIF(g.status, ''), $3)
	END AS status,
	COUNT(n.id)::int AS node_count,
	COUNT(n.id) FILTER (WHERE n.healthy AND NOT n.draining AND n.status = $1)::int AS healthy_node_count,
	(COUNT(n.id) FILTER (WHERE n.healthy AND NOT n.draining AND n.status = $1) > 0) AS has_healthy_nodes,
	MAX(n.last_seen_at) AS last_seen_at,
	g.created_at,
	g.updated_at
FROM fugue_edge_groups AS g
LEFT JOIN fugue_edge_nodes AS n ON n.edge_group_id = g.id`
	args := []any{model.EdgeHealthHealthy, model.EdgeHealthUnhealthy, model.EdgeHealthUnknown}
	if edgeGroupID != "" {
		query += ` WHERE g.id = $4`
		args = append(args, edgeGroupID)
	}
	query += `
GROUP BY g.id, g.region, g.country, g.status, g.created_at, g.updated_at
ORDER BY g.id ASC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list edge groups: %w", err)
	}
	defer rows.Close()
	groups := []model.EdgeGroup{}
	for rows.Next() {
		group, err := scanEdgeGroup(rows)
		if err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate edge groups: %w", err)
	}
	return groups, nil
}

func scanEdgeGroup(scanner sqlScanner) (model.EdgeGroup, error) {
	var group model.EdgeGroup
	var lastSeenAt sql.NullTime
	if err := scanner.Scan(
		&group.ID,
		&group.Region,
		&group.Country,
		&group.Status,
		&group.NodeCount,
		&group.HealthyNodeCount,
		&group.HasHealthyNodes,
		&lastSeenAt,
		&group.CreatedAt,
		&group.UpdatedAt,
	); err != nil {
		return model.EdgeGroup{}, err
	}
	group.ID = edgeactivation.NormalizeGroupID(group.ID)
	group.Region = normalizeEdgeMetadataValue(group.Region)
	group.Country = normalizeEdgeMetadataValue(group.Country)
	group.Status = model.NormalizeEdgeHealthStatus(strings.TrimSpace(group.Status))
	if group.Status == "" {
		group.Status = model.EdgeHealthUnknown
	}
	if lastSeenAt.Valid {
		group.LastSeenAt = &lastSeenAt.Time
	}
	return group, nil
}
