package edgeactivationpg

import (
	"context"
	"database/sql"
	"fmt"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
)

// ListRouteNodes assembles the serving inventory from one read-only snapshot.
func ListRouteNodes(ctx context.Context, db *sql.DB, edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("begin route edge inventory snapshot: %w", err)
	}
	defer tx.Rollback()
	activation, err := ReadActivation(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	groups, err := pgReadEdgeGroupDefinitions(ctx, tx, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	if !edgeactivation.UsesInstanceRoutes(activation) {
		nodes, err := pgReadFullEdgeNodes(ctx, tx, edgeGroupID)
		if err != nil {
			return nil, nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, fmt.Errorf("commit legacy route inventory snapshot: %w", err)
		}
		return nodes, edgeactivation.GroupSummaries(groups, nodes, edgeGroupID), nil
	}
	nodes, summaries, err := activeRouteNodes(ctx, tx, activation, groups, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("commit active route inventory snapshot: %w", err)
	}
	return nodes, summaries, nil
}

// ListObservedRouteNodes reads the same winning inventory as ListRouteNodes
// without the group summaries. The caller publishes within this snapshot and
// binds the resulting observation to both the authority and its generation.
func ListObservedRouteNodes(ctx context.Context, snapshot *sql.Tx) ([]model.EdgeNode, model.EdgeActivationState, error) {
	activation, err := ReadActivation(ctx, snapshot)
	if err != nil {
		return nil, model.EdgeActivationState{}, err
	}
	if !edgeactivation.UsesInstanceRoutes(activation) {
		nodes, err := pgReadFullEdgeNodes(ctx, snapshot, "")
		return nodes, activation, err
	}
	nodes, _, err := activeRouteNodes(ctx, snapshot, activation, nil, "")
	return nodes, activation, err
}

func activeRouteNodes(ctx context.Context, snapshot Queryer, activation model.EdgeActivationState, groups []model.EdgeGroup, edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	instances, err := ReadInstances(ctx, snapshot, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	epochs, err := ReadEpochs(ctx, snapshot, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	controls, err := ReadControlNodes(ctx, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if err := edgeactivation.VerifyReadiness(instances, epochs, controls, activation); err != nil {
		return nil, nil, err
	}
	return edgeactivation.AggregateActiveNodes(instances, epochs, groups, edgeGroupID)
}

// ListNodeInstances returns the verified and redacted instance inventory.
func ListNodeInstances(ctx context.Context, db *sql.DB, edgeGroupID string) ([]model.EdgeNodeInstance, []model.EdgeActiveEpoch, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("begin edge instance inventory snapshot: %w", err)
	}
	defer tx.Rollback()
	activation, err := ReadActivation(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	instances, err := ReadInstances(ctx, tx, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	epochs, err := ReadEpochs(ctx, tx, edgeGroupID)
	if err != nil {
		return nil, nil, err
	}
	controls, err := ReadControlNodes(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	if err := edgeactivation.VerifyReadiness(instances, epochs, controls, activation); err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("commit edge instance inventory snapshot: %w", err)
	}
	for index := range instances {
		instances[index].Node = edgeactivation.RedactNode(instances[index].Node)
	}
	return instances, epochs, nil
}

// VerifyReadiness validates the current route authority using one database snapshot.
func VerifyReadiness(ctx context.Context, db *sql.DB) error {
	if ctx == nil {
		ctx = context.Background()
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin edge activation readiness snapshot: %w", err)
	}
	defer tx.Rollback()
	if err := VerifySnapshot(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit edge activation readiness snapshot: %w", err)
	}
	return nil
}

const selectEdgeNode = `SELECT id, edge_group_id, workload_mode, canary_state, canary_weight, public_probe_status, public_probe_last_error, public_probe_last_at,
	region, country, public_hostname, public_ipv4, public_ipv6, mesh_ip,
	status, healthy, draining, route_bundle_version, dns_bundle_version, caddy_route_count,
	serving_generation, lkg_generation, caddy_applied_version, caddy_last_error, cache_status,
	tls_status, tls_last_message, tls_ready_at, last_error, token_prefix, token_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
	FROM fugue_edge_nodes`

// The flat row owns operator intent. Lock it before reading any instance so a
// concurrent control change and its instance projection have one order.
func LockControlNode(ctx context.Context, tx *sql.Tx, id string) (model.EdgeNode, error) {
	return ScanControlNode(tx.QueryRowContext(ctx, selectEdgeNode+` WHERE id=$1 FOR UPDATE`, id))
}

// A delayed heartbeat can refresh observations but must not undo a completed
// drain, undrain, or change to selection weight.
func PreserveControl(ctx context.Context, tx *sql.Tx, node *model.EdgeNode) error {
	current, err := LockControlNode(ctx, tx, node.ID)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	node.Draining = current.Draining
	node.WorkloadMode = current.WorkloadMode
	node.CanaryState = current.CanaryState
	node.CanaryWeight = current.CanaryWeight
	node.PublicProbeStatus = current.PublicProbeStatus
	node.PublicProbeLastAt = current.PublicProbeLastAt
	node.PublicProbeLastError = current.PublicProbeLastError
	return nil
}

func pgReadFullEdgeNodes(ctx context.Context, db Queryer, edgeGroupID string) ([]model.EdgeNode, error) {
	query := selectEdgeNode
	args := []any{}
	if edgeGroupID != "" {
		query += ` WHERE edge_group_id=$1`
		args = append(args, edgeGroupID)
	}
	query += ` ORDER BY edge_group_id,id`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list legacy route edge nodes: %w", err)
	}
	defer rows.Close()
	nodes := []model.EdgeNode{}
	for rows.Next() {
		node, err := ScanControlNode(rows)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, edgeactivation.RedactNode(node))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate legacy route edge nodes: %w", err)
	}
	return nodes, nil
}

func pgReadEdgeGroupDefinitions(ctx context.Context, db Queryer, edgeGroupID string) ([]model.EdgeGroup, error) {
	query := `SELECT id,region,country,status,created_at,updated_at FROM fugue_edge_groups`
	args := []any{}
	if edgeGroupID != "" {
		query += ` WHERE id=$1`
		args = append(args, edgeGroupID)
	}
	query += ` ORDER BY id`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list edge group definitions: %w", err)
	}
	defer rows.Close()
	groups := []model.EdgeGroup{}
	for rows.Next() {
		var group model.EdgeGroup
		if err := rows.Scan(&group.ID, &group.Region, &group.Country, &group.Status, &group.CreatedAt, &group.UpdatedAt); err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	return groups, rows.Err()
}

// ScanControlNode reads the legacy control-node row shape shared with the route snapshot.
func ScanControlNode(scanner interface{ Scan(...any) error }) (model.EdgeNode, error) {
	var node model.EdgeNode
	var lastSeenAt sql.NullTime
	var lastHeartbeatAt sql.NullTime
	var tlsReadyAt sql.NullTime
	var publicProbeLastAt sql.NullTime
	if err := scanner.Scan(
		&node.ID,
		&node.EdgeGroupID,
		&node.WorkloadMode,
		&node.CanaryState,
		&node.CanaryWeight,
		&node.PublicProbeStatus,
		&node.PublicProbeLastError,
		&publicProbeLastAt,
		&node.Region,
		&node.Country,
		&node.PublicHostname,
		&node.PublicIPv4,
		&node.PublicIPv6,
		&node.MeshIP,
		&node.Status,
		&node.Healthy,
		&node.Draining,
		&node.RouteBundleVersion,
		&node.DNSBundleVersion,
		&node.CaddyRouteCount,
		&node.ServingGeneration,
		&node.LKGGeneration,
		&node.CaddyAppliedVersion,
		&node.CaddyLastError,
		&node.CacheStatus,
		&node.TLSStatus,
		&node.TLSLastMessage,
		&tlsReadyAt,
		&node.LastError,
		&node.TokenPrefix,
		&node.TokenHash,
		&lastSeenAt,
		&lastHeartbeatAt,
		&node.CreatedAt,
		&node.UpdatedAt,
	); err != nil {
		return model.EdgeNode{}, err
	}
	if lastSeenAt.Valid {
		node.LastSeenAt = &lastSeenAt.Time
	}
	if lastHeartbeatAt.Valid {
		node.LastHeartbeatAt = &lastHeartbeatAt.Time
	}
	if tlsReadyAt.Valid {
		node.TLSReadyAt = &tlsReadyAt.Time
	}
	if publicProbeLastAt.Valid {
		node.PublicProbeLastAt = &publicProbeLastAt.Time
	}
	edgeactivation.NormalizeNodeForRead(&node)
	return node, nil
}
