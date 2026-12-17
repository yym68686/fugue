// Package machines owns database access to machine records and participates in
// the existing caller-owned runtime transactions.
package machines

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/nodeplacement"
)

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type sqlScanner interface {
	Scan(...any) error
}

func List(db *sql.DB, tenantID string, platformAdmin bool) ([]model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list machines: %w", err)
	}
	defer rows.Close()

	machines := make([]model.Machine, 0)
	for rows.Next() {
		machine, err := scanMachine(rows)
		if err != nil {
			return nil, err
		}
		machines = append(machines, machine)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate machines: %w", err)
	}
	return machines, nil
}

func ListByNodeKey(db *sql.DB, nodeKeyID, tenantID string, platformAdmin bool) ([]model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE node_key_id = $1
`
	args := []any{nodeKeyID}
	if !platformAdmin {
		query += ` AND tenant_id = $2`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list machines by node key: %w", err)
	}
	defer rows.Close()

	machines := make([]model.Machine, 0)
	for rows.Next() {
		machine, err := scanMachine(rows)
		if err != nil {
			return nil, err
		}
		machines = append(machines, machine)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate machines by node key: %w", err)
	}
	return machines, nil
}

func FindByRuntimeID(ctx context.Context, db queryRower, runtimeID string, forUpdate bool) (model.Machine, bool, error) {
	if strings.TrimSpace(runtimeID) == "" {
		return model.Machine{}, false, nil
	}
	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE runtime_id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	machine, err := scanMachine(db.QueryRowContext(ctx, query, runtimeID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Machine{}, false, nil
		}
		return model.Machine{}, false, fmt.Errorf("find machine by runtime id %s: %w", runtimeID, err)
	}
	return machine, true, nil
}

func FindByFingerprint(ctx context.Context, db queryRower, tenantID, fingerprintHash string, forUpdate bool) (model.Machine, bool, error) {
	if strings.TrimSpace(fingerprintHash) == "" {
		return model.Machine{}, false, nil
	}
	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE COALESCE(tenant_id, '') = $1
  AND fingerprint_hash = $2
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	machine, err := scanMachine(db.QueryRowContext(ctx, query, tenantID, fingerprintHash))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Machine{}, false, nil
		}
		return model.Machine{}, false, fmt.Errorf("find machine by fingerprint hash: %w", err)
	}
	return machine, true, nil
}

func FindByNodeKeyAndClusterNodeName(ctx context.Context, db queryRower, nodeKeyID, nodeName string, forUpdate bool) (model.Machine, bool, error) {
	if strings.TrimSpace(nodeKeyID) == "" || strings.TrimSpace(nodeName) == "" {
		return model.Machine{}, false, nil
	}
	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE node_key_id = $1
  AND lower(cluster_node_name) = lower($2)
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	machine, err := scanMachine(db.QueryRowContext(ctx, query, nodeKeyID, nodeName))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Machine{}, false, nil
		}
		return model.Machine{}, false, fmt.Errorf("find machine by node key and cluster node name: %w", err)
	}
	return machine, true, nil
}

func FindByClusterNodeName(ctx context.Context, db queryRower, name string, forUpdate bool) (model.Machine, bool, error) {
	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE lower(cluster_node_name) = lower($1)
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	machine, err := scanMachine(db.QueryRowContext(ctx, query, name))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Machine{}, false, nil
		}
		return model.Machine{}, false, fmt.Errorf("find machine by cluster node name %s: %w", name, err)
	}
	return machine, true, nil
}

func FindPlatformByClusterNodeName(ctx context.Context, db queryRower, name string, forUpdate bool) (model.Machine, bool, error) {
	query := `
SELECT id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at
FROM fugue_machines
WHERE scope = $1
  AND lower(cluster_node_name) = lower($2)
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	args := []any{model.MachineScopePlatformNode, name}
	machine, err := scanMachine(db.QueryRowContext(ctx, query, args...))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Machine{}, false, nil
		}
		return model.Machine{}, false, fmt.Errorf("find platform machine by cluster node name %s: %w", name, err)
	}
	return machine, true, nil
}

// Keep the existing flat JSON layout. Old rows have an empty edit receipt.
type savedPolicy struct {
	model.MachinePolicy
	model.PolicyReceipt
}

func Upsert(ctx context.Context, tx *sql.Tx, machine model.Machine) error {
	labelsJSON, err := marshalJSON(machine.Labels)
	if err != nil {
		return err
	}
	policyJSON, err := marshalJSON(savedPolicy{machine.Policy, machine.PolicyReceipt})
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_machines (id, tenant_id, name, scope, connection_mode, status, endpoint, labels_json, node_key_id, runtime_id, runtime_name, cluster_node_name, fingerprint_prefix, fingerprint_hash, policy_json, last_seen_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
ON CONFLICT (id) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id,
	name = EXCLUDED.name,
	scope = EXCLUDED.scope,
	connection_mode = EXCLUDED.connection_mode,
	status = EXCLUDED.status,
	endpoint = EXCLUDED.endpoint,
	labels_json = EXCLUDED.labels_json,
	node_key_id = EXCLUDED.node_key_id,
	runtime_id = EXCLUDED.runtime_id,
	runtime_name = EXCLUDED.runtime_name,
	cluster_node_name = EXCLUDED.cluster_node_name,
	fingerprint_prefix = EXCLUDED.fingerprint_prefix,
	fingerprint_hash = EXCLUDED.fingerprint_hash,
	policy_json = EXCLUDED.policy_json,
	last_seen_at = EXCLUDED.last_seen_at,
	updated_at = EXCLUDED.updated_at
`, machine.ID, nullIfEmpty(machine.TenantID), machine.Name, machine.Scope, machine.ConnectionMode, machine.Status, machine.Endpoint, labelsJSON, nullIfEmpty(machine.NodeKeyID), machine.RuntimeID, machine.RuntimeName, machine.ClusterNodeName, machine.FingerprintPrefix, machine.FingerprintHash, policyJSON, machine.LastSeenAt, machine.CreatedAt, machine.UpdatedAt); err != nil {
		return fmt.Errorf("upsert machine %s: %w", machine.ID, err)
	}
	return nil
}

func scanMachine(scanner sqlScanner) (model.Machine, error) {
	var machine model.Machine
	var tenantID sql.NullString
	var scope sql.NullString
	var endpoint sql.NullString
	var labelsRaw []byte
	var nodeKeyID sql.NullString
	var runtimeID sql.NullString
	var runtimeName sql.NullString
	var clusterNodeName sql.NullString
	var fingerprintPrefix sql.NullString
	var fingerprintHash sql.NullString
	var policyRaw []byte
	var lastSeenAt sql.NullTime
	if err := scanner.Scan(
		&machine.ID,
		&tenantID,
		&machine.Name,
		&scope,
		&machine.ConnectionMode,
		&machine.Status,
		&endpoint,
		&labelsRaw,
		&nodeKeyID,
		&runtimeID,
		&runtimeName,
		&clusterNodeName,
		&fingerprintPrefix,
		&fingerprintHash,
		&policyRaw,
		&lastSeenAt,
		&machine.CreatedAt,
		&machine.UpdatedAt,
	); err != nil {
		return model.Machine{}, err
	}
	machine.TenantID = tenantID.String
	machine.Scope = model.NormalizeMachineScope(scope.String)
	machine.Endpoint = endpoint.String
	machine.NodeKeyID = nodeKeyID.String
	machine.RuntimeID = runtimeID.String
	machine.RuntimeName = runtimeName.String
	machine.ClusterNodeName = clusterNodeName.String
	machine.FingerprintPrefix = fingerprintPrefix.String
	machine.FingerprintHash = fingerprintHash.String
	labels, err := decodeJSONValue[map[string]string](labelsRaw)
	if err != nil {
		return model.Machine{}, err
	}
	machine.Labels = labels
	policy, err := decodeJSONValue[savedPolicy](policyRaw)
	if err != nil {
		return model.Machine{}, err
	}
	machine.Policy = nodeplacement.NormalizePolicy(machine.Scope, policy.MachinePolicy)
	machine.PolicyReceipt = policy.PolicyReceipt
	if lastSeenAt.Valid {
		machine.LastSeenAt = &lastSeenAt.Time
	}
	nodeplacement.NormalizeMachine(&machine)
	return machine, nil
}

func SyncManagedOwnedStatus(ctx context.Context, tx *sql.Tx, runtimeObj model.Runtime) error {
	if runtimeObj.ID == "" || runtimeObj.Type != model.RuntimeTypeManagedOwned {
		return nil
	}
	lastSeen := runtimeObj.LastSeenAt
	if lastSeen == nil {
		lastSeen = runtimeObj.LastHeartbeatAt
	}
	if lastSeen != nil {
		_, err := tx.ExecContext(ctx, `
UPDATE fugue_machines
SET status = $2, last_seen_at = $3, updated_at = $4
WHERE runtime_id = $1
	AND (status IS DISTINCT FROM $2 OR last_seen_at IS DISTINCT FROM $3)
`, runtimeObj.ID, runtimeObj.Status, lastSeen, time.Now().UTC())
		return err
	}
	_, err := tx.ExecContext(ctx, `
UPDATE fugue_machines
SET status = $2, updated_at = $3
WHERE runtime_id = $1
	AND status IS DISTINCT FROM $2
`, runtimeObj.ID, runtimeObj.Status, time.Now().UTC())
	return err
}

func DetachRuntime(ctx context.Context, tx *sql.Tx, runtimeID string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_machines
SET status = $2,
    node_key_id = NULL,
    runtime_id = '',
    runtime_name = '',
    cluster_node_name = '',
    updated_at = $3
WHERE runtime_id = $1
`, runtimeID, model.RuntimeStatusOffline, now); err != nil {
		return fmt.Errorf("detach machines for runtime %s: %w", runtimeID, err)
	}
	return nil
}

func nullIfEmpty(value string) any {
	if value = strings.TrimSpace(value); value == "" {
		return nil
	}
	return value
}

func marshalJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return raw, nil
}

func decodeJSONValue[T any](raw []byte) (T, error) {
	var out T
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return out, nil
	}
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return out, fmt.Errorf("unmarshal json value: %w", err)
	}
	return out, nil
}
