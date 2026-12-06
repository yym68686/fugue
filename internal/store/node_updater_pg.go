package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/storagerecovery"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/noderesourcepolicy"
)

func (s *Store) pgUpsertNodeUpdater(key model.NodeKey, machine model.Machine, runtimeID, updaterVersion, joinScriptVersion string, capabilities []string) (model.NodeUpdater, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	token := model.NewSecret("fugue_nu")
	now := time.Now().UTC()
	updater := model.NodeUpdater{
		ID:                model.NewID("nodeupdater"),
		TenantID:          strings.TrimSpace(machine.TenantID),
		NodeKeyID:         strings.TrimSpace(key.ID),
		MachineID:         strings.TrimSpace(machine.ID),
		RuntimeID:         strings.TrimSpace(runtimeID),
		ClusterNodeName:   strings.TrimSpace(machine.ClusterNodeName),
		Status:            model.NodeUpdaterStatusActive,
		TokenPrefix:       model.SecretPrefix(token),
		TokenHash:         model.HashSecret(token),
		Labels:            cloneMap(machine.Labels),
		Capabilities:      normalizeStringList(capabilities),
		UpdaterVersion:    strings.TrimSpace(updaterVersion),
		JoinScriptVersion: strings.TrimSpace(joinScriptVersion),
		LastSeenAt:        &now,
		LastHeartbeatAt:   &now,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	existing, err := scanNodeUpdater(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status, token_prefix, token_hash, labels_json, capabilities_json, updater_version, join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror, labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash, discovery_generation, os, arch, last_error, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_node_updaters
WHERE (machine_id <> '' AND machine_id = $1)
   OR (cluster_node_name <> '' AND cluster_node_name = $2 AND (node_key_id = $3 OR $3 IS NULL))
ORDER BY updated_at DESC
LIMIT 1
`, updater.MachineID, updater.ClusterNodeName, nullIfEmpty(updater.NodeKeyID)))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return model.NodeUpdater{}, "", mapDBErr(err)
	}
	if err == nil {
		updater.ID = existing.ID
		updater.CreatedAt = existing.CreatedAt
	}

	labelsJSON, err := marshalNullableJSON(updater.Labels)
	if err != nil {
		return model.NodeUpdater{}, "", err
	}
	capabilitiesJSON, err := marshalNullableJSON(updater.Capabilities)
	if err != nil {
		return model.NodeUpdater{}, "", err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO fugue_node_updaters (
	id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status,
	token_prefix, token_hash, labels_json, capabilities_json, updater_version,
	join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror,
	labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash,
	discovery_generation, os, arch, last_error, last_seen_at,
	last_heartbeat_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12,
	$13, $14, $15, $16, $17,
	$18, $19, $20, $21, $22,
	$23, $24, $25, $26, $27,
	$28, $29, $30
)
ON CONFLICT (id) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id,
	node_key_id = EXCLUDED.node_key_id,
	machine_id = EXCLUDED.machine_id,
	runtime_id = EXCLUDED.runtime_id,
	cluster_node_name = EXCLUDED.cluster_node_name,
	status = EXCLUDED.status,
	token_prefix = EXCLUDED.token_prefix,
	token_hash = EXCLUDED.token_hash,
	labels_json = EXCLUDED.labels_json,
	capabilities_json = EXCLUDED.capabilities_json,
	updater_version = EXCLUDED.updater_version,
	join_script_version = EXCLUDED.join_script_version,
	k3s_version = EXCLUDED.k3s_version,
	k3s_server = EXCLUDED.k3s_server,
	k3s_fallback_servers = EXCLUDED.k3s_fallback_servers,
	registry_mirror = EXCLUDED.registry_mirror,
	labels_hash = EXCLUDED.labels_hash,
	taints_hash = EXCLUDED.taints_hash,
	edge_env_generation = EXCLUDED.edge_env_generation,
	dns_env_generation = EXCLUDED.dns_env_generation,
	config_hash = EXCLUDED.config_hash,
	discovery_generation = EXCLUDED.discovery_generation,
	os = EXCLUDED.os,
	arch = EXCLUDED.arch,
	last_error = EXCLUDED.last_error,
	last_seen_at = EXCLUDED.last_seen_at,
	last_heartbeat_at = EXCLUDED.last_heartbeat_at,
	updated_at = EXCLUDED.updated_at
`, updater.ID, nullIfEmpty(updater.TenantID), nullIfEmpty(updater.NodeKeyID), updater.MachineID, updater.RuntimeID, updater.ClusterNodeName, updater.Status, updater.TokenPrefix, updater.TokenHash, labelsJSON, capabilitiesJSON, updater.UpdaterVersion, updater.JoinScriptVersion, updater.K3SVersion, updater.K3SServer, updater.K3SFallbackServers, updater.RegistryMirror, updater.LabelsHash, updater.TaintsHash, updater.EdgeEnvGeneration, updater.DNSEnvGeneration, updater.ConfigHash, updater.DiscoveryGeneration, updater.OS, updater.Arch, updater.LastError, updater.LastSeenAt, updater.LastHeartbeatAt, updater.CreatedAt, updater.UpdatedAt)
	if err != nil {
		return model.NodeUpdater{}, "", mapDBErr(err)
	}
	return redactNodeUpdater(updater), token, nil
}

func (s *Store) pgAuthenticateNodeUpdater(secret string) (model.NodeUpdater, model.Principal, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeUpdater{}, model.Principal{}, fmt.Errorf("begin authenticate node updater transaction: %w", err)
	}
	defer tx.Rollback()

	updater, err := scanNodeUpdater(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status, token_prefix, token_hash, labels_json, capabilities_json, updater_version, join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror, labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash, discovery_generation, os, arch, last_error, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_node_updaters
WHERE token_hash = $1
`, model.HashSecret(secret)))
	if err != nil {
		return model.NodeUpdater{}, model.Principal{}, mapDBErr(err)
	}
	if updater.Status == model.NodeUpdaterStatusRevoked {
		return model.NodeUpdater{}, model.Principal{}, ErrConflict
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_node_updaters SET last_seen_at = $2, updated_at = $2 WHERE id = $1
`, updater.ID, now); err != nil {
		return model.NodeUpdater{}, model.Principal{}, mapDBErr(err)
	}
	updater.LastSeenAt = &now
	updater.UpdatedAt = now
	if err := tx.Commit(); err != nil {
		return model.NodeUpdater{}, model.Principal{}, fmt.Errorf("commit authenticate node updater transaction: %w", err)
	}
	return redactNodeUpdater(updater), nodeUpdaterPrincipal(updater), nil
}

func (s *Store) pgUpdateNodeUpdaterHeartbeat(updaterID string, heartbeat model.NodeUpdater) (model.NodeUpdater, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	labelsJSON, err := marshalNullableJSON(heartbeat.Labels)
	if err != nil {
		return model.NodeUpdater{}, err
	}
	capabilitiesJSON, err := marshalNullableJSON(normalizeStringList(heartbeat.Capabilities))
	if err != nil {
		return model.NodeUpdater{}, err
	}
	updater, err := scanNodeUpdater(s.db.QueryRowContext(ctx, `
UPDATE fugue_node_updaters SET
	labels_json = $2,
	capabilities_json = $3,
	updater_version = $4,
	join_script_version = $5,
	k3s_version = $6,
	k3s_server = $7,
	k3s_fallback_servers = $8,
	registry_mirror = $9,
	labels_hash = $10,
	taints_hash = $11,
	edge_env_generation = $12,
	dns_env_generation = $13,
	config_hash = $14,
	discovery_generation = $15,
	os = $16,
	arch = $17,
	last_error = $18,
	last_seen_at = $19,
	last_heartbeat_at = $19,
	updated_at = $19
WHERE id = $1
RETURNING id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status, token_prefix, token_hash, labels_json, capabilities_json, updater_version, join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror, labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash, discovery_generation, os, arch, last_error, last_seen_at, last_heartbeat_at, created_at, updated_at
`, strings.TrimSpace(updaterID), labelsJSON, capabilitiesJSON, strings.TrimSpace(heartbeat.UpdaterVersion), strings.TrimSpace(heartbeat.JoinScriptVersion), strings.TrimSpace(heartbeat.K3SVersion), strings.TrimSpace(heartbeat.K3SServer), strings.TrimSpace(heartbeat.K3SFallbackServers), strings.TrimSpace(heartbeat.RegistryMirror), strings.TrimSpace(heartbeat.LabelsHash), strings.TrimSpace(heartbeat.TaintsHash), strings.TrimSpace(heartbeat.EdgeEnvGeneration), strings.TrimSpace(heartbeat.DNSEnvGeneration), strings.TrimSpace(heartbeat.ConfigHash), strings.TrimSpace(heartbeat.DiscoveryGeneration), strings.TrimSpace(heartbeat.OS), strings.TrimSpace(heartbeat.Arch), strings.TrimSpace(heartbeat.LastError), now))
	if err != nil {
		return model.NodeUpdater{}, mapDBErr(err)
	}
	return redactNodeUpdater(updater), nil
}

func (s *Store) pgListNodeUpdaters(tenantID string, platformAdmin bool) ([]model.NodeUpdater, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status, token_prefix, token_hash, labels_json, capabilities_json, updater_version, join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror, labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash, discovery_generation, os, arch, last_error, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_node_updaters`
	args := []any{}
	if !platformAdmin {
		query += ` WHERE tenant_id = $1`
		args = append(args, strings.TrimSpace(tenantID))
	}
	query += ` ORDER BY updated_at DESC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	updaters := []model.NodeUpdater{}
	for rows.Next() {
		updater, err := scanNodeUpdater(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		updaters = append(updaters, redactNodeUpdater(updater))
	}
	return updaters, mapDBErr(rows.Err())
}

func (s *Store) pgCreateNodeUpdateTask(principal model.Principal, updaterID, clusterNodeName, runtimeID, taskType string, payload map[string]string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	updater, err := s.pgFindNodeUpdaterTarget(ctx, s.db, updaterID, clusterNodeName, runtimeID)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	if !principal.IsPlatformAdmin() && strings.TrimSpace(updater.TenantID) != strings.TrimSpace(principal.TenantID) {
		return model.NodeUpdateTask{}, ErrNotFound
	}
	if !nodeUpdaterSupportsTask(updater, taskType) {
		return model.NodeUpdateTask{}, fmt.Errorf("%w: node updater %s does not support task type %q", ErrInvalidInput, updater.ID, taskType)
	}
	taskPayload := cloneMap(payload)
	payloadJSON, err := marshalNullableJSON(taskPayload)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	if existing, found, err := s.pgDuplicatePendingNodeUpdateTask(ctx, updater.ID, taskType, payloadJSON); err != nil {
		return model.NodeUpdateTask{}, err
	} else if found {
		return redactNodeUpdateTask(existing), nil
	}
	now := time.Now().UTC()
	task := model.NodeUpdateTask{
		ID:              model.NewID("nodeupdate"),
		TenantID:        strings.TrimSpace(updater.TenantID),
		NodeUpdaterID:   updater.ID,
		MachineID:       updater.MachineID,
		RuntimeID:       updater.RuntimeID,
		NodeKeyID:       updater.NodeKeyID,
		ClusterNodeName: updater.ClusterNodeName,
		Type:            taskType,
		Status:          model.NodeUpdateTaskStatusPending,
		Payload:         taskPayload,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	refs, err := compilerInputHotTaskReferences(taskPayload)
	if err != nil {
		return model.NodeUpdateTask{}, ErrConflict
	}
	if len(refs) > 0 || compilerInputTaskUsesConfiguration(task.Type, taskPayload) {
		proof, err := s.prepareNodeTaskCreateAdmission(ctx, task)
		if err != nil {
			return model.NodeUpdateTask{}, err
		}
		return s.pgCreatePreparedNodeUpdateTask(ctx, principal, proof)
	}
	if err := insertNodeUpdateTask(ctx, s.db, task); err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgCreatePreparedNodeUpdateTask(ctx context.Context, principal model.Principal, proof *compilerInputActivationProof) (model.NodeUpdateTask, error) {
	if proof == nil || proof.newTask == nil {
		return model.NodeUpdateTask{}, ErrInvalidInput
	}
	task := *proof.newTask
	err := s.withPreparedCompilerInputTaskCreation(ctx, proof, func(ctx context.Context, tx *sql.Tx) error {
		// Serialize admission against target deletion/reassignment and other
		// dependent creates. Recheck normal authorization/capabilities here;
		// the graph proof is not target authority.
		var id string
		if err := tx.QueryRowContext(ctx, `SELECT id FROM fugue_node_updaters WHERE id=$1 FOR UPDATE`, task.NodeUpdaterID).Scan(&id); err != nil {
			return err
		}
		updater, err := s.pgFindNodeUpdaterTarget(ctx, tx, id, "", "")
		if err != nil {
			return err
		}
		if !principal.IsPlatformAdmin() && strings.TrimSpace(updater.TenantID) != strings.TrimSpace(principal.TenantID) {
			return ErrNotFound
		}
		if strings.TrimSpace(updater.TenantID) != task.TenantID || updater.MachineID != task.MachineID ||
			updater.RuntimeID != task.RuntimeID || updater.NodeKeyID != task.NodeKeyID || updater.ClusterNodeName != task.ClusterNodeName ||
			!nodeUpdaterSupportsTask(updater, task.Type) {
			return ErrConflict
		}
		payloadJSON, err := marshalNullableJSON(task.Payload)
		if err != nil {
			return err
		}
		if existing, found, err := duplicatePendingNodeUpdateTaskQuery(ctx, tx, task.NodeUpdaterID, task.Type, payloadJSON); err != nil {
			return err
		} else if found {
			task = existing
			return nil
		}
		return insertNodeUpdateTask(ctx, tx, task)
	})
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func insertNodeUpdateTask(ctx context.Context, q platformStateDB, task model.NodeUpdateTask) error {
	payloadJSON, err := marshalNullableJSON(task.Payload)
	if err != nil {
		return err
	}
	logsJSON, err := marshalNullableJSON(task.Logs)
	if err != nil {
		return err
	}
	_, err = q.ExecContext(ctx, `
INSERT INTO fugue_node_update_tasks (
	id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id,
	cluster_node_name, task_type, status, payload_json, result_message,
	error_message, logs_json, requested_by_type, requested_by_id, created_at,
	updated_at, claimed_at, completed_at
) VALUES (
	$1, $2, $3, $4, $5, $6,
	$7, $8, $9, $10, $11,
	$12, $13, $14, $15, $16,
	$17, $18, $19
)`, task.ID, nullIfEmpty(task.TenantID), task.NodeUpdaterID, task.MachineID, task.RuntimeID, nullIfEmpty(task.NodeKeyID), task.ClusterNodeName, task.Type, task.Status, payloadJSON, task.ResultMessage, task.ErrorMessage, logsJSON, task.RequestedByType, task.RequestedByID, task.CreatedAt, task.UpdatedAt, task.ClaimedAt, task.CompletedAt)
	return err
}

func (s *Store) pgDuplicatePendingNodeUpdateTask(ctx context.Context, updaterID, taskType string, payloadJSON []byte) (model.NodeUpdateTask, bool, error) {
	return duplicatePendingNodeUpdateTaskQuery(ctx, s.db, updaterID, taskType, payloadJSON)
}

func duplicatePendingNodeUpdateTaskQuery(ctx context.Context, q sqlQueryer, updaterID, taskType string, payloadJSON []byte) (model.NodeUpdateTask, bool, error) {
	switch taskType {
	case model.NodeUpdateTaskTypeUpgradeUpdater,
		model.NodeUpdateTaskTypePrepullAppImages,
		model.NodeUpdateTaskTypeReplicateAppImage,
		model.NodeUpdateTaskTypeVerifyImageCache,
		model.NodeUpdateTaskTypePruneImageCache,
		model.NodeUpdateTaskTypeReportImageCache,
		model.NodeUpdateTaskTypeReportLocalPV,
		model.NodeUpdateTaskTypeDecommissionLocalPV, storagerecovery.ExpandPoolTask,
		model.NodeUpdateTaskTypeRepairManagedIPTables,
		model.NodeUpdateTaskTypeRefreshDesiredState,
		model.NodeUpdateTaskTypeReloadLKGBundle,
		model.NodeUpdateTaskTypeRestartStatelessNodeService,
		model.NodeUpdateTaskTypeRunDeepHealth,
		model.NodeUpdateTaskTypeReconcileHostZRAM,
		model.NodeUpdateTaskTypeReconcileHostJournaldPolicy, noderesourcepolicy.TaskType:
	default:
		return model.NodeUpdateTask{}, false, nil
	}
	args := []any{
		strings.TrimSpace(updaterID),
		taskType,
		model.NodeUpdateTaskStatusPending,
		model.NodeUpdateTaskStatusRunning,
	}
	payloadClause := "payload_json IS NULL"
	if payloadJSON != nil {
		args = append(args, payloadJSON)
		payloadClause = fmt.Sprintf("payload_json = $%d::jsonb", len(args))
	}
	task, err := scanNodeUpdateTask(q.QueryRowContext(ctx, `
SELECT id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
FROM fugue_node_update_tasks
WHERE node_updater_id = $1 AND task_type = $2 AND status IN ($3, $4) AND `+payloadClause+`
ORDER BY created_at ASC
LIMIT 1
`, args...))
	if err != nil {
		if errors.Is(mapDBErr(err), ErrNotFound) {
			return model.NodeUpdateTask{}, false, nil
		}
		return model.NodeUpdateTask{}, false, mapDBErr(err)
	}
	return task, true, nil
}

func (s *Store) pgNodeUpdaterTargetSupportsTask(updaterID, clusterNodeName, runtimeID, taskType string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	updater, err := s.pgFindNodeUpdaterTarget(ctx, s.db, updaterID, clusterNodeName, runtimeID)
	if err != nil {
		return false, err
	}
	return nodeUpdaterSupportsTask(updater, taskType), nil
}

func (s *Store) pgListNodeUpdateTasks(tenantID string, platformAdmin bool, updaterID, status string, options NodeUpdateTaskListOptions) ([]model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clauses := []string{}
	args := []any{}
	if options.TaskID != "" {
		args = append(args, options.TaskID)
		clauses = append(clauses, fmt.Sprintf("id = $%d", len(args)))
	}
	if !platformAdmin {
		args = append(args, strings.TrimSpace(tenantID))
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if strings.TrimSpace(updaterID) != "" {
		args = append(args, strings.TrimSpace(updaterID))
		clauses = append(clauses, fmt.Sprintf("node_updater_id = $%d", len(args)))
	}
	if normalized := normalizeNodeUpdateTaskStatus(status); normalized != "" {
		args = append(args, normalized)
		clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
	}
	if len(options.TaskTypes) > 0 {
		types := make([]string, 0, len(options.TaskTypes))
		for _, taskType := range options.TaskTypes {
			if trimmed := strings.TrimSpace(taskType); trimmed != "" {
				types = append(types, trimmed)
			}
		}
		if len(types) > 0 {
			placeholders := sqlPlaceholderList(len(args)+1, len(types))
			for _, taskType := range types {
				args = append(args, taskType)
			}
			clauses = append(clauses, "task_type IN ("+placeholders+")")
		}
	}
	query := `
SELECT id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
FROM fugue_node_update_tasks`
	if options.Summary {
		query = strings.Replace(query, "payload_json,", "'{}'::jsonb AS payload_json,", 1)
		query = strings.Replace(query, "logs_json,", "'[]'::jsonb AS logs_json,", 1)
	}
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY created_at DESC, id DESC"
	if options.Limit > 0 {
		args = append(args, options.Limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	return scanNodeUpdateTaskRows(rows)
}

func (s *Store) pgListPendingNodeUpdateTasks(updaterID string, limit int) ([]model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	updaterID = strings.TrimSpace(updaterID)
	if updaterID == "" {
		return nil, ErrInvalidInput
	}
	if limit <= 0 {
		limit = 10
	}
	inventoryOverdueBefore := time.Now().UTC().Add(-nodeUpdateTaskInventoryMaxWait)
	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
FROM fugue_node_update_tasks
WHERE node_updater_id = $1 AND status = $2
ORDER BY CASE
	WHEN task_type = 'upgrade-node-updater' THEN 0
	WHEN task_type = 'refresh-join-config' AND COALESCE(payload_json->>'pod_capacity_mode', '') <> '' THEN 1
	WHEN task_type = 'expand-lvm-localpv' THEN 1
	WHEN task_type IN ('report-image-cache-inventory', 'report-lvm-localpv-inventory') AND created_at <= $3 THEN 1
	WHEN task_type = 'replicate-app-image' AND COALESCE(payload_json->>'priority', '') = 'deploy_blocking' THEN 2
	WHEN task_type = 'prune-image-cache' AND created_at <= $5 THEN 3
	WHEN task_type IN ('reconcile-host-journald-policy', 'reconcile-host-inotify-policy') AND created_at <= $6 THEN 3
	WHEN task_type IN ('report-image-cache-inventory', 'report-lvm-localpv-inventory') THEN 3
	WHEN task_type IN ('reconcile-host-journald-policy', 'reconcile-host-inotify-policy') THEN 4
	WHEN task_type IN ('prune-image-cache', 'decommission-lvm-localpv') THEN 4
	ELSE 5
END, created_at ASC, id ASC
LIMIT $4
`, strings.TrimSpace(updaterID), model.NodeUpdateTaskStatusPending, inventoryOverdueBefore, limit, time.Now().UTC().Add(-nodeUpdateTaskPruneMaxWait), time.Now().UTC().Add(-nodeUpdateTaskHostPolicyMaxWait))
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	return scanNodeUpdateTaskRows(rows)
}

func (s *Store) pgFailStaleRunningNodeUpdateTasks(updaterID string, staleAfter time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	updaterID = strings.TrimSpace(updaterID)
	if updaterID == "" || staleAfter <= 0 {
		return 0, ErrInvalidInput
	}
	now := time.Now().UTC()
	cutoff := now.Add(-staleAfter)
	result, err := s.db.ExecContext(ctx, `
UPDATE fugue_node_update_tasks
SET status = $3, result_message = $4, error_message = $5, completed_at = $6, updated_at = $6
WHERE node_updater_id = $1 AND status = $2 AND updated_at < $7
`, updaterID, model.NodeUpdateTaskStatusRunning, model.NodeUpdateTaskStatusFailed, staleNodeUpdateTaskResultMessage(), staleNodeUpdateTaskErrorMessage(staleAfter), now, cutoff)
	if err != nil {
		return 0, mapDBErr(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

func (s *Store) pgClaimNodeUpdateTask(taskID, updaterID string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Inspect a bounded task payload under its own row lock. Unrelated
	// maintenance tasks must not depend on archive control/pins/signing keys
	// or contend with the global archive barrier. The lock keeps a concurrent
	// payload change from inserting dependencies between inspection and claim.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	defer tx.Rollback()
	for _, q := range []string{`SET LOCAL lock_timeout='250ms'`, `SET LOCAL statement_timeout='5s'`} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return model.NodeUpdateTask{}, err
		}
	}
	var status, taskType string
	var payload []byte
	err = tx.QueryRowContext(ctx, `SELECT status,task_type,CASE WHEN octet_length(COALESCE(payload_json,'{}'::jsonb)::text)<=65536 THEN COALESCE(payload_json,'{}'::jsonb)::text END
 FROM fugue_node_update_tasks WHERE id=$1 AND node_updater_id=$2 FOR UPDATE`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID)).Scan(&status, &taskType, &payload)
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	if status != model.NodeUpdateTaskStatusPending && status != model.NodeUpdateTaskStatusRunning {
		return model.NodeUpdateTask{}, ErrConflict
	}
	var value any
	if len(payload) == 0 || json.Unmarshal(payload, &value) != nil {
		return model.NodeUpdateTask{}, ErrConflict
	}
	refs, err := compilerInputHotTaskReferences(value)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	if len(refs) == 0 && !compilerInputTaskUsesConfiguration(taskType, value) {
		task, err := claimNodeUpdateTaskInTransaction(ctx, tx, taskID, updaterID)
		if err != nil {
			return model.NodeUpdateTask{}, mapDBErr(err)
		}
		if err := tx.Commit(); err != nil {
			return model.NodeUpdateTask{}, err
		}
		return redactNodeUpdateTask(task), nil
	}
	// Never retain this task lock across signature/closure inspection. The
	// prepared path later rechecks its complete physical tuple under barrier.
	if err := tx.Rollback(); err != nil {
		return model.NodeUpdateTask{}, err
	}
	proof, pins, err := s.prepareNodeTaskInputAdmission(ctx, strings.TrimSpace(taskID))
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	return s.pgClaimPreparedNodeUpdateTask(ctx, taskID, updaterID, proof, pins)
}

func (s *Store) pgClaimPreparedNodeUpdateTask(ctx context.Context, taskID, updaterID string, proof *compilerInputActivationProof, pins []compilerInputPinBinding) (model.NodeUpdateTask, error) {
	var task model.NodeUpdateTask
	err := s.withPreparedCompilerInputActivation(ctx, proof, pins, func(ctx context.Context, tx *sql.Tx) error {
		var err error
		task, err = claimNodeUpdateTaskInTransaction(ctx, tx, taskID, updaterID)
		return err
	})
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func claimNodeUpdateTaskInTransaction(ctx context.Context, tx *sql.Tx, taskID, updaterID string) (model.NodeUpdateTask, error) {
	return scanNodeUpdateTask(tx.QueryRowContext(ctx, `
UPDATE fugue_node_update_tasks
SET status = $3, claimed_at = COALESCE(claimed_at, $4), updated_at = $4
WHERE id = $1 AND node_updater_id = $2 AND status IN ($5, $3)
RETURNING id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID), model.NodeUpdateTaskStatusRunning, time.Now().UTC(), model.NodeUpdateTaskStatusPending))
}

func (s *Store) pgAppendNodeUpdateTaskLog(taskID, updaterID, message string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	current, err := s.pgGetNodeUpdateTaskForUpdater(ctx, taskID, updaterID)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	now := time.Now().UTC()
	current.Logs = append(current.Logs, model.NodeUpdateTaskLog{At: now, Message: strings.TrimSpace(message)})
	logsJSON, err := marshalNullableJSON(current.Logs)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	task, err := scanNodeUpdateTask(s.db.QueryRowContext(ctx, `
UPDATE fugue_node_update_tasks
SET logs_json = $3, updated_at = $4
WHERE id = $1 AND node_updater_id = $2
RETURNING id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID), logsJSON, now))
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgCompleteNodeUpdateTask(taskID, updaterID, status, message, errorMessage string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	normalizedStatus := normalizeTerminalNodeUpdateTaskStatus(status)
	if normalizedStatus == "" {
		return model.NodeUpdateTask{}, ErrInvalidInput
	}
	now := time.Now().UTC()
	task, err := scanNodeUpdateTask(s.db.QueryRowContext(ctx, `
UPDATE fugue_node_update_tasks
SET status = $3, result_message = $4, error_message = $5, completed_at = $6, updated_at = $6
WHERE id = $1 AND node_updater_id = $2 AND status = $7
RETURNING id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID), normalizedStatus, strings.TrimSpace(message), strings.TrimSpace(errorMessage), now, model.NodeUpdateTaskStatusRunning))
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgFailNodeUpdateTask(taskID, updaterID, message, errorMessage string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	task, err := scanNodeUpdateTask(s.db.QueryRowContext(ctx, `
UPDATE fugue_node_update_tasks
SET status = $3, result_message = $4, error_message = $5, completed_at = $6, updated_at = $6
WHERE id = $1 AND node_updater_id = $2 AND status IN ($7, $8)
RETURNING id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID), model.NodeUpdateTaskStatusFailed, strings.TrimSpace(message), strings.TrimSpace(errorMessage), now, model.NodeUpdateTaskStatusPending, model.NodeUpdateTaskStatusRunning))
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgCancelNodeUpdateTask(taskID, updaterID, message string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	task, err := scanNodeUpdateTask(s.db.QueryRowContext(ctx, `
UPDATE fugue_node_update_tasks
SET status = $3, result_message = $4, error_message = '', completed_at = $5, updated_at = $5
WHERE id = $1 AND node_updater_id = $2 AND status IN ($6, $7)
RETURNING id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID), model.NodeUpdateTaskStatusCanceled, strings.TrimSpace(message), now, model.NodeUpdateTaskStatusPending, model.NodeUpdateTaskStatusRunning))
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgFindNodeUpdaterTarget(ctx context.Context, q sqlQueryer, updaterID, clusterNodeName, runtimeID string) (model.NodeUpdater, error) {
	clauses := []string{}
	args := []any{}
	if strings.TrimSpace(updaterID) != "" {
		args = append(args, strings.TrimSpace(updaterID))
		clauses = append(clauses, fmt.Sprintf("id = $%d", len(args)))
	}
	if strings.TrimSpace(clusterNodeName) != "" {
		args = append(args, strings.TrimSpace(clusterNodeName))
		clauses = append(clauses, fmt.Sprintf("cluster_node_name = $%d", len(args)))
	}
	if strings.TrimSpace(runtimeID) != "" {
		args = append(args, strings.TrimSpace(runtimeID))
		clauses = append(clauses, fmt.Sprintf("runtime_id = $%d", len(args)))
	}
	if len(clauses) == 0 {
		return model.NodeUpdater{}, ErrInvalidInput
	}
	query := `
SELECT id, tenant_id, node_key_id, machine_id, runtime_id, cluster_node_name, status, token_prefix, token_hash, labels_json, capabilities_json, updater_version, join_script_version, k3s_version, k3s_server, k3s_fallback_servers, registry_mirror, labels_hash, taints_hash, edge_env_generation, dns_env_generation, config_hash, discovery_generation, os, arch, last_error, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_node_updaters
WHERE ` + strings.Join(clauses, " OR ") + `
ORDER BY updated_at DESC
LIMIT 1`
	updater, err := scanNodeUpdater(q.QueryRowContext(ctx, query, args...))
	if err != nil {
		return model.NodeUpdater{}, mapDBErr(err)
	}
	return updater, nil
}

func (s *Store) pgGetNodeUpdateTaskForUpdaterPublic(taskID, updaterID string) (model.NodeUpdateTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	task, err := s.pgGetNodeUpdateTaskForUpdater(ctx, taskID, updaterID)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	return redactNodeUpdateTask(task), nil
}

func (s *Store) pgGetNodeUpdateTaskForUpdater(ctx context.Context, taskID, updaterID string) (model.NodeUpdateTask, error) {
	task, err := scanNodeUpdateTask(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, node_updater_id, machine_id, runtime_id, node_key_id, cluster_node_name, task_type, status, payload_json, result_message, error_message, logs_json, requested_by_type, requested_by_id, created_at, updated_at, claimed_at, completed_at
FROM fugue_node_update_tasks
WHERE id = $1 AND node_updater_id = $2
`, strings.TrimSpace(taskID), strings.TrimSpace(updaterID)))
	if err != nil {
		return model.NodeUpdateTask{}, mapDBErr(err)
	}
	return task, nil
}

func scanNodeUpdateTaskRows(rows *sql.Rows) ([]model.NodeUpdateTask, error) {
	tasks := []model.NodeUpdateTask{}
	for rows.Next() {
		task, err := scanNodeUpdateTask(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		tasks = append(tasks, redactNodeUpdateTask(task))
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return tasks, nil
}

func scanNodeUpdater(scanner sqlScanner) (model.NodeUpdater, error) {
	var updater model.NodeUpdater
	var tenantID sql.NullString
	var nodeKeyID sql.NullString
	var labelsRaw []byte
	var capabilitiesRaw []byte
	var lastSeenAt sql.NullTime
	var lastHeartbeatAt sql.NullTime
	if err := scanner.Scan(
		&updater.ID,
		&tenantID,
		&nodeKeyID,
		&updater.MachineID,
		&updater.RuntimeID,
		&updater.ClusterNodeName,
		&updater.Status,
		&updater.TokenPrefix,
		&updater.TokenHash,
		&labelsRaw,
		&capabilitiesRaw,
		&updater.UpdaterVersion,
		&updater.JoinScriptVersion,
		&updater.K3SVersion,
		&updater.K3SServer,
		&updater.K3SFallbackServers,
		&updater.RegistryMirror,
		&updater.LabelsHash,
		&updater.TaintsHash,
		&updater.EdgeEnvGeneration,
		&updater.DNSEnvGeneration,
		&updater.ConfigHash,
		&updater.DiscoveryGeneration,
		&updater.OS,
		&updater.Arch,
		&updater.LastError,
		&lastSeenAt,
		&lastHeartbeatAt,
		&updater.CreatedAt,
		&updater.UpdatedAt,
	); err != nil {
		return model.NodeUpdater{}, err
	}
	updater.TenantID = tenantID.String
	updater.NodeKeyID = nodeKeyID.String
	labels, err := decodeJSONValue[map[string]string](labelsRaw)
	if err != nil {
		return model.NodeUpdater{}, err
	}
	capabilities, err := decodeJSONValue[[]string](capabilitiesRaw)
	if err != nil {
		return model.NodeUpdater{}, err
	}
	updater.Labels = labels
	updater.Capabilities = normalizeStringList(capabilities)
	if lastSeenAt.Valid {
		updater.LastSeenAt = &lastSeenAt.Time
	}
	if lastHeartbeatAt.Valid {
		updater.LastHeartbeatAt = &lastHeartbeatAt.Time
	}
	return updater, nil
}

func scanNodeUpdateTask(scanner sqlScanner) (model.NodeUpdateTask, error) {
	var task model.NodeUpdateTask
	var tenantID sql.NullString
	var nodeKeyID sql.NullString
	var payloadRaw []byte
	var logsRaw []byte
	var claimedAt sql.NullTime
	var completedAt sql.NullTime
	if err := scanner.Scan(
		&task.ID,
		&tenantID,
		&task.NodeUpdaterID,
		&task.MachineID,
		&task.RuntimeID,
		&nodeKeyID,
		&task.ClusterNodeName,
		&task.Type,
		&task.Status,
		&payloadRaw,
		&task.ResultMessage,
		&task.ErrorMessage,
		&logsRaw,
		&task.RequestedByType,
		&task.RequestedByID,
		&task.CreatedAt,
		&task.UpdatedAt,
		&claimedAt,
		&completedAt,
	); err != nil {
		return model.NodeUpdateTask{}, err
	}
	task.TenantID = tenantID.String
	task.NodeKeyID = nodeKeyID.String
	payload, err := decodeJSONValue[map[string]string](payloadRaw)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	logs, err := decodeJSONValue[[]model.NodeUpdateTaskLog](logsRaw)
	if err != nil {
		return model.NodeUpdateTask{}, err
	}
	task.Payload = payload
	task.Logs = logs
	if claimedAt.Valid {
		task.ClaimedAt = &claimedAt.Time
	}
	if completedAt.Valid {
		task.CompletedAt = &completedAt.Time
	}
	return task, nil
}
