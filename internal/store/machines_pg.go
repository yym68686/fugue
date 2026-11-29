package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/nodeplacement"
	"fugue/internal/store/internal/machines"
)

func (s *Store) pgGetMachineByClusterNodeName(name string) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if machine, found, err := machines.FindByClusterNodeName(ctx, s.db, name, false); err != nil {
		return model.Machine{}, err
	} else if found {
		return machine, nil
	}

	runtimeObj, found, err := s.pgFindNodeRuntimeByClusterNodeNameTx(ctx, nil, name, false)
	if err != nil {
		return model.Machine{}, err
	}
	if !found {
		return model.Machine{}, ErrNotFound
	}
	return machineFromRuntime(runtimeObj, nil, runtimeObj.UpdatedAt), nil
}

func (s *Store) pgEnsureMachineForRuntime(runtimeID string) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Machine{}, fmt.Errorf("begin ensure machine for runtime transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Machine{}, err
	}
	if runtimeObj.Type != model.RuntimeTypeManagedOwned && runtimeObj.Type != model.RuntimeTypeExternalOwned {
		return model.Machine{}, ErrConflict
	}
	machine, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtimeObj)
	if err != nil {
		return model.Machine{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Machine{}, fmt.Errorf("commit ensure machine for runtime transaction: %w", err)
	}
	return machine, nil
}

func (s *Store) pgEnsurePlatformMachineForClusterNode(nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Machine{}, fmt.Errorf("begin ensure platform machine transaction: %w", err)
	}
	defer tx.Rollback()

	machine, err := s.pgUpsertPlatformClusterMachineTx(ctx, tx, "", nodeName, endpoint, labels, machineName, machineFingerprint)
	if err != nil {
		return model.Machine{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Machine{}, fmt.Errorf("commit ensure platform machine transaction: %w", err)
	}
	return machine, nil
}

func (s *Store) pgSetMachinePolicyWithEdgeGroup(name string, policy model.MachinePolicy, edgeGroupID string) (model.Machine, error) {
	return s.pgSetMachinePolicyWithEdgeEnrollment(name, policy, edgeGroupID, nil)
}

func (s *Store) pgSetMachinePolicyWithEdgeEnrollment(name string, policy model.MachinePolicy, edgeGroupID string, enrollment *model.EdgeNodeEnrollment) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Machine{}, fmt.Errorf("begin set machine policy transaction: %w", err)
	}
	defer tx.Rollback()

	machine, found, err := machines.FindByClusterNodeName(ctx, tx, name, true)
	if err != nil {
		return model.Machine{}, err
	}
	if !found {
		runtimeObj, runtimeFound, err := s.pgFindNodeRuntimeByClusterNodeNameTx(ctx, tx, name, true)
		if err != nil {
			return model.Machine{}, err
		}
		if !runtimeFound {
			return model.Machine{}, ErrNotFound
		}
		machine, err = s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtimeObj)
		if err != nil {
			return model.Machine{}, err
		}
	}

	if err := machines.ApplyEdgeEnrollment(&machine, edgeGroupID); err != nil {
		return model.Machine{}, err
	}
	if enrollment != nil {
		raw, err := json.Marshal(enrollment)
		if err != nil {
			return model.Machine{}, err
		}
		machine.Labels[model.MachineEdgeEnrollmentLabel] = string(raw)
	}
	machine.Policy = nodeplacement.NormalizePolicy(machine.Scope, policy)
	machine.UpdatedAt = time.Now().UTC()
	if err := machines.Upsert(ctx, tx, machine); err != nil {
		return model.Machine{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Machine{}, fmt.Errorf("commit set machine policy transaction: %w", err)
	}
	return machine, nil
}

func (s *Store) pgAttachPlatformClusterMachine(key model.NodeKey, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Machine{}, fmt.Errorf("begin attach platform cluster machine transaction: %w", err)
	}
	defer tx.Rollback()

	machine, err := s.pgUpsertPlatformClusterMachineTx(ctx, tx, key.ID, nodeName, endpoint, labels, machineName, machineFingerprint)
	if err != nil {
		return model.Machine{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Machine{}, fmt.Errorf("commit attach platform cluster machine transaction: %w", err)
	}
	return machine, nil
}

func (s *Store) pgFindNodeRuntimeByClusterNodeNameTx(ctx context.Context, tx *sql.Tx, name string, forUpdate bool) (model.Runtime, bool, error) {
	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE lower(cluster_node_name) = lower($1)
  AND type IN ($2, $3)
ORDER BY updated_at DESC, created_at DESC
LIMIT 1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}

	var (
		runtimeObj model.Runtime
		err        error
	)
	args := []any{name, model.RuntimeTypeManagedOwned, model.RuntimeTypeExternalOwned}
	if tx != nil {
		runtimeObj, err = scanRuntime(tx.QueryRowContext(ctx, query, args...))
	} else {
		runtimeObj, err = scanRuntime(s.db.QueryRowContext(ctx, query, args...))
	}
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Runtime{}, false, nil
		}
		return model.Runtime{}, false, fmt.Errorf("find runtime by cluster node name %s: %w", name, err)
	}
	return runtimeObj, true, nil
}

func (s *Store) pgUpsertMachineFromRuntimeTx(ctx context.Context, tx *sql.Tx, runtimeObj model.Runtime) (model.Machine, error) {
	existing, found, err := machines.FindByRuntimeID(ctx, tx, runtimeObj.ID, true)
	if err != nil {
		return model.Machine{}, err
	}
	if !found {
		existing, found, err = machines.FindByFingerprint(ctx, tx, runtimeObj.TenantID, runtimeObj.FingerprintHash, true)
		if err != nil {
			return model.Machine{}, err
		}
	}

	var existingPtr *model.Machine
	if found {
		existingPtr = &existing
	}
	machine := machineFromRuntime(runtimeObj, existingPtr, time.Now().UTC())
	if err := machines.Upsert(ctx, tx, machine); err != nil {
		return model.Machine{}, err
	}
	return machine, nil
}

func (s *Store) pgUpsertPlatformClusterMachineTx(ctx context.Context, tx *sql.Tx, nodeKeyID, nodeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Machine, error) {
	normalizedNodeName, err := normalizeClusterNodeName(nodeName)
	if err != nil {
		return model.Machine{}, err
	}
	machineFingerprint = normalizedMachineFingerprint(machineFingerprint, machineName, normalizedNodeName, endpoint)
	fingerprintHash := model.HashSecret(machineFingerprint)

	existing, found, err := machines.FindPlatformByClusterNodeName(ctx, tx, normalizedNodeName, true)
	if err != nil {
		return model.Machine{}, err
	}
	if !found {
		existing, found, err = machines.FindByFingerprint(ctx, tx, "", fingerprintHash, true)
		if err != nil {
			return model.Machine{}, err
		}
	}
	if !found && strings.TrimSpace(nodeKeyID) != "" {
		existing, found, err = machines.FindByNodeKeyAndClusterNodeName(ctx, tx, nodeKeyID, normalizedNodeName, true)
		if err != nil {
			return model.Machine{}, err
		}
	}

	var existingPtr *model.Machine
	if found {
		existingPtr = &existing
	}
	machine, err := buildPlatformMachineRecord(nodeKeyID, normalizedNodeName, endpoint, labels, machineName, machineFingerprint, existingPtr, time.Now().UTC())
	if err != nil {
		return model.Machine{}, err
	}
	if err := machines.Upsert(ctx, tx, machine); err != nil {
		return model.Machine{}, err
	}
	return machine, nil
}
