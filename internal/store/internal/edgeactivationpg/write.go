package edgeactivationpg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/edgeactivation"
)

const FlatWriteFenceMetaKey = "edge_instance_flat_write_fence"

func Advance(ctx context.Context, db *sql.DB, advance model.EdgeActivationAdvance) (model.EdgeActivationState, error) {
	advance, err := edgeactivation.NormalizeAdvance(advance)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("begin edge activation transaction: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, advisoryLockKey("activation", "singleton")); err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("lock edge activation: %w", err)
	}
	current, err := readActivation(ctx, tx, true)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	if current.Generation != advance.ExpectedGeneration {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	instances, err := ReadInstances(ctx, tx, "")
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	currentEpochs, err := ReadEpochs(ctx, tx, "")
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	now, err := ServerTime(ctx, tx)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	next, err := edgeactivation.Next(current, advance, instances, currentEpochs, now)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	if advance.ToPhase == model.EdgeActivationPhaseActive {
		next.PreviousActiveEpochs = append([]model.EdgeActiveEpoch(nil), currentEpochs...)
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_active_epochs`); err != nil {
			return model.EdgeActivationState{}, fmt.Errorf("replace active edge epochs: %w", err)
		}
		for _, epoch := range current.CandidateEpochs {
			epoch, err = edgeactivation.NormalizeEpoch(epoch)
			if err != nil {
				return model.EdgeActivationState{}, err
			}
			if epoch.ActivatedAt.IsZero() {
				epoch.ActivatedAt = now
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_edge_active_epochs (
				edge_group_id,slot,release_epoch,fence_sequence,min_healthy_instances,activated_at,created_at,updated_at
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$7)`, epoch.EdgeGroupID, epoch.Slot, epoch.ReleaseEpoch, epoch.FenceSequence, epoch.MinHealthyInstances, epoch.ActivatedAt, now); err != nil {
				return model.EdgeActivationState{}, readError(err)
			}
		}
	}
	if advance.ToPhase == model.EdgeActivationActionRollback && current.Rollback != nil {
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_active_epochs`); err != nil {
			return model.EdgeActivationState{}, fmt.Errorf("restore active edge epochs: %w", err)
		}
		for _, epoch := range current.Rollback.ActiveEpochs {
			if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_edge_active_epochs (edge_group_id,slot,release_epoch,fence_sequence,min_healthy_instances,activated_at,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, epoch.EdgeGroupID, epoch.Slot, epoch.ReleaseEpoch, epoch.FenceSequence, epoch.MinHealthyInstances, epoch.ActivatedAt, epoch.CreatedAt, epoch.UpdatedAt); err != nil {
				return model.EdgeActivationState{}, readError(err)
			}
		}
	}
	stateJSON, err := json.Marshal(next)
	if err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("encode edge activation: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE fugue_edge_activation SET phase=$1,generation=$2,state_json=$3,updated_at=$4
		WHERE singleton=true AND generation=$5`, next.Phase, next.Generation, stateJSON, now, current.Generation)
	if err != nil {
		return model.EdgeActivationState{}, readError(err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	if next.Phase == model.EdgeActivationPhaseEnforced {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_meta (key,value,updated_at) VALUES ($1,$2,$3)
			ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value,updated_at=EXCLUDED.updated_at`, FlatWriteFenceMetaKey, model.EdgeActivationPhaseEnforced, now); err != nil {
			return model.EdgeActivationState{}, fmt.Errorf("arm flat edge write fence: %w", err)
		}
	} else {
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_meta WHERE key=$1`, FlatWriteFenceMetaKey); err != nil {
			return model.EdgeActivationState{}, fmt.Errorf("disarm flat edge write fence: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("commit edge activation transaction: %w", err)
	}
	return next, nil
}

func AdvanceRemediation(ctx context.Context, db *sql.DB, advance model.EdgeRemediationAdvance) (model.EdgeActivationState, error) {
	advance, err := edgeactivation.NormalizeRemediation(advance)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("begin edge remediation transaction: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, advisoryLockKey("activation", "singleton")); err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("lock edge remediation: %w", err)
	}
	current, err := readActivation(ctx, tx, true)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	if current.Generation != advance.ExpectedActivationGeneration {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	instances, err := ReadInstances(ctx, tx, "")
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	epochs, err := ReadEpochs(ctx, tx, "")
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	now, err := ServerTime(ctx, tx)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	next, err := edgeactivation.NextRemediation(current, advance, instances, epochs, now)
	if err != nil {
		return model.EdgeActivationState{}, err
	}
	payload, err := json.Marshal(next)
	if err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("encode edge remediation: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE fugue_edge_activation SET phase=$1,generation=$2,state_json=$3,updated_at=$4 WHERE singleton=true AND generation=$5`, next.Phase, next.Generation, payload, now, current.Generation)
	if err != nil {
		return model.EdgeActivationState{}, readError(err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return model.EdgeActivationState{}, contract.ErrConflict
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeActivationState{}, fmt.Errorf("commit edge remediation transaction: %w", err)
	}
	return next, nil
}

func UpdateHeartbeat(ctx context.Context, db *sql.DB, instance model.EdgeNodeInstance) (model.EdgeNodeInstance, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return model.EdgeNodeInstance{}, fmt.Errorf("begin edge instance heartbeat transaction: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, advisoryLockKey("instance-heartbeat", edgeactivation.InstanceKey(instance))); err != nil {
		return model.EdgeNodeInstance{}, fmt.Errorf("lock edge instance heartbeat: %w", err)
	}
	if err := PreserveControl(ctx, tx, &instance.Node); err != nil {
		return model.EdgeNodeInstance{}, readError(err)
	}
	now, err := ServerTime(ctx, tx)
	if err != nil {
		return model.EdgeNodeInstance{}, err
	}

	previous, err := scanEdgeNodeInstance(tx.QueryRowContext(ctx, `SELECT `+instanceSelectColumns+`
FROM fugue_edge_node_instances
WHERE edge_id=$1 AND edge_group_id=$2 AND slot=$3 AND instance_uid=$4 AND release_epoch=$5
FOR UPDATE`, instance.EdgeID, instance.EdgeGroupID, instance.Slot, instance.InstanceUID, instance.ReleaseEpoch))
	switch {
	case err == nil:
		instance.CreatedAt = previous.CreatedAt
	case errors.Is(err, sql.ErrNoRows):
		instance.CreatedAt = now
		previous = model.EdgeNodeInstance{}
	default:
		return model.EdgeNodeInstance{}, readError(err)
	}
	edgeactivation.ObserveHealth(&instance, previous, now)
	instance.LastHeartbeatAt = now
	instance.UpdatedAt = now
	instance.Node.LastSeenAt = ptrTime(now)
	instance.Node.LastHeartbeatAt = ptrTime(now)
	instance.Node.UpdatedAt = now
	if instance.Node.CreatedAt.IsZero() {
		instance.Node.CreatedAt = instance.CreatedAt
	}
	nodeJSON, err := json.Marshal(instance.Node)
	if err != nil {
		return model.EdgeNodeInstance{}, fmt.Errorf("encode edge instance node: %w", err)
	}
	stored, err := scanEdgeNodeInstance(tx.QueryRowContext(ctx, `
INSERT INTO fugue_edge_node_instances (
	edge_id, edge_group_id, slot, instance_uid, release_epoch, node_json, failure_class,
	effective_healthy, consecutive_healthy, consecutive_unhealthy, health_state_since,
	last_heartbeat_at, created_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
ON CONFLICT (edge_id, edge_group_id, slot, instance_uid, release_epoch) DO UPDATE SET
	node_json=EXCLUDED.node_json,
	failure_class=EXCLUDED.failure_class,
	effective_healthy=EXCLUDED.effective_healthy,
	consecutive_healthy=EXCLUDED.consecutive_healthy,
	consecutive_unhealthy=EXCLUDED.consecutive_unhealthy,
	health_state_since=EXCLUDED.health_state_since,
	last_heartbeat_at=EXCLUDED.last_heartbeat_at,
	updated_at=EXCLUDED.updated_at
RETURNING `+instanceSelectColumns,
		instance.EdgeID, instance.EdgeGroupID, instance.Slot, instance.InstanceUID, instance.ReleaseEpoch,
		nodeJSON, instance.FailureClass, instance.EffectiveHealthy, instance.ConsecutiveHealthy,
		instance.ConsecutiveUnhealthy, nullableTime(instance.HealthStateSince), nullableTime(instance.LastHeartbeatAt),
		instance.CreatedAt, instance.UpdatedAt))
	if err != nil {
		return model.EdgeNodeInstance{}, readError(err)
	}
	if err := tx.Commit(); err != nil {
		return model.EdgeNodeInstance{}, fmt.Errorf("commit edge instance heartbeat transaction: %w", err)
	}
	return stored, nil
}

// ApplyNodeControlToInstances projects the flat control patch into the
// instance rows in the caller's existing control-state transaction.
func ApplyNodeControlToInstances(ctx context.Context, tx *sql.Tx, edgeID string, patch model.EdgeNode, updatedAt time.Time) error {
	instances, err := ReadInstances(ctx, tx, "")
	if err != nil {
		return err
	}
	for index := range instances {
		instance := instances[index]
		if edgeactivation.NormalizeID(instance.EdgeID) != edgeactivation.NormalizeID(edgeID) {
			continue
		}
		edgeactivation.ApplyNodeControlPatch(&instance.Node, patch)
		if instance.Node.Draining {
			instance.EffectiveHealthy = false
			instance.ConsecutiveHealthy = 0
		}
		nodeJSON, err := json.Marshal(instance.Node)
		if err != nil {
			return fmt.Errorf("encode controlled edge instance: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_edge_node_instances
SET node_json=$6, effective_healthy=$7, consecutive_healthy=$8, updated_at=$9
WHERE edge_id=$1 AND edge_group_id=$2 AND slot=$3 AND instance_uid=$4 AND release_epoch=$5`,
			instance.EdgeID, instance.EdgeGroupID, instance.Slot, instance.InstanceUID, instance.ReleaseEpoch,
			nodeJSON, instance.EffectiveHealthy, instance.ConsecutiveHealthy, updatedAt); err != nil {
			return readError(err)
		}
	}
	return nil
}

func advisoryLockKey(scope, identity string) string {
	sum := sha256.Sum256([]byte(scope + "\x00" + identity))
	return fmt.Sprintf("fugue-edge:%s:%x", scope, sum[:])
}

func ServerTime(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read postgres edge heartbeat time: %w", err)
	}
	return now.UTC(), nil
}

func ptrTime(t time.Time) *time.Time { return &t }

func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}
