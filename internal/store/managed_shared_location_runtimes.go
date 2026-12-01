package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/store/internal/runtimepg"
)

func (s *Store) SyncManagedSharedLocationRuntimes(locations []map[string]string) error {
	return runtimepg.SyncManagedSharedLocations(s.db, s.managedSharedLocationRows(), locations)
}

func (s *Store) EnsureManagedSharedLocationRuntime(labels map[string]string) error {
	return runtimepg.EnsureManagedSharedLocation(s.db, s.managedSharedLocationRows(), labels)
}

func (s *Store) EnsureManagedSharedLocationLabels(labels map[string]string) (model.Runtime, bool, error) {
	return runtimepg.EnsureManagedSharedLocationLabels(s.db, s.managedSharedLocationRows(), labels)
}

func (s *Store) managedSharedLocationRows() runtimepg.LocationRows {
	return runtimepg.LocationRows{
		LockRuntime: func(ctx context.Context, tx *sql.Tx, id string) (model.Runtime, error) {
			return s.pgGetRuntimeTx(ctx, tx, id, true)
		},
		FindLocation: func(ctx context.Context, tx *sql.Tx, id string) (model.Runtime, bool, error) {
			runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, id, true)
			if errors.Is(err, ErrNotFound) {
				return model.Runtime{}, false, nil
			}
			if err == nil && runtimeObj.Type != model.RuntimeTypeManagedShared {
				return model.Runtime{}, false, ErrConflict
			}
			return runtimeObj, err == nil, err
		},
		InsertRuntime:      s.pgInsertRuntimeTx,
		UpdateRuntime:      s.pgUpdateRuntimeTx,
		DeleteAccessGrants: s.pgDeleteRuntimeAccessGrantsTx,
		DeleteRuntime:      s.pgDeleteRuntimeTx,
	}
}

func (s *Store) pgRuntimeHasDeleteBlockersTx(ctx context.Context, tx *sql.Tx, runtimeID string) (bool, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false, nil
	}

	var referenced bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_apps
	WHERE (
		COALESCE(spec_json->>'runtime_id', '') = $1
		OR COALESCE(spec_json#>>'{failover,target_runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
		OR COALESCE(status_json->>'current_runtime_id', '') = $1
	)
	AND lower(COALESCE(status_json->>'phase', '')) <> 'deleted'
) OR EXISTS (
	SELECT 1
	FROM fugue_backing_services
	WHERE (
		COALESCE(spec_json#>>'{postgres,runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
	)
	AND lower(COALESCE(status, '')) <> 'deleted'
) OR EXISTS (
	SELECT 1
	FROM fugue_operations
	WHERE status IN ($2, $3, $4)
	  AND (
		source_runtime_id = $1
		OR target_runtime_id = $1
		OR assigned_runtime_id = $1
		OR COALESCE(desired_spec_json->>'runtime_id', '') = $1
		OR COALESCE(desired_spec_json#>>'{failover,target_runtime_id}', '') = $1
		OR COALESCE(desired_spec_json#>>'{postgres,runtime_id}', '') = $1
		OR COALESCE(desired_spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
	  )
)
`, runtimeID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&referenced); err != nil {
		return false, fmt.Errorf("check runtime %s delete blockers: %w", runtimeID, err)
	}
	return referenced, nil
}

func (s *Store) pgDeleteRuntimeTx(ctx context.Context, tx *sql.Tx, runtimeID string) error {
	if strings.TrimSpace(runtimeID) == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtimes
WHERE id = $1
`, runtimeID); err != nil {
		return fmt.Errorf("delete runtime %s: %w", runtimeID, err)
	}
	return nil
}
