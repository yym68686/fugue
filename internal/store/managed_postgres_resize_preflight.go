package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	PostgresResizeProbeDirect = "direct_primary"
	PostgresResizeProbeSocket = "local_primary_socket"
	postgresResizeProbeRetry  = 15 * time.Minute
)

type managedPostgresResizePreflight struct {
	path, identity string
	probe          func(context.Context, model.AppPostgresSpec) (string, error)
}

// CreateAutomaticPostgresResize runs the common primary preflight under the
// lifecycle lock. A blocked probe returns a stable reason (never credentials
// or an error string) and commits only the block, not an operation.
func (s *Store) CreateAutomaticPostgresResize(op model.Operation, path, identity string, probe func(context.Context, model.AppPostgresSpec) (string, error)) (model.Operation, OperationCreateResult, error) {
	if !isAutomaticPostgresResize(op) || probe == nil || identity == "" ||
		(path != PostgresResizeProbeDirect && path != PostgresResizeProbeSocket) {
		return model.Operation{}, OperationCreateResult{}, ErrInvalidInput
	}
	created, outcome, err := s.createOperationWithPolicy(op, operationCreatePolicy{
		PostgresResizePreflight: &managedPostgresResizePreflight{path: path, identity: identity, probe: probe},
	})
	return created, OperationCreateResult{Created: err == nil && created.ID != "" && !outcome.ReusedExistingOperation}, err
}

func isAutomaticPostgresResize(op model.Operation) bool {
	return op.Type == model.OperationTypeDatabaseResize && op.RequestedByType == model.ActorTypeSystem &&
		(IsManagedPostgresAutomaticCPURequest(op) ||
			strings.HasPrefix(op.RequestedByID, ManagedPostgresAutoMemoryRequestActorPrefix+"/") ||
			strings.HasPrefix(op.RequestedByID, ManagedPostgresAutoCPULimitActorPrefix+"/") ||
			strings.HasPrefix(op.RequestedByID, ManagedPostgresRestoreRuntimeActorPrefix+"/"))
}

func (s *Store) pgCheckAutomaticPostgresResizePreflight(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, check *managedPostgresResizePreflight) (bool, error) {
	// The app, backing service, and binding rows were locked during resize
	// admission. They serialize probes and operation creation across replicas.
	var blocked bool
	err := tx.QueryRowContext(ctx, `SELECT primary_identity=$4 AND retry_at > clock_timestamp()
FROM fugue_postgres_resize_preflight WHERE tenant_id=$1 AND service_id=$2 AND probe_path=$3`,
		op.TenantID, op.ServiceID, check.path, check.identity).Scan(&blocked)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if blocked {
		return true, nil
	}
	target, err := ManagedPostgresOperationTargetForApp(app, op.ServiceID)
	if err != nil || target == nil {
		return false, ErrConflict
	}
	reason, err := check.probe(ctx, target.Postgres)
	if err != nil {
		return false, err
	}
	if reason != "" {
		_, err := tx.ExecContext(ctx, `INSERT INTO fugue_postgres_resize_preflight
(tenant_id, service_id, probe_path, primary_identity, reason, retry_at)
VALUES ($1,$2,$3,$4,$5,clock_timestamp()+$6*interval '1 second')
ON CONFLICT (tenant_id, service_id, probe_path) DO UPDATE SET
primary_identity=EXCLUDED.primary_identity, reason=EXCLUDED.reason, retry_at=EXCLUDED.retry_at`,
			op.TenantID, op.ServiceID, check.path, check.identity, reason, int64(postgresResizeProbeRetry/time.Second))
		return true, err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM fugue_postgres_resize_preflight WHERE tenant_id=$1 AND service_id=$2 AND probe_path=$3`,
		op.TenantID, op.ServiceID, check.path)
	return false, err
}
