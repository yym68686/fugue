package operationread

import (
	"context"
	"database/sql"
	"fmt"

	"fugue/internal/model"
)

const columns = `id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at`

const importPredicate = "type = $1 AND status IN ($2, $3)"

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// ListActive serves the queue coordinator, which also needs agent operations.
func ListActive(ctx context.Context, db *sql.DB) ([]model.Operation, error) {
	return list(ctx, db, "status IN ($1, $2, $3)", model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent)
}

// CountActiveImports serves the registry maintenance gate without reading
// operation payloads. The caller opens a read-only transaction.
func CountActiveImports(ctx context.Context, tx *sql.Tx) (int64, error) {
	var count int64
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM fugue_operations WHERE "+importPredicate,
		model.OperationTypeImport, model.OperationStatusPending, model.OperationStatusRunning).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active imports: %w", err)
	}
	return count, nil
}

// ListActiveImports retains the maintenance command's diagnostic output.
func ListActiveImports(ctx context.Context, tx *sql.Tx) ([]model.Operation, error) {
	return list(ctx, tx, importPredicate, model.OperationTypeImport, model.OperationStatusPending, model.OperationStatusRunning)
}

func list(ctx context.Context, q queryer, predicate string, args ...any) ([]model.Operation, error) {
	rows, err := q.QueryContext(ctx, "SELECT "+columns+" FROM fugue_operations WHERE "+predicate+" ORDER BY created_at ASC, id ASC", args...)
	if err != nil {
		return nil, fmt.Errorf("list active operations: %w", err)
	}
	defer rows.Close()
	ops := make([]model.Operation, 0)
	for rows.Next() {
		op, err := Scan(rows)
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active operations: %w", err)
	}
	return ops, nil
}
