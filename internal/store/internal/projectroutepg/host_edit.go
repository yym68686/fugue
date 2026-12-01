package projectroutepg

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

type Lock int

const (
	NoLock Lock = iota
	LockForUpdate
	LockForShare
)

func ReadTx(ctx context.Context, tx *sql.Tx, projectID string, lock Lock) (model.ProjectRouteTable, error) {
	query := `SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at
FROM fugue_project_route_tables WHERE project_id = $1`
	switch lock {
	case LockForUpdate:
		query += " FOR UPDATE"
	case LockForShare:
		query += " FOR SHARE"
	}
	return scanProjectRouteTable(tx.QueryRowContext(ctx, query, projectID))
}

func stampProjectHostRouteTable(in contract.ProjectHostRouteInputs, next model.ProjectRouteTable) model.ProjectRouteTable {
	next.ProjectID, next.TenantID = in.Project.ID, in.Project.TenantID
	next.UpdatedAt = time.Now().UTC()
	next.CreatedAt = in.Table.CreatedAt
	if next.CreatedAt.IsZero() {
		next.CreatedAt = next.UpdatedAt
	}
	return model.NormalizeProjectRouteTable(next)
}

func (r Repository) EditHost(parent context.Context, projectID, hostname string, write bool, read func(context.Context, *sql.Tx, string, string, Lock) (contract.ProjectHostRouteInputs, error), edit func(contract.ProjectHostRouteInputs) (*model.ProjectRouteTable, error)) error {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	// Planning and receipt readers cannot apply the callback's result. Use
	// one MVCC snapshot instead of blocking writes to every app in a project.
	// Real writes still serialize on the project and recheck the entire plan.
	var opts *sql.TxOptions
	if !write {
		opts = &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	}
	tx, err := r.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	lock := NoLock
	if write {
		lock = LockForUpdate
	}
	in, err := read(ctx, tx, projectID, hostname, lock)
	if err != nil {
		return err
	}
	next, err := edit(in)
	if err != nil || next == nil || !write {
		return err
	}
	table := stampProjectHostRouteTable(in, *next)
	domains, err := marshalJSON(table.Domains)
	if err != nil {
		return err
	}
	entrypoints, err := marshalJSON(table.Entrypoints)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_project_route_tables (project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at)
VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT (project_id) DO UPDATE SET domains_json = EXCLUDED.domains_json, entrypoints_json = EXCLUDED.entrypoints_json, updated_at = EXCLUDED.updated_at
`, table.ProjectID, table.TenantID, domains, entrypoints, table.CreatedAt, table.UpdatedAt); err != nil {
		return fmt.Errorf("save scoped project routes: %w", err)
	}
	return tx.Commit()
}
