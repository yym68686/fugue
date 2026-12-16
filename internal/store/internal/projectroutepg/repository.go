package projectroutepg

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/projectrouting"
	"fugue/internal/store/contract"
)

// Repository owns stored project route tables and their write transactions.
type Repository struct {
	db       *sql.DB
	mapError func(error) error
}

func New(db *sql.DB, mapError func(error) error) Repository {
	return Repository{db: db, mapError: mapError}
}

func (r Repository) Get(projectID string) (model.ProjectRouteTable, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	table, err := scanProjectRouteTable(r.db.QueryRowContext(ctx, `
SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at
FROM fugue_project_route_tables
WHERE project_id = $1
`, projectID))
	if err != nil {
		return model.ProjectRouteTable{}, r.mapError(err)
	}
	return table, nil
}

func (r Repository) List(tenantID string, platformAdmin bool) ([]model.ProjectRouteTable, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at
FROM fugue_project_route_tables
`
	args := make([]any, 0, 1)
	if !platformAdmin || strings.TrimSpace(tenantID) != "" {
		query += `WHERE tenant_id = $1
`
		args = append(args, strings.TrimSpace(tenantID))
	}
	query += `ORDER BY created_at ASC`

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list project route tables: %w", err)
	}
	return readTables(rows)
}

// ListTx supplies the route declarations within a caller's business snapshot.
func ListTx(ctx context.Context, tx *sql.Tx) ([]model.ProjectRouteTable, error) {
	rows, err := tx.QueryContext(ctx, `SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at FROM fugue_project_route_tables`)
	if err != nil {
		return nil, err
	}
	return readTables(rows)
}

func readTables(rows *sql.Rows) ([]model.ProjectRouteTable, error) {
	defer rows.Close()
	tables := make([]model.ProjectRouteTable, 0)
	for rows.Next() {
		table, err := scanProjectRouteTable(rows)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate project route tables: %w", err)
	}
	return tables, nil
}

func (r Repository) Put(projectID string, table model.ProjectRouteTable, lockProject func(context.Context, *sql.Tx, string) (model.Project, error), listApps func([]string) ([]model.App, error)) (model.ProjectRouteTable, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("begin put project route table transaction: %w", err)
	}
	defer tx.Rollback()

	project, err := lockProject(ctx, tx, projectID)
	if err != nil {
		return model.ProjectRouteTable{}, r.mapError(err)
	}
	if strings.TrimSpace(table.TenantID) != "" && strings.TrimSpace(table.TenantID) != project.TenantID {
		return model.ProjectRouteTable{}, contract.ErrInvalidInput
	}
	table.ProjectID = project.ID
	table.TenantID = project.TenantID
	table = model.NormalizeProjectRouteTable(table)

	apps, err := listApps([]string{project.ID})
	if err != nil {
		return model.ProjectRouteTable{}, err
	}
	bindings, err := projectrouting.CompileBindings(table, apps)
	if err != nil {
		return model.ProjectRouteTable{}, err
	}

	now := time.Now().UTC()
	existing, err := scanProjectRouteTable(tx.QueryRowContext(ctx, `
SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at
FROM fugue_project_route_tables
WHERE project_id = $1
`, project.ID))
	switch {
	case err == nil:
		table.CreatedAt = existing.CreatedAt
	case err == sql.ErrNoRows || r.mapError(err) == contract.ErrNotFound:
		table.CreatedAt = now
	default:
		return model.ProjectRouteTable{}, r.mapError(err)
	}
	table.UpdatedAt = now

	domainsJSON, err := marshalJSON(table.Domains)
	if err != nil {
		return model.ProjectRouteTable{}, err
	}
	entrypointsJSON, err := marshalJSON(table.Entrypoints)
	if err != nil {
		return model.ProjectRouteTable{}, err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_project_route_tables (project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (project_id) DO UPDATE
SET tenant_id = EXCLUDED.tenant_id,
	domains_json = EXCLUDED.domains_json,
	entrypoints_json = EXCLUDED.entrypoints_json,
	updated_at = EXCLUDED.updated_at
`, table.ProjectID, table.TenantID, domainsJSON, entrypointsJSON, table.CreatedAt, table.UpdatedAt); err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("put project route table %s: %w", project.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("commit put project route table transaction: %w", err)
	}
	table.Bindings = bindings
	return table, nil
}

func (r Repository) Delete(projectID string) (model.ProjectRouteTable, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("begin delete project route table transaction: %w", err)
	}
	defer tx.Rollback()
	table, err := scanProjectRouteTable(tx.QueryRowContext(ctx, `
SELECT project_id, tenant_id, domains_json, entrypoints_json, created_at, updated_at
FROM fugue_project_route_tables
WHERE project_id = $1
FOR UPDATE
`, projectID))
	if err != nil {
		return model.ProjectRouteTable{}, r.mapError(err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_project_route_tables WHERE project_id = $1`, projectID); err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("delete project route table %s: %w", projectID, err)
	}
	if err := tx.Commit(); err != nil {
		return model.ProjectRouteTable{}, fmt.Errorf("commit delete project route table transaction: %w", err)
	}
	return table, nil
}

func scanProjectRouteTable(scanner interface{ Scan(...any) error }) (model.ProjectRouteTable, error) {
	var table model.ProjectRouteTable
	var domainsRaw []byte
	var entrypointsRaw []byte
	if err := scanner.Scan(&table.ProjectID, &table.TenantID, &domainsRaw, &entrypointsRaw, &table.CreatedAt, &table.UpdatedAt); err != nil {
		return model.ProjectRouteTable{}, err
	}
	domains, err := decodeJSONValue[[]model.ProjectRouteDomain](domainsRaw)
	if err != nil {
		return model.ProjectRouteTable{}, err
	}
	entrypoints, err := decodeJSONValue[[]model.ProjectRouteEntrypoint](entrypointsRaw)
	if err != nil {
		return model.ProjectRouteTable{}, err
	}
	table.Domains = domains
	table.Entrypoints = entrypoints
	return model.NormalizeProjectRouteTable(table), nil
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

func TransferProjectTx(ctx context.Context, tx *sql.Tx, projectID, source, target string) error {
	_, err := tx.ExecContext(ctx, `UPDATE fugue_project_route_tables SET tenant_id=$3,updated_at=now() WHERE project_id=$1 AND tenant_id=$2`, projectID, source, target)
	return err
}
