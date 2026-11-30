package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/storagerecovery"
	"sort"
	"strings"
	"time"

	placement "fugue/internal/manageddbplacement"
	"fugue/internal/model"
	"fugue/internal/operationcancel"
	"fugue/internal/pgimage"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store/internal/machines"
)

// Deleted app tombstones are filtered before JSON decoding. The read path
// still applies isDeletedApp for legacy name-only tombstones and malformed
// historical rows; this predicate removes only the exact durable deleted
// phase, preserving all live and migration states.
const appVisiblePhasePredicate = "COALESCE(lower(btrim(status_json->>'phase')), '') <> 'deleted'"

type sqlScanner interface {
	Scan(dest ...any) error
}

func (s *Store) pgListTenants() ([]model.Tenant, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, name, slug, status, created_at, updated_at
FROM fugue_tenants
ORDER BY created_at ASC
`)
	if err != nil {
		return nil, fmt.Errorf("list tenants: %w", err)
	}
	defer rows.Close()

	tenants := make([]model.Tenant, 0)
	for rows.Next() {
		tenant, err := scanTenant(rows)
		if err != nil {
			return nil, err
		}
		tenants = append(tenants, tenant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tenants: %w", err)
	}
	return tenants, nil
}

func (s *Store) pgGetTenant(id string) (model.Tenant, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tenant, err := scanTenant(s.db.QueryRowContext(ctx, `
SELECT id, name, slug, status, created_at, updated_at
FROM fugue_tenants
WHERE id = $1
`, id))
	if err != nil {
		return model.Tenant{}, mapDBErr(err)
	}
	return tenant, nil
}

func (s *Store) pgCreateTenant(name string) (model.Tenant, error) {
	tenant := model.Tenant{
		ID:        model.NewID("tenant"),
		Name:      name,
		Slug:      model.Slugify(name),
		Status:    "active",
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Tenant{}, fmt.Errorf("begin create tenant transaction: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_tenants (id, name, slug, status, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6)
`, tenant.ID, tenant.Name, tenant.Slug, tenant.Status, tenant.CreatedAt, tenant.UpdatedAt); err != nil {
		return model.Tenant{}, mapDBErr(err)
	}
	if _, err := s.pgEnsureTenantBillingRecordTx(ctx, tx, tenant.ID, true, tenant.CreatedAt); err != nil {
		return model.Tenant{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Tenant{}, fmt.Errorf("commit create tenant transaction: %w", err)
	}
	return tenant, nil
}

func (s *Store) pgDeleteTenant(id string) (model.Tenant, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Tenant{}, fmt.Errorf("begin delete tenant transaction: %w", err)
	}
	defer tx.Rollback()

	tenant, err := scanTenant(tx.QueryRowContext(ctx, `
SELECT id, name, slug, status, created_at, updated_at
FROM fugue_tenants
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.Tenant{}, mapDBErr(err)
	}
	// Serialize with recovery creation on every affected application row.
	rows, err := tx.QueryContext(ctx, `SELECT id FROM fugue_apps WHERE tenant_id=$1 ORDER BY id FOR UPDATE`, id)
	if err != nil {
		return model.Tenant{}, err
	}
	for rows.Next() {
		var appID string
		if err := rows.Scan(&appID); err != nil {
			rows.Close()
			return model.Tenant{}, err
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return model.Tenant{}, err
	}
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_app_recoveries WHERE active AND record_json->>'tenant_id'=$1)`, id).Scan(&held); err != nil {
		return model.Tenant{}, err
	}
	if held {
		return model.Tenant{}, ErrConflict
	}

	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_audit_events
WHERE tenant_id = $1
`, id); err != nil {
		return model.Tenant{}, fmt.Errorf("delete tenant audit events: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_tenants
WHERE id = $1
`, id); err != nil {
		return model.Tenant{}, fmt.Errorf("delete tenant: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return model.Tenant{}, fmt.Errorf("commit delete tenant transaction: %w", err)
	}
	return tenant, nil
}

func (s *Store) pgListProjects(tenantID string) ([]model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE tenant_id = $1
ORDER BY created_at ASC
`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list projects: %w", err)
	}
	defer rows.Close()

	projects := make([]model.Project, 0)
	for rows.Next() {
		project, err := scanProject(rows)
		if err != nil {
			return nil, err
		}
		projects = append(projects, project)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate projects: %w", err)
	}
	return projects, nil
}

func (s *Store) pgListAllProjects() ([]model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
ORDER BY created_at ASC
`)
	if err != nil {
		return nil, fmt.Errorf("list projects: %w", err)
	}
	defer rows.Close()

	projects := make([]model.Project, 0)
	for rows.Next() {
		project, err := scanProject(rows)
		if err != nil {
			return nil, err
		}
		projects = append(projects, project)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate projects: %w", err)
	}
	return projects, nil
}

func (s *Store) pgGetProject(id string) (model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	project, err := scanProject(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
`, id))
	if err != nil {
		return model.Project{}, mapDBErr(err)
	}
	return project, nil
}

func (s *Store) pgCreateProject(tenantID, name, description, defaultRuntimeID string) (model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Project{}, fmt.Errorf("begin create project transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.Project{}, err
	}
	if !exists {
		return model.Project{}, ErrNotFound
	}
	defaultRuntimeID = strings.TrimSpace(defaultRuntimeID)
	if defaultRuntimeID != "" {
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, defaultRuntimeID, tenantID)
		if err != nil {
			return model.Project{}, err
		}
		if !visible {
			return model.Project{}, ErrNotFound
		}
		if err := pgValidateRuntimeReservedForProjectTx(ctx, tx, "", defaultRuntimeID); err != nil {
			return model.Project{}, err
		}
	}

	now := time.Now().UTC()
	project := model.Project{
		ID:               model.NewID("project"),
		TenantID:         tenantID,
		Name:             name,
		Slug:             model.Slugify(name),
		Description:      strings.TrimSpace(description),
		DefaultRuntimeID: defaultRuntimeID,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_projects (id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
`, project.ID, project.TenantID, project.Name, project.Slug, project.Description, nullIfEmpty(project.DefaultRuntimeID), project.CreatedAt, project.UpdatedAt); err != nil {
		return model.Project{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.Project{}, fmt.Errorf("commit create project transaction: %w", err)
	}
	return project, nil
}

func (s *Store) pgUpdateProjectFields(id string, update ProjectUpdate) (model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Project{}, fmt.Errorf("begin update project transaction: %w", err)
	}
	defer tx.Rollback()

	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.Project{}, mapDBErr(err)
	}
	deleteRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, project.ID)
	if err != nil {
		return model.Project{}, err
	}
	if deleteRequested {
		return model.Project{}, ErrConflict
	}

	changed := false
	if update.Name != nil {
		trimmedName := strings.TrimSpace(*update.Name)
		if trimmedName == "" {
			return model.Project{}, ErrInvalidInput
		}
		slug := model.Slugify(trimmedName)
		var exists bool
		if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_projects
	WHERE tenant_id = $1
	  AND lower(slug) = lower($2)
	  AND id <> $3
)
`, project.TenantID, slug, project.ID).Scan(&exists); err != nil {
			return model.Project{}, fmt.Errorf("check project slug conflict: %w", err)
		}
		if exists {
			return model.Project{}, ErrConflict
		}
		if project.Name != trimmedName || project.Slug != slug {
			project.Name = trimmedName
			project.Slug = slug
			changed = true
		}
	}

	if update.Description != nil {
		trimmedDescription := strings.TrimSpace(*update.Description)
		if project.Description != trimmedDescription {
			project.Description = trimmedDescription
			changed = true
		}
	}

	if update.DefaultRuntimeID != nil {
		runtimeID := strings.TrimSpace(*update.DefaultRuntimeID)
		if runtimeID != "" {
			visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, runtimeID, project.TenantID)
			if err != nil {
				return model.Project{}, err
			}
			if !visible {
				return model.Project{}, ErrNotFound
			}
			if err := pgValidateRuntimeReservedForProjectTx(ctx, tx, project.ID, runtimeID); err != nil {
				return model.Project{}, err
			}
		}
		if project.DefaultRuntimeID != runtimeID {
			project.DefaultRuntimeID = runtimeID
			changed = true
		}
	} else if update.ClearDefaultRuntimeID {
		if project.DefaultRuntimeID != "" {
			project.DefaultRuntimeID = ""
			changed = true
		}
	}

	if changed {
		project.UpdatedAt = time.Now().UTC()
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_projects
SET tenant_id = $2,
	name = $3,
	slug = $4,
	description = $5,
	default_runtime_id = $6,
	created_at = $7,
	updated_at = $8
WHERE id = $1
`, project.ID, project.TenantID, project.Name, project.Slug, project.Description, nullIfEmpty(project.DefaultRuntimeID), project.CreatedAt, project.UpdatedAt); err != nil {
			return model.Project{}, mapDBErr(err)
		}
	}

	if err := tx.Commit(); err != nil {
		return model.Project{}, fmt.Errorf("commit update project transaction: %w", err)
	}
	return project, nil
}

func (s *Store) pgMarkProjectDeleteRequested(id string) (model.Project, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Project{}, false, fmt.Errorf("begin request project delete transaction: %w", err)
	}
	defer tx.Rollback()

	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.Project{}, false, mapDBErr(err)
	}

	alreadyRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, project.ID)
	if err != nil {
		return model.Project{}, false, err
	}
	if !alreadyRequested {
		now := time.Now().UTC()
		project.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_projects
SET delete_requested_at = $2,
	updated_at = $2
WHERE id = $1
`, project.ID, now); err != nil {
			return model.Project{}, false, fmt.Errorf("mark project %s for delete: %w", project.ID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return model.Project{}, false, fmt.Errorf("commit request project delete transaction: %w", err)
	}
	return project, alreadyRequested, nil
}

func (s *Store) pgDeleteProject(id string) (model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Project{}, fmt.Errorf("begin delete project transaction: %w", err)
	}
	defer tx.Rollback()

	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.Project{}, mapDBErr(err)
	}

	if err := s.pgDeleteProjectTx(ctx, tx, project); err != nil {
		return model.Project{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Project{}, fmt.Errorf("commit delete project transaction: %w", err)
	}
	return project, nil
}

func (s *Store) pgEnsureDefaultProject(tenantID string) (model.Project, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Project{}, false, fmt.Errorf("begin ensure default project transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.Project{}, false, err
	}
	if !exists {
		return model.Project{}, false, ErrNotFound
	}

	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE tenant_id = $1
  AND slug = 'default'
`, tenantID))
	if err == nil {
		if err := tx.Commit(); err != nil {
			return model.Project{}, false, fmt.Errorf("commit ensure default project transaction: %w", err)
		}
		return project, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return model.Project{}, false, mapDBErr(err)
	}

	now := time.Now().UTC()
	project, err = scanProject(tx.QueryRowContext(ctx, `
INSERT INTO fugue_projects (id, tenant_id, name, slug, description, created_at, updated_at)
VALUES ($1, $2, 'default', 'default', 'default project', $3, $4)
RETURNING id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
`, model.NewID("project"), tenantID, now, now))
	if err != nil {
		return model.Project{}, false, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.Project{}, false, fmt.Errorf("commit ensure default project transaction: %w", err)
	}
	return project, true, nil
}

func (s *Store) pgListAPIKeys(tenantID string, platformAdmin bool) ([]model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()

	keys := make([]model.APIKey, 0)
	for rows.Next() {
		key, err := scanAPIKey(rows)
		if err != nil {
			return nil, err
		}
		keys = append(keys, redactAPIKey(key))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate api keys: %w", err)
	}
	return keys, nil
}

func (s *Store) pgGetAPIKey(id string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
`, id))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	return key, nil
}

func (s *Store) pgCreateAPIKey(tenantID, label string, scopes []string) (model.APIKey, string, error) {
	secret := model.NewSecret("fugue_pk")
	key := model.APIKey{
		ID:        model.NewID("apikey"),
		TenantID:  tenantID,
		Label:     label,
		Prefix:    model.SecretPrefix(secret),
		Hash:      model.HashSecret(secret),
		Status:    model.APIKeyStatusActive,
		Scopes:    model.NormalizeScopes(scopes),
		CreatedAt: time.Now().UTC(),
	}
	scopesJSON, err := marshalJSON(key.Scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, "", fmt.Errorf("begin create api key transaction: %w", err)
	}
	defer tx.Rollback()

	if tenantID != "" {
		exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
		if err != nil {
			return model.APIKey{}, "", err
		}
		if !exists {
			return model.APIKey{}, "", ErrNotFound
		}
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_api_keys (id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL)
`, key.ID, nullIfEmpty(key.TenantID), key.Label, key.Prefix, key.Hash, key.Status, scopesJSON, key.CreatedAt); err != nil {
		return model.APIKey{}, "", mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, "", fmt.Errorf("commit create api key transaction: %w", err)
	}

	return redactAPIKey(key), secret, nil
}

func (s *Store) pgUpdateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, fmt.Errorf("begin update api key transaction: %w", err)
	}
	defer tx.Rollback()

	current, err := scanAPIKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	updated, err := applyAPIKeyUpdates(current, label, scopes)
	if err != nil {
		return model.APIKey{}, err
	}
	scopesJSON, err := marshalJSON(updated.Scopes)
	if err != nil {
		return model.APIKey{}, err
	}

	key, err := scanAPIKey(tx.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET label = $2,
	scopes_json = $3
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, updated.Label, scopesJSON))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, fmt.Errorf("commit update api key transaction: %w", err)
	}
	return redactAPIKey(key), nil
}

func (s *Store) pgRotateAPIKey(id string, label *string, scopes *[]string) (model.APIKey, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.APIKey{}, "", fmt.Errorf("begin rotate api key transaction: %w", err)
	}
	defer tx.Rollback()

	current, err := scanAPIKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM fugue_api_keys
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.APIKey{}, "", mapDBErr(err)
	}
	updated, err := applyAPIKeyUpdates(current, label, scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}

	secret := model.NewSecret("fugue_pk")
	updated.Prefix = model.SecretPrefix(secret)
	updated.Hash = model.HashSecret(secret)

	scopesJSON, err := marshalJSON(updated.Scopes)
	if err != nil {
		return model.APIKey{}, "", err
	}
	key, err := scanAPIKey(tx.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET label = $2,
	prefix = $3,
	hash = $4,
	scopes_json = $5
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, updated.Label, updated.Prefix, updated.Hash, scopesJSON))
	if err != nil {
		return model.APIKey{}, "", mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.APIKey{}, "", fmt.Errorf("commit rotate api key transaction: %w", err)
	}
	return redactAPIKey(key), secret, nil
}

func (s *Store) pgDisableAPIKey(id string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET status = $2,
	disabled_at = COALESCE(disabled_at, $3)
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, model.APIKeyStatusDisabled, now))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	return redactAPIKey(key), nil
}

func (s *Store) pgEnableAPIKey(id string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
UPDATE fugue_api_keys
SET status = $2,
	disabled_at = NULL
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id, model.APIKeyStatusActive))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	return redactAPIKey(key), nil
}

func (s *Store) pgDeleteAPIKey(id string) (model.APIKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
DELETE FROM fugue_api_keys
WHERE id = $1
RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
`, id))
	if err != nil {
		return model.APIKey{}, mapDBErr(err)
	}
	return redactAPIKey(key), nil
}

func (s *Store) pgAuthenticateAPIKey(secret string) (model.Principal, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanAPIKey(s.db.QueryRowContext(ctx, `
WITH matched AS MATERIALIZED (
	SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
	FROM fugue_api_keys
	WHERE hash = $1
	  AND status = $2
	LIMIT 1
),
touched AS (
	UPDATE fugue_api_keys
	SET last_used_at = NOW()
	WHERE id IN (SELECT id FROM matched)
	  AND (
		last_used_at IS NULL
		OR last_used_at < NOW() - ($3::bigint * INTERVAL '1 millisecond')
	  )
	RETURNING id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
)
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM touched
UNION ALL
SELECT id, tenant_id, label, prefix, hash, status, scopes_json, created_at, last_used_at, disabled_at
FROM matched
WHERE NOT EXISTS (SELECT 1 FROM touched)
`, model.HashSecret(secret), model.APIKeyStatusActive, int64(time.Minute/time.Millisecond)))
	if err != nil {
		return model.Principal{}, mapDBErr(err)
	}

	scopes := make(map[string]struct{}, len(key.Scopes))
	for _, scope := range key.Scopes {
		scopes[scope] = struct{}{}
	}
	return model.Principal{
		ActorType: model.ActorTypeAPIKey,
		ActorID:   key.ID,
		TenantID:  key.TenantID,
		Scopes:    scopes,
	}, nil
}

func (s *Store) pgListEnrollmentTokens(tenantID string) ([]model.EnrollmentToken, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, expires_at, used_at, created_at, last_used_at
FROM fugue_enrollment_tokens
WHERE tenant_id = $1
ORDER BY created_at ASC
`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list enrollment tokens: %w", err)
	}
	defer rows.Close()

	tokens := make([]model.EnrollmentToken, 0)
	for rows.Next() {
		token, err := scanEnrollmentToken(rows)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, redactEnrollmentToken(token))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate enrollment tokens: %w", err)
	}
	return tokens, nil
}

func (s *Store) pgCreateEnrollmentToken(tenantID, label string, ttl time.Duration) (model.EnrollmentToken, string, error) {
	secret := model.NewSecret("fugue_enroll")
	token := model.EnrollmentToken{
		ID:        model.NewID("enroll"),
		TenantID:  tenantID,
		Label:     label,
		Prefix:    model.SecretPrefix(secret),
		Hash:      model.HashSecret(secret),
		ExpiresAt: time.Now().UTC().Add(ttl),
		CreatedAt: time.Now().UTC(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.EnrollmentToken{}, "", fmt.Errorf("begin create enrollment token transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.EnrollmentToken{}, "", err
	}
	if !exists {
		return model.EnrollmentToken{}, "", ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_enrollment_tokens (id, tenant_id, label, prefix, hash, expires_at, used_at, created_at, last_used_at)
VALUES ($1, $2, $3, $4, $5, $6, NULL, $7, NULL)
`, token.ID, token.TenantID, token.Label, token.Prefix, token.Hash, token.ExpiresAt, token.CreatedAt); err != nil {
		return model.EnrollmentToken{}, "", mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.EnrollmentToken{}, "", fmt.Errorf("commit create enrollment token transaction: %w", err)
	}
	return redactEnrollmentToken(token), secret, nil
}

func (s *Store) pgListNodeKeys(tenantID string, platformAdmin bool) ([]model.NodeKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list node keys: %w", err)
	}
	defer rows.Close()

	keys := make([]model.NodeKey, 0)
	for rows.Next() {
		key, err := scanNodeKey(rows)
		if err != nil {
			return nil, err
		}
		keys = append(keys, redactNodeKey(key))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node keys: %w", err)
	}
	return keys, nil
}

func (s *Store) pgGetNodeKey(id string) (model.NodeKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := scanNodeKey(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
WHERE id = $1
`, id))
	if err != nil {
		return model.NodeKey{}, mapDBErr(err)
	}
	return key, nil
}

func (s *Store) pgAuthenticateNodeKey(secret string) (model.NodeKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeKey{}, fmt.Errorf("begin authenticate node key transaction: %w", err)
	}
	defer tx.Rollback()

	key, err := scanNodeKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
WHERE hash = $1
AND (scope <> 'platform-node' OR COALESCE(tenant_id, '') = '')
AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_node_keys.tenant_id AND t.status='access-held')
FOR UPDATE
`, model.HashSecret(secret)))
	if err != nil {
		return model.NodeKey{}, mapDBErr(err)
	}
	if key.RevokedAt != nil || key.Status == model.NodeKeyStatusRevoked {
		return model.NodeKey{}, ErrConflict
	}

	now := time.Now().UTC()
	key.LastUsedAt = &now
	key.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_node_keys
SET last_used_at = $2, updated_at = $3
WHERE id = $1
`, key.ID, key.LastUsedAt, key.UpdatedAt); err != nil {
		return model.NodeKey{}, fmt.Errorf("update node key last_used_at: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return model.NodeKey{}, fmt.Errorf("commit authenticate node key transaction: %w", err)
	}
	return redactNodeKey(key), nil
}

func (s *Store) pgCreateScopedNodeKey(tenantID, label, scope string) (model.NodeKey, string, error) {
	label = defaultNodeKeyLabel(label)
	scope = model.NormalizeNodeKeyScope(scope)
	if scope == "" {
		return model.NodeKey{}, "", ErrInvalidInput
	}
	tenantID = strings.TrimSpace(tenantID)
	secret := model.NewSecret("fugue_nk")
	now := time.Now().UTC()
	key := model.NodeKey{
		ID:        model.NewID("nodekey"),
		TenantID:  tenantID,
		Label:     label,
		Prefix:    model.SecretPrefix(secret),
		Hash:      model.HashSecret(secret),
		Scope:     scope,
		Status:    model.NodeKeyStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeKey{}, "", fmt.Errorf("begin create node key transaction: %w", err)
	}
	defer tx.Rollback()

	if tenantID != "" {
		exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
		if err != nil {
			return model.NodeKey{}, "", err
		}
		if !exists {
			return model.NodeKey{}, "", ErrNotFound
		}
	} else if scope != model.NodeKeyScopePlatformNode {
		return model.NodeKey{}, "", ErrInvalidInput
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_node_keys (id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL, NULL)
`, key.ID, nullIfEmpty(key.TenantID), key.Label, key.Prefix, key.Hash, key.Scope, key.Status, key.CreatedAt, key.UpdatedAt); err != nil {
		return model.NodeKey{}, "", mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.NodeKey{}, "", fmt.Errorf("commit create node key transaction: %w", err)
	}
	return redactNodeKey(key), secret, nil
}

func (s *Store) pgRevokeNodeKey(id string) (model.NodeKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeKey{}, fmt.Errorf("begin revoke node key transaction: %w", err)
	}
	defer tx.Rollback()

	key, err := scanNodeKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
WHERE id = $1
FOR UPDATE
`, id))
	if err != nil {
		return model.NodeKey{}, mapDBErr(err)
	}

	if key.RevokedAt == nil {
		now := time.Now().UTC()
		key.Status = model.NodeKeyStatusRevoked
		key.RevokedAt = &now
		key.UpdatedAt = now
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_node_keys
SET status = $2, revoked_at = $3, updated_at = $4
WHERE id = $1
`, key.ID, key.Status, key.RevokedAt, key.UpdatedAt); err != nil {
			return model.NodeKey{}, fmt.Errorf("update node key revoke: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return model.NodeKey{}, fmt.Errorf("commit revoke node key transaction: %w", err)
	}
	return redactNodeKey(key), nil
}

func (s *Store) pgBootstrapNode(secret, runtimeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.NodeKey, model.Runtime, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, "", fmt.Errorf("begin bootstrap node transaction: %w", err)
	}
	defer tx.Rollback()

	key, err := scanNodeKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
WHERE hash = $1
AND (scope <> 'platform-node' OR COALESCE(tenant_id, '') = '')
AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_node_keys.tenant_id AND t.status='access-held')
FOR UPDATE
`, model.HashSecret(secret)))
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, "", mapDBErr(err)
	}
	if key.RevokedAt != nil || key.Status == model.NodeKeyStatusRevoked {
		return model.NodeKey{}, model.Runtime{}, "", ErrConflict
	}

	now := time.Now().UTC()
	key.LastUsedAt = &now
	key.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_node_keys
SET last_used_at = $2, updated_at = $3
WHERE id = $1
`, key.ID, key.LastUsedAt, key.UpdatedAt); err != nil {
		return model.NodeKey{}, model.Runtime{}, "", fmt.Errorf("update node key last_used_at: %w", err)
	}

	endpoint = strings.TrimSpace(endpoint)
	explicitFingerprint := strings.TrimSpace(machineFingerprint) != ""
	machineName = normalizedMachineName(machineName, runtimeName, endpoint)
	machineFingerprint = normalizedMachineFingerprint(machineFingerprint, machineName, runtimeName, endpoint)
	fingerprintHash := model.HashSecret(machineFingerprint)

	runtime, found, err := s.pgFindRuntimeByFingerprintTx(ctx, tx, key.TenantID, fingerprintHash, true)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, "", err
	}
	var matchingRuntimes []model.Runtime
	if explicitFingerprint {
		matchingRuntimes, err = s.pgListRuntimesByFingerprintTx(ctx, tx, fingerprintHash, true)
		if err != nil {
			return model.NodeKey{}, model.Runtime{}, "", err
		}
	}
	if !found && explicitFingerprint {
		runtime, found, err = s.pgFindRuntimeCandidateTx(ctx, tx, key.TenantID, key.ID, model.RuntimeTypeExternalOwned, machineName, runtimeName, endpoint)
		if err != nil {
			return model.NodeKey{}, model.Runtime{}, "", err
		}
	}
	transferByFingerprint := explicitFingerprint && len(matchingRuntimes) > 0 && (runtime.ID == "" || runtime.FingerprintHash != fingerprintHash || runtime.TenantID != key.TenantID)
	if explicitFingerprint {
		keepRuntimeID := ""
		if runtime.FingerprintHash == fingerprintHash && runtime.TenantID == key.TenantID {
			keepRuntimeID = runtime.ID
		}
		for _, conflict := range matchingRuntimes {
			if conflict.TenantID != key.TenantID {
				return model.NodeKey{}, model.Runtime{}, "", ErrConflict
			}
			if conflict.ID == keepRuntimeID {
				continue
			}
			if err := s.pgDetachRuntimeOwnershipTx(ctx, tx, &conflict, now); err != nil {
				return model.NodeKey{}, model.Runtime{}, "", err
			}
		}
	}

	runtimeSecret := model.NewSecret("fugue_rt")

	if found {
		if transferByFingerprint {
			if err := s.pgDeleteRuntimeAccessGrantsTx(ctx, tx, runtime.ID); err != nil {
				return model.NodeKey{}, model.Runtime{}, "", err
			}
			runtime.AccessMode = model.RuntimeAccessModePrivate
		}
		runtime.Type = model.RuntimeTypeExternalOwned
		runtime.Status = model.RuntimeStatusActive
		runtime.TenantID = key.TenantID
		runtime.Endpoint = endpoint
		runtime.Labels = cloneMap(labels)
		runtime.NodeKeyID = key.ID
		runtime.AgentKeyPrefix = model.SecretPrefix(runtimeSecret)
		runtime.AgentKeyHash = model.HashSecret(runtimeSecret)
		runtime.LastSeenAt = &now
		runtime.LastHeartbeatAt = &now
		runtime.UpdatedAt = now
		applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeExternalOwned, endpoint, labels, key.ID, now)
		if err := s.pgUpdateRuntimeTx(ctx, tx, runtime); err != nil {
			return model.NodeKey{}, model.Runtime{}, "", err
		}
		if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
			return model.NodeKey{}, model.Runtime{}, "", err
		}
		if err := tx.Commit(); err != nil {
			return model.NodeKey{}, model.Runtime{}, "", fmt.Errorf("commit bootstrap node transaction: %w", err)
		}
		return redactNodeKey(key), runtime, runtimeSecret, nil
	}

	name, err := s.pgNextAvailableRuntimeNameTx(ctx, tx, key.TenantID, runtimeName)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, "", err
	}
	runtime = model.Runtime{
		ID:              model.NewID("runtime"),
		TenantID:        key.TenantID,
		Name:            name,
		Type:            model.RuntimeTypeExternalOwned,
		AccessMode:      model.RuntimeAccessModePrivate,
		PoolMode:        model.RuntimePoolModeDedicated,
		Status:          model.RuntimeStatusActive,
		Endpoint:        endpoint,
		Labels:          cloneMap(labels),
		NodeKeyID:       key.ID,
		AgentKeyPrefix:  model.SecretPrefix(runtimeSecret),
		AgentKeyHash:    model.HashSecret(runtimeSecret),
		LastSeenAt:      &now,
		LastHeartbeatAt: &now,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeExternalOwned, endpoint, labels, key.ID, now)
	if err := s.pgInsertRuntimeTx(ctx, tx, runtime); err != nil {
		return model.NodeKey{}, model.Runtime{}, "", err
	}
	if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
		return model.NodeKey{}, model.Runtime{}, "", err
	}

	if err := tx.Commit(); err != nil {
		return model.NodeKey{}, model.Runtime{}, "", fmt.Errorf("commit bootstrap node transaction: %w", err)
	}
	return redactNodeKey(key), runtime, runtimeSecret, nil
}

func (s *Store) pgBootstrapClusterNode(secret, runtimeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.NodeKey, model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, fmt.Errorf("begin bootstrap cluster node transaction: %w", err)
	}
	defer tx.Rollback()

	key, err := scanNodeKey(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, scope, status, created_at, updated_at, last_used_at, revoked_at
FROM fugue_node_keys
WHERE hash = $1
AND (scope <> 'platform-node' OR COALESCE(tenant_id, '') = '')
AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_node_keys.tenant_id AND t.status='access-held')
FOR UPDATE
`, model.HashSecret(secret)))
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, mapDBErr(err)
	}
	if key.RevokedAt != nil || key.Status == model.NodeKeyStatusRevoked {
		return model.NodeKey{}, model.Runtime{}, ErrConflict
	}

	now := time.Now().UTC()
	key.LastUsedAt = &now
	key.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_node_keys
SET last_used_at = $2, updated_at = $3
WHERE id = $1
`, key.ID, key.LastUsedAt, key.UpdatedAt); err != nil {
		return model.NodeKey{}, model.Runtime{}, fmt.Errorf("update node key last_used_at: %w", err)
	}

	endpoint = strings.TrimSpace(endpoint)
	explicitFingerprint := strings.TrimSpace(machineFingerprint) != ""
	machineName = normalizedMachineName(machineName, runtimeName, endpoint)
	machineFingerprint = normalizedMachineFingerprint(machineFingerprint, machineName, runtimeName, endpoint)
	fingerprintHash := model.HashSecret(machineFingerprint)

	runtime, found, err := s.pgFindRuntimeByFingerprintTx(ctx, tx, key.TenantID, fingerprintHash, true)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, err
	}
	var matchingRuntimes []model.Runtime
	if explicitFingerprint {
		matchingRuntimes, err = s.pgListRuntimesByFingerprintTx(ctx, tx, fingerprintHash, true)
		if err != nil {
			return model.NodeKey{}, model.Runtime{}, err
		}
	}
	if !found && explicitFingerprint {
		runtime, found, err = s.pgFindRuntimeCandidateTx(ctx, tx, key.TenantID, key.ID, model.RuntimeTypeManagedOwned, machineName, runtimeName, endpoint)
		if err != nil {
			return model.NodeKey{}, model.Runtime{}, err
		}
	}
	transferByFingerprint := explicitFingerprint && len(matchingRuntimes) > 0 && (runtime.ID == "" || runtime.FingerprintHash != fingerprintHash || runtime.TenantID != key.TenantID)
	if explicitFingerprint {
		keepRuntimeID := ""
		if runtime.FingerprintHash == fingerprintHash && runtime.TenantID == key.TenantID {
			keepRuntimeID = runtime.ID
		}
		for _, conflict := range matchingRuntimes {
			if conflict.TenantID != key.TenantID {
				return model.NodeKey{}, model.Runtime{}, ErrConflict
			}
			if conflict.ID == keepRuntimeID {
				continue
			}
			if err := s.pgDetachRuntimeOwnershipTx(ctx, tx, &conflict, now); err != nil {
				return model.NodeKey{}, model.Runtime{}, err
			}
		}
	}

	if found {
		if transferByFingerprint {
			if err := s.pgDeleteRuntimeAccessGrantsTx(ctx, tx, runtime.ID); err != nil {
				return model.NodeKey{}, model.Runtime{}, err
			}
			runtime.AccessMode = model.RuntimeAccessModePrivate
		}
		if runtimeName != "" {
			runtime.Name = runtimeName
		}
		runtime.Type = model.RuntimeTypeManagedOwned
		runtime.Status = model.RuntimeStatusActive
		runtime.TenantID = key.TenantID
		runtime.Endpoint = endpoint
		runtime.Labels = cloneMap(labels)
		runtime.NodeKeyID = key.ID
		runtime.AgentKeyPrefix = ""
		runtime.AgentKeyHash = ""
		runtime.LastSeenAt = &now
		runtime.LastHeartbeatAt = &now
		runtime.UpdatedAt = now
		applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeManagedOwned, endpoint, labels, key.ID, now)
		if err := s.pgUpdateRuntimeTx(ctx, tx, runtime); err != nil {
			return model.NodeKey{}, model.Runtime{}, err
		}
		if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
			return model.NodeKey{}, model.Runtime{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.NodeKey{}, model.Runtime{}, fmt.Errorf("commit bootstrap cluster node transaction: %w", err)
		}
		return redactNodeKey(key), runtime, nil
	}

	name, err := s.pgNextAvailableRuntimeNameTx(ctx, tx, key.TenantID, runtimeName)
	if err != nil {
		return model.NodeKey{}, model.Runtime{}, err
	}
	runtime = model.Runtime{
		ID:              model.NewID("runtime"),
		TenantID:        key.TenantID,
		Name:            name,
		Type:            model.RuntimeTypeManagedOwned,
		AccessMode:      model.RuntimeAccessModePrivate,
		PoolMode:        model.RuntimePoolModeDedicated,
		Status:          model.RuntimeStatusActive,
		Endpoint:        endpoint,
		Labels:          cloneMap(labels),
		NodeKeyID:       key.ID,
		LastSeenAt:      &now,
		LastHeartbeatAt: &now,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeManagedOwned, endpoint, labels, key.ID, now)
	if err := s.pgInsertRuntimeTx(ctx, tx, runtime); err != nil {
		return model.NodeKey{}, model.Runtime{}, err
	}
	if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
		return model.NodeKey{}, model.Runtime{}, err
	}

	if err := tx.Commit(); err != nil {
		return model.NodeKey{}, model.Runtime{}, fmt.Errorf("commit bootstrap cluster node transaction: %w", err)
	}
	return redactNodeKey(key), runtime, nil
}

func (s *Store) pgCreateRuntime(tenantID, name, runtimeType, endpoint string, labels map[string]string) (model.Runtime, string, error) {
	secret := model.NewSecret("fugue_rt")
	now := time.Now().UTC()
	runtime := model.Runtime{
		ID:             model.NewID("runtime"),
		TenantID:       tenantID,
		Name:           name,
		Type:           runtimeType,
		AccessMode:     normalizeRuntimeAccessMode(runtimeType, ""),
		PoolMode:       model.NormalizeRuntimePoolMode(runtimeType, ""),
		Status:         model.RuntimeStatusPending,
		Endpoint:       endpoint,
		Labels:         cloneMap(labels),
		AgentKeyPrefix: model.SecretPrefix(secret),
		AgentKeyHash:   model.HashSecret(secret),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if runtimeType == model.RuntimeTypeManagedShared || runtimeType == model.RuntimeTypeManagedOwned {
		runtime.Status = model.RuntimeStatusActive
	}
	backfillRuntimeMetadata(&runtime, model.Machine{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, "", fmt.Errorf("begin create runtime transaction: %w", err)
	}
	defer tx.Rollback()

	if tenantID != "" {
		exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
		if err != nil {
			return model.Runtime{}, "", err
		}
		if !exists {
			return model.Runtime{}, "", ErrNotFound
		}
	}
	if err := s.pgInsertRuntimeTx(ctx, tx, runtime); err != nil {
		return model.Runtime{}, "", err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, "", fmt.Errorf("commit create runtime transaction: %w", err)
	}
	return runtime, secret, nil
}

func (s *Store) pgConsumeEnrollmentToken(secret, runtimeName, endpoint string, labels map[string]string, machineName, machineFingerprint string) (model.Runtime, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, "", fmt.Errorf("begin consume enrollment token transaction: %w", err)
	}
	defer tx.Rollback()

	token, err := scanEnrollmentToken(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, label, prefix, hash, expires_at, used_at, created_at, last_used_at
FROM fugue_enrollment_tokens
WHERE hash = $1
AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_enrollment_tokens.tenant_id AND t.status='access-held')
FOR UPDATE
`, model.HashSecret(secret)))
	if err != nil {
		return model.Runtime{}, "", mapDBErr(err)
	}
	now := time.Now().UTC()
	if token.UsedAt != nil || token.ExpiresAt.Before(now) {
		return model.Runtime{}, "", ErrConflict
	}
	token.UsedAt = &now
	token.LastUsedAt = &now
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_enrollment_tokens
SET used_at = $2, last_used_at = $3
WHERE id = $1
`, token.ID, token.UsedAt, token.LastUsedAt); err != nil {
		return model.Runtime{}, "", fmt.Errorf("update enrollment token usage: %w", err)
	}

	endpoint = strings.TrimSpace(endpoint)
	explicitFingerprint := strings.TrimSpace(machineFingerprint) != ""
	machineName = normalizedMachineName(machineName, runtimeName, endpoint)
	machineFingerprint = normalizedMachineFingerprint(machineFingerprint, machineName, runtimeName, endpoint)
	fingerprintHash := model.HashSecret(machineFingerprint)

	runtime, found, err := s.pgFindRuntimeByFingerprintTx(ctx, tx, token.TenantID, fingerprintHash, true)
	if err != nil {
		return model.Runtime{}, "", err
	}
	if !found && explicitFingerprint {
		runtime, found, err = s.pgFindRuntimeCandidateTx(ctx, tx, token.TenantID, "", model.RuntimeTypeExternalOwned, machineName, runtimeName, endpoint)
		if err != nil {
			return model.Runtime{}, "", err
		}
	}

	runtimeSecret := model.NewSecret("fugue_rt")

	if found {
		runtime.Type = model.RuntimeTypeExternalOwned
		runtime.Status = model.RuntimeStatusActive
		runtime.Endpoint = endpoint
		runtime.Labels = cloneMap(labels)
		runtime.AgentKeyPrefix = model.SecretPrefix(runtimeSecret)
		runtime.AgentKeyHash = model.HashSecret(runtimeSecret)
		runtime.LastSeenAt = &now
		runtime.LastHeartbeatAt = &now
		runtime.UpdatedAt = now
		applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeExternalOwned, endpoint, labels, runtime.NodeKeyID, now)
		if err := s.pgUpdateRuntimeTx(ctx, tx, runtime); err != nil {
			return model.Runtime{}, "", err
		}
		if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
			return model.Runtime{}, "", err
		}
		if err := tx.Commit(); err != nil {
			return model.Runtime{}, "", fmt.Errorf("commit consume enrollment token transaction: %w", err)
		}
		return runtime, runtimeSecret, nil
	}

	name, err := s.pgNextAvailableRuntimeNameTx(ctx, tx, token.TenantID, runtimeName)
	if err != nil {
		return model.Runtime{}, "", err
	}
	runtime = model.Runtime{
		ID:              model.NewID("runtime"),
		TenantID:        token.TenantID,
		Name:            name,
		Type:            model.RuntimeTypeExternalOwned,
		AccessMode:      model.RuntimeAccessModePrivate,
		PoolMode:        model.RuntimePoolModeDedicated,
		Status:          model.RuntimeStatusActive,
		Endpoint:        endpoint,
		Labels:          cloneMap(labels),
		AgentKeyPrefix:  model.SecretPrefix(runtimeSecret),
		AgentKeyHash:    model.HashSecret(runtimeSecret),
		LastSeenAt:      &now,
		LastHeartbeatAt: &now,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	applyRuntimeIdentity(&runtime, machineName, machineFingerprint, model.RuntimeTypeExternalOwned, endpoint, labels, "", now)
	if err := s.pgInsertRuntimeTx(ctx, tx, runtime); err != nil {
		return model.Runtime{}, "", err
	}
	if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtime); err != nil {
		return model.Runtime{}, "", err
	}

	if err := tx.Commit(); err != nil {
		return model.Runtime{}, "", fmt.Errorf("commit consume enrollment token transaction: %w", err)
	}
	return runtime, runtimeSecret, nil
}

func (s *Store) pgAuthenticateRuntimeKey(secret string) (model.Runtime, model.Principal, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, model.Principal{}, fmt.Errorf("begin authenticate runtime transaction: %w", err)
	}
	defer tx.Rollback()

	runtime, err := scanRuntime(tx.QueryRowContext(ctx, `
UPDATE fugue_runtimes
SET last_seen_at = NOW(),
	last_heartbeat_at = NOW(),
	status = $2,
	updated_at = NOW()
WHERE agent_key_hash = $1
RETURNING id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
`, model.HashSecret(secret), model.RuntimeStatusActive))
	if err != nil {
		return model.Runtime{}, model.Principal{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, model.Principal{}, fmt.Errorf("commit authenticate runtime transaction: %w", err)
	}
	return runtime, model.Principal{
		ActorType: model.ActorTypeRuntime,
		ActorID:   runtime.ID,
		TenantID:  runtime.TenantID,
		Scopes: map[string]struct{}{
			"runtime.agent": {},
		},
	}, nil
}

func (s *Store) pgUpdateRuntimeHeartbeat(runtimeID, endpoint string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin update heartbeat transaction: %w", err)
	}
	defer tx.Rollback()

	runtime, err := scanRuntime(tx.QueryRowContext(ctx, `
UPDATE fugue_runtimes
SET last_heartbeat_at = NOW(),
	last_seen_at = NOW(),
	status = $2,
	updated_at = NOW(),
	endpoint = CASE WHEN $3 <> '' THEN $3 ELSE endpoint END
WHERE id = $1
RETURNING id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
`, runtimeID, model.RuntimeStatusActive, endpoint))
	if err != nil {
		return model.Runtime{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit update heartbeat transaction: %w", err)
	}
	return runtime, nil
}

func (s *Store) pgUpdateRuntimeHeartbeatWithLabels(runtimeID, endpoint string, labels map[string]string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin update heartbeat labels transaction: %w", err)
	}
	defer tx.Rollback()

	runtime, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	now := time.Now().UTC()
	runtime.LastHeartbeatAt = &now
	runtime.LastSeenAt = &now
	runtime.UpdatedAt = now
	runtime.Status = model.RuntimeStatusActive
	if strings.TrimSpace(endpoint) != "" {
		runtime.Endpoint = strings.TrimSpace(endpoint)
	}
	runtime.Labels = mergeRuntimeHeartbeatLabels(runtime.Labels, labels)
	if err := s.pgUpdateRuntimeTx(ctx, tx, runtime); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit update heartbeat labels transaction: %w", err)
	}
	return runtime, nil
}

func (s *Store) pgMarkRuntimeOfflineStale(after time.Duration) (int, error) {
	if after <= 0 {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin mark stale runtimes transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
SELECT id
FROM fugue_runtimes
WHERE type <> $1
  AND type <> $4
  AND status <> $2
  AND (last_heartbeat_at IS NULL OR last_heartbeat_at < $3)
FOR UPDATE
`, model.RuntimeTypeManagedShared, model.RuntimeStatusOffline, time.Now().UTC().Add(-after), model.RuntimeTypeManagedOwned)
	if err != nil {
		return 0, fmt.Errorf("query stale runtimes: %w", err)
	}
	defer rows.Close()

	runtimeIDs := make([]string, 0)
	for rows.Next() {
		var runtimeID string
		if err := rows.Scan(&runtimeID); err != nil {
			return 0, fmt.Errorf("scan stale runtime id: %w", err)
		}
		runtimeIDs = append(runtimeIDs, runtimeID)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate stale runtimes: %w", err)
	}
	for _, runtimeID := range runtimeIDs {
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET status = $2, updated_at = NOW()
WHERE id = $1
`, runtimeID, model.RuntimeStatusOffline); err != nil {
			return 0, fmt.Errorf("mark runtime %s offline stale: %w", runtimeID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit mark stale runtimes transaction: %w", err)
	}
	return len(runtimeIDs), nil
}

func (s *Store) pgListNodes(tenantID string, platformAdmin bool) ([]model.Runtime, error) {
	return s.pgListRuntimesByFilter(tenantID, platformAdmin, true)
}

func (s *Store) pgListRuntimes(tenantID string, platformAdmin bool) ([]model.Runtime, error) {
	return s.pgListRuntimesByFilter(tenantID, platformAdmin, false)
}

func (s *Store) pgListRuntimesByNodeKey(nodeKeyID, tenantID string, platformAdmin bool) ([]model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE node_key_id = $1
`
	args := []any{nodeKeyID}
	if !platformAdmin {
		query += ` AND tenant_id = $2`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runtimes by node key: %w", err)
	}
	defer rows.Close()

	runtimes := make([]model.Runtime, 0)
	for rows.Next() {
		runtime, err := scanRuntime(rows)
		if err != nil {
			return nil, err
		}
		runtimes = append(runtimes, runtime)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runtimes by node key: %w", err)
	}
	return runtimes, nil
}

func (s *Store) pgListRuntimesByFilter(tenantID string, platformAdmin bool, nodesOnly bool) ([]model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes AS r
`
	args := make([]any, 0, 3)
	clauses := make([]string, 0, 2)
	if nodesOnly {
		clauses = append(clauses, fmt.Sprintf("type IN ($%d, $%d)", len(args)+1, len(args)+2))
		args = append(args, model.RuntimeTypeExternalOwned, model.RuntimeTypeManagedOwned)
	}
	if !platformAdmin {
		tenantArg := len(args) + 1
		sharedTypeArg := tenantArg + 1
		platformSharedArg := sharedTypeArg + 1
		publicArg := platformSharedArg + 1
		clauses = append(clauses, fmt.Sprintf("(r.tenant_id = $%d OR r.type = $%d OR (r.type = 'managed-owned' AND r.pool_mode = 'internal-shared') OR r.access_mode IN ($%d, $%d) OR EXISTS (SELECT 1 FROM fugue_runtime_access_grants AS g WHERE g.runtime_id = r.id AND g.tenant_id = $%d))", tenantArg, sharedTypeArg, platformSharedArg, publicArg, tenantArg))
		args = append(args, tenantID, model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared, model.RuntimeAccessModePublic)
	}
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, " AND ")
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runtimes: %w", err)
	}
	defer rows.Close()

	runtimes := make([]model.Runtime, 0)
	for rows.Next() {
		runtime, err := scanRuntime(rows)
		if err != nil {
			return nil, err
		}
		runtimes = append(runtimes, runtime)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runtimes: %w", err)
	}
	return runtimes, nil
}

func (s *Store) pgGetRuntime(id string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runtime, err := scanRuntime(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE id = $1
`, id))
	if err != nil {
		return model.Runtime{}, mapDBErr(err)
	}
	return runtime, nil
}

func (s *Store) pgDetachRuntimeOwnership(runtimeID string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin detach runtime ownership transaction: %w", err)
	}
	defer tx.Rollback()

	runtime, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	if err := s.pgDetachRuntimeOwnershipTx(ctx, tx, &runtime, time.Now().UTC()); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit detach runtime ownership transaction: %w", err)
	}
	return runtime, nil
}

func (s *Store) pgDeleteRuntime(runtimeID string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin delete runtime transaction: %w", err)
	}
	defer tx.Rollback()

	runtime, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	if err := validateRuntimeDeletion(runtime); err != nil {
		return model.Runtime{}, err
	}

	referenced, err := s.pgRuntimeHasDeleteBlockersTx(ctx, tx, runtimeID)
	if err != nil {
		return model.Runtime{}, err
	}
	if referenced {
		return model.Runtime{}, fmt.Errorf("%w: runtime still has apps, services, or active operations", ErrConflict)
	}

	if err := s.pgDeleteRuntimeAccessGrantsTx(ctx, tx, runtime.ID); err != nil {
		return model.Runtime{}, err
	}
	if err := s.pgDeleteRuntimeTx(ctx, tx, runtime.ID); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit delete runtime transaction: %w", err)
	}
	return runtime, nil
}

func (s *Store) pgGetRuntimeTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.Runtime, error) {
	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	runtime, err := scanRuntime(tx.QueryRowContext(ctx, query, id))
	if err != nil {
		return model.Runtime{}, mapDBErr(err)
	}
	return runtime, nil
}

func (s *Store) pgFindRuntimeByFingerprintTx(ctx context.Context, tx *sql.Tx, tenantID, fingerprintHash string, forUpdate bool) (model.Runtime, bool, error) {
	if strings.TrimSpace(fingerprintHash) == "" {
		return model.Runtime{}, false, nil
	}
	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE tenant_id = $1
  AND fingerprint_hash = $2
ORDER BY updated_at DESC, created_at DESC
LIMIT 1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	runtime, err := scanRuntime(tx.QueryRowContext(ctx, query, tenantID, fingerprintHash))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Runtime{}, false, nil
		}
		return model.Runtime{}, false, err
	}
	return runtime, true, nil
}

func (s *Store) pgListRuntimesByFingerprintTx(ctx context.Context, tx *sql.Tx, fingerprintHash string, forUpdate bool) ([]model.Runtime, error) {
	if strings.TrimSpace(fingerprintHash) == "" {
		return nil, nil
	}
	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE fingerprint_hash = $1
ORDER BY updated_at DESC, created_at DESC
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	rows, err := tx.QueryContext(ctx, query, fingerprintHash)
	if err != nil {
		return nil, fmt.Errorf("query runtimes by fingerprint: %w", err)
	}
	defer rows.Close()

	runtimes := make([]model.Runtime, 0)
	for rows.Next() {
		runtime, err := scanRuntime(rows)
		if err != nil {
			return nil, err
		}
		runtimes = append(runtimes, runtime)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runtimes by fingerprint: %w", err)
	}
	return runtimes, nil
}

func (s *Store) pgDeleteRuntimeAccessGrantsTx(ctx context.Context, tx *sql.Tx, runtimeID string) error {
	if strings.TrimSpace(runtimeID) == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtime_access_grants
WHERE runtime_id = $1
`, runtimeID); err != nil {
		return fmt.Errorf("delete runtime access grants for %s: %w", runtimeID, err)
	}
	return nil
}

func (s *Store) pgDetachRuntimeOwnershipTx(ctx context.Context, tx *sql.Tx, runtime *model.Runtime, now time.Time) error {
	if runtime == nil {
		return nil
	}
	if err := s.pgDeleteRuntimeAccessGrantsTx(ctx, tx, runtime.ID); err != nil {
		return err
	}
	if err := machines.DetachRuntime(ctx, tx, runtime.ID, now); err != nil {
		return err
	}
	runtime.AccessMode = model.RuntimeAccessModePrivate
	runtime.PublicOffer = nil
	runtime.PoolMode = model.RuntimePoolModeDedicated
	runtime.Status = model.RuntimeStatusOffline
	runtime.NodeKeyID = ""
	runtime.ClusterNodeName = ""
	runtime.FingerprintPrefix = ""
	runtime.FingerprintHash = ""
	runtime.AgentKeyPrefix = ""
	runtime.AgentKeyHash = ""
	runtime.UpdatedAt = now
	return s.pgUpdateRuntimeTx(ctx, tx, *runtime)
}

func (s *Store) pgFindRuntimeCandidateTx(ctx context.Context, tx *sql.Tx, tenantID, nodeKeyID, runtimeType, machineName, runtimeName, endpoint string) (model.Runtime, bool, error) {
	query := `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE tenant_id = $1
  AND type = $2
`
	args := []any{tenantID, runtimeType}
	if strings.TrimSpace(nodeKeyID) != "" {
		query += ` AND node_key_id = $3`
		args = append(args, nodeKeyID)
	}
	query += ` ORDER BY updated_at DESC, created_at DESC FOR UPDATE`

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return model.Runtime{}, false, fmt.Errorf("query runtime candidates: %w", err)
	}
	defer rows.Close()

	bestScore := 0
	var best model.Runtime
	for rows.Next() {
		runtime, err := scanRuntime(rows)
		if err != nil {
			return model.Runtime{}, false, err
		}
		score := 0
		if endpoint != "" && strings.EqualFold(strings.TrimSpace(runtime.Endpoint), strings.TrimSpace(endpoint)) {
			score++
		}
		if runtimeName != "" && strings.EqualFold(runtime.Name, strings.TrimSpace(runtimeName)) {
			score += 4
		}
		if runtimeName != "" && strings.EqualFold(runtime.ClusterNodeName, strings.TrimSpace(runtimeName)) {
			score += 4
		}
		if machineName != "" && strings.EqualFold(runtime.MachineName, strings.TrimSpace(machineName)) {
			score += 2
		}
		if score > bestScore {
			bestScore = score
			best = runtime
		}
	}
	if err := rows.Err(); err != nil {
		return model.Runtime{}, false, fmt.Errorf("iterate runtime candidates: %w", err)
	}
	if bestScore == 0 {
		return model.Runtime{}, false, nil
	}
	return best, true, nil
}

func (s *Store) pgInsertRuntimeTx(ctx context.Context, tx *sql.Tx, runtime model.Runtime) error {
	labelsJSON, err := marshalNullableJSON(runtime.Labels)
	if err != nil {
		return err
	}
	publicOfferJSON, err := marshalNullableJSON(runtime.PublicOffer)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_runtimes (id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
`, runtime.ID, nullIfEmpty(runtime.TenantID), runtime.Name, runtime.MachineName, runtime.Type, normalizeRuntimeAccessMode(runtime.Type, runtime.AccessMode), publicOfferJSON, model.NormalizeRuntimePoolMode(runtime.Type, runtime.PoolMode), runtime.ConnectionMode, runtime.Status, runtime.Endpoint, labelsJSON, nullIfEmpty(runtime.NodeKeyID), runtime.ClusterNodeName, runtime.FingerprintPrefix, runtime.FingerprintHash, runtime.AgentKeyPrefix, runtime.AgentKeyHash, runtime.LastSeenAt, runtime.LastHeartbeatAt, runtime.CreatedAt, runtime.UpdatedAt); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func (s *Store) pgUpdateRuntimeTx(ctx context.Context, tx *sql.Tx, runtime model.Runtime) error {
	labelsJSON, err := marshalNullableJSON(runtime.Labels)
	if err != nil {
		return err
	}
	publicOfferJSON, err := marshalNullableJSON(runtime.PublicOffer)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET name = $2,
	machine_name = $3,
	type = $4,
	access_mode = $5,
	public_offer_json = $6,
	pool_mode = $7,
	connection_mode = $8,
	status = $9,
	endpoint = $10,
	labels_json = $11,
	node_key_id = $12,
	cluster_node_name = $13,
	fingerprint_prefix = $14,
	fingerprint_hash = $15,
	agent_key_prefix = $16,
	agent_key_hash = $17,
	last_seen_at = $18,
	last_heartbeat_at = $19,
	updated_at = $20
WHERE id = $1
`, runtime.ID, runtime.Name, runtime.MachineName, runtime.Type, normalizeRuntimeAccessMode(runtime.Type, runtime.AccessMode), publicOfferJSON, model.NormalizeRuntimePoolMode(runtime.Type, runtime.PoolMode), runtime.ConnectionMode, runtime.Status, runtime.Endpoint, labelsJSON, nullIfEmpty(runtime.NodeKeyID), runtime.ClusterNodeName, runtime.FingerprintPrefix, runtime.FingerprintHash, runtime.AgentKeyPrefix, runtime.AgentKeyHash, runtime.LastSeenAt, runtime.LastHeartbeatAt, runtime.UpdatedAt); err != nil {
		return fmt.Errorf("update runtime %s: %w", runtime.ID, err)
	}
	return nil
}

func (s *Store) pgEnsureManagedSharedLocationLabels(labels map[string]string) (model.Runtime, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, false, fmt.Errorf("begin ensure managed shared location transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := scanRuntime(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE id = $1
FOR UPDATE
`, "runtime_managed_shared"))
	if err != nil {
		return model.Runtime{}, false, mapDBErr(err)
	}
	if len(labels) == 0 {
		return runtimeObj, false, nil
	}

	runtimeLabels := cloneMap(runtimeObj.Labels)
	if runtimeLabels == nil {
		runtimeLabels = map[string]string{}
	}
	placementLocked := len(runtimepkg.PlacementNodeSelector(runtimeObj)) > 0
	changed := false
	for key, value := range labels {
		// Explicit edge identity is orthogonal to placement metadata and
		// must remain writable even when a location selector is already set.
		if key != runtimepkg.EdgeGroupIDLabelKey && placementLocked {
			continue
		}
		if runtimeLabels[key] == value {
			continue
		}
		runtimeLabels[key] = value
		changed = true
	}
	if !changed {
		return runtimeObj, false, nil
	}
	runtimeObj.Labels = runtimeLabels
	runtimeObj.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateRuntimeTx(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, false, fmt.Errorf("commit ensure managed shared location transaction: %w", err)
	}
	return runtimeObj, true, nil
}

func (s *Store) pgListApps(tenantID string, platformAdmin bool) ([]model.App, error) {
	return s.pgListAppsView(tenantID, platformAdmin, true, false)
}

func (s *Store) pgListAppsMetadata(tenantID string, platformAdmin bool) ([]model.App, error) {
	return s.pgListAppsView(tenantID, platformAdmin, false, false)
}

func (s *Store) pgListDeletedAppsMetadata(tenantID string, platformAdmin bool) ([]model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1 AND `
		args = append(args, tenantID)
	} else {
		query += ` WHERE `
	}
	query += `(lower(trim(COALESCE(status_json->>'phase', ''))) = 'deleted' OR lower(name) LIKE '%-deleted' OR lower(name) LIKE '%-deleted-%')`
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list deleted apps: %w", err)
	}
	defer rows.Close()

	apps := make([]model.App, 0)
	for rows.Next() {
		app, err := scanApp(rows)
		if err != nil {
			return nil, err
		}
		normalizeAppStatusForRead(&app)
		if !isDeletedApp(app) {
			continue
		}
		app.Bindings = nil
		app.BackingServices = nil
		apps = append(apps, app)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate deleted apps: %w", err)
	}
	return apps, nil
}

func (s *Store) pgListAppsMetadataByIDs(appIDs []string) ([]model.App, error) {
	return s.pgListAppsViewByIDs("id", appIDs, false)
}

func (s *Store) pgListAppsMetadataByProjectIDs(projectIDs []string) ([]model.App, error) {
	return s.pgListAppsViewByIDs("project_id", projectIDs, false)
}

func (s *Store) pgListAppsByProjectIDs(projectIDs []string) ([]model.App, error) {
	return s.pgListAppsViewByIDs("project_id", projectIDs, true)
}

func (s *Store) pgListAppsView(tenantID string, platformAdmin bool, hydrateBackingServices, summary bool) ([]model.App, error) {
	return s.pgListAppsViewWithTiming(tenantID, platformAdmin, hydrateBackingServices, summary, nil)
}

func (s *Store) pgListAppsViewWithTiming(tenantID string, platformAdmin bool, hydrateBackingServices, summary bool, timing *AppListReadTiming) ([]model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps WHERE ` + appVisiblePhasePredicate
	if summary {
		query = `SELECT id, tenant_id, project_id, name, description, source_json, route_json,
CASE WHEN jsonb_typeof(spec_json)='object' THEN spec_json - ARRAY['env','generated_env','files','command','args','compose_runtime'] ELSE spec_json END,
status_json, created_at, updated_at FROM fugue_apps WHERE ` + appVisiblePhasePredicate
	}
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` AND tenant_id = $1`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	return s.pgReadAppRows(ctx, query, args, hydrateBackingServices, timing)
}

func (s *Store) pgReadAppRows(ctx context.Context, query string, args []any, hydrateBackingServices bool, timing *AppListReadTiming) ([]model.App, error) {
	var readTiming *SQLReadTiming
	if timing != nil {
		readTiming = &SQLReadTiming{}
	}
	reader, release, err := acquireSQLRead(ctx, s.db, readTiming)
	if timing != nil {
		timing.Acquire = readTiming.Acquire
	}
	if err != nil {
		return nil, err
	}
	defer release()
	queryStarted := time.Now()
	rows, err := reader.QueryContext(ctx, query, args...)
	if timing != nil {
		timing.Query = time.Since(queryStarted)
	}
	if err != nil {
		return nil, fmt.Errorf("list apps: %w", err)
	}
	defer rows.Close()

	apps := make([]model.App, 0)
	for {
		rowStarted := time.Now()
		next := rows.Next()
		if timing != nil {
			timing.Rows += time.Since(rowStarted)
		}
		if !next {
			break
		}
		decodeStarted := time.Now()
		app, err := scanApp(rows)
		if err != nil {
			if timing != nil {
				timing.Decode += time.Since(decodeStarted)
			}
			return nil, err
		}
		normalizeAppStatusForRead(&app)
		if !isDeletedApp(app) {
			apps = append(apps, app)
		}
		if timing != nil {
			timing.Decode += time.Since(decodeStarted)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate apps: %w", err)
	}
	_ = rows.Close()
	release()
	if hydrateBackingServices {
		servicesStarted := time.Now()
		err := s.pgHydrateAppsBackingServices(ctx, apps)
		if timing != nil {
			timing.Services = time.Since(servicesStarted)
		}
		if err != nil {
			return nil, err
		}
	}
	return apps, nil
}

func (s *Store) pgListAppsViewByIDs(column string, ids []string, hydrateBackingServices bool) ([]model.App, error) {
	ids = sortedTrimmedStringKeys(trimmedStringSet(ids))
	if len(ids) == 0 {
		return nil, nil
	}

	switch column {
	case "id", "project_id":
	default:
		return nil, fmt.Errorf("list apps: unsupported column %q", column)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := fmt.Sprintf(`
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE %s IN (%s)
ORDER BY created_at ASC
`, column, sqlPlaceholderList(1, len(ids)))

	args := make([]any, 0, len(ids))
	for _, id := range ids {
		args = append(args, id)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list apps: %w", err)
	}
	defer rows.Close()

	apps := make([]model.App, 0, len(ids))
	for rows.Next() {
		app, err := scanApp(rows)
		if err != nil {
			return nil, err
		}
		normalizeAppStatusForRead(&app)
		if isDeletedApp(app) {
			continue
		}
		apps = append(apps, app)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate apps: %w", err)
	}
	if hydrateBackingServices {
		if err := s.pgHydrateAppsBackingServices(ctx, apps); err != nil {
			return nil, err
		}
	}
	return apps, nil
}

func (s *Store) pgGetApp(id string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE id = $1
`, id))
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, err
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}
	return app, nil
}

func (s *Store) pgGetAppMetadata(id string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE id = $1
`, id))
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}
	return app, nil
}

func (s *Store) pgGetAppByHostname(hostname string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE lower(route_json->>'hostname') = lower($1)
ORDER BY CASE WHEN COALESCE(NULLIF(route_json->>'path_prefix', ''), '/') = '/' THEN 0 ELSE 1 END,
	length(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/')) ASC,
	updated_at DESC
LIMIT 1
`, hostname))
	if err != nil {
		if !errors.Is(mapDBErr(err), ErrNotFound) {
			return model.App{}, mapDBErr(err)
		}
		app, err = s.pgGetVerifiedAppByCustomDomainHostname(ctx, hostname)
		if err != nil {
			return model.App{}, err
		}
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgGetAppByRoutePrefix(hostname, pathPrefix string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pathPrefix = model.NormalizeAppRoutePathPrefix(pathPrefix)
	app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE lower(route_json->>'hostname') = lower($1)
  AND lower(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/')) = lower($2)
`, hostname, pathPrefix))
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgGetAppByRoute(hostname, requestPath string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	requestPath = model.NormalizeAppRoutePathPrefix(requestPath)
	app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE lower(route_json->>'hostname') = lower($1)
  AND (
    COALESCE(NULLIF(route_json->>'path_prefix', ''), '/') = '/'
    OR lower($2) = lower(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/'))
    OR lower($2) LIKE lower(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/')) || '/%'
  )
ORDER BY length(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/')) DESC,
	updated_at DESC
LIMIT 1
`, hostname, requestPath))
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgCreateApp(tenantID, projectID, name, description string, spec model.AppSpec, source *model.AppSource, route *model.AppRoute) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin create app transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.App{}, err
	}
	if !exists {
		return model.App{}, ErrNotFound
	}
	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1 AND tenant_id = $2
`, projectID, tenantID))
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	deleteRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, projectID)
	if err != nil {
		return model.App{}, err
	}
	if deleteRequested {
		return model.App{}, ErrConflict
	}
	if err := normalizeAppSpecResources(&spec); err != nil {
		return model.App{}, err
	}
	if err := applyGeneratedEnvSpec(&spec, nil); err != nil {
		return model.App{}, err
	}
	if err := validateAppNetworkMode(spec); err != nil {
		return model.App{}, err
	}
	if err := ensureManagedPostgresPassword(spec.Postgres); err != nil {
		return model.App{}, err
	}
	if err := validateManagedPostgresSpecForAppName(name, spec.Postgres); err != nil {
		return model.App{}, err
	}
	if err := lockDataReferencesTx(ctx, tx, tenantID, &spec); err != nil {
		return model.App{}, err
	}
	spec.RuntimeID = resolveProjectRuntimeID(project, spec.RuntimeID)
	visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, spec.RuntimeID, tenantID)
	if err != nil {
		return model.App{}, err
	}
	if !visible {
		return model.App{}, ErrNotFound
	}
	runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, spec.RuntimeID)
	if err != nil {
		return model.App{}, err
	}
	if err := validateWorkspaceSpecForRuntime(spec, runtimeType); err != nil {
		return model.App{}, err
	}
	if err := validateFailoverSpec(spec); err != nil {
		return model.App{}, err
	}
	if err := validateManagedPostgresRuntimeSpec(spec.RuntimeID, derefPostgresSpec(spec.Postgres)); err != nil {
		return model.App{}, err
	}
	if spec.Failover != nil {
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, spec.Failover.TargetRuntimeID, tenantID)
		if err != nil {
			return model.App{}, err
		}
		if !visible {
			return model.App{}, ErrNotFound
		}
		targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, spec.Failover.TargetRuntimeID)
		if err != nil {
			return model.App{}, err
		}
		if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
			return model.App{}, err
		}
	}
	for _, runtimeID := range appManagedPostgresReferencedRuntimeIDs(spec) {
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, runtimeID, tenantID)
		if err != nil {
			return model.App{}, err
		}
		if !visible {
			return model.App{}, ErrNotFound
		}
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, runtimeID)
		if err != nil {
			return model.App{}, err
		}
		if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
			return model.App{}, err
		}
	}
	if err := pgValidateAppSpecRuntimeReservationsTx(ctx, tx, projectID, spec); err != nil {
		return model.App{}, err
	}

	route = normalizeAppRouteForStore(route)
	now := time.Now().UTC()
	billing, billingState, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.App{}, err
	}
	allowPendingImport := source != nil && isQueuedImportSourceType(source.Type) && strings.TrimSpace(spec.Image) == ""
	phase := "created"
	if allowPendingImport {
		phase = "importing"
	}
	app := model.App{
		ID:          model.NewID("app"),
		TenantID:    tenantID,
		ProjectID:   projectID,
		Name:        name,
		Description: strings.TrimSpace(description),
		Route:       cloneAppRoute(route),
		Spec:        spec,
		Status: model.AppStatus{
			Phase:           phase,
			CurrentReplicas: 0,
			UpdatedAt:       now,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	model.SetAppSourceState(&app, source, source)
	if conflict, err := s.pgAppRouteConflictsWithVerifiedAppDomainTx(ctx, tx, app.Route, app.ID); err != nil {
		return model.App{}, err
	} else if conflict {
		return model.App{}, ErrConflict
	}
	var ownedService *model.BackingService
	var binding *model.ServiceBinding
	if app.Spec.Postgres != nil {
		service, appBinding := ownedManagedPostgresResources(app)
		service.Name = s.pgNextAvailableBackingServiceNameTx(ctx, tx, tenantID, projectID, service.Name)
		ownedService = &service
		binding = &appBinding
		app.Spec.Postgres = nil
	}
	if err := validateTenantManagedCapacityProjection(&billingState, billing, func(projection *storeProjection) {
		projection.Apps = append(projection.Apps, cloneAppForBilling(app))
		if ownedService != nil {
			projection.BackingServices = append(projection.BackingServices, cloneBackingService(*ownedService))
		}
		if binding != nil {
			projection.ServiceBindings = append(projection.ServiceBindings, cloneServiceBinding(*binding))
		}
	}); err != nil {
		return model.App{}, err
	}
	sourceJSON, err := marshalAppSourceState(app)
	if err != nil {
		return model.App{}, err
	}
	routeJSON, err := marshalNullableJSON(app.Route)
	if err != nil {
		return model.App{}, err
	}
	specJSON, err := marshalJSON(app.Spec)
	if err != nil {
		return model.App{}, err
	}
	statusJSON, err := marshalJSON(app.Status)
	if err != nil {
		return model.App{}, err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_apps (id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
`, app.ID, app.TenantID, app.ProjectID, app.Name, app.Description, sourceJSON, routeJSON, specJSON, statusJSON, app.CreatedAt, app.UpdatedAt); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if ownedService != nil {
		if err := s.pgInsertBackingServiceTx(ctx, tx, *ownedService); err != nil {
			return model.App{}, err
		}
		if err := s.pgInsertServiceBindingTx(ctx, tx, *binding); err != nil {
			return model.App{}, err
		}
		app.BackingServices = []model.BackingService{cloneBackingService(*ownedService)}
		app.Bindings = []model.ServiceBinding{cloneServiceBinding(*binding)}
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit create app transaction: %w", err)
	}
	return app, nil
}

func (s *Store) pgUpdateAppRoute(id string, route model.AppRoute) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin update app route transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if held, err := pgRecoveryHeld(ctx, tx, id); err != nil {
		return model.App{}, err
	} else if held {
		return model.App{}, ErrConflict
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}

	route = model.NormalizeAppRoute(route)
	if route.Hostname == "" {
		return model.App{}, ErrInvalidInput
	}
	if route.BaseDomain == "" && app.Route != nil {
		route.BaseDomain = strings.TrimSpace(strings.ToLower(app.Route.BaseDomain))
	}
	if route.PublicURL == "" {
		route.PublicURL = model.AppRoutePublicURL(route.Hostname, route.PathPrefix)
	}
	if route.ServicePort <= 0 {
		if app.Route != nil && app.Route.ServicePort > 0 {
			route.ServicePort = app.Route.ServicePort
		}
		if route.ServicePort <= 0 {
			route.ServicePort = model.AppPublicServicePort(app.Spec)
		}
	}
	if conflict, err := s.pgAppRouteConflictsWithVerifiedAppDomainTx(ctx, tx, &route, app.ID); err != nil {
		return model.App{}, err
	} else if conflict {
		return model.App{}, ErrConflict
	}

	app.Route = cloneAppRoute(&route)
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit update app route transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgAppRouteConflictsWithVerifiedAppDomainTx(ctx context.Context, tx *sql.Tx, route *model.AppRoute, exceptAppID string) (bool, error) {
	if tx == nil || !appRouteClaimsHostnameRoot(route) {
		return false, nil
	}
	exceptAppID = strings.TrimSpace(exceptAppID)
	var domainAppID string
	err := tx.QueryRowContext(ctx, `
SELECT app_id
FROM fugue_app_domains
WHERE lower(hostname) = lower($1)
  AND status = $2
LIMIT 1
`, normalizeAppDomainHostname(route.Hostname), model.AppDomainStatusVerified).Scan(&domainAppID)
	switch {
	case err == nil:
		return exceptAppID == "" || domainAppID != exceptAppID, nil
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	default:
		return false, fmt.Errorf("check app route domain conflict: %w", err)
	}
}

func (s *Store) pgUpdateAppImageMirrorLimit(id string, limit int) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin update app image mirror limit transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}

	app.Spec.ImageMirrorLimit = limit
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit update app image mirror limit transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgUpdateAppRightSizing(id string, rightSizing model.AppRightSizingSpec) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin update app right-sizing transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}

	app.Spec.RightSizing = cloneAppRightSizingSpec(&rightSizing)
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit update app right-sizing transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgUpdateAppOriginSource(id string, source model.AppSource) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin update app origin source transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}

	model.SetAppSourceState(&app, &source, model.AppBuildSource(app))
	now := time.Now().UTC()
	app.Status.SourceSync = nil
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit update app origin source transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgUpdateAppSourceSyncStatus(id string, sourceSync *model.AppSourceSyncStatus) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin update app source sync status transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}

	now := time.Now().UTC()
	app.Status.SourceSync = model.CloneAppSourceSyncStatus(sourceSync)
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit update app source sync status transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgSyncObservedManagedPostgresSpec(id string, desiredSpec model.AppSpec) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin sync observed managed postgres transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}
	activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, app.ID, "")
	if err != nil {
		return model.App{}, err
	}
	if activeDatabaseMutation {
		return model.App{}, ErrConflict
	}
	activeCPUResize, err := s.pgHasActiveAppRequestResizeTx(ctx, tx, app.ID)
	if err != nil {
		return model.App{}, err
	}
	if activeCPUResize {
		return model.App{}, ErrConflict
	}

	spec := cloneAppSpec(&desiredSpec)
	if spec == nil {
		return model.App{}, ErrInvalidInput
	}
	model.PreserveVerifiedAppCPURequest(spec, app.Spec)
	model.PreserveVerifiedAppMemoryRequest(spec, app.Spec)
	model.PreserveAppNodeLossPolicy(spec, app.Spec)
	if err := applyGeneratedEnvSpec(spec, &app.Spec); err != nil {
		return model.App{}, err
	}
	if err := validateManagedPostgresSuspensionTransition(spec.Postgres, ManagedPostgresSpecForOperation(app, "")); err != nil {
		return model.App{}, err
	}
	if spec.Replicas > 0 && appHasSuspendedManagedPostgres(app) {
		return model.App{}, ErrConflict
	}
	if err := s.pgApplyDesiredSpecBackingServicesTx(ctx, tx, &app, spec); err != nil {
		return model.App{}, err
	}
	app.Spec = *spec
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit sync observed managed postgres transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgSyncObservedManagedAppBaseline(id string, desiredSpec model.AppSpec, desiredSource *model.AppSource) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin sync observed managed app baseline transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if isDeletedApp(app) {
		return model.App{}, ErrNotFound
	}
	activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, app.ID, "")
	if err != nil {
		return model.App{}, err
	}
	if activeDatabaseMutation {
		return model.App{}, ErrConflict
	}
	activeCPUResize, err := s.pgHasActiveAppRequestResizeTx(ctx, tx, app.ID)
	if err != nil {
		return model.App{}, err
	}
	if activeCPUResize {
		return model.App{}, ErrConflict
	}

	spec := cloneAppSpec(&desiredSpec)
	if spec == nil {
		return model.App{}, ErrInvalidInput
	}
	model.PreserveVerifiedAppCPURequest(spec, app.Spec)
	model.PreserveVerifiedAppMemoryRequest(spec, app.Spec)
	model.PreserveAppNodeLossPolicy(spec, app.Spec)
	if err := applyGeneratedEnvSpec(spec, &app.Spec); err != nil {
		return model.App{}, err
	}
	if err := validateManagedPostgresSuspensionTransition(spec.Postgres, ManagedPostgresSpecForOperation(app, "")); err != nil {
		return model.App{}, err
	}
	if spec.Replicas > 0 && appHasSuspendedManagedPostgres(app) {
		return model.App{}, ErrConflict
	}
	if err := s.pgApplyDesiredSpecBackingServicesTx(ctx, tx, &app, spec); err != nil {
		return model.App{}, err
	}
	app.Spec = *spec
	buildSource := model.AppBuildSource(app)
	if desiredSource != nil {
		buildSource = cloneAppSource(desiredSource)
	}
	model.SetAppSourceState(&app, model.AppOriginSource(app), buildSource)
	app.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.App{}, mapDBErr(err)
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit sync observed managed app baseline transaction: %w", err)
	}
	normalizeAppStatusForRead(&app)
	if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgPurgeApp(id string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.App{}, fmt.Errorf("begin purge app transaction: %w", err)
	}
	defer tx.Rollback()

	app, err := s.pgGetAppTx(ctx, tx, id, true)
	if err != nil {
		return model.App{}, mapDBErr(err)
	}
	if held, err := pgRecoveryHeld(ctx, tx, id); err != nil {
		return model.App{}, err
	} else if held {
		return model.App{}, ErrConflict
	}
	normalizeAppStatusForRead(&app)
	if app.Status.CurrentReplicas > 0 || strings.TrimSpace(app.Status.CurrentRuntimeID) != "" {
		return model.App{}, ErrConflict
	}
	if !isDeletedApp(app) {
		phase := strings.TrimSpace(strings.ToLower(app.Status.Phase))
		if strings.TrimSpace(app.Spec.Image) != "" || (phase != "importing" && phase != "failed") {
			return model.App{}, ErrConflict
		}
	}

	if err := s.pgDeleteServiceBindingsByAppTx(ctx, tx, app.ID); err != nil {
		return model.App{}, err
	}
	if err := s.pgDeleteOwnedBackingServicesByAppTx(ctx, tx, app.ID); err != nil {
		return model.App{}, err
	}
	if err := s.pgDeleteAutomationPoliciesByAppTx(ctx, tx, app.ID); err != nil {
		return model.App{}, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_idempotency_keys WHERE app_id = $1`, app.ID); err != nil {
		return model.App{}, fmt.Errorf("delete app idempotency results: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_apps WHERE id = $1`, app.ID); err != nil {
		return model.App{}, fmt.Errorf("delete app %s: %w", app.ID, err)
	}
	if err := s.pgDeleteAppDomainsByAppTx(ctx, tx, app.ID); err != nil {
		return model.App{}, err
	}
	if err := s.pgTryFinalizeRequestedProjectDeleteTx(ctx, tx, app.ProjectID); err != nil {
		return model.App{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.App{}, fmt.Errorf("commit purge app transaction: %w", err)
	}
	return app, nil
}

func (s *Store) pgReserveIdempotencyRecord(scope, tenantID, key, requestHash string) (model.IdempotencyRecord, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.IdempotencyRecord{}, false, fmt.Errorf("begin reserve idempotency transaction: %w", err)
	}
	defer tx.Rollback()

	now := time.Now().UTC()
	record := model.IdempotencyRecord{
		Scope:       scope,
		TenantID:    tenantID,
		Key:         key,
		RequestHash: requestHash,
		Status:      model.IdempotencyStatusPending,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	result, err := tx.ExecContext(ctx, `
INSERT INTO fugue_idempotency_keys (scope, tenant_id, key, request_hash, status, app_id, operation_id, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, '', '', $6, $7)
ON CONFLICT DO NOTHING
`, record.Scope, record.TenantID, record.Key, record.RequestHash, record.Status, record.CreatedAt, record.UpdatedAt)
	if err != nil {
		return model.IdempotencyRecord{}, false, mapDBErr(err)
	}

	if rowsAffected, _ := result.RowsAffected(); rowsAffected == 1 {
		if err := tx.Commit(); err != nil {
			return model.IdempotencyRecord{}, false, fmt.Errorf("commit reserve idempotency transaction: %w", err)
		}
		return record, true, nil
	}

	record, err = s.pgGetIdempotencyRecordTx(ctx, tx, scope, tenantID, key, true)
	if err != nil {
		return model.IdempotencyRecord{}, false, mapDBErr(err)
	}
	if record.RequestHash != requestHash {
		return model.IdempotencyRecord{}, false, ErrIdempotencyMismatch
	}
	fresh := false
	if scope == model.IdempotencyScopeAppImportGitHub && record.AppID != "" {
		var appExists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_apps WHERE id = $1 AND tenant_id = $2)`, record.AppID, tenantID).Scan(&appExists); err != nil {
			return model.IdempotencyRecord{}, false, err
		}
		if !appExists {
			if _, err := tx.ExecContext(ctx, `UPDATE fugue_idempotency_keys SET status = $4, app_id = '', operation_id = '', created_at = $5, updated_at = $5 WHERE scope = $1 AND tenant_id = $2 AND key = $3`, scope, tenantID, key, model.IdempotencyStatusPending, now); err != nil {
				return model.IdempotencyRecord{}, false, err
			}
			record.Status, record.AppID, record.OperationID = model.IdempotencyStatusPending, "", ""
			record.CreatedAt, record.UpdatedAt = now, now
			fresh = true
		}
	}
	if err := tx.Commit(); err != nil {
		return model.IdempotencyRecord{}, false, fmt.Errorf("commit read idempotency transaction: %w", err)
	}
	return record, fresh, nil
}

func (s *Store) pgCompleteIdempotencyRecord(scope, tenantID, key, appID, operationID string) (model.IdempotencyRecord, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	record, err := scanIdempotencyRecord(s.db.QueryRowContext(ctx, `
UPDATE fugue_idempotency_keys
SET status = $4,
	app_id = $5,
	operation_id = $6,
	updated_at = $7
WHERE scope = $1
  AND tenant_id = $2
  AND key = $3
RETURNING scope, tenant_id, key, request_hash, status, app_id, operation_id, created_at, updated_at
`, scope, tenantID, key, model.IdempotencyStatusCompleted, appID, operationID, now))
	if err != nil {
		return model.IdempotencyRecord{}, mapDBErr(err)
	}
	return record, nil
}

func (s *Store) pgRepairAppStatuses() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin repair app statuses transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
FOR UPDATE
`)
	if err != nil {
		return fmt.Errorf("list apps for status repair: %w", err)
	}
	apps := make([]model.App, 0)
	for rows.Next() {
		app, err := scanApp(rows)
		if err != nil {
			rows.Close()
			return err
		}
		apps = append(apps, app)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate apps for status repair: %w", err)
	}
	rows.Close()

	latestFailures := make(map[string]*model.AppOperationFailure)
	failureRows, err := tx.QueryContext(ctx, `
SELECT DISTINCT ON (app_id)
	id, app_id, type, error_message, result_message,
	requested_by_type, requested_by_id, created_at, updated_at, completed_at
FROM fugue_operations
WHERE status = $1 AND BTRIM(app_id) <> ''
ORDER BY app_id, updated_at DESC, created_at DESC, id DESC
`, model.OperationStatusFailed)
	if err != nil {
		return fmt.Errorf("list failed operations for app status repair: %w", err)
	}
	for failureRows.Next() {
		var (
			op          model.Operation
			completedAt sql.NullTime
		)
		op.Status = model.OperationStatusFailed
		if err := failureRows.Scan(
			&op.ID,
			&op.AppID,
			&op.Type,
			&op.ErrorMessage,
			&op.ResultMessage,
			&op.RequestedByType,
			&op.RequestedByID,
			&op.CreatedAt,
			&op.UpdatedAt,
			&completedAt,
		); err != nil {
			failureRows.Close()
			return fmt.Errorf("scan failed operation for app status repair: %w", err)
		}
		if completedAt.Valid {
			value := completedAt.Time.UTC()
			op.CompletedAt = &value
		}
		latestFailures[strings.TrimSpace(op.AppID)] = model.AppOperationFailureFromOperation(op)
	}
	if err := failureRows.Err(); err != nil {
		failureRows.Close()
		return fmt.Errorf("iterate failed operations for app status repair: %w", err)
	}
	if err := failureRows.Close(); err != nil {
		return fmt.Errorf("close failed operations for app status repair: %w", err)
	}

	for _, app := range apps {
		changed := repairFailedAppPhase(&app)
		failure := latestFailures[strings.TrimSpace(app.ID)]
		if !appOperationFailureEqual(app.Status.LastFailedOperation, failure) {
			app.Status.LastFailedOperation = failure
			changed = true
		}
		if invalidateStoredPhaseAfterFailure(&app) {
			changed = true
		}
		if !changed {
			continue
		}
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit repair app statuses transaction: %w", err)
	}
	return nil
}

func (s *Store) pgReleaseIdempotencyRecord(scope, tenantID, key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := s.db.ExecContext(ctx, `
DELETE FROM fugue_idempotency_keys
WHERE scope = $1
  AND tenant_id = $2
  AND key = $3
  AND status = $4
`, scope, tenantID, key, model.IdempotencyStatusPending)
	if err != nil {
		return fmt.Errorf("release idempotency record: %w", err)
	}
	return nil
}

func (s *Store) pgCreateOperation(op model.Operation, policy operationCreatePolicy) (model.Operation, operationCreateOutcome, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("begin create operation transaction: %w", err)
	}
	defer tx.Rollback()

	// Every app operation creation serializes on the app row. This closes the
	// race where a scale/deploy could be queued after suspend was accepted but
	// before the suspended desired state was persisted.
	lockApp := true
	app, err := s.pgGetAppTx(ctx, tx, op.AppID, lockApp)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, mapDBErr(err)
	}
	if app.TenantID != op.TenantID {
		return model.Operation{}, operationCreateOutcome{}, ErrNotFound
	}
	var recoveryPlan placement.RecoveryPlan
	if policy.AppDatabaseRecovery != nil {
		var existing model.Operation
		recoveryPlan, existing, err = s.pgPrepareAppDatabaseRecovery(ctx, tx, app, &op, *policy.AppDatabaseRecovery)
		if err != nil || existing.ID != "" || policy.AppDatabaseRecovery.DryRun {
			return existing, operationCreateOutcome{ReusedExistingOperation: existing.ID != "", AppDatabaseRecoveryPlan: recoveryPlan}, err
		}
	}
	if held, err := pgRecoveryHeld(ctx, tx, app.ID); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	} else if held {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("%w: app has an active incident recovery hold", ErrConflict)
	}
	if policy.IdempotencyKey != "" {
		record, err := s.pgGetIdempotencyRecordTx(ctx, tx, policy.IdempotencyScope, op.TenantID, policy.IdempotencyKey, false)
		if err == nil {
			if record.RequestHash != policy.RequestHash {
				return model.Operation{}, operationCreateOutcome{}, ErrIdempotencyMismatch
			}
			existing, err := s.pgGetOperationTx(ctx, tx, record.OperationID, false)
			return existing, operationCreateOutcome{ReusedExistingOperation: true}, mapDBErr(err)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.Operation{}, operationCreateOutcome{}, err
		}
	}
	if err := s.pgHydrateAppBackingServicesWithQueryer(ctx, tx, &app); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if policy.AppDatabaseLocalization != nil {
		desired, target, err := placement.PrepareLocalization(app, OwnedManagedPostgresSpec(app), *policy.AppDatabaseLocalization)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		op.DesiredSpec = &desired
		op.TargetRuntimeID = target
	}
	if err := rebaseImportDeployConfiguration(&op, app, policy.ImportConfigBase); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if err := reconcileAppRequestResizeSnapshot(&op, app); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if op.Type == model.OperationTypeImport || op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeAppStorageUnmount {
		op.ConfigBaseSpec = cloneAppSpec(&app.Spec)
	}
	if err := lockDataReferencesTx(ctx, tx, op.TenantID, op.DesiredSpec); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if policy.ExpectedAppSpecHash != "" {
		if model.AppSpecSHA256(app.Spec) != policy.ExpectedAppSpecHash {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		var active bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_operations WHERE app_id=$1 AND status IN ('pending','running','waiting-agent'))`, app.ID).Scan(&active); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if active {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
	}
	if err := validateStorageUnmountOperation(op, app, policy.ExpectedAppSpecHash); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if op.DesiredSpec != nil && op.Type != model.OperationTypeAppStorageUnmount && op.Type != model.OperationTypeDatabaseSourceRetire && op.Type != model.OperationTypeDatabaseReplicaRetire && op.Type != pgimage.OperationType && op.Type != model.OperationTypeDatabaseResize && !model.IsAppRequestResize(op.Type) {
		if err := reconcileManagedPostgresRuntimeResources(op.DesiredSpec.Postgres, ManagedPostgresSpecForOperation(app, op.ServiceID)); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := applyGeneratedEnvSpec(op.DesiredSpec, &app.Spec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := ensureManagedPostgresPasswordWithExisting(op.DesiredSpec.Postgres, OwnedManagedPostgresSpec(app)); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresSuspensionForOperation(
			op.Type,
			op.DesiredSpec.Postgres,
			ManagedPostgresSpecForOperation(app, op.ServiceID),
		); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
	}
	if !isManagedPostgresExclusiveMutationOperationType(op.Type) {
		activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, app.ID, "")
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if activeDatabaseMutation {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
	}
	if err := validateManagedPostgresActiveForOperation(app, op); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	switch op.Type {
	case model.OperationTypeImport:
		if op.DesiredSpec == nil || op.DesiredSource == nil {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if !isQueuedImportSourceType(op.DesiredSource.Type) {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if policy.ReuseActiveImageRebuildForApp || policy.RejectActiveImportForApp {
			existing, err := scanOperation(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE app_id = $1
  AND tenant_id = $2
  AND type = $3
  AND status IN ($4, $5, $6)
ORDER BY created_at ASC, id ASC
LIMIT 1
`, app.ID, app.TenantID, model.OperationTypeImport, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent))
			switch {
			case err == nil && policy.ReuseActiveImageRebuildForApp &&
				existing.RequestedByType == model.ActorTypeSystem &&
				existing.RequestedByID == model.OperationRequestedByImageRebuild:
				return existing, operationCreateOutcome{
					ReusedExistingOperation: true,
					ExistingOperationID:     existing.ID,
				}, nil
			case err == nil && policy.RejectActiveImportForApp:
				return model.Operation{}, operationCreateOutcome{}, ErrConflict
			case err != nil && !errors.Is(err, sql.ErrNoRows):
				return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("query active image rebuild operation for app %s: %w", app.ID, err)
			}
		}
		if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.RuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !runtimeUsable {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.RuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateWorkspaceSpecForRuntime(*op.DesiredSpec, runtimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverSpec(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresRuntimeSpec(op.DesiredSpec.RuntimeID, derefPostgresSpec(op.DesiredSpec.Postgres)); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if op.DesiredSpec.Failover != nil {
			runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.Failover.TargetRuntimeID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if !runtimeUsable {
				return model.Operation{}, operationCreateOutcome{}, ErrNotFound
			}
			targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.Failover.TargetRuntimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
		}
		for _, runtimeID := range appManagedPostgresReferencedRuntimeIDs(*op.DesiredSpec) {
			runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, runtimeID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if !runtimeUsable {
				return model.Operation{}, operationCreateOutcome{}, ErrNotFound
			}
			runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, runtimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
		}
		op.TargetRuntimeID = op.DesiredSpec.RuntimeID
	case model.OperationTypeAppStorageUnmount:
		op.TargetRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeDeploy:
		if op.DesiredSpec == nil {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.RuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !runtimeUsable {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.RuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateWorkspaceSpecForRuntime(*op.DesiredSpec, runtimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverSpec(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresRuntimeSpec(op.DesiredSpec.RuntimeID, derefPostgresSpec(op.DesiredSpec.Postgres)); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if op.DesiredSpec.Failover != nil {
			runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.Failover.TargetRuntimeID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if !runtimeUsable {
				return model.Operation{}, operationCreateOutcome{}, ErrNotFound
			}
			targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.Failover.TargetRuntimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
		}
		for _, runtimeID := range appManagedPostgresReferencedRuntimeIDs(*op.DesiredSpec) {
			runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, runtimeID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if !runtimeUsable {
				return model.Operation{}, operationCreateOutcome{}, ErrNotFound
			}
			runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, runtimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
		}
		op.TargetRuntimeID = op.DesiredSpec.RuntimeID
		if policy.RejectActiveDeployForApp {
			active, found, err := s.pgFirstActiveDeployOperationForAppTx(ctx, tx, app.ID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if found {
				return model.Operation{}, operationCreateOutcome{
					Decision:            AutoscalingDeployDecisionActiveDeployExists,
					ExistingOperationID: active.ID,
				}, nil
			}
		}
		if policy.RejectNoopDeploy && deployOperationDesiredStateAlreadyCurrent(op, app) {
			return model.Operation{}, operationCreateOutcome{Decision: AutoscalingDeployDecisionAlreadyCurrent}, nil
		}
	case model.OperationTypeScale:
		if op.DesiredReplicas == nil || *op.DesiredReplicas < 0 {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		op.TargetRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeDelete:
		if strings.TrimSpace(app.Spec.RuntimeID) == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		op.SourceRuntimeID = app.Spec.RuntimeID
		op.TargetRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeMigrate:
		targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
		if op.DesiredSpec != nil {
			if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if strings.TrimSpace(op.DesiredSpec.RuntimeID) == "" {
				op.DesiredSpec.RuntimeID = targetRuntimeID
			}
			if strings.TrimSpace(op.DesiredSpec.RuntimeID) != targetRuntimeID {
				return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
			}
			runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.RuntimeID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if !runtimeUsable {
				return model.Operation{}, operationCreateOutcome{}, ErrNotFound
			}
			runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.RuntimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateWorkspaceSpecForRuntime(*op.DesiredSpec, runtimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverSpec(*op.DesiredSpec); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateManagedPostgresRuntimeSpec(op.DesiredSpec.RuntimeID, derefPostgresSpec(op.DesiredSpec.Postgres)); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if op.DesiredSpec.Failover != nil {
				runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, op.DesiredSpec.Failover.TargetRuntimeID, op.TenantID)
				if err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
				if !runtimeUsable {
					return model.Operation{}, operationCreateOutcome{}, ErrNotFound
				}
				targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.Failover.TargetRuntimeID)
				if err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
				if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
			}
			for _, runtimeID := range appManagedPostgresReferencedRuntimeIDs(*op.DesiredSpec) {
				runtimeUsable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, runtimeID, op.TenantID)
				if err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
				if !runtimeUsable {
					return model.Operation{}, operationCreateOutcome{}, ErrNotFound
				}
				runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, runtimeID)
				if err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
				if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
					return model.Operation{}, operationCreateOutcome{}, err
				}
			}
			targetRuntimeID = op.DesiredSpec.RuntimeID
		}
		if targetRuntimeID == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, targetRuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !visible {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		if (hasMigrationBlockingPersistentWorkspace(app) && !PermitsStoppedDedicatedPVCMigration(app, op.DesiredSpec)) || (op.DesiredSpec != nil && appSpecHasMigrationBlockingPersistentWorkspace(*op.DesiredSpec)) {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if appHasManagedPostgresService(app) {
			targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, targetRuntimeID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
		}
		op.TargetRuntimeID = targetRuntimeID
		op.SourceRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeFailover:
		var inFlightCount int
		if err := tx.QueryRowContext(ctx, `
	SELECT COUNT(1)
FROM fugue_operations
WHERE app_id = $1
  AND status IN ($2, $3, $4)
`, app.ID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&inFlightCount); err != nil {
			return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("count in-flight app operations: %w", err)
		}
		if inFlightCount > 0 {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
		if targetRuntimeID == "" && app.Spec.Failover != nil {
			targetRuntimeID = strings.TrimSpace(app.Spec.Failover.TargetRuntimeID)
		}
		if targetRuntimeID == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, targetRuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !visible {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, targetRuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		sourceRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, app.Spec.RuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(sourceRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if strings.TrimSpace(app.Spec.RuntimeID) == targetRuntimeID {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if err := validateFailoverVolumeReplication(app); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		op.SourceRuntimeID = app.Spec.RuntimeID
		op.TargetRuntimeID = targetRuntimeID
	case model.OperationTypeDatabaseSwitchover:
		var inFlightCount int
		if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(1)
	FROM fugue_operations
	WHERE app_id = $1
	  AND status IN ($2, $3, $4)
	`, app.ID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&inFlightCount); err != nil {
			return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("count in-flight app operations: %w", err)
		}
		if inFlightCount > 0 {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
		if targetRuntimeID == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, targetRuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !visible {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		postgresSpec := ManagedPostgresSpecForOperation(app, op.ServiceID)
		if postgresSpec == nil {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		sourceRuntimeID := strings.TrimSpace(postgresSpec.RuntimeID)
		if sourceRuntimeID == "" {
			sourceRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
		}
		if sourceRuntimeID == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, targetRuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		sourceRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, sourceRuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(sourceRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if sourceRuntimeID == targetRuntimeID {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		op.SourceRuntimeID = sourceRuntimeID
		op.TargetRuntimeID = targetRuntimeID
		if op.DesiredSpec == nil {
			op.DesiredSpec = cloneAppSpec(&app.Spec)
		}
	case model.OperationTypeDatabaseLocalize, storagerecovery.OperationType:
		var inFlightCount int
		if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(1)
		FROM fugue_operations
		WHERE app_id = $1
		  AND status IN ($2, $3, $4)
		`, app.ID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&inFlightCount); err != nil {
			return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("count in-flight app operations: %w", err)
		}
		if inFlightCount > 0 {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		postgresSpec := ManagedPostgresSpecForOperation(app, op.ServiceID)
		if postgresSpec == nil {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		sourceRuntimeID := strings.TrimSpace(postgresSpec.RuntimeID)
		if sourceRuntimeID == "" {
			sourceRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
		}
		targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
		if targetRuntimeID == "" && op.DesiredSpec != nil && op.DesiredSpec.Postgres != nil {
			targetRuntimeID = strings.TrimSpace(op.DesiredSpec.Postgres.RuntimeID)
		}
		if targetRuntimeID == "" {
			targetRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
		}
		if sourceRuntimeID == "" || targetRuntimeID == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, targetRuntimeID, op.TenantID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if !visible {
			return model.Operation{}, operationCreateOutcome{}, ErrNotFound
		}
		targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, targetRuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		sourceRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, sourceRuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverTargetRuntimeType(sourceRuntimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if op.DesiredSpec == nil {
			op.DesiredSpec = cloneAppSpec(&app.Spec)
		}
		if op.DesiredSpec == nil {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if op.DesiredSpec.Postgres == nil {
			op.DesiredSpec.Postgres = model.CloneAppPostgresSpec(postgresSpec)
		}
		op.DesiredSpec.Postgres.RuntimeID = targetRuntimeID
		if op.Type == storagerecovery.OperationType {
			op.DesiredSpec.Postgres.Instances = postgresSpec.Instances
			op.DesiredSpec.Postgres.SynchronousReplicas = postgresSpec.SynchronousReplicas
		} else if placement.ManagedPostgresStorageGrowthInPlace(postgresSpec, op.DesiredSpec.Postgres, sourceRuntimeID, targetRuntimeID, op.DesiredSpec.Postgres.PrimaryNodeName) {
			size := op.DesiredSpec.Postgres.StorageSize
			op.DesiredSpec.Postgres = model.CloneAppPostgresSpec(postgresSpec)
			op.DesiredSpec.Postgres.StorageSize = size
		} else {
			op.DesiredSpec.Postgres.FailoverTargetRuntimeID = ""
			op.DesiredSpec.Postgres.Instances = 1
			op.DesiredSpec.Postgres.SynchronousReplicas = 0
			op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance = false
		}
		if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.RuntimeID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateWorkspaceSpecForRuntime(*op.DesiredSpec, runtimeType); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateFailoverSpec(*op.DesiredSpec); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := validateManagedPostgresRuntimeSpec(op.DesiredSpec.RuntimeID, derefPostgresSpec(op.DesiredSpec.Postgres)); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		op.SourceRuntimeID = sourceRuntimeID
		op.TargetRuntimeID = targetRuntimeID
	case model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume:
		if err := s.pgValidateManagedPostgresLifecycleTargetTx(ctx, tx, &app, op.ServiceID); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := prepareManagedPostgresLifecycleOperation(app, &op, op.Type == model.OperationTypeDatabaseSuspend); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		active, err := s.pgActiveOperationsForLifecycleTargetTx(ctx, tx, app.ID, op.ServiceID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if len(active) > 0 {
			if len(active) == 1 && managedPostgresLifecycleRetryMatches(active[0], op) {
				return active[0], operationCreateOutcome{
					ExistingOperationID:     active[0].ID,
					ReusedExistingOperation: true,
				}, nil
			}
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		if op.Type == model.OperationTypeDatabaseSuspend && appHasDesiredOrCurrentReplicas(app) {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		if op.Type == model.OperationTypeDatabaseSuspend {
			activeBackup, err := s.pgHasActiveAppDatabaseBackupRunForManagedPostgresTx(ctx, tx, app, op.ServiceID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if activeBackup {
				return model.Operation{}, operationCreateOutcome{}, ErrManagedPostgresBackupInProgressConflict
			}
			activeImport, err := s.pgHasActiveAppDatabaseImportJobForManagedPostgresTx(ctx, tx, app, op.ServiceID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if activeImport {
				return model.Operation{}, operationCreateOutcome{}, ErrManagedPostgresImportInProgressConflict
			}
		}
	case model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize:
		var active bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_operations WHERE app_id=$1 AND status IN ('pending','running','waiting-agent'))`, app.ID).Scan(&active); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if active {
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		rt, err := s.pgGetRuntimeTx(ctx, tx, app.Spec.RuntimeID, false)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if rt.Type != model.RuntimeTypeManagedShared && rt.Type != model.RuntimeTypeManagedOwned {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if err := prepareAppRequestResizeOperation(app, &op); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
	case model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType, model.OperationTypeDatabaseResize:
		if _, err := s.pgValidateManagedPostgresResizeTargetTx(ctx, tx, &app, op.ServiceID); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		prepare := prepareManagedPostgresResizeOperation
		if op.Type == pgimage.OperationType {
			prepare = preparePostgresImageMigration
		}
		if op.Type == model.OperationTypeDatabaseSourceRetire {
			prepare = preparePostgresSourceRetirement
		}
		if op.Type == model.OperationTypeDatabaseReplicaRetire {
			prepare = preparePostgresReplicaRetirement
		}
		if err := prepare(app, &op); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		active, err := s.pgActiveOperationsForLifecycleTargetTx(ctx, tx, app.ID, op.ServiceID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if len(active) > 0 {
			if len(active) == 1 && (sourceRetirementRetryMatches(active[0], op) || managedPostgresResizeRetryMatches(active[0], op) || postgresImageMigrationRetryMatches(active[0], op)) {
				return active[0], operationCreateOutcome{
					ExistingOperationID:     active[0].ID,
					ReusedExistingOperation: true,
				}, nil
			}
			return model.Operation{}, operationCreateOutcome{}, ErrConflict
		}
		activeBackup, err := s.pgHasActiveAppDatabaseBackupRunForManagedPostgresTx(ctx, tx, app, op.ServiceID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if activeBackup {
			return model.Operation{}, operationCreateOutcome{}, ErrManagedPostgresBackupInProgressConflict
		}
		activeImport, err := s.pgHasActiveAppDatabaseImportJobForManagedPostgresTx(ctx, tx, app, op.ServiceID)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if activeImport {
			return model.Operation{}, operationCreateOutcome{}, ErrManagedPostgresImportInProgressConflict
		}
		activeRestore, err := s.pgHasActiveAppDatabaseRestoreRunForManagedPostgresTx(ctx, tx, app)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if activeRestore {
			return model.Operation{}, operationCreateOutcome{}, ErrManagedPostgresRestoreInProgressConflict
		}
	default:
		return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
	}
	if operationWouldRunApp(app, op) && appHasSuspendedManagedPostgres(app) {
		return model.Operation{}, operationCreateOutcome{}, ErrConflict
	}
	if err := pgValidateOperationRuntimeReservationsTx(ctx, tx, app.ProjectID, op); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}

	now := time.Now().UTC()
	op.DesiredSpec = cloneAppSpec(op.DesiredSpec)
	op.DesiredSource = cloneAppSource(op.DesiredSource)
	op.DesiredOriginSource = cloneAppSource(op.DesiredOriginSource)
	billing, billingState, _, err := s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, now)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	currentTotal, nextTotal, err := projectedTenantManagedTotalsWithBilling(&billingState, app, op, billing)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	currentPublicHourlyRateMicroCents, nextPublicHourlyRateMicroCents, err := projectedTenantPublicRuntimeHourlyRates(&billingState, app, op)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if err := validateTenantOperationBilling(
		billing,
		currentTotal,
		nextTotal,
		currentPublicHourlyRateMicroCents,
		nextPublicHourlyRateMicroCents,
	); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if operationWouldRunApp(app, op) || op.Type == model.OperationTypeAppCPUResize || op.Type == model.OperationTypeAppMemoryResize {
		if held, err := billingWorkloadHeld(ctx, tx, app.TenantID, app.ID); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		} else if held {
			return model.Operation{}, operationCreateOutcome{}, ErrBillingWorkloadPaused
		}
	}
	if op.ServiceID != "" && op.Type != model.OperationTypeDatabaseSuspend {
		if held, err := billingWorkloadHeld(ctx, tx, app.TenantID, op.ServiceID); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		} else if held {
			return model.Operation{}, operationCreateOutcome{}, ErrBillingWorkloadPaused
		}
	}
	// Still under the app row lock: reject a new mutation before persistence,
	// without replacing the existing actionable database validation errors.
	activeCPUResize, err := s.pgHasActiveAppRequestResizeTx(ctx, tx, app.ID)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if activeCPUResize {
		return model.Operation{}, operationCreateOutcome{}, ErrConflict
	}
	op.ID = model.NewID("op")
	op.Status = model.OperationStatusPending
	op.ExecutionMode = model.ExecutionModeManaged
	op.ResultMessage = defaultInFlightOperationMessage(op)
	op.CreatedAt = now
	op.UpdatedAt = now

	desiredSpecJSON, err := marshalNullableJSON(op.DesiredSpec)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	desiredSourceJSON, err := marshalOperationSourceState(op)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_operations (id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, '', '', '', $16, $17, NULL, NULL)
`, op.ID, op.TenantID, op.Type, op.Status, op.ExecutionMode, op.RequestedByType, op.RequestedByID, op.AppID, op.ServiceID, op.SourceRuntimeID, op.TargetRuntimeID, intPointerValue(op.DesiredReplicas), desiredSpecJSON, desiredSourceJSON, op.ResultMessage, op.CreatedAt, op.UpdatedAt); err != nil {
		return model.Operation{}, operationCreateOutcome{}, mapDBErr(err)
	}
	if policy.SourceSessionID != "" {
		var raw []byte
		if err := tx.QueryRowContext(ctx, `SELECT document FROM fugue_source_upload_sessions WHERE id=$1 FOR UPDATE`, policy.SourceSessionID).Scan(&raw); err != nil {
			return model.Operation{}, operationCreateOutcome{}, mapDBErr(err)
		}
		var session model.SourceUploadSession
		if err := json.Unmarshal(raw, &session); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if err := recordSourceSessionOperation(&session, op); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		raw, err = json.Marshal(session)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_source_upload_sessions SET document=$2 WHERE id=$1`, session.ID, raw); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if err := s.notifyOperationTx(ctx, tx, op.ID); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if policy.IdempotencyKey != "" {
		_, err := tx.ExecContext(ctx, `INSERT INTO fugue_idempotency_keys (scope,tenant_id,key,request_hash,status,app_id,operation_id,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)`, policy.IdempotencyScope, op.TenantID, policy.IdempotencyKey, policy.RequestHash, model.IdempotencyStatusCompleted, op.AppID, op.ID, op.CreatedAt)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, mapDBErr(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("commit create operation transaction: %w", err)
	}
	return op, operationCreateOutcome{Decision: AutoscalingDeployDecisionQueued, AppDatabaseRecoveryPlan: recoveryPlan}, nil
}

func (s *Store) pgActiveOperationsForLifecycleTargetTx(ctx context.Context, tx *sql.Tx, appID, serviceID string) ([]model.Operation, error) {
	appID = strings.TrimSpace(appID)
	serviceID = strings.TrimSpace(serviceID)
	if appID == "" || serviceID == "" {
		return nil, ErrInvalidInput
	}
	rows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE (app_id = $1 OR service_id = $2)
  AND status IN ($3, $4, $5)
ORDER BY created_at ASC, id ASC
`, appID, serviceID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent)
	if err != nil {
		return nil, fmt.Errorf("list in-flight app operations: %w", err)
	}
	defer rows.Close()

	active := make([]model.Operation, 0, 1)
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, fmt.Errorf("scan in-flight app operation: %w", err)
		}
		active = append(active, op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate in-flight app operations: %w", err)
	}
	return active, nil
}

func (s *Store) pgListOperationsFiltered(tenantID string, platformAdmin bool, filter OperationListFilter, includeDesired bool) ([]model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	columns := `o.id, o.tenant_id, o.type, o.status, o.execution_mode, o.requested_by_type, o.requested_by_id, o.app_id, o.service_id, o.source_runtime_id, o.target_runtime_id, o.desired_replicas, o.result_message, o.manifest_path, o.assigned_runtime_id, o.error_message, o.created_at, o.updated_at, o.started_at, o.completed_at`
	if includeDesired {
		columns = `o.id, o.tenant_id, o.type, o.status, o.execution_mode, o.requested_by_type, o.requested_by_id, o.app_id, o.service_id, o.source_runtime_id, o.target_runtime_id, o.desired_replicas, o.desired_spec_json, o.desired_source_json, o.result_message, o.manifest_path, o.assigned_runtime_id, o.error_message, o.created_at, o.updated_at, o.started_at, o.completed_at`
	}

	query := "SELECT " + columns + "\nFROM fugue_operations o\n"
	args := make([]any, 0, 6)
	where := make([]string, 0, 6)
	if strings.TrimSpace(filter.ProjectID) != "" {
		query += "JOIN fugue_apps a ON a.id = o.app_id\n"
		where = append(where, fmt.Sprintf("a.project_id = $%d", len(args)+1))
		args = append(args, strings.TrimSpace(filter.ProjectID))
	}
	effectiveTenantID := strings.TrimSpace(tenantID)
	if platformAdmin {
		effectiveTenantID = strings.TrimSpace(filter.TenantID)
	}
	if effectiveTenantID != "" {
		where = append(where, fmt.Sprintf("o.tenant_id = $%d", len(args)+1))
		args = append(args, effectiveTenantID)
	}
	if appID := strings.TrimSpace(filter.AppID); appID != "" {
		where = append(where, fmt.Sprintf("o.app_id = $%d", len(args)+1))
		args = append(args, appID)
	}
	if serviceID := strings.TrimSpace(filter.ServiceID); serviceID != "" {
		where = append(where, fmt.Sprintf("o.service_id = $%d", len(args)+1))
		args = append(args, serviceID)
	}
	if actorID := strings.TrimSpace(filter.ActorID); actorID != "" {
		where = append(where, fmt.Sprintf("o.requested_by_id = $%d", len(args)+1))
		args = append(args, actorID)
	}
	if types := normalizedOperationFilterValues(filter.Types); len(types) > 0 {
		where = append(where, fmt.Sprintf("lower(o.type) IN (%s)", sqlPlaceholderList(len(args)+1, len(types))))
		for _, value := range types {
			args = append(args, value)
		}
	}
	if statuses := normalizedOperationFilterValues(filter.Statuses); len(statuses) > 0 {
		where = append(where, fmt.Sprintf("lower(o.status) IN (%s)", sqlPlaceholderList(len(args)+1, len(statuses))))
		for _, value := range statuses {
			args = append(args, value)
		}
	}
	if len(where) > 0 {
		query += "WHERE " + strings.Join(where, "\n  AND ") + "\n"
	}
	if filter.Limit > 0 {
		query += fmt.Sprintf("ORDER BY o.created_at DESC, o.id DESC\nLIMIT $%d", len(args)+1)
		args = append(args, filter.Limit)
	} else {
		query += "ORDER BY o.created_at ASC, o.id ASC"
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list operations: %w", err)
	}
	defer rows.Close()

	ops := make([]model.Operation, 0)
	for rows.Next() {
		var op model.Operation
		if includeDesired {
			op, err = scanOperation(rows)
		} else {
			op, err = scanOperationSummary(rows)
		}
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operations: %w", err)
	}
	sortOperationsOldestFirst(ops)
	return ops, nil
}

func (s *Store) pgHasActiveOperationByApp(tenantID string, platformAdmin bool, appID string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT EXISTS (
	SELECT 1
	FROM fugue_operations
	WHERE app_id = $1
	  AND status IN ($2, $3, $4)
`
	args := []any{
		appID,
		model.OperationStatusPending,
		model.OperationStatusRunning,
		model.OperationStatusWaitingAgent,
	}
	if !platformAdmin {
		query += `	  AND tenant_id = $5
`
		args = append(args, tenantID)
	}
	query += `)
`

	var found bool
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&found); err != nil {
		return false, fmt.Errorf("check active operations by app: %w", err)
	}
	return found, nil
}

func (s *Store) pgListConsoleOperationsByApp(tenantID string, platformAdmin bool, appID string, recentLimit int) ([]model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if recentLimit < 1 {
		recentLimit = 1
	}

	query := `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE app_id = $1
  AND (
    status IN ($3, $4, $5)
    OR id IN (
      SELECT id
      FROM fugue_operations
      WHERE app_id = $1
`
	args := []any{
		appID,
		recentLimit,
		model.OperationStatusPending,
		model.OperationStatusRunning,
		model.OperationStatusWaitingAgent,
	}
	if !platformAdmin {
		query += `        AND tenant_id = $6
`
		args = append(args, tenantID)
	}
	query += `      ORDER BY created_at DESC, id DESC
      LIMIT $2
    )
  )
`
	if !platformAdmin {
		query += `  AND tenant_id = $6
`
	}
	query += `ORDER BY created_at ASC, id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list console operations by app: %w", err)
	}
	defer rows.Close()

	ops := make([]model.Operation, 0)
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate console operations by app: %w", err)
	}
	return ops, nil
}

func (s *Store) pgListOperationsWithDesiredSourceByApp(tenantID string, platformAdmin bool, appID string) ([]model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE app_id = $1
  AND desired_source_json IS NOT NULL
`
	args := []any{appID}
	if !platformAdmin {
		query += ` AND tenant_id = $2
`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list operations with desired source by app: %w", err)
	}
	defer rows.Close()

	ops := make([]model.Operation, 0)
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		// The persisted envelope can contain only a configuration baseline
		// or storage request; a non-NULL JSONB value is not a source.
		if op.DesiredSource != nil || op.DesiredOriginSource != nil {
			ops = append(ops, op)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operations with desired source by app: %w", err)
	}
	return ops, nil
}

func (s *Store) pgListOperationsWithDesiredSourceByApps(tenantID string, platformAdmin bool, appIDs []string) (map[string][]model.Operation, error) {
	appIDs = sortedTrimmedStringKeys(trimmedStringSet(appIDs))
	if len(appIDs) == 0 {
		return map[string][]model.Operation{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := fmt.Sprintf(`
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE app_id IN (%s)
  AND desired_source_json IS NOT NULL
`, sqlPlaceholderList(1, len(appIDs)))
	args := make([]any, 0, len(appIDs)+1)
	for _, appID := range appIDs {
		args = append(args, appID)
	}
	if !platformAdmin {
		query += fmt.Sprintf(" AND tenant_id = $%d\n", len(args)+1)
		args = append(args, tenantID)
	}
	query += ` ORDER BY app_id ASC, created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list operations with desired source by apps: %w", err)
	}
	defer rows.Close()

	opsByAppID := make(map[string][]model.Operation, len(appIDs))
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		appID := strings.TrimSpace(op.AppID)
		if appID == "" || op.DesiredSource == nil && op.DesiredOriginSource == nil {
			continue
		}
		opsByAppID[appID] = append(opsByAppID[appID], op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operations with desired source by apps: %w", err)
	}
	return opsByAppID, nil
}

func (s *Store) pgListImageOperationsByApps(tenantID string, platformAdmin bool, appIDs []string) (map[string][]model.Operation, error) {
	if len(appIDs) == 0 {
		return map[string][]model.Operation{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	args := make([]any, 0, len(appIDs)+1)
	for _, id := range appIDs {
		args = append(args, id)
	}
	query := fmt.Sprintf(`SELECT id, tenant_id, type, status, app_id, desired_spec_json->>'image', CASE WHEN jsonb_typeof(desired_source_json) = 'object' THEN desired_source_json - 'config_base_spec' ELSE desired_source_json END, created_at, updated_at, started_at, completed_at FROM fugue_operations WHERE app_id IN (%s) AND desired_source_json IS NOT NULL`, sqlPlaceholderList(1, len(appIDs)))
	if !platformAdmin {
		args = append(args, tenantID)
		query += fmt.Sprintf(" AND tenant_id = $%d", len(args))
	}
	query += " ORDER BY app_id ASC, created_at ASC"
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	out := make(map[string][]model.Operation, len(appIDs))
	for rows.Next() {
		op, err := scanImageOperation(rows)
		if err != nil {
			return nil, err
		}
		out[op.AppID] = append(out[op.AppID], op)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) pgListActiveOperations() ([]model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE status IN ($1, $2, $3)
ORDER BY created_at ASC, id ASC
`, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent)
	if err != nil {
		return nil, fmt.Errorf("list active operations: %w", err)
	}
	defer rows.Close()

	ops := make([]model.Operation, 0)
	for rows.Next() {
		op, err := scanOperation(rows)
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

func (s *Store) pgFirstActiveDeployOperationForAppTx(ctx context.Context, tx *sql.Tx, appID, tenantID string) (model.Operation, bool, error) {
	op, err := scanOperation(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE app_id = $1
  AND tenant_id = $2
  AND type = $3
  AND status IN ($4, $5, $6)
ORDER BY created_at ASC, id ASC
LIMIT 1
`, appID, tenantID, model.OperationTypeDeploy, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Operation{}, false, nil
		}
		return model.Operation{}, false, fmt.Errorf("query active deploy operation for app %s: %w", appID, err)
	}
	return op, true, nil
}

func (s *Store) pgGetOperation(id string) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	op, err := scanOperation(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE id = $1
`, id))
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	op.ControllerTimingSegments, err = s.pgOperationControllerTimingSegments(ctx, op.ID)
	if err != nil {
		return model.Operation{}, err
	}
	return op, nil
}

func (s *Store) pgSetOperationControllerTiming(id string, segments []model.OperationControllerTimingSegment) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	op, err := s.pgGetOperation(id)
	if err != nil {
		return model.Operation{}, err
	}
	segments = cloneOperationControllerTimingSegments(segments)
	raw, err := marshalJSON(segments)
	if err != nil {
		return model.Operation{}, err
	}
	if _, err := s.db.ExecContext(ctx, `
INSERT INTO fugue_operation_controller_timings (operation_id, segments_json, updated_at)
VALUES ($1, $2, $3)
ON CONFLICT (operation_id)
DO UPDATE SET segments_json = EXCLUDED.segments_json, updated_at = EXCLUDED.updated_at
`, id, raw, time.Now().UTC()); err != nil {
		return model.Operation{}, fmt.Errorf("set operation controller timing %s: %w", id, err)
	}
	op.ControllerTimingSegments = segments
	return op, nil
}

func (s *Store) pgOperationControllerTimingSegments(ctx context.Context, id string) ([]model.OperationControllerTimingSegment, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `
SELECT segments_json
FROM fugue_operation_controller_timings
WHERE operation_id = $1
`, id).Scan(&raw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("load operation controller timing %s: %w", id, err)
	}
	segments, err := decodeJSONValue[[]model.OperationControllerTimingSegment](raw)
	if err != nil {
		return nil, err
	}
	return cloneOperationControllerTimingSegments(segments), nil
}

func (s *Store) pgTryClaimPendingOperation(id string) (model.Operation, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, false, fmt.Errorf("begin try-claim operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := scanOperation(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE id = $1
  AND status = $2
  AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_operations.tenant_id AND t.status='access-held')
FOR UPDATE SKIP LOCKED
`, id, model.OperationStatusPending))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Operation{}, false, nil
		}
		return model.Operation{}, false, fmt.Errorf("try claim pending operation %s: %w", id, err)
	}

	now := time.Now().UTC()
	if operationRequiresManagedController(op.Type) {
		op.Status = model.OperationStatusRunning
		op.ExecutionMode = model.ExecutionModeManaged
		op.StartedAt = &now
		op.ResultMessage = defaultInFlightOperationMessage(op)
	} else {
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.TargetRuntimeID)
		if err != nil {
			return model.Operation{}, false, err
		}
		if runtimeType == model.RuntimeTypeExternalOwned {
			op.Status = model.OperationStatusWaitingAgent
			op.ExecutionMode = model.ExecutionModeAgent
			op.AssignedRuntimeID = op.TargetRuntimeID
			op.ResultMessage = "task dispatched to external runtime agent"
		} else {
			op.Status = model.OperationStatusRunning
			op.ExecutionMode = model.ExecutionModeManaged
			op.StartedAt = &now
			op.ResultMessage = defaultInFlightOperationMessage(op)
		}
	}
	op.UpdatedAt = now

	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, false, err
	}

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, false, mapDBErr(err)
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, false, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return model.Operation{}, false, fmt.Errorf("commit try-claim operation %s: %w", id, err)
	}
	return op, true, nil
}

func (s *Store) pgClaimNextPendingOperation() (model.Operation, bool, error) {
	return s.pgClaimNextPendingOperationWithFilter("")
}

func (s *Store) pgClaimNextPendingForegroundOperation() (model.Operation, bool, error) {
	return s.pgClaimNextPendingOperationWithFilter(`
  AND NOT (type = $2 AND requested_by_id IN ($3, $4))
`, model.OperationTypeImport, model.OperationRequestedByGitHubSyncController, model.OperationRequestedByImageTracking)
}

func (s *Store) pgClaimNextPendingGitHubSyncImportOperation() (model.Operation, bool, error) {
	return s.pgClaimNextPendingOperationWithFilter(`
  AND type = $2
  AND requested_by_id IN ($3, $4)
`, model.OperationTypeImport, model.OperationRequestedByGitHubSyncController, model.OperationRequestedByImageTracking)
}

func (s *Store) pgClaimNextPendingOperationWithFilter(extraWhere string, args ...any) (model.Operation, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, false, fmt.Errorf("begin claim operation transaction: %w", err)
	}
	defer tx.Rollback()

	queryArgs := append([]any{model.OperationStatusPending}, args...)
	query := `
WITH next_op AS (
	SELECT id
	FROM fugue_operations
	WHERE status = $1
	  AND NOT EXISTS (SELECT 1 FROM fugue_tenants t WHERE t.id=fugue_operations.tenant_id AND t.status='access-held')
` + extraWhere + `
	ORDER BY created_at ASC
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
SELECT o.id, o.tenant_id, o.type, o.status, o.execution_mode, o.requested_by_type, o.requested_by_id, o.app_id, o.service_id, o.source_runtime_id, o.target_runtime_id, o.desired_replicas, o.desired_spec_json, o.desired_source_json, o.result_message, o.manifest_path, o.assigned_runtime_id, o.error_message, o.created_at, o.updated_at, o.started_at, o.completed_at
FROM fugue_operations o
JOIN next_op n ON n.id = o.id
`
	op, err := scanOperation(tx.QueryRowContext(ctx, query, queryArgs...))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.Operation{}, false, nil
		}
		return model.Operation{}, false, fmt.Errorf("claim next pending operation: %w", err)
	}

	now := time.Now().UTC()
	if operationRequiresManagedController(op.Type) {
		op.Status = model.OperationStatusRunning
		op.ExecutionMode = model.ExecutionModeManaged
		op.StartedAt = &now
		op.ResultMessage = defaultInFlightOperationMessage(op)
	} else {
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.TargetRuntimeID)
		if err != nil {
			return model.Operation{}, false, err
		}
		if runtimeType == model.RuntimeTypeExternalOwned {
			op.Status = model.OperationStatusWaitingAgent
			op.ExecutionMode = model.ExecutionModeAgent
			op.AssignedRuntimeID = op.TargetRuntimeID
			op.ResultMessage = "task dispatched to external runtime agent"
		} else {
			op.Status = model.OperationStatusRunning
			op.ExecutionMode = model.ExecutionModeManaged
			op.StartedAt = &now
			op.ResultMessage = defaultInFlightOperationMessage(op)
		}
	}
	op.UpdatedAt = now

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, false, mapDBErr(err)
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, false, err
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_operations
SET status = $2,
	execution_mode = $3,
	assigned_runtime_id = $4,
	result_message = $5,
	started_at = $6,
	updated_at = $7
WHERE id = $1
`, op.ID, op.Status, op.ExecutionMode, op.AssignedRuntimeID, op.ResultMessage, op.StartedAt, op.UpdatedAt); err != nil {
		return model.Operation{}, false, fmt.Errorf("update claimed operation %s: %w", op.ID, err)
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return model.Operation{}, false, fmt.Errorf("commit claim operation transaction: %w", err)
	}
	return op, true, nil
}

func (s *Store) pgDispatchOperationToRuntime(id, runtimeID string) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin dispatch operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	now := time.Now().UTC()
	op.Status = model.OperationStatusWaitingAgent
	op.ExecutionMode = model.ExecutionModeAgent
	op.AssignedRuntimeID = runtimeID
	op.ResultMessage = "task dispatched to external runtime agent"
	op.UpdatedAt = now

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit dispatch operation transaction: %w", err)
	}
	return op, nil
}

func (s *Store) pgCompleteOperationGuarded(id, runtimeID, manifestPath, message string, desiredSpec *model.AppSpec, desiredSource, desiredOriginSource *model.AppSource, guard *operationFinalizationGuard) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin complete operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if op.Type == model.OperationTypeMigrate {
		ledger, found, ledgerErr := s.pgLatestMigrationLedgerTx(ctx, tx, op.ID)
		if ledgerErr != nil {
			return model.Operation{}, ledgerErr
		}
		if !found {
			return model.Operation{}, errMigrationCutoverEvidenceMissing
		}
		if ledger.CutoverStatus != model.AppMigrationCutoverVerified && ledger.CutoverStatus != model.AppMigrationCutoverCompleted {
			return model.Operation{}, fmt.Errorf("%w: cutover status=%s", errMigrationCutoverEvidenceMissing, ledger.CutoverStatus)
		}
		if err := ValidateAppMigrationCutover(ledger); err != nil {
			return model.Operation{}, err
		}
	}
	if runtimeID != "" && op.AssignedRuntimeID != runtimeID {
		return model.Operation{}, ErrNotFound
	}
	if !operationCanTransitionToCompleted(op) || op.Type == model.OperationTypeDatabaseReplicaRetire {
		return model.Operation{}, ErrConflict
	}
	if guard != nil {
		currentApp, e := s.pgGetAppTx(ctx, tx, op.AppID, true)
		if e != nil {
			return model.Operation{}, e
		}
		if e = validateOperationFinalization(op, currentApp, guard); e != nil {
			return model.Operation{}, e
		}
	}
	immutableDesiredOperation := isManagedPostgresLifecycleOperationType(op.Type) ||
		op.Type == model.OperationTypeDatabaseSourceRetire || op.Type == pgimage.OperationType || op.Type == model.OperationTypeDatabaseResize || model.IsAppRequestResize(op.Type)
	if desiredSpec != nil && !immutableDesiredOperation {
		op.DesiredSpec = cloneAppSpec(desiredSpec)
	}
	if desiredSource != nil && !immutableDesiredOperation {
		op.DesiredSource = cloneAppSource(desiredSource)
	}
	if desiredOriginSource != nil && !immutableDesiredOperation {
		op.DesiredOriginSource = cloneAppSource(desiredOriginSource)
	}

	now := time.Now().UTC()
	op.Status = model.OperationStatusCompleted
	op.UpdatedAt = now
	op.CompletedAt = &now
	op.ManifestPath = manifestPath
	op.ResultMessage = strings.TrimSpace(message)
	if op.StartedAt == nil {
		op.StartedAt = &now
	}

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if guard != nil && guard.ConstraintPolicyOnly {
		applyRolloutConstraintPolicy(&app, op)
		if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return model.Operation{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.Operation{}, fmt.Errorf("commit rollout constraint policy: %w", err)
		}
		return op, nil
	}
	if op.DesiredSpec != nil {
		if err := applyGeneratedEnvSpec(op.DesiredSpec, &app.Spec); err != nil {
			return model.Operation{}, err
		}
	}
	if operationAppliesDesiredSpecBackingServices(op) {
		var err error
		switch op.Type {
		case model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume:
			err = s.pgApplyManagedPostgresLifecycleTx(ctx, tx, &app, &op)
		case model.OperationTypeDatabaseResize:
			err = s.pgApplyManagedPostgresResizeTx(ctx, tx, &app, &op)
		case pgimage.OperationType:
			err = s.pgApplyPostgresImageMigration(ctx, tx, &app, &op)
		case model.OperationTypeDatabaseSourceRetire:
			err = s.pgValidateSourceRetirementCompletion(ctx, tx, &app, &op)
		default:
			err = s.pgApplyDesiredSpecBackingServicesTx(ctx, tx, &app, op.DesiredSpec)
		}
		if err != nil {
			return model.Operation{}, err
		}
	}
	if err := applyOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, err
	}

	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if op.Type != model.OperationTypeDatabaseSourceRetire && op.Type != model.OperationTypeDatabaseResize && op.Type != pgimage.OperationType {
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgUpdateAppImageTrackingDeployedTx(ctx, tx, op, now); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgSyncStableReleaseForCompletedDeployTx(ctx, tx, app, op, now); err != nil {
			return model.Operation{}, err
		}
	}
	if op.Type == model.OperationTypeDelete {
		if err := s.pgDeleteAppDomainsByAppTx(ctx, tx, app.ID); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgDeleteServiceBindingsByAppTx(ctx, tx, app.ID); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgDeleteOwnedBackingServicesByAppTx(ctx, tx, app.ID); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgTryFinalizeRequestedProjectDeleteTx(ctx, tx, app.ProjectID); err != nil {
			return model.Operation{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit complete operation transaction: %w", err)
	}
	return op, nil
}

func (s *Store) pgUpdateOperationProgress(id, message string) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin operation progress transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if !operationCanUpdateProgress(op) {
		return model.Operation{}, ErrConflict
	}

	now := time.Now().UTC()
	op.ResultMessage = strings.TrimSpace(message)
	op.UpdatedAt = now

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, err
	}

	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit operation progress transaction: %w", err)
	}
	return op, nil
}

func (s *Store) pgFailOperationGuarded(id, message string, guard *operationFinalizationGuard) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin fail operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if (op.Type == model.OperationTypeDatabaseSourceRetire || op.Type == model.OperationTypeDatabaseReplicaRetire || op.Type == pgimage.OperationType) && op.Status == model.OperationStatusRunning && guard == nil {
		return model.Operation{}, ErrConflict
	}

	if guard != nil {
		currentApp, e := s.pgGetAppTx(ctx, tx, op.AppID, true)
		if e != nil {
			return model.Operation{}, e
		}
		if e = validateOperationFinalization(op, currentApp, guard); e != nil {
			return model.Operation{}, e
		}
	}
	now := time.Now().UTC()
	op.Status = model.OperationStatusFailed
	op.UpdatedAt = now
	op.CompletedAt = &now
	op.ErrorMessage = strings.TrimSpace(message)
	op.ResultMessage = strings.TrimSpace(message)
	if op.StartedAt == nil {
		op.StartedAt = &now
	}

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	applyFailedOperationToAppModel(&app, &op)

	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit fail operation transaction: %w", err)
	}
	return op, nil
}

// The internal queue may cancel only a deploy. API calls always supply the
// authenticated actor, whose scope is verified in this same transaction.
func (s *Store) pgCancelOperation(id, message string, actor *model.Principal) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin cancel operation transaction: %w", err)
	}
	defer tx.Rollback()
	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if actor == nil && op.Type != model.OperationTypeDeploy {
		return model.Operation{}, ErrConflict
	}
	if actor != nil && !operationcancel.AllowsTenant(*actor, op) {
		return model.Operation{}, operationcancel.ErrNotVisible
	}
	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if actor != nil && !operationcancel.AllowsApp(*actor, app) {
		return model.Operation{}, operationcancel.ErrNotVisible
	}
	op, allowed := operationcancel.Transition(op, message, time.Now().UTC())
	if !allowed {
		return model.Operation{}, ErrConflict
	}
	applyCanceledOperationToAppModel(&app, &op)
	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := s.notifyOperationTx(ctx, tx, op.ID); err != nil {
		return model.Operation{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit cancel operation transaction: %w", err)
	}
	return op, nil
}

func (s *Store) pgFailAssignedAgentOperation(id, runtimeID, message string) (model.Operation, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, false, fmt.Errorf("begin fail assigned agent operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, false, mapDBErr(err)
	}
	if op.Status != model.OperationStatusWaitingAgent || strings.TrimSpace(op.AssignedRuntimeID) != strings.TrimSpace(runtimeID) {
		return op, false, nil
	}

	now := time.Now().UTC()
	op.Status = model.OperationStatusFailed
	op.UpdatedAt = now
	op.CompletedAt = &now
	op.ErrorMessage = strings.TrimSpace(message)
	if op.StartedAt == nil {
		op.StartedAt = &now
	}

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, false, mapDBErr(err)
	}
	applyFailedOperationToAppModel(&app, &op)
	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, false, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, false, err
	}
	if err := s.pgFinalizeAssignedAgentReleaseFailureTx(ctx, tx, op, now, message); err != nil {
		return model.Operation{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, false, fmt.Errorf("commit fail assigned agent operation transaction: %w", err)
	}
	return op, true, nil
}

func (s *Store) pgFinalizeAssignedAgentReleaseFailureTx(ctx context.Context, tx *sql.Tx, op model.Operation, now time.Time, message string) error {
	attempt, found, err := pgFindReleaseAttemptForOperationTx(ctx, tx, op.ID)
	if err != nil {
		return err
	}
	attemptID := ""
	if found {
		attemptID = strings.TrimSpace(attempt.ID)
	}

	evidence := normalizeOperationEvidence(model.OperationEvidence{
		TenantID:         op.TenantID,
		AppID:            op.AppID,
		OperationID:      op.ID,
		ReleaseAttemptID: attemptID,
		Type:             model.OperationEvidenceTypeOperationFailed,
		Source:           model.OperationEvidenceSourceController,
		Severity:         model.OperationEvidenceSeverityError,
		Confidence:       model.OperationEvidenceConfidenceConfirmed,
		SubjectKind:      "agent_operation_preflight",
		SubjectName:      strings.TrimSpace(op.AssignedRuntimeID),
		ObservedAt:       now,
		CollectedAt:      now,
		Summary:          "agent operation refused before apply",
		Message:          strings.TrimSpace(message),
		Reason:           "zero_downtime_preflight_refused",
		FinishedAt:       &now,
		RedactionStatus:  model.OperationEvidenceRedactionRedacted,
		Payload: map[string]any{
			"operation_type": op.Type,
			"runtime_id":     strings.TrimSpace(op.AssignedRuntimeID),
		},
	})
	payloadJSON, err := marshalJSON(evidence.Payload)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_operation_evidence (
	id, tenant_id, project_id, app_id, operation_id, release_attempt_id, evidence_type, source,
	severity, confidence, subject_kind, subject_name, subject_namespace, subject_uid,
	observed_at, collected_at, summary, message, reason, exit_code, started_at, finished_at,
	container_name, pod_name, deployment_name, replica_set_name, node_name, redaction_status,
	payload_json, payload_version, created_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19, $20, $21, $22,
	$23, $24, $25, $26, $27, $28,
	$29, $30, $31
)`,
		evidence.ID, evidence.TenantID, evidence.ProjectID, evidence.AppID, evidence.OperationID, evidence.ReleaseAttemptID, evidence.Type, evidence.Source,
		evidence.Severity, evidence.Confidence, evidence.SubjectKind, evidence.SubjectName, evidence.SubjectNamespace, evidence.SubjectUID,
		evidence.ObservedAt, evidence.CollectedAt, evidence.Summary, evidence.Message, evidence.Reason, evidence.ExitCode, evidence.StartedAt, evidence.FinishedAt,
		evidence.ContainerName, evidence.PodName, evidence.DeploymentName, evidence.ReplicaSetName, evidence.NodeName, evidence.RedactionStatus,
		payloadJSON, evidence.PayloadVersion, evidence.CreatedAt,
	); err != nil {
		return mapDBErr(err)
	}
	if err := pruneOperationEvidenceTx(ctx, tx, evidence); err != nil {
		return err
	}
	if !found || releaseAttemptTerminal(attempt.Status) {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_release_attempts
SET status = $2,
	confidence = $3,
	failure_operation_id = $4,
	failure_evidence_id = $5,
	summary = $6,
	finished_at = $7,
	updated_at = $7
WHERE id = $1
`, attempt.ID, model.ReleaseAttemptStatusFailed, evidence.Confidence, op.ID, evidence.ID, strings.TrimSpace(message), now); err != nil {
		return mapDBErr(err)
	}

	step := normalizeReleaseStep(model.ReleaseStep{
		TenantID:         op.TenantID,
		ReleaseAttemptID: attempt.ID,
		OperationID:      op.ID,
		Type:             model.ReleaseStepTypeFinalize,
		Status:           model.ReleaseStepStatusFailed,
		StartedAt:        now,
		FinishedAt:       &now,
		Summary:          strings.TrimSpace(message),
		EvidenceID:       evidence.ID,
		Payload: map[string]any{
			"reason":     "zero_downtime_preflight_refused",
			"runtime_id": strings.TrimSpace(op.AssignedRuntimeID),
		},
	})
	stepPayloadJSON, err := marshalJSON(step.Payload)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_release_steps (
	id, tenant_id, release_attempt_id, operation_id, step_type, status, started_at,
	finished_at, summary, evidence_id, payload_json, created_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12
)`,
		step.ID, step.TenantID, step.ReleaseAttemptID, step.OperationID, step.Type, step.Status, step.StartedAt,
		step.FinishedAt, step.Summary, step.EvidenceID, stepPayloadJSON, step.CreatedAt,
	); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func pgFindReleaseAttemptForOperationTx(ctx context.Context, tx *sql.Tx, operationID string) (model.ReleaseAttempt, bool, error) {
	item, err := scanReleaseAttempt(tx.QueryRowContext(ctx, `
SELECT `+releaseAttemptSelectColumns+`
FROM fugue_release_attempts ra
WHERE ra.source_operation_id = $1
   OR ra.root_operation_id = $1
   OR ra.failure_operation_id = $1
   OR EXISTS (
       SELECT 1
       FROM fugue_release_steps rs
       WHERE rs.release_attempt_id = ra.id
         AND rs.operation_id = $1
   )
ORDER BY ra.started_at DESC, ra.id DESC
LIMIT 1
FOR UPDATE
`, strings.TrimSpace(operationID)))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.ReleaseAttempt{}, false, nil
		}
		return model.ReleaseAttempt{}, false, mapDBErr(err)
	}
	return item, true, nil
}

func (s *Store) pgListAssignedOperations(runtimeID string) ([]model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE assigned_runtime_id = $1
  AND status = $2
ORDER BY created_at ASC
`, runtimeID, model.OperationStatusWaitingAgent)
	if err != nil {
		return nil, fmt.Errorf("list assigned operations: %w", err)
	}
	defer rows.Close()

	ops := make([]model.Operation, 0)
	for rows.Next() {
		op, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate assigned operations: %w", err)
	}
	return ops, nil
}

func (s *Store) pgRequeueManagedOperationGuarded(id, message string, guard *operationFinalizationGuard) (model.Operation, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, fmt.Errorf("begin requeue operation transaction: %w", err)
	}
	defer tx.Rollback()

	op, err := s.pgGetOperationTx(ctx, tx, id, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if !isRequeueableManagedOperation(op) {
		return model.Operation{}, ErrConflict
	}

	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, mapDBErr(err)
	}

	if err := validateOperationFinalization(op, app, guard); err != nil {
		return model.Operation{}, err
	}

	requeueManagedOperationState(&op, message)
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
		return model.Operation{}, err
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := s.notifyOperationTx(ctx, tx, op.ID); err != nil {
		return model.Operation{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, fmt.Errorf("commit requeue operation transaction: %w", err)
	}
	return op, nil
}

func (s *Store) pgRequeueInFlightManagedOperations(message string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin bulk requeue transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
SELECT id
FROM fugue_operations
WHERE status = $1
  AND execution_mode = $2
ORDER BY created_at ASC
FOR UPDATE
`, model.OperationStatusRunning, model.ExecutionModeManaged)
	if err != nil {
		return 0, fmt.Errorf("list in-flight managed operations: %w", err)
	}
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan in-flight managed operation id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate in-flight managed operations: %w", err)
	}
	rows.Close()

	requeued := 0
	for _, id := range ids {
		op, err := s.pgGetOperationTx(ctx, tx, id, true)
		if err != nil {
			return 0, mapDBErr(err)
		}
		if !isRequeueableManagedOperation(op) {
			continue
		}
		app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
		if err != nil {
			return 0, mapDBErr(err)
		}
		requeueManagedOperationState(&op, message)
		if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
			return 0, err
		}
		if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
			return 0, err
		}
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return 0, err
		}
		if err := s.notifyOperationTx(ctx, tx, op.ID); err != nil {
			return 0, err
		}
		requeued++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit bulk requeue transaction: %w", err)
	}
	return requeued, nil
}

type sqlExecContexter interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (s *Store) pgAppendAuditEvent(event model.AuditEvent) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return s.pgAppendAuditEventTx(ctx, s.db, event)
}

func (s *Store) pgAppendAuditEventTx(ctx context.Context, exec sqlExecContexter, event model.AuditEvent) error {
	if event.ID == "" {
		event.ID = model.NewID("audit")
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}
	metadataJSON, err := marshalNullableJSON(event.Metadata)
	if err != nil {
		return err
	}
	provenanceJSON, err := marshalJSON(event.Provenance)
	if err != nil {
		return err
	}
	_, err = exec.ExecContext(ctx, `
	INSERT INTO fugue_audit_events (
		id, tenant_id, actor_type, actor_id, action, target_type, target_id,
		metadata_json, chain_id, chain_sequence, previous_hash, event_hash,
		provenance_json, created_at
	)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
	`, event.ID, nullIfEmpty(event.TenantID), event.ActorType, event.ActorID, event.Action, event.TargetType, event.TargetID,
		metadataJSON, event.ChainID, event.ChainSequence, event.PreviousHash, event.EventHash, provenanceJSON, event.CreatedAt)
	if err != nil {
		return fmt.Errorf("append audit event: %w", err)
	}
	return nil
}

func (s *Store) pgListAuditEvents(tenantID string, platformAdmin bool, limit int) ([]model.AuditEvent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	query := `
SELECT id, tenant_id, actor_type, actor_id, action, target_type, target_id,
	metadata_json, chain_id, chain_sequence, previous_hash, event_hash, provenance_json, created_at
FROM fugue_audit_events
`
	args := make([]any, 0, 1)
	if !platformAdmin {
		query += ` WHERE tenant_id = $1 OR tenant_id IS NULL`
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at DESC`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(` LIMIT $%d`, len(args))
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list audit events: %w", err)
	}
	defer rows.Close()

	events := make([]model.AuditEvent, 0)
	for rows.Next() {
		event, err := scanAuditEvent(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit events: %w", err)
	}
	return events, nil
}

func (s *Store) pgTenantExistsTx(ctx context.Context, tx *sql.Tx, tenantID string) (bool, error) {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_tenants WHERE id = $1)`, tenantID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check tenant %s exists: %w", tenantID, err)
	}
	return exists, nil
}

func (s *Store) pgProjectBelongsToTenantTx(ctx context.Context, tx *sql.Tx, projectID, tenantID string) (bool, error) {
	var exists bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_projects
	WHERE id = $1 AND tenant_id = $2
)
`, projectID, tenantID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check project %s belongs to tenant %s: %w", projectID, tenantID, err)
	}
	return exists, nil
}

func (s *Store) pgProjectDeleteRequestedTx(ctx context.Context, tx *sql.Tx, projectID string) (bool, error) {
	var deleteRequestedAt sql.NullTime
	if err := tx.QueryRowContext(ctx, `
SELECT delete_requested_at
FROM fugue_projects
WHERE id = $1
`, projectID).Scan(&deleteRequestedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("read project delete request for %s: %w", projectID, err)
	}
	return deleteRequestedAt.Valid, nil
}

func (s *Store) pgDeleteProjectTx(ctx context.Context, tx *sql.Tx, project model.Project) error {
	if live, err := s.pgProjectHasLiveResourcesTx(ctx, tx, project.ID); err != nil {
		return err
	} else if live {
		return ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_idempotency_keys WHERE app_id IN (SELECT id FROM fugue_apps WHERE project_id = $1)`, project.ID); err != nil {
		return fmt.Errorf("delete project idempotency results: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_projects WHERE id = $1`, project.ID); err != nil {
		return fmt.Errorf("delete project %s: %w", project.ID, err)
	}
	return nil
}

func (s *Store) pgProjectHasLiveAppsTx(ctx context.Context, tx *sql.Tx, projectID string) (bool, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
WHERE project_id = $1
`, projectID)
	if err != nil {
		return false, fmt.Errorf("query apps for project %s: %w", projectID, err)
	}
	defer rows.Close()

	for rows.Next() {
		app, err := scanApp(rows)
		if err != nil {
			return false, err
		}
		normalizeAppStatusForRead(&app)
		if !isDeletedApp(app) {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("iterate apps for project %s: %w", projectID, err)
	}
	return false, nil
}

func (s *Store) pgProjectHasLiveResourcesTx(ctx context.Context, tx *sql.Tx, projectID string) (bool, error) {
	hasApps, err := s.pgProjectHasLiveAppsTx(ctx, tx, projectID)
	if err != nil {
		return false, fmt.Errorf("check live apps for project %s: %w", projectID, err)
	}
	if hasApps {
		return true, nil
	}

	var hasServices bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_backing_services
	WHERE project_id = $1
)
`, projectID).Scan(&hasServices); err != nil {
		return false, fmt.Errorf("check backing services for project %s: %w", projectID, err)
	}
	return hasServices, nil
}

func (s *Store) pgDeleteUnboundBackingServicesByProjectTx(ctx context.Context, tx *sql.Tx, projectID string) error {
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_backing_services AS service
WHERE service.project_id = $1
  AND NOT EXISTS (
  	SELECT 1
  	FROM fugue_service_bindings AS binding
  	WHERE binding.service_id = service.id
  )
`, projectID); err != nil {
		return fmt.Errorf("delete unbound backing services for project %s: %w", projectID, err)
	}
	return nil
}

func (s *Store) pgTryFinalizeRequestedProjectDeleteTx(ctx context.Context, tx *sql.Tx, projectID string) error {
	project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, projectID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return mapDBErr(err)
	}
	deleteRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, project.ID)
	if err != nil {
		return err
	}
	if !deleteRequested {
		return nil
	}

	hasLiveApps, err := s.pgProjectHasLiveAppsTx(ctx, tx, project.ID)
	if err != nil {
		return fmt.Errorf("check live apps for requested project delete %s: %w", project.ID, err)
	}
	if hasLiveApps {
		return nil
	}

	if err := s.pgDeleteUnboundBackingServicesByProjectTx(ctx, tx, project.ID); err != nil {
		return err
	}
	if live, err := s.pgProjectHasLiveResourcesTx(ctx, tx, project.ID); err != nil {
		return err
	} else if live {
		return nil
	}

	if err := s.pgDeleteProjectTx(ctx, tx, project); err != nil {
		return err
	}
	return s.pgAppendAuditEventTx(ctx, tx, projectDeleteFinalizedAuditEvent(project))
}

func (s *Store) pgRuntimeVisibleToTenantTx(ctx context.Context, tx *sql.Tx, runtimeID, tenantID string) (bool, error) {
	if strings.TrimSpace(runtimeID) == "" {
		return false, nil
	}

	var runtimeType string
	var accessMode string
	var owner sql.NullString
	if err := tx.QueryRowContext(ctx, `
	SELECT type, access_mode, tenant_id
FROM fugue_runtimes
WHERE id = $1
`, runtimeID).Scan(&runtimeType, &accessMode, &owner); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("query runtime %s access: %w", runtimeID, err)
	}
	if runtimeType == model.RuntimeTypeManagedShared {
		return true, nil
	}
	if owner.Valid && owner.String == tenantID && tenantID != "" {
		return true, nil
	}
	switch normalizeRuntimeAccessMode(runtimeType, accessMode) {
	case model.RuntimeAccessModePlatformShared, model.RuntimeAccessModePublic:
		return true, nil
	}
	if strings.TrimSpace(tenantID) == "" {
		return false, nil
	}

	var granted bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_runtime_access_grants
	WHERE runtime_id = $1
	  AND tenant_id = $2
)
`, runtimeID, tenantID).Scan(&granted); err != nil {
		return false, fmt.Errorf("query runtime %s grant for tenant %s: %w", runtimeID, tenantID, err)
	}
	return granted, nil
}

func (s *Store) pgRuntimeUsableForAppOperationTx(ctx context.Context, tx *sql.Tx, app model.App, runtimeID, tenantID string) (bool, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false, nil
	}
	visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, runtimeID, tenantID)
	if err != nil {
		return false, err
	}
	if visible {
		return true, nil
	}
	if !appReferencesRuntime(app, runtimeID) {
		return false, nil
	}

	var exists bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_runtimes
	WHERE id = $1
)
`, runtimeID).Scan(&exists); err != nil {
		return false, fmt.Errorf("query runtime %s existence: %w", runtimeID, err)
	}
	return exists, nil
}

func (s *Store) pgRuntimeTypeTx(ctx context.Context, tx *sql.Tx, runtimeID string) (string, error) {
	if strings.TrimSpace(runtimeID) == "" {
		return "", nil
	}
	var runtimeType string
	if err := tx.QueryRowContext(ctx, `SELECT type FROM fugue_runtimes WHERE id = $1`, runtimeID).Scan(&runtimeType); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", fmt.Errorf("query runtime %s type: %w", runtimeID, err)
	}
	return runtimeType, nil
}

func (s *Store) pgRuntimeVisibleToTenant(runtimeID, tenantID string, platformAdmin bool) (bool, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if platformAdmin {
		var exists bool
		if err := s.db.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_runtimes
	WHERE id = $1
)
`, runtimeID).Scan(&exists); err != nil {
			return false, fmt.Errorf("check runtime %s exists: %w", runtimeID, err)
		}
		return exists, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin runtime visibility transaction: %w", err)
	}
	defer tx.Rollback()

	visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, runtimeID, tenantID)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit runtime visibility transaction: %w", err)
	}
	return visible, nil
}

func (s *Store) pgListRuntimeAccessGrants(runtimeID string) ([]model.RuntimeAccessGrant, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var exists bool
	if err := s.db.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_runtimes
	WHERE id = $1
)
`, runtimeID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check runtime %s exists: %w", runtimeID, err)
	}
	if !exists {
		return nil, ErrNotFound
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT runtime_id, tenant_id, created_at, updated_at
FROM fugue_runtime_access_grants
WHERE runtime_id = $1
ORDER BY created_at ASC
`, runtimeID)
	if err != nil {
		return nil, fmt.Errorf("list runtime access grants: %w", err)
	}
	defer rows.Close()

	grants := make([]model.RuntimeAccessGrant, 0)
	for rows.Next() {
		grant, err := scanRuntimeAccessGrant(rows)
		if err != nil {
			return nil, err
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runtime access grants: %w", err)
	}
	return grants, nil
}

func (s *Store) pgGrantRuntimeAccess(runtimeID, ownerTenantID, granteeTenantID string) (model.RuntimeAccessGrant, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.RuntimeAccessGrant{}, fmt.Errorf("begin grant runtime access transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.RuntimeAccessGrant{}, err
	}
	if runtimeObj.TenantID == "" || runtimeObj.TenantID != ownerTenantID {
		return model.RuntimeAccessGrant{}, ErrNotFound
	}
	if model.RuntimeIsInternal(runtimeObj) {
		return model.RuntimeAccessGrant{}, ErrInvalidInput
	}
	if granteeTenantID == runtimeObj.TenantID {
		return model.RuntimeAccessGrant{}, ErrInvalidInput
	}

	granteeExists, err := s.pgTenantExistsTx(ctx, tx, granteeTenantID)
	if err != nil {
		return model.RuntimeAccessGrant{}, err
	}
	if !granteeExists {
		return model.RuntimeAccessGrant{}, ErrNotFound
	}

	now := time.Now().UTC()
	grant, err := scanRuntimeAccessGrant(tx.QueryRowContext(ctx, `
INSERT INTO fugue_runtime_access_grants (runtime_id, tenant_id, created_at, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (runtime_id, tenant_id) DO UPDATE SET
	updated_at = EXCLUDED.updated_at
RETURNING runtime_id, tenant_id, created_at, updated_at
`, runtimeID, granteeTenantID, now, now))
	if err != nil {
		return model.RuntimeAccessGrant{}, fmt.Errorf("grant runtime access: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return model.RuntimeAccessGrant{}, fmt.Errorf("commit grant runtime access transaction: %w", err)
	}
	return grant, nil
}

func (s *Store) pgRevokeRuntimeAccess(runtimeID, ownerTenantID, granteeTenantID string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin revoke runtime access transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return false, err
	}
	if runtimeObj.TenantID == "" || runtimeObj.TenantID != ownerTenantID {
		return false, ErrNotFound
	}

	result, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtime_access_grants
WHERE runtime_id = $1
  AND tenant_id = $2
`, runtimeID, granteeTenantID)
	if err != nil {
		return false, fmt.Errorf("revoke runtime access: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit revoke runtime access transaction: %w", err)
	}
	rowsAffected, _ := result.RowsAffected()
	return rowsAffected > 0, nil
}

func (s *Store) pgSetRuntimeAccessMode(runtimeID, ownerTenantID, accessMode string) (model.Runtime, error) {
	accessMode = strings.TrimSpace(accessMode)
	switch accessMode {
	case model.RuntimeAccessModePrivate, model.RuntimeAccessModePublic, model.RuntimeAccessModePlatformShared:
	default:
		return model.Runtime{}, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin set runtime access mode transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	if runtimeObj.TenantID == "" || runtimeObj.TenantID != ownerTenantID {
		return model.Runtime{}, ErrNotFound
	}
	if model.RuntimeIsInternal(runtimeObj) {
		return model.Runtime{}, ErrInvalidInput
	}

	runtimeObj.AccessMode = normalizeRuntimeAccessMode(runtimeObj.Type, accessMode)
	runtimeObj.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateRuntimeTx(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit set runtime access mode transaction: %w", err)
	}
	return runtimeObj, nil
}

func (s *Store) pgSetRuntimePublicOffer(runtimeID, ownerTenantID string, offer model.RuntimePublicOffer) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin set runtime public offer transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	if runtimeObj.TenantID == "" || runtimeObj.TenantID != ownerTenantID {
		return model.Runtime{}, ErrNotFound
	}
	if runtimeObj.Type == model.RuntimeTypeManagedShared {
		return model.Runtime{}, ErrInvalidInput
	}

	runtimeObj.PublicOffer = cloneRuntimePublicOffer(&offer)
	runtimeObj.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateRuntimeTx(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit set runtime public offer transaction: %w", err)
	}
	return runtimeObj, nil
}

func (s *Store) pgSetRuntimePoolMode(runtimeID, poolMode string) (model.Runtime, error) {
	poolMode = strings.TrimSpace(poolMode)
	switch poolMode {
	case model.RuntimePoolModeDedicated, model.RuntimePoolModeInternalShared:
	default:
		return model.Runtime{}, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, fmt.Errorf("begin set runtime pool mode transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := s.pgGetRuntimeTx(ctx, tx, runtimeID, true)
	if err != nil {
		return model.Runtime{}, err
	}
	if runtimeObj.Type != model.RuntimeTypeManagedOwned || runtimeObj.TenantID == "" {
		return model.Runtime{}, ErrInvalidInput
	}

	wasInternal := model.RuntimeIsInternal(runtimeObj)
	runtimeObj.PoolMode = model.NormalizeRuntimePoolMode(runtimeObj.Type, poolMode)
	if runtimeObj.PoolMode == model.RuntimePoolModeInternalShared {
		runtimeObj.AccessMode = model.RuntimeAccessModePlatformShared
		if err := s.pgDeleteRuntimeAccessGrantsTx(ctx, tx, runtimeObj.ID); err != nil {
			return model.Runtime{}, err
		}
	}
	if wasInternal && !model.RuntimeIsInternal(runtimeObj) {
		runtimeObj.AccessMode = model.RuntimeAccessModePrivate
	}
	runtimeObj.ApplyNormalizedScope()
	runtimeObj.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateRuntimeTx(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, err
	}
	if _, err := s.pgUpsertMachineFromRuntimeTx(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, fmt.Errorf("commit set runtime pool mode transaction: %w", err)
	}
	return runtimeObj, nil
}

func (s *Store) pgNextAvailableRuntimeNameTx(ctx context.Context, tx *sql.Tx, tenantID, requested string) (string, error) {
	requested = strings.TrimSpace(requested)
	if requested == "" {
		requested = "node"
	}
	name := requested
	suffix := 2
	for {
		var exists bool
		if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_runtimes
	WHERE COALESCE(tenant_id, '') = COALESCE($1, '')
	  AND lower(name) = lower($2)
)
`, nullIfEmpty(tenantID), name).Scan(&exists); err != nil {
			return "", fmt.Errorf("check runtime name %s exists: %w", name, err)
		}
		if !exists {
			return name, nil
		}
		name = fmt.Sprintf("%s-%d", requested, suffix)
		suffix++
	}
}

func (s *Store) pgGetAppTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.App, error) {
	query := `
	SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
	FROM fugue_apps
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	app, err := scanApp(tx.QueryRowContext(ctx, query, id))
	if err != nil {
		return model.App{}, err
	}
	if err := s.pgHydrateAppBackingServicesWithQueryer(ctx, tx, &app); err != nil {
		return model.App{}, err
	}
	return app, nil
}

func (s *Store) pgGetIdempotencyRecordTx(ctx context.Context, tx *sql.Tx, scope, tenantID, key string, forUpdate bool) (model.IdempotencyRecord, error) {
	query := `
SELECT scope, tenant_id, key, request_hash, status, app_id, operation_id, created_at, updated_at
FROM fugue_idempotency_keys
WHERE scope = $1
  AND tenant_id = $2
  AND key = $3
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	record, err := scanIdempotencyRecord(tx.QueryRowContext(ctx, query, scope, tenantID, key))
	if err != nil {
		return model.IdempotencyRecord{}, err
	}
	return record, nil
}

func (s *Store) pgGetOperationTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.Operation, error) {
	query := `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	op, err := scanOperation(tx.QueryRowContext(ctx, query, id))
	if err != nil {
		return model.Operation{}, err
	}
	return op, nil
}

func (s *Store) pgUpdateOperationTx(ctx context.Context, tx *sql.Tx, op model.Operation) error {
	desiredSpecJSON, err := marshalNullableJSON(op.DesiredSpec)
	if err != nil {
		return err
	}
	desiredSourceJSON, err := marshalOperationSourceState(op)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_operations
SET tenant_id = $2,
	type = $3,
	status = $4,
	execution_mode = $5,
	requested_by_type = $6,
	requested_by_id = $7,
	app_id = $8,
	service_id = $9,
	source_runtime_id = $10,
	target_runtime_id = $11,
	desired_replicas = $12,
	desired_spec_json = $13,
	desired_source_json = $14,
	result_message = $15,
	manifest_path = $16,
	assigned_runtime_id = $17,
	error_message = $18,
	created_at = $19,
	updated_at = $20,
	started_at = $21,
	completed_at = $22
WHERE id = $1
`, op.ID, op.TenantID, op.Type, op.Status, op.ExecutionMode, op.RequestedByType, op.RequestedByID, op.AppID, op.ServiceID, op.SourceRuntimeID, op.TargetRuntimeID, intPointerValue(op.DesiredReplicas), desiredSpecJSON, desiredSourceJSON, op.ResultMessage, op.ManifestPath, op.AssignedRuntimeID, op.ErrorMessage, op.CreatedAt, op.UpdatedAt, op.StartedAt, op.CompletedAt); err != nil {
		return fmt.Errorf("update operation %s: %w", op.ID, err)
	}
	return nil
}

func (s *Store) pgUpdateAppTx(ctx context.Context, tx *sql.Tx, app model.App) error {
	sourceJSON, err := marshalAppSourceState(app)
	if err != nil {
		return err
	}
	routeJSON, err := marshalNullableJSON(app.Route)
	if err != nil {
		return err
	}
	specJSON, err := marshalJSON(app.Spec)
	if err != nil {
		return err
	}
	statusJSON, err := marshalJSON(app.Status)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_apps
SET tenant_id = $2,
	project_id = $3,
	name = $4,
	description = $5,
	source_json = $6,
	route_json = $7,
	spec_json = $8,
	status_json = $9,
	created_at = $10,
	updated_at = $11
WHERE id = $1
`, app.ID, app.TenantID, app.ProjectID, app.Name, app.Description, sourceJSON, routeJSON, specJSON, statusJSON, app.CreatedAt, app.UpdatedAt); err != nil {
		return fmt.Errorf("update app %s: %w", app.ID, err)
	}
	return nil
}

func scanTenant(scanner sqlScanner) (model.Tenant, error) {
	var tenant model.Tenant
	if err := scanner.Scan(&tenant.ID, &tenant.Name, &tenant.Slug, &tenant.Status, &tenant.CreatedAt, &tenant.UpdatedAt); err != nil {
		return model.Tenant{}, err
	}
	return tenant, nil
}

func scanProject(scanner sqlScanner) (model.Project, error) {
	var project model.Project
	var tenantID sql.NullString
	var defaultRuntimeID sql.NullString
	if err := scanner.Scan(&project.ID, &tenantID, &project.Name, &project.Slug, &project.Description, &defaultRuntimeID, &project.CreatedAt, &project.UpdatedAt); err != nil {
		return model.Project{}, err
	}
	project.TenantID = tenantID.String
	project.DefaultRuntimeID = defaultRuntimeID.String
	return project, nil
}

func scanAPIKey(scanner sqlScanner) (model.APIKey, error) {
	var key model.APIKey
	var tenantID sql.NullString
	var status sql.NullString
	var scopesRaw []byte
	var lastUsedAt sql.NullTime
	var disabledAt sql.NullTime
	if err := scanner.Scan(&key.ID, &tenantID, &key.Label, &key.Prefix, &key.Hash, &status, &scopesRaw, &key.CreatedAt, &lastUsedAt, &disabledAt); err != nil {
		return model.APIKey{}, err
	}
	key.TenantID = tenantID.String
	key.Status = normalizeAPIKeyStatus(status.String)
	scopes, err := decodeJSONValue[[]string](scopesRaw)
	if err != nil {
		return model.APIKey{}, err
	}
	key.Scopes = scopes
	if lastUsedAt.Valid {
		key.LastUsedAt = &lastUsedAt.Time
	}
	if disabledAt.Valid {
		key.DisabledAt = &disabledAt.Time
	}
	normalizeAPIKeyForRead(&key)
	return key, nil
}

func scanEnrollmentToken(scanner sqlScanner) (model.EnrollmentToken, error) {
	var token model.EnrollmentToken
	var tenantID sql.NullString
	var usedAt sql.NullTime
	var lastUsedAt sql.NullTime
	if err := scanner.Scan(&token.ID, &tenantID, &token.Label, &token.Prefix, &token.Hash, &token.ExpiresAt, &usedAt, &token.CreatedAt, &lastUsedAt); err != nil {
		return model.EnrollmentToken{}, err
	}
	token.TenantID = tenantID.String
	if usedAt.Valid {
		token.UsedAt = &usedAt.Time
	}
	if lastUsedAt.Valid {
		token.LastUsedAt = &lastUsedAt.Time
	}
	return token, nil
}

func scanNodeKey(scanner sqlScanner) (model.NodeKey, error) {
	var key model.NodeKey
	var tenantID sql.NullString
	var lastUsedAt sql.NullTime
	var revokedAt sql.NullTime
	if err := scanner.Scan(&key.ID, &tenantID, &key.Label, &key.Prefix, &key.Hash, &key.Scope, &key.Status, &key.CreatedAt, &key.UpdatedAt, &lastUsedAt, &revokedAt); err != nil {
		return model.NodeKey{}, err
	}
	key.TenantID = tenantID.String
	key.Scope = model.NormalizeNodeKeyScope(key.Scope)
	if lastUsedAt.Valid {
		key.LastUsedAt = &lastUsedAt.Time
	}
	if revokedAt.Valid {
		key.RevokedAt = &revokedAt.Time
	}
	return key, nil
}

func scanRuntime(scanner sqlScanner) (model.Runtime, error) {
	var runtime model.Runtime
	var tenantID sql.NullString
	var machineName sql.NullString
	var accessMode sql.NullString
	var publicOfferRaw []byte
	var poolMode sql.NullString
	var connectionMode sql.NullString
	var endpoint sql.NullString
	var labelsRaw []byte
	var nodeKeyID sql.NullString
	var clusterNodeName sql.NullString
	var fingerprintPrefix sql.NullString
	var fingerprintHash sql.NullString
	var agentKeyPrefix sql.NullString
	var agentKeyHash sql.NullString
	var lastSeenAt sql.NullTime
	var lastHeartbeatAt sql.NullTime
	if err := scanner.Scan(
		&runtime.ID,
		&tenantID,
		&runtime.Name,
		&machineName,
		&runtime.Type,
		&accessMode,
		&publicOfferRaw,
		&poolMode,
		&connectionMode,
		&runtime.Status,
		&endpoint,
		&labelsRaw,
		&nodeKeyID,
		&clusterNodeName,
		&fingerprintPrefix,
		&fingerprintHash,
		&agentKeyPrefix,
		&agentKeyHash,
		&lastSeenAt,
		&lastHeartbeatAt,
		&runtime.CreatedAt,
		&runtime.UpdatedAt,
	); err != nil {
		return model.Runtime{}, err
	}
	runtime.TenantID = tenantID.String
	runtime.MachineName = machineName.String
	runtime.AccessMode = normalizeRuntimeAccessMode(runtime.Type, accessMode.String)
	publicOffer, err := decodeJSONValue[model.RuntimePublicOffer](publicOfferRaw)
	if err != nil {
		return model.Runtime{}, err
	}
	publicOffer.PriceBook = normalizeRuntimePublicOfferPriceBook(publicOffer.PriceBook)
	if !publicOffer.UpdatedAt.IsZero() || publicOffer.ReferenceMonthlyPriceMicroCents != 0 ||
		publicOffer.Free || publicOffer.FreeCPU || publicOffer.FreeMemory || publicOffer.FreeStorage ||
		publicOffer.ReferenceBundle != (model.BillingResourceSpec{}) ||
		publicOffer.PriceBook != (model.BillingPriceBook{}) {
		runtime.PublicOffer = cloneRuntimePublicOffer(&publicOffer)
	}
	runtime.PoolMode = model.NormalizeRuntimePoolMode(runtime.Type, poolMode.String)
	runtime.ApplyNormalizedScope()
	runtime.ConnectionMode = connectionMode.String
	runtime.Endpoint = endpoint.String
	runtime.NodeKeyID = nodeKeyID.String
	runtime.ClusterNodeName = clusterNodeName.String
	runtime.FingerprintPrefix = fingerprintPrefix.String
	runtime.FingerprintHash = fingerprintHash.String
	runtime.AgentKeyPrefix = agentKeyPrefix.String
	runtime.AgentKeyHash = agentKeyHash.String
	labels, err := decodeJSONValue[map[string]string](labelsRaw)
	if err != nil {
		return model.Runtime{}, err
	}
	runtime.Labels = labels
	if lastSeenAt.Valid {
		runtime.LastSeenAt = &lastSeenAt.Time
	}
	if lastHeartbeatAt.Valid {
		runtime.LastHeartbeatAt = &lastHeartbeatAt.Time
	}
	return runtime, nil
}

func scanRuntimeAccessGrant(scanner sqlScanner) (model.RuntimeAccessGrant, error) {
	var grant model.RuntimeAccessGrant
	if err := scanner.Scan(&grant.RuntimeID, &grant.TenantID, &grant.CreatedAt, &grant.UpdatedAt); err != nil {
		return model.RuntimeAccessGrant{}, err
	}
	return grant, nil
}

func scanApp(scanner sqlScanner) (model.App, error) {
	var app model.App
	var sourceRaw []byte
	var routeRaw []byte
	var specRaw []byte
	var statusRaw []byte
	if err := scanner.Scan(&app.ID, &app.TenantID, &app.ProjectID, &app.Name, &app.Description, &sourceRaw, &routeRaw, &specRaw, &statusRaw, &app.CreatedAt, &app.UpdatedAt); err != nil {
		return model.App{}, err
	}
	originSource, buildSource, err := decodeAppSourceState(sourceRaw)
	if err != nil {
		return model.App{}, err
	}
	route, err := decodeJSONPointer[model.AppRoute](routeRaw)
	if err != nil {
		return model.App{}, err
	}
	spec, err := decodeJSONValue[model.AppSpec](specRaw)
	if err != nil {
		return model.App{}, err
	}
	status, err := decodeJSONValue[model.AppStatus](statusRaw)
	if err != nil {
		return model.App{}, err
	}
	model.SetAppSourceState(&app, originSource, buildSource)
	app.Route = normalizeAppRouteForStore(route)
	app.Spec = spec
	app.Status = status
	model.ApplyAppSpecDefaults(&app.Spec)
	return app, nil
}

func scanIdempotencyRecord(scanner sqlScanner) (model.IdempotencyRecord, error) {
	var record model.IdempotencyRecord
	if err := scanner.Scan(
		&record.Scope,
		&record.TenantID,
		&record.Key,
		&record.RequestHash,
		&record.Status,
		&record.AppID,
		&record.OperationID,
		&record.CreatedAt,
		&record.UpdatedAt,
	); err != nil {
		return model.IdempotencyRecord{}, err
	}
	return record, nil
}

func scanOperation(scanner sqlScanner) (model.Operation, error) {
	var op model.Operation
	var desiredReplicas sql.NullInt64
	var desiredSpecRaw []byte
	var desiredSourceRaw []byte
	var startedAt sql.NullTime
	var completedAt sql.NullTime
	if err := scanner.Scan(&op.ID, &op.TenantID, &op.Type, &op.Status, &op.ExecutionMode, &op.RequestedByType, &op.RequestedByID, &op.AppID, &op.ServiceID, &op.SourceRuntimeID, &op.TargetRuntimeID, &desiredReplicas, &desiredSpecRaw, &desiredSourceRaw, &op.ResultMessage, &op.ManifestPath, &op.AssignedRuntimeID, &op.ErrorMessage, &op.CreatedAt, &op.UpdatedAt, &startedAt, &completedAt); err != nil {
		return model.Operation{}, err
	}
	if desiredReplicas.Valid {
		value := int(desiredReplicas.Int64)
		op.DesiredReplicas = &value
	}
	desiredSpec, err := decodeJSONPointer[model.AppSpec](desiredSpecRaw)
	if err != nil {
		return model.Operation{}, err
	}
	model.ApplyAppSpecDefaults(desiredSpec)
	desiredSource, desiredOriginSource, err := decodeOperationSourceState(desiredSourceRaw)
	if err != nil {
		return model.Operation{}, err
	}
	op.DesiredSpec = desiredSpec
	op.DesiredSource = desiredSource
	op.DesiredOriginSource = desiredOriginSource
	op.ConfigBaseSpec, err = decodeOperationConfigBase(desiredSourceRaw)
	if err != nil {
		return op, err
	}
	op.StorageUnmount, err = decodeOperationStorageUnmount(desiredSourceRaw)
	if err != nil {
		return model.Operation{}, err
	}
	if startedAt.Valid {
		op.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		op.CompletedAt = &completedAt.Time
	}
	return op, nil
}

func scanOperationSummary(scanner sqlScanner) (model.Operation, error) {
	var op model.Operation
	var desiredReplicas sql.NullInt64
	var startedAt sql.NullTime
	var completedAt sql.NullTime
	if err := scanner.Scan(&op.ID, &op.TenantID, &op.Type, &op.Status, &op.ExecutionMode, &op.RequestedByType, &op.RequestedByID, &op.AppID, &op.ServiceID, &op.SourceRuntimeID, &op.TargetRuntimeID, &desiredReplicas, &op.ResultMessage, &op.ManifestPath, &op.AssignedRuntimeID, &op.ErrorMessage, &op.CreatedAt, &op.UpdatedAt, &startedAt, &completedAt); err != nil {
		return model.Operation{}, err
	}
	if desiredReplicas.Valid {
		value := int(desiredReplicas.Int64)
		op.DesiredReplicas = &value
	}
	if startedAt.Valid {
		op.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		op.CompletedAt = &completedAt.Time
	}
	return op, nil
}

func scanImageOperation(scanner sqlScanner) (model.Operation, error) {
	var op model.Operation
	var sourceRaw []byte
	var image sql.NullString
	var startedAt, completedAt sql.NullTime
	if err := scanner.Scan(&op.ID, &op.TenantID, &op.Type, &op.Status, &op.AppID, &image, &sourceRaw, &op.CreatedAt, &op.UpdatedAt, &startedAt, &completedAt); err != nil {
		return model.Operation{}, err
	}
	var err error
	op.DesiredSource, op.DesiredOriginSource, err = decodeOperationSourceState(sourceRaw)
	if err != nil {
		return model.Operation{}, err
	}
	if image.Valid {
		op.DesiredSpec = &model.AppSpec{Image: image.String}
	}
	if startedAt.Valid {
		op.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		op.CompletedAt = &completedAt.Time
	}
	return op, nil
}

func scanAuditEvent(scanner sqlScanner) (model.AuditEvent, error) {
	var event model.AuditEvent
	var tenantID sql.NullString
	var metadataRaw, provenanceRaw []byte
	if err := scanner.Scan(
		&event.ID,
		&tenantID,
		&event.ActorType,
		&event.ActorID,
		&event.Action,
		&event.TargetType,
		&event.TargetID,
		&metadataRaw,
		&event.ChainID,
		&event.ChainSequence,
		&event.PreviousHash,
		&event.EventHash,
		&provenanceRaw,
		&event.CreatedAt,
	); err != nil {
		return model.AuditEvent{}, err
	}
	event.TenantID = tenantID.String
	metadata, err := decodeJSONValue[map[string]string](metadataRaw)
	if err != nil {
		return model.AuditEvent{}, err
	}
	event.Metadata = metadata
	provenance, err := decodeJSONValue[model.PlatformArtifactProvenance](provenanceRaw)
	if err != nil {
		return model.AuditEvent{}, err
	}
	event.Provenance = provenance
	return event, nil
}

func applyOperationToAppModel(app *model.App, op *model.Operation) error {
	now := time.Now().UTC()
	if isDeletedApp(*app) && op.Type != model.OperationTypeDelete {
		return nil
	}
	if op.DesiredSpec != nil {
		preserveAppRightSizingPolicy(op.DesiredSpec, app.Spec)
		if err := applyGeneratedEnvSpec(op.DesiredSpec, &app.Spec); err != nil {
			return err
		}
	}
	switch op.Type {
	case model.OperationTypeAppStorageUnmount:
		if err := applyStorageUnmountOperation(app, *op); err != nil {
			return err
		}
	case model.OperationTypeImport:
		// Import only prepares a build artifact; the deploy operation applies it.
	case model.OperationTypeDeploy:
		if op.DesiredSpec == nil {
			return ErrInvalidInput
		}
		app.Spec = *op.DesiredSpec
		if app.Route != nil {
			if model.AppExposesPublicService(app.Spec) {
				app.Route.ServicePort = model.AppPublicServicePort(app.Spec)
			} else {
				app.Route = nil
			}
		}
		applyOperationSourceStateToApp(app, *op)
		app.Status.Phase = "deployed"
		app.Status.CurrentRuntimeID = app.Spec.RuntimeID
		app.Status.CurrentReplicas = app.Spec.Replicas
		if op.ExecutionMode != model.ExecutionModeManaged {
			app.Status.CurrentReleaseStartedAt = nil
			app.Status.CurrentReleaseReadyAt = nil
		}
	case model.OperationTypeScale:
		if op.DesiredReplicas == nil {
			return ErrInvalidInput
		}
		app.Spec.Replicas = *op.DesiredReplicas
		if *op.DesiredReplicas == 0 {
			app.Status.Phase = "disabled"
		} else {
			app.Status.Phase = "scaled"
		}
		app.Status.CurrentRuntimeID = app.Spec.RuntimeID
		app.Status.CurrentReplicas = *op.DesiredReplicas
		if *op.DesiredReplicas == 0 || op.ExecutionMode != model.ExecutionModeManaged {
			app.Status.CurrentReleaseStartedAt = nil
			app.Status.CurrentReleaseReadyAt = nil
		}
	case model.OperationTypeDelete:
		app.Name = deletedAppName(app.Name, op.ID)
		app.Route = nil
		app.Spec.Replicas = 0
		app.Status.Phase = "deleted"
		app.Status.CurrentRuntimeID = ""
		app.Status.CurrentReplicas = 0
		app.Status.CurrentReleaseStartedAt = nil
		app.Status.CurrentReleaseReadyAt = nil
	case model.OperationTypeMigrate:
		if err := applyCompletedMigrateToAppModel(app, op); err != nil {
			return err
		}
	case model.OperationTypeFailover:
		if err := applyCompletedFailoverToAppModel(app, op); err != nil {
			return err
		}
	case model.OperationTypeDatabaseSwitchover,
		model.OperationTypeDatabaseLocalize, storagerecovery.OperationType:
		if op.DesiredSpec == nil {
			return ErrInvalidInput
		}
		app.Spec = *op.DesiredSpec
	case model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume:
		// The exact backing service lifecycle intent is applied transactionally
		// before this model update. AppSpec must remain untouched.
	case model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType, model.OperationTypeDatabaseResize:
		// The exact runtime target is applied to the backing service in the same
		// transaction. Do not change AppSpec, status, or timestamps.
		return nil
	case model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize:
		return applyAppRequestResize(app, op)
	default:
		return ErrInvalidInput
	}
	if !isManagedPostgresServiceOperation(op.Type) {
		app.Status.LastOperationID = op.ID
		app.Status.LastMessage = op.ResultMessage
	}
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
	return nil
}

func applyInFlightOperationToAppModel(app *model.App, op *model.Operation) error {
	if operationOnlyChangesRolloutConstraints(*app, *op) {
		return nil
	}
	if isManagedPostgresServiceOperation(op.Type) || model.IsAppRequestResize(op.Type) || op.Type == model.OperationTypeAppStorageUnmount {
		return nil
	}
	if isDeletedApp(*app) && op.Type != model.OperationTypeDelete {
		return nil
	}
	phase, err := inFlightOperationPhase(*op)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	app.Status.Phase = phase
	app.Status.LastOperationID = op.ID
	app.Status.LastMessage = effectiveInFlightOperationMessage(*op)
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
	return nil
}

func applyFailedOperationToAppModel(app *model.App, op *model.Operation) {
	if isManagedPostgresServiceOperation(op.Type) || model.IsAppRequestResize(op.Type) {
		return
	}
	if isDeletedApp(*app) && op.Type != model.OperationTypeDelete {
		return
	}
	now := time.Now().UTC()
	if op.Type != model.OperationTypeAppStorageUnmount && !operationOnlyChangesRolloutConstraints(*app, *op) {
		app.Status.Phase = failedPhaseForApp(*app)
	}
	app.Status.LastOperationID = op.ID
	app.Status.LastMessage = strings.TrimSpace(op.ErrorMessage)
	app.Status.LastFailedOperation = model.AppOperationFailureFromOperation(*op)
	app.Status.UpdatedAt = now
	app.UpdatedAt = now
}

func applyCanceledOperationToAppModel(app *model.App, op *model.Operation) {
	if app == nil || isManagedPostgresServiceOperation(op.Type) || model.IsAppRequestResize(op.Type) ||
		op.Type == model.OperationTypeAppStorageUnmount || isDeletedApp(*app) {
		return
	}
	if !operationOnlyChangesRolloutConstraints(*app, *op) {
		if phase, ok := fallbackLiveAppPhase(*app); ok {
			app.Status.Phase = phase
		} else {
			app.Status.Phase = "unknown"
		}
		app.Status.LastFailedOperation = nil
	}
	app.Status.LastOperationID = op.ID
	app.Status.LastMessage = strings.TrimSpace(op.ResultMessage)
	app.Status.UpdatedAt = time.Now().UTC()
	app.UpdatedAt = app.Status.UpdatedAt
}

func sqlPlaceholderList(start, count int) string {
	placeholders := make([]string, 0, count)
	for i := range count {
		placeholders = append(placeholders, fmt.Sprintf("$%d", start+i))
	}
	return strings.Join(placeholders, ", ")
}

func normalizedOperationFilterValues(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, raw := range values {
		for _, value := range strings.Split(raw, ",") {
			value = strings.ToLower(strings.TrimSpace(value))
			if value == "" {
				continue
			}
			if _, ok := seen[value]; ok {
				continue
			}
			seen[value] = struct{}{}
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}
