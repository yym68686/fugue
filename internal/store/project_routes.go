package store

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"fugue/internal/model"
	"fugue/internal/projectrouting"
	"fugue/internal/store/internal/projectroutepg"
)

func (s *Store) projectRoutes() projectroutepg.Repository {
	return projectroutepg.New(s.db, mapDBErr)
}

func (s *Store) GetProjectRouteTable(projectID string) (model.ProjectRouteTable, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return model.ProjectRouteTable{}, ErrInvalidInput
	}
	return s.projectRoutes().Get(projectID)
}

func (s *Store) ListProjectRouteTables(tenantID string, platformAdmin bool) ([]model.ProjectRouteTable, error) {
	tenantID = strings.TrimSpace(tenantID)
	return s.projectRoutes().List(tenantID, platformAdmin)
}

func (s *Store) PutProjectRouteTable(projectID string, table model.ProjectRouteTable) (model.ProjectRouteTable, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return model.ProjectRouteTable{}, ErrInvalidInput
	}
	table.ProjectID = projectID
	table = model.NormalizeProjectRouteTable(table)
	return s.projectRoutes().Put(projectID, table, lockProjectForRouteWrite, s.pgListAppsByProjectIDs)
}

func (s *Store) DeleteProjectRouteTable(projectID string) (model.ProjectRouteTable, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return model.ProjectRouteTable{}, ErrInvalidInput
	}
	return s.projectRoutes().Delete(projectID)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func (s *Store) pgGetAppByProjectRoute(hostname, requestPath string, exact bool) (model.App, error) {
	apps, err := s.pgListAppsMetadata("", true)
	if err != nil {
		return model.App{}, err
	}
	tables, err := s.projectRoutes().List("", true)
	if err != nil {
		return model.App{}, err
	}
	app, ok := projectrouting.FindApp(slices.DeleteFunc(apps, isDeletedApp), tables, hostname, requestPath, exact)
	if !ok {
		return model.App{}, ErrNotFound
	}
	return s.pgGetApp(app.ID)
}

func lockProjectForRouteWrite(ctx context.Context, tx *sql.Tx, projectID string) (model.Project, error) {
	return scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, projectID))
}
