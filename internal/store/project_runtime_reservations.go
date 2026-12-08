package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/storagerecovery"
	"sort"
	"strings"
	"time"
)

func (s *Store) ListProjectRuntimeReservations(projectID string) ([]model.ProjectRuntimeReservation, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ProjectRuntimeReservation, error) {

		var exists bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_projects WHERE id = $1)`, projectID).Scan(&exists); err != nil {
			return nil, fmt.Errorf("check project %s exists: %w", projectID, err)
		}
		if !exists {
			return nil, ErrNotFound
		}

		rows, err := s.db.QueryContext(ctx, `
SELECT tenant_id, project_id, runtime_id, mode, created_at, updated_at
FROM fugue_project_runtime_reservations
WHERE project_id = $1
ORDER BY created_at ASC, runtime_id ASC
`, projectID)
		if err != nil {
			return nil, fmt.Errorf("list project runtime reservations: %w", err)
		}
		defer rows.Close()

		reservations := make([]model.ProjectRuntimeReservation, 0)
		for rows.Next() {
			reservation, err := scanProjectRuntimeReservation(rows)
			if err != nil {
				return nil, err
			}
			reservations = append(reservations, reservation)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate project runtime reservations: %w", err)
		}
		return reservations, nil
	})
}

func (s *Store) ReserveProjectRuntime(projectID, runtimeID string) (model.ProjectRuntimeReservation, error) {
	projectID = strings.TrimSpace(projectID)
	runtimeID = strings.TrimSpace(runtimeID)
	if projectID == "" || runtimeID == "" {
		return model.ProjectRuntimeReservation{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 15*time.Second, func(ctx context.Context) (model.ProjectRuntimeReservation, error) {

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return model.ProjectRuntimeReservation{}, fmt.Errorf("begin reserve project runtime transaction: %w", err)
		}
		defer tx.Rollback()

		if err := pgLockRuntimeReservationTx(ctx, tx, runtimeID); err != nil {
			return model.ProjectRuntimeReservation{}, err
		}

		project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1
FOR UPDATE
`, projectID))
		if err != nil {
			return model.ProjectRuntimeReservation{}, mapDBErr(err)
		}
		deleteRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, project.ID)
		if err != nil {
			return model.ProjectRuntimeReservation{}, err
		}
		if deleteRequested {
			return model.ProjectRuntimeReservation{}, ErrConflict
		}

		runtimeObj, err := scanRuntime(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE id = $1
FOR UPDATE
`, runtimeID))
		if err != nil {
			return model.ProjectRuntimeReservation{}, mapDBErr(err)
		}
		visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, runtimeID, project.TenantID)
		if err != nil {
			return model.ProjectRuntimeReservation{}, err
		}
		if err := validateProjectRuntimeReservationTarget(project, runtimeObj, visible); err != nil {
			return model.ProjectRuntimeReservation{}, err
		}

		existing, found, err := pgGetProjectRuntimeReservationByRuntimeTx(ctx, tx, runtimeID)
		if err != nil {
			return model.ProjectRuntimeReservation{}, err
		}
		if found {
			if existing.ProjectID != project.ID {
				return model.ProjectRuntimeReservation{}, ErrConflict
			}
			if err := tx.Commit(); err != nil {
				return model.ProjectRuntimeReservation{}, fmt.Errorf("commit reserve project runtime transaction: %w", err)
			}
			return existing, nil
		}

		blocked, err := s.pgRuntimeHasProjectReservationBlockersTx(ctx, tx, project.ID, runtimeID)
		if err != nil {
			return model.ProjectRuntimeReservation{}, err
		}
		if blocked {
			return model.ProjectRuntimeReservation{}, ErrConflict
		}

		now := time.Now().UTC()
		reservation := model.ProjectRuntimeReservation{
			TenantID:  project.TenantID,
			ProjectID: project.ID,
			RuntimeID: runtimeObj.ID,
			Mode:      model.ProjectRuntimeReservationModeExclusive,
			CreatedAt: now,
			UpdatedAt: now,
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_project_runtime_reservations (tenant_id, project_id, runtime_id, mode, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6)
`, reservation.TenantID, reservation.ProjectID, reservation.RuntimeID, reservation.Mode, reservation.CreatedAt, reservation.UpdatedAt); err != nil {
			return model.ProjectRuntimeReservation{}, mapDBErr(err)
		}
		if err := tx.Commit(); err != nil {
			return model.ProjectRuntimeReservation{}, fmt.Errorf("commit reserve project runtime transaction: %w", err)
		}
		return reservation, nil
	})
}

func (s *Store) ValidateAppSpecRuntimeReservations(projectID string, spec model.AppSpec) error {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return ErrInvalidInput
	}
	return s.withTimeout(10*time.Second, func(ctx context.Context) error {

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin validate app spec runtime reservations transaction: %w", err)
		}
		defer tx.Rollback()

		if err := pgValidateAppSpecRuntimeReservationsTx(ctx, tx, projectID, spec); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit validate app spec runtime reservations transaction: %w", err)
		}
		return nil
	})
}

func (s *Store) DeleteProjectRuntimeReservation(projectID, runtimeID string) (model.ProjectRuntimeReservation, error) {
	projectID = strings.TrimSpace(projectID)
	runtimeID = strings.TrimSpace(runtimeID)
	if projectID == "" || runtimeID == "" {
		return model.ProjectRuntimeReservation{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ProjectRuntimeReservation, error) {

		if err := pgLockRuntimeReservationTx(ctx, tx, runtimeID); err != nil {
			return model.ProjectRuntimeReservation{}, err
		}

		reservation, err := scanProjectRuntimeReservation(tx.QueryRowContext(ctx, `
DELETE FROM fugue_project_runtime_reservations
WHERE project_id = $1 AND runtime_id = $2
RETURNING tenant_id, project_id, runtime_id, mode, created_at, updated_at
`, projectID, runtimeID))
		if err != nil {
			return model.ProjectRuntimeReservation{}, mapDBErr(err)
		}
		return reservation, nil
	})
}

func normalizeProjectRuntimeReservation(reservation model.ProjectRuntimeReservation) model.ProjectRuntimeReservation {
	reservation.TenantID = strings.TrimSpace(reservation.TenantID)
	reservation.ProjectID = strings.TrimSpace(reservation.ProjectID)
	reservation.RuntimeID = strings.TrimSpace(reservation.RuntimeID)
	if strings.TrimSpace(reservation.Mode) == "" {
		reservation.Mode = model.ProjectRuntimeReservationModeExclusive
	}
	return reservation
}

func validateProjectRuntimeReservationTarget(project model.Project, runtimeObj model.Runtime, visibleToProjectTenant bool) error {
	if strings.TrimSpace(project.ID) == "" || strings.TrimSpace(runtimeObj.ID) == "" {
		return ErrInvalidInput
	}
	switch strings.TrimSpace(runtimeObj.Type) {
	case model.RuntimeTypeManagedOwned, model.RuntimeTypeExternalOwned:
	default:
		return ErrInvalidInput
	}
	if strings.TrimSpace(project.TenantID) == "" {
		return ErrNotFound
	}
	if runtimeObj.TenantID != project.TenantID {
		if !visibleToProjectTenant {
			return ErrNotFound
		}
	}
	return nil
}

func runtimeHasProjectReservationBlockersState(state *storeProjection, projectID, runtimeID string) bool {
	projectID = strings.TrimSpace(projectID)
	runtimeID = strings.TrimSpace(runtimeID)
	if state == nil || projectID == "" || runtimeID == "" {
		return true
	}

	for _, project := range state.Projects {
		if project.ID == projectID || projectDeleteRequested(state, project.ID) {
			continue
		}
		if strings.TrimSpace(project.DefaultRuntimeID) == runtimeID {
			return true
		}
	}

	for _, app := range state.Apps {
		if app.ProjectID == projectID || isDeletedApp(app) {
			continue
		}
		if appReferencesRuntime(app, runtimeID) {
			return true
		}
	}

	for _, service := range state.BackingServices {
		if service.ProjectID == projectID || isDeletedBackingService(service) || service.Spec.Postgres == nil {
			continue
		}
		for _, postgresRuntimeID := range managedPostgresReferencedRuntimeIDs("", *service.Spec.Postgres) {
			if postgresRuntimeID == runtimeID {
				return true
			}
		}
	}

	for _, op := range state.Operations {
		if !isActiveOperationStatus(op.Status) || !operationReferencesRuntime(op, runtimeID) {
			continue
		}
		if operationProjectIDState(state, op) != projectID {
			return true
		}
	}
	return false
}

func appReferencesRuntime(app model.App, runtimeID string) bool {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false
	}
	if strings.TrimSpace(app.Spec.RuntimeID) == runtimeID {
		return true
	}
	if app.Spec.Failover != nil && strings.TrimSpace(app.Spec.Failover.TargetRuntimeID) == runtimeID {
		return true
	}
	if app.Spec.Postgres != nil {
		for _, postgresRuntimeID := range managedPostgresReferencedRuntimeIDs(app.Spec.RuntimeID, *app.Spec.Postgres) {
			if postgresRuntimeID == runtimeID {
				return true
			}
		}
	}
	for _, service := range app.BackingServices {
		if service.Spec.Postgres == nil {
			continue
		}
		for _, postgresRuntimeID := range managedPostgresReferencedRuntimeIDs(app.Spec.RuntimeID, *service.Spec.Postgres) {
			if postgresRuntimeID == runtimeID {
				return true
			}
		}
	}
	return strings.TrimSpace(app.Status.CurrentRuntimeID) == runtimeID
}

func operationReferencesRuntime(op model.Operation, runtimeID string) bool {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false
	}
	if strings.TrimSpace(op.SourceRuntimeID) == runtimeID ||
		strings.TrimSpace(op.TargetRuntimeID) == runtimeID ||
		strings.TrimSpace(op.AssignedRuntimeID) == runtimeID {
		return true
	}
	if op.DesiredSpec == nil {
		return false
	}
	if strings.TrimSpace(op.DesiredSpec.RuntimeID) == runtimeID {
		return true
	}
	if op.DesiredSpec.Failover != nil && strings.TrimSpace(op.DesiredSpec.Failover.TargetRuntimeID) == runtimeID {
		return true
	}
	if op.DesiredSpec.Postgres != nil {
		for _, postgresRuntimeID := range managedPostgresReferencedRuntimeIDs(op.DesiredSpec.RuntimeID, *op.DesiredSpec.Postgres) {
			if postgresRuntimeID == runtimeID {
				return true
			}
		}
	}
	return false
}

func operationProjectIDState(state *storeProjection, op model.Operation) string {
	index := findApp(state, op.AppID)
	if index < 0 {
		return ""
	}
	return strings.TrimSpace(state.Apps[index].ProjectID)
}

func pgLockRuntimeReservationTx(ctx context.Context, tx *sql.Tx, runtimeID string) error {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return ErrInvalidInput
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, runtimeID); err != nil {
		return fmt.Errorf("lock runtime reservation %s: %w", runtimeID, err)
	}
	return nil
}

func pgGetProjectRuntimeReservationByRuntimeTx(ctx context.Context, tx *sql.Tx, runtimeID string) (model.ProjectRuntimeReservation, bool, error) {
	reservation, err := scanProjectRuntimeReservation(tx.QueryRowContext(ctx, `
SELECT tenant_id, project_id, runtime_id, mode, created_at, updated_at
FROM fugue_project_runtime_reservations
WHERE runtime_id = $1
FOR UPDATE
`, runtimeID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.ProjectRuntimeReservation{}, false, nil
		}
		return model.ProjectRuntimeReservation{}, false, err
	}
	return reservation, true, nil
}

func pgValidateRuntimeReservedForProjectTx(ctx context.Context, tx *sql.Tx, projectID, runtimeID string) error {
	return pgValidateRuntimesReservedForProjectTx(ctx, tx, projectID, []string{runtimeID})
}

func pgValidateRuntimesReservedForProjectTx(ctx context.Context, tx *sql.Tx, projectID string, runtimeIDs []string) error {
	ids := make([]string, 0, len(runtimeIDs))
	seen := make(map[string]struct{}, len(runtimeIDs))
	for _, runtimeID := range runtimeIDs {
		runtimeID = strings.TrimSpace(runtimeID)
		if runtimeID == "" {
			continue
		}
		if _, ok := seen[runtimeID]; ok {
			continue
		}
		seen[runtimeID] = struct{}{}
		ids = append(ids, runtimeID)
	}
	sort.Strings(ids)
	for _, runtimeID := range ids {
		if err := pgLockRuntimeReservationTx(ctx, tx, runtimeID); err != nil {
			return err
		}
		reservation, found, err := pgGetProjectRuntimeReservationByRuntimeTx(ctx, tx, runtimeID)
		if err != nil {
			return err
		}
		if found && reservation.ProjectID != strings.TrimSpace(projectID) {
			return ErrConflict
		}
	}
	return nil
}

func pgValidateAppSpecRuntimeReservationsTx(ctx context.Context, tx *sql.Tx, projectID string, spec model.AppSpec) error {
	runtimeIDs := []string{spec.RuntimeID}
	if spec.Failover != nil {
		runtimeIDs = append(runtimeIDs, spec.Failover.TargetRuntimeID)
	}
	if spec.Postgres != nil {
		runtimeIDs = append(runtimeIDs, managedPostgresReferencedRuntimeIDs(spec.RuntimeID, *spec.Postgres)...)
	}
	return pgValidateRuntimesReservedForProjectTx(ctx, tx, projectID, runtimeIDs)
}

func pgValidateBackingServiceSpecRuntimeReservationsTx(ctx context.Context, tx *sql.Tx, projectID string, spec model.BackingServiceSpec) error {
	if spec.Postgres == nil {
		return nil
	}
	return pgValidateRuntimesReservedForProjectTx(ctx, tx, projectID, managedPostgresReferencedRuntimeIDs("", *spec.Postgres))
}

func pgValidateOperationRuntimeReservationsTx(ctx context.Context, tx *sql.Tx, projectID string, op model.Operation) error {
	switch op.Type {
	case model.OperationTypeImport, model.OperationTypeDeploy, model.OperationTypeMigrate:
		if op.DesiredSpec != nil {
			return pgValidateAppSpecRuntimeReservationsTx(ctx, tx, projectID, *op.DesiredSpec)
		}
		return pgValidateRuntimeReservedForProjectTx(ctx, tx, projectID, op.TargetRuntimeID)
	case model.OperationTypeFailover, model.OperationTypeDatabaseSwitchover, model.OperationTypeDatabaseLocalize, storagerecovery.OperationType:
		runtimeIDs := []string{op.TargetRuntimeID}
		if (op.Type == model.OperationTypeDatabaseLocalize || op.Type == storagerecovery.OperationType) && op.DesiredSpec != nil && op.DesiredSpec.Postgres != nil {
			runtimeIDs = append(runtimeIDs, op.DesiredSpec.Postgres.RuntimeID)
		}
		return pgValidateRuntimesReservedForProjectTx(ctx, tx, projectID, runtimeIDs)
	case model.OperationTypeDatabaseSuspend:
		// Keep suspension available as a capacity-reducing safety operation
		// even when the reservation record has drifted from the live cluster.
		return nil
	case pgimage.OperationType, model.OperationTypeDatabaseResume, model.OperationTypeDatabaseResize:
		if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
			return ErrInvalidInput
		}
		return pgValidateRuntimesReservedForProjectTx(
			ctx,
			tx,
			projectID,
			managedPostgresReferencedRuntimeIDs(op.DesiredSpec.RuntimeID, *op.DesiredSpec.Postgres),
		)
	}
	return nil
}

func (s *Store) pgRuntimeHasProjectReservationBlockersTx(ctx context.Context, tx *sql.Tx, projectID, runtimeID string) (bool, error) {
	state := storeProjection{}

	projectRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
`)
	if err != nil {
		return false, fmt.Errorf("list projects for runtime reservation blockers: %w", err)
	}
	for projectRows.Next() {
		project, err := scanProject(projectRows)
		if err != nil {
			projectRows.Close()
			return false, err
		}
		state.Projects = append(state.Projects, project)
	}
	if err := projectRows.Close(); err != nil {
		return false, err
	}
	if err := projectRows.Err(); err != nil {
		return false, fmt.Errorf("iterate projects for runtime reservation blockers: %w", err)
	}

	appRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json, status_json, created_at, updated_at
FROM fugue_apps
`)
	if err != nil {
		return false, fmt.Errorf("list apps for runtime reservation blockers: %w", err)
	}
	for appRows.Next() {
		app, err := scanApp(appRows)
		if err != nil {
			appRows.Close()
			return false, err
		}
		state.Apps = append(state.Apps, app)
	}
	if err := appRows.Close(); err != nil {
		return false, err
	}
	if err := appRows.Err(); err != nil {
		return false, fmt.Errorf("iterate apps for runtime reservation blockers: %w", err)
	}

	serviceRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at
FROM fugue_backing_services
`)
	if err != nil {
		return false, fmt.Errorf("list backing services for runtime reservation blockers: %w", err)
	}
	for serviceRows.Next() {
		service, err := scanBackingService(serviceRows)
		if err != nil {
			serviceRows.Close()
			return false, err
		}
		state.BackingServices = append(state.BackingServices, service)
	}
	if err := serviceRows.Close(); err != nil {
		return false, err
	}
	if err := serviceRows.Err(); err != nil {
		return false, fmt.Errorf("iterate backing services for runtime reservation blockers: %w", err)
	}

	operationRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, type, status, execution_mode, requested_by_type, requested_by_id, app_id, service_id, source_runtime_id, target_runtime_id, desired_replicas, desired_spec_json, desired_source_json, result_message, manifest_path, assigned_runtime_id, error_message, created_at, updated_at, started_at, completed_at
FROM fugue_operations
`)
	if err != nil {
		return false, fmt.Errorf("list operations for runtime reservation blockers: %w", err)
	}
	for operationRows.Next() {
		op, err := scanOperation(operationRows)
		if err != nil {
			operationRows.Close()
			return false, err
		}
		state.Operations = append(state.Operations, op)
	}
	if err := operationRows.Close(); err != nil {
		return false, err
	}
	if err := operationRows.Err(); err != nil {
		return false, fmt.Errorf("iterate operations for runtime reservation blockers: %w", err)
	}

	return runtimeHasProjectReservationBlockersState(&state, projectID, runtimeID), nil
}

func scanProjectRuntimeReservation(scanner sqlScanner) (model.ProjectRuntimeReservation, error) {
	var reservation model.ProjectRuntimeReservation
	if err := scanner.Scan(&reservation.TenantID, &reservation.ProjectID, &reservation.RuntimeID, &reservation.Mode, &reservation.CreatedAt, &reservation.UpdatedAt); err != nil {
		return model.ProjectRuntimeReservation{}, err
	}
	return normalizeProjectRuntimeReservation(reservation), nil
}
