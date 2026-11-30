package backupworker

import (
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/store"
)

var (
	ErrTargetNotAuthorized   = errors.New("tenant-scoped backup target does not belong to tenant")
	ErrTargetRuntimeMismatch = errors.New("backup_target_runtime_mismatch")
	ErrBackendNotAuthorized  = errors.New("tenant-scoped backup backend does not belong to tenant")
)

// TargetStore provides the tenant and current placement facts used by request admission and execution.
type TargetStore interface {
	GetBackupBackend(id, tenantID string, platformAdmin bool) (model.BackupBackend, error)
	GetProject(id string) (model.Project, error)
	GetApp(id string) (model.App, error)
	GetRuntime(id string) (model.Runtime, error)
	RuntimeVisibleToTenant(id, tenantID string, platformAdmin bool) (bool, error)
	GetDataWorkspace(id, tenantID string, platformAdmin bool) (model.DataWorkspace, error)
}

var _ TargetStore = (*store.BackupExecutionWorker)(nil)

type Targets struct{ Store TargetStore }

func TargetRequiresPlatformAdmin(targetType string) bool {
	switch model.NormalizeBackupTargetType(targetType) {
	case model.BackupTargetControlPlaneDatabase, model.BackupTargetRegistry, model.BackupTargetPlatformComponent:
		return true
	default:
		return false
	}
}

func TargetRuntimeMismatchError(targetRuntimeID, currentRuntimeID string) error {
	return fmt.Errorf("%w: target runtime %q does not match current managed postgres runtime %q", ErrTargetRuntimeMismatch, strings.TrimSpace(targetRuntimeID), strings.TrimSpace(currentRuntimeID))
}

func (t Targets) ValidateBackend(tenantID, idOrName string) error {
	tenantID = strings.TrimSpace(tenantID)
	idOrName = strings.TrimSpace(idOrName)
	if idOrName == "" {
		return nil
	}
	if tenantID == "" {
		return ErrBackendNotAuthorized
	}
	backend, err := t.Store.GetBackupBackend(idOrName, tenantID, false)
	if err != nil || backend.TenantID != "" && backend.TenantID != tenantID {
		return ErrBackendNotAuthorized
	}
	return nil
}

func (t Targets) ValidateTarget(tenantID, projectID, appID string, target model.BackupTarget) error {
	tenantID = strings.TrimSpace(tenantID)
	projectID = strings.TrimSpace(projectID)
	appID = strings.TrimSpace(appID)
	target = model.NormalizeBackupTarget(target)
	if tenantID == "" || TargetRequiresPlatformAdmin(target.Type) {
		return ErrTargetNotAuthorized
	}
	if target.TenantID != "" && target.TenantID != tenantID {
		return ErrTargetNotAuthorized
	}
	if projectID != "" && target.ProjectID != "" && projectID != target.ProjectID {
		return ErrTargetNotAuthorized
	}
	if appID != "" && target.AppID != "" && appID != target.AppID {
		return ErrTargetNotAuthorized
	}

	effectiveProjectID := firstNonEmptyString(projectID, target.ProjectID)
	if effectiveProjectID != "" {
		project, err := t.Store.GetProject(effectiveProjectID)
		if err != nil || project.TenantID != tenantID {
			return ErrTargetNotAuthorized
		}
	}

	effectiveAppID := firstNonEmptyString(appID, target.AppID)
	var effectiveApp *model.App
	if effectiveAppID != "" {
		app, err := t.Store.GetApp(effectiveAppID)
		if err != nil || app.TenantID != tenantID {
			return ErrTargetNotAuthorized
		}
		if effectiveProjectID != "" && app.ProjectID != effectiveProjectID {
			return ErrTargetNotAuthorized
		}
		effectiveApp = &app
	}
	if target.RuntimeID != "" {
		if effectiveApp != nil && target.Type == model.BackupTargetAppDatabase && !backupTargetRuntimeMatchesApp(*effectiveApp, target) {
			currentRuntimeID := ""
			if postgres := store.OwnedManagedPostgresSpec(*effectiveApp); postgres != nil {
				currentRuntimeID = firstNonEmptyString(postgres.RuntimeID, effectiveApp.Spec.RuntimeID)
			}
			if currentRuntimeID != "" {
				return TargetRuntimeMismatchError(target.RuntimeID, currentRuntimeID)
			}
		}
		visible, err := t.Store.RuntimeVisibleToTenant(target.RuntimeID, tenantID, false)
		appReferenced := effectiveApp != nil && backupTargetRuntimeMatchesApp(*effectiveApp, target)
		if err != nil {
			return ErrTargetNotAuthorized
		}
		if effectiveApp != nil && backupTargetUsesAppRuntime(target.Type) && !appReferenced {
			return ErrTargetNotAuthorized
		}
		if !visible && appReferenced {
			if _, err := t.Store.GetRuntime(target.RuntimeID); err != nil {
				return ErrTargetNotAuthorized
			}
		}
		if !visible && !appReferenced {
			return ErrTargetNotAuthorized
		}
	}

	workspaceID := strings.TrimSpace(target.WorkspaceID)
	if target.Type == model.BackupTargetDataWorkspace {
		workspaceID = firstNonEmptyString(workspaceID, target.Name)
	}
	if workspaceID != "" {
		workspace, err := t.Store.GetDataWorkspace(workspaceID, tenantID, false)
		if err != nil || workspace.TenantID != tenantID {
			return ErrTargetNotAuthorized
		}
		if effectiveProjectID != "" && workspace.ProjectID != effectiveProjectID {
			return ErrTargetNotAuthorized
		}
	}
	return nil
}

func backupTargetUsesAppRuntime(targetType string) bool {
	switch model.NormalizeBackupTargetType(targetType) {
	case model.BackupTargetAppDatabase, model.BackupTargetPersistentStorage:
		return true
	default:
		return false
	}
}

func backupTargetRuntimeMatchesApp(app model.App, target model.BackupTarget) bool {
	runtimeID := strings.TrimSpace(target.RuntimeID)
	if runtimeID == "" {
		return false
	}
	switch model.NormalizeBackupTargetType(target.Type) {
	case model.BackupTargetAppDatabase:
		postgres := store.OwnedManagedPostgresSpec(app)
		return postgres != nil && runtimeID == firstNonEmptyString(postgres.RuntimeID, app.Spec.RuntimeID)
	case model.BackupTargetPersistentStorage:
		return runtimeID == strings.TrimSpace(app.Spec.RuntimeID) || runtimeID == strings.TrimSpace(app.Status.CurrentRuntimeID)
	default:
		return false
	}
}

// RebindAppDatabaseTarget treats the runtime placement of an app-owned
// database as volatile execution state, not as part of the policy's stable
// authorization identity. Policies and queued retries can outlive a database
// switchover, so resolve the current managed Postgres placement before the
// normal tenant/runtime authorization checks and before producing artifacts.
func (t Targets) RebindAppDatabaseTarget(run model.BackupRun) (model.BackupRun, error) {
	target := model.NormalizeBackupTarget(run.Target)
	if target.Type != model.BackupTargetAppDatabase {
		return run, nil
	}
	appID := firstNonEmptyString(run.AppID, target.AppID)
	if appID == "" {
		return run, nil
	}
	app, err := t.Store.GetApp(appID)
	if err != nil {
		return run, err
	}
	if run.TenantID != "" && strings.TrimSpace(run.TenantID) != strings.TrimSpace(app.TenantID) {
		return run, ErrTargetNotAuthorized
	}
	if run.ProjectID != "" && strings.TrimSpace(run.ProjectID) != strings.TrimSpace(app.ProjectID) {
		return run, ErrTargetNotAuthorized
	}
	if run.AppID != "" && strings.TrimSpace(run.AppID) != strings.TrimSpace(app.ID) {
		return run, ErrTargetNotAuthorized
	}
	if target.TenantID != "" && target.TenantID != app.TenantID {
		return run, ErrTargetNotAuthorized
	}
	if target.ProjectID != "" && target.ProjectID != app.ProjectID {
		return run, ErrTargetNotAuthorized
	}
	if target.AppID != "" && target.AppID != app.ID {
		return run, ErrTargetNotAuthorized
	}
	postgres := store.OwnedManagedPostgresSpec(app)
	if postgres == nil {
		return run, nil
	}
	target.TenantID = app.TenantID
	target.ProjectID = app.ProjectID
	target.AppID = app.ID
	target.Name = firstNonEmptyString(target.Name, app.Name)
	target.RuntimeID = firstNonEmptyString(postgres.RuntimeID, app.Spec.RuntimeID)
	target.ServiceName = firstNonEmptyString(postgres.ServiceName, target.ServiceName)
	target.Database = firstNonEmptyString(postgres.Database, target.Database)
	run.Target = model.NormalizeBackupTarget(target)
	return run, nil
}
