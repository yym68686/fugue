package backupworker

import (
	"context"
	"fmt"
	"strings"

	"fugue/internal/model"
)

type Engine func(context.Context, model.BackupRun) ([]model.BackupArtifact, error)

// Engines resolves the current target before selecting an engine. A queued run
// can outlive a placement, policy or credential change.
type Engines struct {
	Targets              Targets
	ControlPlaneDatabase Engine
	ControlPlaneSnapshot Engine
	AppDatabase          Engine
	PersistentStorage    Engine
	DataWorkspace        Engine
	Registry             Engine
}

type BackupBackendReader interface {
	BackupBackendForClaim(context.Context, model.BackupRun, string, bool) (model.BackupBackend, error)
}

func (e Engines) Run(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	run, err := e.Targets.RebindAppDatabaseTarget(run)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(run.TenantID) != "" {
		if err := e.Targets.ValidateTarget(run.TenantID, run.ProjectID, run.AppID, run.Target); err != nil {
			return nil, err
		}
		if err := e.Targets.ValidateBackend(run.TenantID, run.BackendID); err != nil {
			return nil, ErrBackendNotAuthorized
		}
	}
	var engine Engine
	switch model.NormalizeBackupTargetType(run.Target.Type) {
	case model.BackupTargetControlPlaneDatabase:
		engine = e.ControlPlaneDatabase
		if run.Target.Engine == model.BackupEngineLonghornSnapshot {
			engine = e.ControlPlaneSnapshot
		}
	case model.BackupTargetAppDatabase:
		engine = e.AppDatabase
	case model.BackupTargetPersistentStorage:
		engine = e.PersistentStorage
	case model.BackupTargetDataWorkspace:
		engine = e.DataWorkspace
	case model.BackupTargetRegistry:
		engine = e.Registry
	default:
		return nil, fmt.Errorf("unsupported_target: %s", run.Target.Type)
	}
	if engine == nil {
		return nil, fmt.Errorf("backup_engine_unavailable: %s", run.Target.Type)
	}
	return engine(ctx, run)
}
