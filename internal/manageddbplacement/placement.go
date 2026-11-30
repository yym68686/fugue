package manageddbplacement

import (
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/api/resource"
)

var (
	ErrDatabaseNotConfigured       = errors.New("managed postgres is not configured for this app")
	ErrLocalizationRuntimeRequired = errors.New("target runtime_id is required")
)

type RecoveryRequest struct {
	DryRun          bool   `json:"dry_run"`
	TargetRuntimeID string `json:"target_runtime_id"`
	TargetNodeName  string `json:"target_node_name"`
}

type RecoveryPlan struct {
	Action               string   `json:"action"`
	TargetRuntimeID      string   `json:"target_runtime_id"`
	TargetNodeName       string   `json:"target_node_name"`
	Stages               []string `json:"stages"`
	LivePreflightPending bool     `json:"live_preflight_pending"`
}

func PrepareRecovery(app model.App, database *model.AppPostgresSpec, request RecoveryRequest) (model.AppSpec, RecoveryPlan, error) {
	if database == nil {
		return model.AppSpec{}, RecoveryPlan{}, ErrDatabaseNotConfigured
	}
	targetRuntimeID := strings.TrimSpace(request.TargetRuntimeID)
	if targetRuntimeID == "" {
		targetRuntimeID = databaseRuntime(app, database)
	}
	targetNodeName := strings.TrimSpace(request.TargetNodeName)
	desired := app.Spec
	desired.Postgres = model.CloneAppPostgresSpec(database)
	desired.Postgres.RuntimeID = targetRuntimeID
	desired.Postgres.FailoverTargetRuntimeID = ""
	if targetNodeName != "" {
		desired.Postgres.PrimaryNodeName = targetNodeName
	}
	return desired, RecoveryPlan{
		Action: "database-storage-recovery", TargetRuntimeID: targetRuntimeID, TargetNodeName: targetNodeName, LivePreflightPending: true,
		Stages: []string{
			"observe cluster and bound PVC identities",
			"preserve the largest declared storage size",
			"reserve host and LocalPV headroom before bounded source rescue",
			"verify source filesystem and writable primary",
			"replicate and verify destination before promotion",
		},
	}, nil
}

type LocalizationRequest struct {
	TargetNodeName   string `json:"target_node_name"`
	TargetRuntimeID  string `json:"target_runtime_id"`
	StorageSize      string `json:"storage_size"`
	StorageClassName string `json:"storage_class_name"`
}

func PrepareLocalization(app model.App, database *model.AppPostgresSpec, request LocalizationRequest) (model.AppSpec, string, error) {
	if database == nil {
		return model.AppSpec{}, "", ErrDatabaseNotConfigured
	}
	targetRuntimeID := strings.TrimSpace(request.TargetRuntimeID)
	if targetRuntimeID == "" {
		targetRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	if targetRuntimeID == "" {
		return model.AppSpec{}, "", ErrLocalizationRuntimeRequired
	}
	destination := model.CloneAppPostgresSpec(database)
	destination.RuntimeID = targetRuntimeID
	destination.FailoverTargetRuntimeID = ""
	destination.PrimaryNodeName = strings.TrimSpace(request.TargetNodeName)
	destination.PrimaryPlacementPendingRebalance = false
	destination.Instances = 1
	destination.SynchronousReplicas = 0
	if size := strings.TrimSpace(request.StorageSize); size != "" {
		destination.StorageSize = size
	}
	if class := strings.TrimSpace(request.StorageClassName); class != "" {
		destination.StorageClassName = class
	}
	if ManagedPostgresStorageGrowthInPlace(database, destination, databaseRuntime(app, database), targetRuntimeID, request.TargetNodeName) {
		// Capacity growth preserves HA and placement intent.
		size := destination.StorageSize
		destination = model.CloneAppPostgresSpec(database)
		destination.StorageSize = size
	}
	desired := app.Spec
	desired.Postgres = destination
	return desired, targetRuntimeID, nil
}

func databaseRuntime(app model.App, database *model.AppPostgresSpec) string {
	if id := strings.TrimSpace(database.RuntimeID); id != "" {
		return id
	}
	return strings.TrimSpace(app.Spec.RuntimeID)
}

func Status(app model.App, database *model.AppPostgresSpec) model.ManagedPostgresStatus {
	status := model.ManagedPostgresStatus{
		AppID:             app.ID,
		BackupStatus:      "not_configured",
		RestoreStatus:     "not_configured",
		GrantVerification: "not_configured",
		GeneratedAt:       time.Now().UTC(),
	}
	if database == nil {
		return status
	}
	runtimeID := databaseRuntime(app, database)
	status.Enabled = true
	status.ServiceName = strings.TrimSpace(database.ServiceName)
	status.Owner = strings.TrimSpace(database.User)
	status.RuntimeID = runtimeID
	status.FailoverRuntimeID = strings.TrimSpace(database.FailoverTargetRuntimeID)
	status.StorageSize = strings.TrimSpace(database.StorageSize)
	status.StorageClassName = strings.TrimSpace(database.StorageClassName)
	status.Instances = database.Instances
	status.SynchronousReplicas = database.SynchronousReplicas
	status.PrimaryNodeName = strings.TrimSpace(database.PrimaryNodeName)
	status.BackupStatus = "required"
	status.RestoreStatus = "required"
	status.GrantVerification = "required"
	if status.FailoverRuntimeID != "" && database.Instances > 1 {
		status.BackupStatus = "replicated"
		status.RestoreStatus = "standby_ready"
		status.GrantVerification = "pending_after_restore"
	}
	for _, service := range app.BackingServices {
		if strings.TrimSpace(service.OwnerAppID) != strings.TrimSpace(app.ID) {
			continue
		}
		if strings.TrimSpace(service.ID) == "" {
			continue
		}
		status.LastBackup = "managed-postgres://" + strings.TrimSpace(service.ID) + "/last-backup"
		status.LastRestore = "managed-postgres://" + strings.TrimSpace(service.ID) + "/last-restore"
		break
	}
	return status
}

// ManagedPostgresStorageGrowthInPlace separates capacity intent from placement.
// Retaining the existing node pin must not turn an expansion into a migration.
func ManagedPostgresStorageGrowthInPlace(current, desired *model.AppPostgresSpec, sourceRuntimeID, targetRuntimeID, targetNode string) bool {
	if current == nil || desired == nil || strings.TrimSpace(sourceRuntimeID) == "" ||
		strings.TrimSpace(sourceRuntimeID) != strings.TrimSpace(targetRuntimeID) {
		return false
	}
	if node := strings.TrimSpace(targetNode); node != "" && node != strings.TrimSpace(current.PrimaryNodeName) {
		return false
	}
	if strings.TrimSpace(current.StorageClassName) != strings.TrimSpace(desired.StorageClassName) {
		return false
	}
	before, err := resource.ParseQuantity(strings.TrimSpace(current.StorageSize))
	if err != nil || before.Sign() <= 0 {
		return false
	}
	after, err := resource.ParseQuantity(strings.TrimSpace(desired.StorageSize))
	return err == nil && after.Cmp(before) > 0
}
