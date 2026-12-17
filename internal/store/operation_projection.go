package store

import (
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/pgimage"
	"fugue/internal/storagerecovery"
)

// A project transfer or service operation owns its own progress. Its errors
// must never overwrite the app deployment's last operation or failure.
func preservesAppReleaseStatus(operationType string) bool {
	if model.IsAppInPlaceResize(operationType) {
		return true
	}
	switch operationType {
	case model.OperationTypeProjectTransfer, model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType:
		return true
	case model.OperationTypeDatabaseSwitchover,
		model.OperationTypeDatabaseLocalize, storagerecovery.OperationType,
		model.OperationTypeDatabaseSuspend,
		model.OperationTypeDatabaseResume,
		model.OperationTypeDatabaseResize:
		return true
	default:
		return false
	}
}

func operationRequiresManagedController(operationType string) bool {
	switch operationType {
	case model.OperationTypeImport, storagerecovery.OperationType,
		model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume:
		return true
	default:
		return operationexecution.Journaled(operationType)
	}
}
