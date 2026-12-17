package store

import (
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/pgimage"
	"reflect"
	"testing"
)

func TestOperationProjectionPreservesIndependentDeployment(t *testing.T) {
	original := model.App{Status: model.AppStatus{Phase: "running", LastOperationID: "release", LastMessage: "serving"}}
	for _, kind := range []string{model.OperationTypeProjectTransfer, model.OperationTypeDatabaseSuspend,
		model.OperationTypeDatabaseResize, model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire,
		pgimage.OperationType, model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize, model.OperationTypeAppMemoryLimitResize} {
		t.Run(kind, func(t *testing.T) {
			if operationexecution.Journaled(kind) && !operationRequiresManagedController(kind) {
				t.Fatal("journaled operation escaped its owner")
			}
			app := original
			op := model.Operation{Type: kind, ID: "other", ErrorMessage: "interrupted"}
			if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(app, original) {
				t.Fatal("in-flight operation replaced release status")
			}
			applyFailedOperationToAppModel(&app, &op)
			if !reflect.DeepEqual(app, original) {
				t.Fatal("failure replaced release status")
			}
			applyCanceledOperationToAppModel(&app, &op)
			if !reflect.DeepEqual(app, original) {
				t.Fatal("cancellation replaced release status")
			}
		})
	}
	app := original
	applyFailedOperationToAppModel(&app, &model.Operation{Type: model.OperationTypeAppStorageUnmount, ID: "unmount", ErrorMessage: "busy"})
	if app.Status.LastOperationID != "unmount" || app.Status.Phase != "running" {
		t.Fatal("storage unmount failure must be visible without changing live phase")
	}
}
