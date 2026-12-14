package operationexecution

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/storagerecovery"
)

func TestInterruptionMatrix(t *testing.T) {
	now := time.Now()
	base := model.Operation{ID: "operation", TenantID: "tenant", AppID: "app", Status: model.OperationStatusRunning, ExecutionMode: model.ExecutionModeManaged, StartedAt: &now, DesiredSpec: &model.AppSpec{}, ConfigBaseSpec: &model.AppSpec{}}
	for want, kinds := range map[Recovery][]string{
		Resume:  {model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize, model.OperationTypeAppMemoryLimitResize, model.OperationTypeDatabaseResize, pgimage.OperationType, model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, model.OperationTypeAppStorageUnmount},
		Observe: {model.OperationTypeDeploy},
		Requeue: {model.OperationTypeImport, model.OperationTypeScale, model.OperationTypeMigrate, model.OperationTypeDelete, model.OperationTypeFailover, model.OperationTypeDatabaseSwitchover, model.OperationTypeDatabaseLocalize, model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume, storagerecovery.OperationType},
		Blocked: {"new-side-effect", model.OperationTypeDataPrewarm, model.OperationTypeDatabaseStorageMigration},
	} {
		for _, kind := range kinds {
			t.Run(kind, func(t *testing.T) {
				op := base
				op.Type = kind
				if got := OnInterruption(op); got != want {
					t.Fatalf("got %s, want %s", got, want)
				}
				if CanRequeue(op) != (want == Requeue || want == Observe) {
					t.Fatal("transaction disagrees with recovery")
				}
				for _, status := range []string{model.OperationStatusCanceled, model.OperationStatusPending, model.OperationStatusCompleted, model.OperationStatusFailed, model.OperationStatusWaitingAgent} {
					other := op
					other.Status = status
					if OnInterruption(other) != Blocked {
						t.Errorf("recovered %s", status)
					}
				}
				op.ExecutionMode = model.ExecutionModeAgent
				if OnInterruption(op) != Blocked {
					t.Fatal("managed recovery took an agent task")
				}
				op = base
				op.Type = kind
				op.StartedAt = nil
				if OnInterruption(op) != Blocked {
					t.Fatal("recovered without attempt identity")
				}
			})
		}
	}
}

func TestManagedAttemptOwnership(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	stored := start.Truncate(time.Microsecond)
	attempt := model.Operation{ID: "operation", Type: model.OperationTypeDatabaseResize, TenantID: "tenant", AppID: "app", ServiceID: "service", StartedAt: &start, Status: model.OperationStatusRunning, ExecutionMode: model.ExecutionModeManaged}
	current := attempt
	current.StartedAt = &stored
	current.UpdatedAt = stored.Add(time.Minute)
	if !OwnsAttempt(attempt, current) {
		t.Fatal("persisting progress with PostgreSQL timestamp precision must preserve the attempt")
	}
	other := current
	other.ServiceID = "other-service"
	if OwnsAttempt(attempt, other) {
		t.Fatal("a worker must not write a different service")
	}
	next := stored.Add(time.Microsecond)
	other = current
	other.StartedAt = &next
	if OwnsAttempt(attempt, other) {
		t.Fatal("a previous worker must not own the restarted attempt")
	}
	current.Status = model.OperationStatusCompleted
	if OwnsAttempt(attempt, current) || !SameAttempt(attempt, current) {
		t.Fatal("a committed receipt identifies the attempt but no longer permits writes")
	}
}

func TestActiveSnapshotFencesDispatchAndReassignment(t *testing.T) {
	now := time.Now().UTC()
	waiting := model.Operation{
		ID: "op", TenantID: "tenant", AppID: "app", Type: model.OperationTypeDeploy,
		Status: model.OperationStatusWaitingAgent, ExecutionMode: model.ExecutionModeAgent,
		AssignedRuntimeID: "runtime", UpdatedAt: now,
	}
	if !SameActiveSnapshot(waiting, waiting) {
		t.Fatal("agent dispatch can be pending acknowledgement without a start timestamp")
	}
	other := waiting
	other.AssignedRuntimeID = "other"
	if SameActiveSnapshot(waiting, other) {
		t.Fatal("a reassigned runtime must invalidate the old dispatch")
	}
	other = waiting
	other.StartedAt = &now
	if SameActiveSnapshot(waiting, other) {
		t.Fatal("an agent acknowledgement must invalidate the old dispatch")
	}
	if OwnsAttempt(waiting, waiting) {
		t.Fatal("waiting for an agent cannot confer managed worker ownership")
	}
}
