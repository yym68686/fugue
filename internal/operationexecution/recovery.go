package operationexecution

import (
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/storagerecovery"
)

// Recovery describes what may happen to an interrupted managed attempt.
// Resume retains the original ID and journal. Observe allows a read-only
// deployment check before the startup transaction requeues unproven work.
type Recovery string

const (
	Blocked  Recovery = "blocked"
	Requeue  Recovery = "requeue"
	Resume   Recovery = "resume"
	Observe  Recovery = "observe"
	Complete Recovery = "complete"
	Fail     Recovery = "fail"
)

// ErrUnsettled retains the current attempt until an authoritative observation.
// Domain errors can wrap this marker without changing controller dispatch.
var ErrUnsettled = errors.New("mutation awaits verification")

// Journaled mutations use a managed executor on both first dispatch and recovery.
func Journaled(kind string) bool {
	switch kind {
	case model.OperationTypeDatabaseResize, pgimage.OperationType, model.OperationTypeDatabaseSourceRetire,
		model.OperationTypeDatabaseReplicaRetire, model.OperationTypeAppStorageCapacity, model.OperationTypeAppStorageUnmount:
		return true
	default:
		return model.IsAppInPlaceResize(kind)
	}
}

func OnInterruption(op model.Operation) Recovery {
	if op.Status != model.OperationStatusRunning || op.ExecutionMode != model.ExecutionModeManaged ||
		op.ID == "" || op.TenantID == "" || op.AppID == "" || op.StartedAt == nil || op.StartedAt.IsZero() {
		return Blocked
	}
	if Journaled(op.Type) {
		return Resume
	}
	switch op.Type {
	case model.OperationTypeDeploy:
		if op.DesiredSpec != nil && op.ConfigBaseSpec != nil {
			return Observe
		}
		return Requeue
	case model.OperationTypeProjectTransfer, model.OperationTypeImport, model.OperationTypeScale, model.OperationTypeMigrate, model.OperationTypeDelete,
		model.OperationTypeFailover, model.OperationTypeDatabaseSwitchover, model.OperationTypeDatabaseLocalize,
		model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume, storagerecovery.OperationType:
		return Requeue
	default:
		return Blocked
	}
}

func CanRequeue(op model.Operation) bool {
	action := OnInterruption(op)
	return action == Requeue || action == Observe
}

// SameActiveSnapshot fences administrative and scheduler decisions against
// progress, reassignment, cancellation and replacement. An agent may still
// be waiting for dispatch acknowledgement without a start timestamp.
func SameActiveSnapshot(expected, current model.Operation) bool {
	switch current.Status {
	case model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent:
	default:
		return false
	}
	return expected.Status == current.Status && sameOperation(expected, current) &&
		expected.ExecutionMode == current.ExecutionMode && expected.AssignedRuntimeID == current.AssignedRuntimeID &&
		SameTimestamp(expected.StartedAt, current.StartedAt) && SameTimestamp(&expected.UpdatedAt, &current.UpdatedAt) &&
		expected.WaitReason == current.WaitReason && SameTimestamp(expected.RetryAt, current.RetryAt)
}

func SamePendingSnapshot(expected, current model.Operation) bool {
	return current.Status == model.OperationStatusPending && SameActiveSnapshot(expected, current)
}

func sameOperation(expected, current model.Operation) bool {
	return expected.ID != "" && expected.ID == current.ID && expected.TenantID == current.TenantID &&
		expected.AppID == current.AppID && expected.Type == current.Type && expected.ServiceID == current.ServiceID
}

// SameTimestamp compares optional operation times at PostgreSQL precision.
// An in-memory admission or claim can still carry the original nanoseconds.
func SameTimestamp(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Truncate(time.Microsecond).Equal(b.Truncate(time.Microsecond))
}

// SameAttempt uses PostgreSQL's durable precision. UpdatedAt is deliberately
// absent because a progress update does not transfer execution ownership.
func SameAttempt(expected, current model.Operation) bool {
	return sameOperation(expected, current) &&
		expected.StartedAt != nil && current.StartedAt != nil && !expected.StartedAt.IsZero() &&
		SameTimestamp(expected.StartedAt, current.StartedAt)
}

func OwnsAttempt(expected, current model.Operation) bool {
	return current.Status == model.OperationStatusRunning && current.ExecutionMode == model.ExecutionModeManaged && SameAttempt(expected, current)
}
