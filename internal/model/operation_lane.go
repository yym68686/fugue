package model

import (
	"strings"
	"time"
)

type OperationWaitReason string

const (
	WaitBuilderCapacity     OperationWaitReason = "builder_capacity"
	WaitImageReplication    OperationWaitReason = "image_replication"
	WaitTrafficConfirmation OperationWaitReason = "traffic_confirmation"
	WaitCanonicalEdge       OperationWaitReason = "canonical_edge_confirmation"
	WaitCanonicalHandoff    OperationWaitReason = "canonical_handoff"
)

type OperationWait struct {
	Stage      string              `json:"stage,omitempty"`
	WaitReason OperationWaitReason `json:"wait_reason,omitempty"`
	RetryAt    *time.Time          `json:"retry_at,omitempty"`
}

// NewOperationWait binds the retry deadline once, when this transition is saved.
// A running observation consumes a worker and has no pending retry deadline.
func NewOperationWait(reason OperationWaitReason, status string, at time.Time) OperationWait {
	wait := OperationWait{WaitReason: reason}
	switch reason {
	case WaitBuilderCapacity:
		wait.Stage = "builder_placement"
	case WaitImageReplication:
		wait.Stage = "image_replication"
	case WaitTrafficConfirmation:
		wait.Stage = "traffic_publication"
	case WaitCanonicalEdge:
		wait.Stage = "canonical_edge_confirmation"
	case WaitCanonicalHandoff:
		wait.Stage = "stable_alignment"
	default:
		return OperationWait{}
	}
	if status == OperationStatusPending && !at.IsZero() {
		deadline := at.UTC().Add(30 * time.Second)
		wait.RetryAt = &deadline
	}
	return wait
}

const (
	OperationResultDeployImageReplicationPending = "deploy image replication is pending"
	OperationResultTrafficConfirmationPending    = "traffic publication confirmation is pending"
	OperationResultCanonicalEdgeConfirmation     = OperationResultTrafficConfirmationPending + ": waiting for final Edge confirmation of the ready canonical Service"
	OperationResultCanonicalHandoffPending       = "new release is serving; stable Service handoff or old connection drain is pending"
)

// OperationWaitingForImageReplication reports the recoverable prerequisite
// state persisted when a deploy cannot proceed until its target image cache
// replica is ready.
func OperationWaitingForImageReplication(op Operation) bool {
	return op.Status == OperationStatusPending && op.WaitReason == WaitImageReplication
}

func OperationWaitingForTrafficConfirmation(op Operation) bool {
	return op.Status == OperationStatusPending && (op.WaitReason == WaitTrafficConfirmation || op.WaitReason == WaitCanonicalEdge)
}

func OperationWaitingForCanonicalHandoff(op Operation) bool {
	return op.Status == OperationStatusPending && op.WaitReason == WaitCanonicalHandoff
}

// Unlike the queue helpers, this also describes the running observation.
func OperationObservingCanonicalEdgeConfirmation(op Operation) bool {
	return (op.Status == OperationStatusRunning || op.Status == OperationStatusPending) &&
		op.WaitReason == WaitCanonicalEdge
}

func OperationOccupiesControllerWorker(op Operation) bool {
	return strings.TrimSpace(op.Status) == OperationStatusRunning && strings.TrimSpace(op.ExecutionMode) == ExecutionModeManaged
}
