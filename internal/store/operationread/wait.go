package operationread

import (
	"encoding/json"
	"fmt"
	"strings"

	"fugue/internal/model"
)

// A status without a wait is an explicit non-waiting state. Only NULL comes
// from a writer predating this contract. The compatibility reader is kept here
// so queue decisions and API views never depend on presentation text.
type controllerState struct {
	Status string `json:"status"`
	model.OperationWait
	SchedulingFailure *model.SchedulingFailure `json:"scheduling_failure,omitempty"`
	FailureCode       string                   `json:"failure_code,omitempty"`
}

func MarshalControllerState(op model.Operation) ([]byte, error) {
	state := controllerState{Status: op.Status}
	switch op.Status {
	case model.OperationStatusPending, model.OperationStatusRunning:
		state.OperationWait = op.OperationWait
	case model.OperationStatusFailed:
		state.FailureCode = op.FailureCode
		state.SchedulingFailure = op.SchedulingFailure
	}
	return json.Marshal(state)
}

func readControllerState(op *model.Operation, raw []byte) error {
	if op.Status != model.OperationStatusPending && op.Status != model.OperationStatusRunning && op.Status != model.OperationStatusFailed {
		return nil
	}
	if len(raw) == 0 {
		if op.Status == model.OperationStatusFailed {
			return nil
		}
		op.OperationWait = model.NewOperationWait(legacyWaitReason(*op), op.Status, op.UpdatedAt)
		return nil
	}
	var saved controllerState
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("decode operation controller state: %w", err)
	}
	if saved.Status != op.Status {
		return fmt.Errorf("operation %s controller state does not match status %s", op.ID, op.Status)
	}
	if op.Status == model.OperationStatusFailed {
		op.FailureCode = saved.FailureCode
		op.SchedulingFailure = saved.SchedulingFailure
	} else {
		op.OperationWait = saved.OperationWait
	}
	return nil
}

func legacyWaitReason(op model.Operation) model.OperationWaitReason {
	switch {
	case op.ResultMessage == model.OperationResultCanonicalEdgeConfirmation:
		return model.WaitCanonicalEdge
	case op.Status != model.OperationStatusPending:
		return ""
	case strings.HasPrefix(strings.TrimSpace(op.ResultMessage), model.OperationResultDeployImageReplicationPending):
		return model.WaitImageReplication
	case strings.HasPrefix(op.ResultMessage, model.OperationResultTrafficConfirmationPending):
		return model.WaitTrafficConfirmation
	case strings.HasPrefix(op.ResultMessage, model.OperationResultCanonicalHandoffPending):
		return model.WaitCanonicalHandoff
	default:
		return ""
	}
}
