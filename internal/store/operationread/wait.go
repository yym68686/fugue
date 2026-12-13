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
type persistedWait struct {
	Status string `json:"status"`
	model.OperationWait
}

func MarshalWait(op model.Operation) ([]byte, error) {
	return json.Marshal(persistedWait{Status: op.Status, OperationWait: op.OperationWait})
}

func readWait(op *model.Operation, raw []byte) error {
	if op.Status != model.OperationStatusPending && op.Status != model.OperationStatusRunning {
		return nil
	}
	if len(raw) == 0 {
		op.OperationWait = model.NewOperationWait(legacyWaitReason(*op), op.Status, op.UpdatedAt)
		return nil
	}
	var saved persistedWait
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("decode operation wait: %w", err)
	}
	if saved.Status != op.Status {
		return fmt.Errorf("operation %s wait does not match status %s", op.ID, op.Status)
	}
	op.OperationWait = saved.OperationWait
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
