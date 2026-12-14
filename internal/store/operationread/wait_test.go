package operationread

import (
	"testing"

	"fugue/internal/model"
)

func TestControllerStateKeepsWaitAndFailureMutuallyExclusive(t *testing.T) {
	op := model.Operation{Status: model.OperationStatusFailed, FailureCode: model.OperationFailureCodeTransient}
	op.WaitReason = model.WaitImageReplication
	raw, err := MarshalControllerState(op)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"status":"failed","failure_code":"transient_dependency"}` {
		t.Fatalf("failure retained a scheduling decision: %s", raw)
	}
	pending := model.Operation{Status: model.OperationStatusPending, FailureCode: op.FailureCode}
	if err := readControllerState(&pending, raw); err == nil {
		t.Fatal("a stale failure cannot be used for a pending operation")
	}
	raw, err = MarshalControllerState(pending)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"status":"pending"}` {
		t.Fatalf("pending operation inherited stale failure information: %s", raw)
	}
}

func TestHistoricalFailureDoesNotInferRetryPolicyFromText(t *testing.T) {
	for _, raw := range [][]byte{nil, []byte(`{"status":"failed"}`)} {
		op := model.Operation{Status: model.OperationStatusFailed, ErrorMessage: "billing balance depleted", ResultMessage: model.OperationResultCanonicalEdgeConfirmation}
		if err := readControllerState(&op, raw); err != nil {
			t.Fatal(err)
		}
		if op.FailureCode != "" || op.WaitReason != "" || op.RetryAt != nil {
			t.Fatalf("unexpected policy inferred from historical text: %q %+v", op.FailureCode, op.OperationWait)
		}
	}
}
