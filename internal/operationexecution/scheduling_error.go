package operationexecution

import "fugue/internal/model"

// SchedulingError travels with the actual failed call. Earlier scheduling
// decisions on a successful path cannot classify a later unrelated failure.
type SchedulingError struct {
	OperationID string
	Failure     model.SchedulingFailure
	Cause       error
}

func (e *SchedulingError) Error() string {
	if e.Failure.Outcome == "observation_failed" {
		return "scheduling observation failed: required placement inputs could not be read; inspect this operation's evidence"
	}
	return e.Cause.Error()
}

func (e *SchedulingError) Unwrap() error { return e.Cause }
