// Package storetest drives durable test scenarios through production transitions.
package storetest

import (
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store"
)

// Complete runs a pending fixture through its real lane before finishing it.
func Complete(s *store.Store, id, manifestPath, message string) (model.Operation, error) {
	return CompleteWithResult(s, id, manifestPath, message, nil, nil)
}
func CompleteWithResult(s *store.Store, id, manifestPath, message string, spec *model.AppSpec, source *model.AppSource) (model.Operation, error) {
	op, err := s.GetOperation(id)
	if err != nil {
		return model.Operation{}, err
	}
	if op.Status == model.OperationStatusPending {
		var claimed bool
		op, claimed, err = queuetest.Start(s.OperationQueue(), op)
		if err != nil {
			return model.Operation{}, err
		}
		if !claimed {
			return model.Operation{}, fmt.Errorf("fixture %s is blocked in its lane", id)
		}
	}
	return s.CompleteManagedOperationGuarded(op, nil, manifestPath, message, spec, source, nil)
}
