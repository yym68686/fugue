package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationexecution"

	"fugue/internal/store"
)

var errOperationPersistenceInterrupted = operationexecution.ErrPersistenceInterrupted

func retryOperationStore(ctx context.Context, delay time.Duration, pending func(int), call func() error) error {
	return operationexecution.RetryPersistence(ctx, delay, pending, call, store.IsTransientOperationError)
}

func (s *Service) operationPersistencePending(id, stage string) func(int) {
	return func(attempt int) {
		if s.Logger != nil {
			s.Logger.Printf("operation %s persistence_pending stage=%s attempt=%d; retaining execution ownership", id, stage, attempt)
		}
	}
}
func (s *Service) ensureOperationStillActiveContext(ctx context.Context, id string) error {
	return retryOperationStore(ctx, time.Second, s.operationPersistencePending(id, "active_check"), func() error { return s.ensureOperationStillActive(id) })
}
func (s *Service) finalizeManagedOperation(ctx context.Context, expected model.Operation, status string, write func() (model.Operation, error)) (model.Operation, error) {
	var result model.Operation
	err := retryOperationStore(ctx, time.Second, s.operationPersistencePending(expected.ID, status), func() error {
		var err error
		result, err = write()
		if errors.Is(err, store.ErrConflict) {
			// A committed transaction can lose its response during a database outage.
			// A same-attempt terminal receipt is success; cancellation or a new attempt
			// is a fence, never permission to overwrite or replay an operation.
			current, readErr := s.Store.GetOperation(expected.ID)
			if readErr != nil {
				return readErr
			}
			if current.Status == status && operationexecution.SameAttempt(expected, current) {
				result = current
				return nil
			}
			return fmt.Errorf("%w: finalization of %s was superseded", errOperationNoLongerActive, expected.ID)
		}
		if errors.Is(err, store.ErrNotFound) {
			return errOperationNoLongerActive
		}
		return err
	})
	return result, err
}

func retryRolloutPersistenceObservation(ctx context.Context, observe func() error) error {
	return operationexecution.ResumeObservation(ctx, observe)
}
