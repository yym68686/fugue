package store

import (
	"errors"

	"fugue/internal/model"
)

// OperationQueue is the Controller's durable queue port. The existing Store
// implementations still perform each transition atomically, including their
// original tenant checks, runtime assignment, and database interlocks.
// Return the restricted adapter; do not import the Controller's queue policy.
func (s *Store) OperationQueue() operationQueueRepository {
	return operationQueueRepository{store: s}
}

type operationQueueRepository struct {
	store *Store
}

func (r operationQueueRepository) ListActiveOperations() ([]model.Operation, error) {
	return r.store.ListActiveOperations()
}

func (r operationQueueRepository) ListAppsMetadataByIDs(ids []string) ([]model.App, error) {
	return r.store.ListAppsMetadataByIDs(ids)
}

func (r operationQueueRepository) ListAppsMetadataByProjectIDs(ids []string) ([]model.App, error) {
	return r.store.ListAppsMetadataByProjectIDs(ids)
}

func (r operationQueueRepository) TryClaimPendingOperation(expected model.Operation) (model.Operation, bool, error) {
	return r.store.pgTryClaimPendingOperation(expected)
}

func (r operationQueueRepository) FailBeforeClaim(expected model.Operation, reason string) (model.Operation, bool, error) {
	if expected.Status != model.OperationStatusPending {
		return model.Operation{}, false, nil
	}
	op, err := r.store.FailActiveOperation(expected, reason)
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		return model.Operation{}, false, nil
	}
	return op, err == nil, err
}

func (r operationQueueRepository) CancelSupersededDeploy(expected model.Operation, reason string) (bool, error) {
	_, err := r.store.pgCancelOperation(expected.ID, reason, nil, &expected)
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}
