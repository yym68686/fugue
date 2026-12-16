package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/sourceimport"
	"fugue/internal/store"
)

var errSafeRolloutCanonicalPending = errors.New(model.OperationResultCanonicalHandoffPending)
var errSafeRolloutCanonicalEdgePending = errors.New(model.OperationResultCanonicalEdgeConfirmation)

func safeRolloutCanonicalPending(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errSafeRolloutCanonicalPending
}

func safeRolloutHandoffProbePending(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("%w: promoted release health probe failed", errSafeRolloutCanonicalPending)
}

type operationWait struct {
	Reason  model.OperationWaitReason
	Message string
}

// Derive both the operation timing outcome and the durable wait from the
// same typed decision. Creation time bounds retries across leadership changes.
func managedOperationWait(op model.Operation, err error) operationWait {
	if op.Type == model.OperationTypeImport && errors.Is(err, sourceimport.ErrBuilderCapacityPending) {
		if !errors.Is(err, context.Canceled) && time.Since(op.CreatedAt) < time.Hour {
			return operationWait{model.WaitBuilderCapacity, err.Error()}
		}
		return operationWait{}
	}
	return safeRolloutPendingResult(err)
}

func safeRolloutPendingResult(err error) operationWait {
	switch {
	case errors.Is(err, errSafeRolloutCanonicalEdgePending):
		return operationWait{model.WaitCanonicalEdge, model.OperationResultCanonicalEdgeConfirmation}
	case errors.Is(err, errSafeRolloutCanonicalPending):
		return operationWait{model.WaitCanonicalHandoff, err.Error()}
	case errors.Is(err, errSafeRolloutTrafficPending):
		return operationWait{model.WaitTrafficConfirmation, model.OperationResultTrafficConfirmationPending}
	default:
		return operationWait{}
	}
}

func (s *Service) recordSafeRolloutCanonicalEdgeWait(ctx context.Context, op model.Operation) error {
	return retryOperationStore(ctx, 0, s.operationPersistencePending(op.ID, "canonical_edge_wait"), func() error {
		err := s.Store.RecordManagedOperationStage(ctx, op, model.WaitCanonicalEdge, model.OperationResultCanonicalEdgeConfirmation)
		if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
			return errOperationNoLongerActive
		}
		return err
	})
}

// Requeue the same fenced operation. The persisted reason and deadline
// survive leadership changes without holding a worker slot.
func (s *Service) deferManagedWait(ctx context.Context, op model.Operation, wait operationWait) error {
	err := retryOperationStore(ctx, 0, s.operationPersistencePending(op.ID, string(wait.Reason)), func() error {
		_, err := s.Store.DeferManagedOperation(op, wait.Reason, wait.Message)
		if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
			return errOperationNoLongerActive
		}
		return err
	})
	if errors.Is(err, errOperationNoLongerActive) {
		return nil
	}
	if err != nil {
		return err
	}
	// The pending state already records the nonterminal attempt. Do not perform
	// an unfenced attempt update after requeue: cancellation may now own it.
	return nil
}

func (s *Service) waitForSafeRolloutCanonicalHandoff(ctx context.Context, op model.Operation, app model.App, releaseID string, err error) error {
	s.recordSafeRolloutReleaseStep(op, app, "stable_alignment", model.ReleaseStepStatusRunning,
		"promoted release is serving; original connection drain or canonical handoff is not verified", releaseID, map[string]any{"error": err.Error()})
	return safeRolloutCanonicalPending(ctx)
}
