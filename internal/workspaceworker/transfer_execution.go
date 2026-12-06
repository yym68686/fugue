package workspaceworker

import (
	"context"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
)

// IdleTransfer identifies the exact transfer version seen by the scheduler.
type IdleTransfer struct {
	ID        string    `json:"id"`
	UpdatedAt time.Time `json:"updated_at"`
}

type MultipartHandle struct {
	ObjectKey string
	UploadID  string
}

// TransferCleanup is the durable cancellation and its original provider
// target. A store must fail closed if it cannot resolve that target; the
// workspace's current backend need not be the one that opened the upload.
type TransferCleanup struct {
	Transfer  IdleTransfer
	ClearPlan bool
	Backend   model.DataBackend
	Multipart []MultipartHandle
}

// TransferExpiryStore is the worker's narrow data boundary. Prepare must
// recheck eligibility and persist cancellation before exposing handles;
// Clear must compare the exact cancellation version. Both mutations must be
// bound to the supplied claim's session, and never run through a pool.
type TransferExpiryStore interface {
	ListIdleTransfers(context.Context, TransferClaim) ([]IdleTransfer, error)
	PrepareIdleTransfer(context.Context, TransferClaim, IdleTransfer) (TransferCleanup, error)
	ClearIdleTransferPlan(context.Context, TransferClaim, IdleTransfer) error
}

// ExecuteTransferExpiry uses the queue's bounded callback to run physical
// cleanup. Preview reads only candidate metadata. Provider failures and lease
// loss leave the durable handles in place for the same upload to be retried.
func ExecuteTransferExpiry(store TransferExpiryStore) RunTransferExpiry {
	return func(ctx context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
		evidence := TransferExpiryEvidence{IdleDays: 30, Preview: !claim.Job.Execute}
		if store == nil {
			return evidence, ErrIncomplete
		}
		idle, err := store.ListIdleTransfers(ctx, claim)
		if err != nil {
			return evidence, err
		}
		if len(idle) > 20 {
			return evidence, ErrIncomplete
		}
		ids := make([]string, 0, len(idle))
		seen := make(map[string]bool, len(idle))
		for _, candidate := range idle {
			if !transferID.MatchString(candidate.ID) || candidate.UpdatedAt.IsZero() || seen[candidate.ID] {
				return evidence, ErrIncomplete
			}
			seen[candidate.ID] = true
			ids = append(ids, candidate.ID)
		}
		evidence.TransferIDs = ids
		if evidence.Preview {
			return evidence, nil
		}
		incomplete := false
		for _, candidate := range idle {
			if err := ctx.Err(); err != nil {
				return evidence, err
			}
			cleanup, err := store.PrepareIdleTransfer(ctx, claim, candidate)
			if ctx.Err() != nil {
				return evidence, ctx.Err()
			}
			if errors.Is(err, ErrClaimLost) {
				return evidence, err
			}
			if errors.Is(err, contract.ErrConflict) {
				continue
			}
			if err != nil || cleanup.Transfer.ID != candidate.ID || cleanup.Transfer.UpdatedAt.Before(candidate.UpdatedAt) ||
				(!cleanup.ClearPlan && len(cleanup.Multipart) != 0) {
				incomplete = true
				continue
			}
			if err := abortTransferUploads(ctx, cleanup); err != nil {
				if ctx.Err() != nil {
					return evidence, ctx.Err()
				}
				incomplete = true
				continue
			}
			if err := ctx.Err(); err != nil {
				return evidence, err
			}
			if cleanup.ClearPlan {
				if err := store.ClearIdleTransferPlan(ctx, claim, cleanup.Transfer); err != nil {
					if ctx.Err() != nil {
						return evidence, ctx.Err()
					}
					if errors.Is(err, ErrClaimLost) {
						return evidence, err
					}
					incomplete = true
					continue
				}
			}
			evidence.Retired++
		}
		if incomplete {
			return evidence, ErrIncomplete
		}
		return evidence, nil
	}
}

func abortTransferUploads(ctx context.Context, cleanup TransferCleanup) error {
	if len(cleanup.Multipart) == 0 {
		return nil
	}
	if cleanup.Backend.ID == "" || !objectstorage.SupportsDirectStorage(cleanup.Backend) {
		return ErrIncomplete
	}
	for _, handle := range cleanup.Multipart {
		if strings.TrimSpace(handle.ObjectKey) == "" || strings.TrimSpace(handle.UploadID) == "" {
			return ErrIncomplete
		}
	}
	objects, err := objectstorage.NewS3Backend(cleanup.Backend)
	if err != nil {
		return ErrIncomplete
	}
	for _, handle := range cleanup.Multipart {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := objects.AbortMultipartUpload(ctx, handle.ObjectKey, handle.UploadID); err != nil {
			return ErrIncomplete
		}
	}
	return nil
}
