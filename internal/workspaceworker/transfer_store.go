package workspaceworker

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

const (
	listIdleTransfersQuery = "SELECT fugue_workspace_transfer_expiry.list_v1($1,$2,$3)"
	prepareIdleQuery       = "SELECT fugue_workspace_transfer_expiry.prepare_v1($1,$2,$3,$4,$5)"
	clearIdleQuery         = "SELECT fugue_workspace_transfer_expiry.clear_v1($1,$2,$3,$4,$5)"
)

// OriginalUpload identifies what must be proven about a transfer before
// touching its provider. BackendID is the historic transfer target, not proof
// of a physical address: a backend ID can outlive its bucket or prefix.
type OriginalUpload struct {
	TransferID string
	TenantID   string
	BackendID  string
	CreatedAt  time.Time
}

// ResolveOriginalUpload must prove the original endpoint, bucket and prefix
// and obtain separate cleanup credentials scoped to them. It must reject
// unknown historical records, and must not use the API's key or current
// workspace/backend as evidence. No production resolver is configured yet.
type ResolveOriginalUpload func(context.Context, OriginalUpload) (model.DataBackend, error)

// PostgreSQLTransferExpiry uses only the claimed worker connection. The
// worker role requires execution of three specific routines, not table access.
type PostgreSQLTransferExpiry struct {
	Resolve ResolveOriginalUpload
}

func (PostgreSQLTransferExpiry) ListIdleTransfers(ctx context.Context, claim TransferClaim) ([]IdleTransfer, error) {
	if claim.conn == nil {
		return nil, ErrClaimLost
	}
	var raw []byte
	err := query(ctx, claim.conn, listIdleTransfersQuery, claim.Job.ID, claim.Job.UpdatedAt, claim.token).Scan(&raw)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, ErrClaimLost
	}
	var idle []IdleTransfer
	if err := json.Unmarshal(raw, &idle); err != nil || idle == nil {
		return nil, ErrIncomplete
	}
	return idle, nil
}

func (s PostgreSQLTransferExpiry) PrepareIdleTransfer(ctx context.Context, claim TransferClaim, candidate IdleTransfer) (TransferCleanup, error) {
	if claim.conn == nil || !claim.Job.Execute {
		return TransferCleanup{}, ErrClaimLost
	}
	var raw []byte
	err := query(ctx, claim.conn, prepareIdleQuery, claim.Job.ID, claim.Job.UpdatedAt, claim.token,
		candidate.ID, candidate.UpdatedAt).Scan(&raw)
	if err != nil {
		return TransferCleanup{}, err
	}
	if raw == nil {
		return TransferCleanup{}, ErrClaimLost
	}
	var record struct {
		State     string    `json:"state"`
		UpdatedAt time.Time `json:"updated_at"`
		CreatedAt time.Time `json:"created_at"`
		Direction string    `json:"direction"`
		BackendID string    `json:"backend_id"`
		TenantID  string    `json:"tenant_id"`
		ClearPlan bool      `json:"clear_plan"`
		Blobs     []*struct {
			ObjectKey string `json:"object_key"`
			UploadID  string `json:"upload_id"`
		} `json:"blobs"`
	}
	if err := json.Unmarshal(raw, &record); err != nil {
		return TransferCleanup{}, ErrIncomplete
	}
	switch record.State {
	case "stale":
		return TransferCleanup{}, contract.ErrConflict
	case "canceled":
		if record.UpdatedAt.IsZero() {
			return TransferCleanup{}, ErrIncomplete
		}
	default:
		// Reference-lock contention is retryable, not a candidate that was
		// superseded. The handle remains durable on malformed records too.
		return TransferCleanup{}, ErrIncomplete
	}
	cleanup := TransferCleanup{
		Transfer:  IdleTransfer{ID: candidate.ID, UpdatedAt: record.UpdatedAt},
		ClearPlan: record.ClearPlan,
	}
	for _, blob := range record.Blobs {
		if blob == nil || strings.TrimSpace(blob.ObjectKey) == "" || strings.TrimSpace(blob.UploadID) == "" {
			return TransferCleanup{}, ErrIncomplete
		}
		cleanup.Multipart = append(cleanup.Multipart, MultipartHandle{ObjectKey: blob.ObjectKey, UploadID: blob.UploadID})
	}
	if len(cleanup.Multipart) != 0 {
		if record.Direction != model.DataTransferDirectionUpload || s.Resolve == nil ||
			record.BackendID == "" || record.CreatedAt.IsZero() {
			return TransferCleanup{}, ErrIncomplete
		}
		backend, err := s.Resolve(ctx, OriginalUpload{
			TransferID: candidate.ID, TenantID: record.TenantID, BackendID: record.BackendID, CreatedAt: record.CreatedAt,
		})
		if err != nil || backend.ID != record.BackendID || (backend.TenantID != "" && backend.TenantID != record.TenantID) {
			return TransferCleanup{}, ErrIncomplete
		}
		cleanup.Backend = backend
	}
	return cleanup, nil
}

func (PostgreSQLTransferExpiry) ClearIdleTransferPlan(ctx context.Context, claim TransferClaim, candidate IdleTransfer) error {
	if claim.conn == nil || !claim.Job.Execute {
		return ErrClaimLost
	}
	var state string
	err := query(ctx, claim.conn, clearIdleQuery, claim.Job.ID, claim.Job.UpdatedAt, claim.token,
		candidate.ID, candidate.UpdatedAt).Scan(&state)
	if err != nil {
		return err
	}
	switch state {
	case "cleared":
		return nil
	case "unclaimed":
		return ErrClaimLost
	case "stale":
		return contract.ErrConflict
	default:
		return ErrIncomplete
	}
}

var _ TransferExpiryStore = PostgreSQLTransferExpiry{}
