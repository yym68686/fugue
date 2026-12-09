package workspaceworker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

type transferExpiryFixture struct {
	idle    []IdleTransfer
	prepare func(context.Context, IdleTransfer) (TransferCleanup, error)
	clear   func(context.Context, IdleTransfer) error
}

func (f transferExpiryFixture) ListIdleTransfers(context.Context, TransferClaim) ([]IdleTransfer, error) {
	return f.idle, nil
}

func (f transferExpiryFixture) PrepareIdleTransfer(ctx context.Context, _ TransferClaim, candidate IdleTransfer) (TransferCleanup, error) {
	return f.prepare(ctx, candidate)
}

func (f transferExpiryFixture) ClearIdleTransferPlan(ctx context.Context, _ TransferClaim, candidate IdleTransfer) error {
	return f.clear(ctx, candidate)
}

func TestTransferExpiryPreviewNeverPreparesOrClears(t *testing.T) {
	item := IdleTransfer{ID: "data_transfer_1_aaaaaaaaaaaa", UpdatedAt: time.Now()}
	run := ExecuteTransferExpiry(transferExpiryFixture{idle: []IdleTransfer{item}})
	// The fixture has no mutation callbacks; any accidental mutation fails.
	got, err := run(t.Context(), TransferClaim{})
	testkit.Requiref(t, !(err != nil || !got.Preview || got.IdleDays != 30 || got.Retired != 0 ||
		len(got.TransferIDs) != 1 || got.TransferIDs[0] != item.ID), "preview = %+v, %v", got, err)
}

func TestTransferExpiryRetriesOriginalMultipartBeforeClearing(t *testing.T) {
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/fixture-bucket/original/blob" ||
			r.URL.Query().Get("uploadId") != "original-upload" {
			t.Errorf("unexpected multipart request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, "<Error><Code>AccessDenied</Code></Error>")
			return
		}
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, "<Error><Code>NoSuchUpload</Code></Error>")
	}))
	defer provider.Close()
	old := IdleTransfer{ID: "data_transfer_1_aaaaaaaaaaaa", UpdatedAt: time.Now().Add(-31 * 24 * time.Hour)}
	canceled := IdleTransfer{ID: old.ID, UpdatedAt: time.Now()}
	backend := model.DataBackend{
		ID: "original", Provider: model.DataBackendProviderS3, Region: "us-east-1",
		Bucket: "fixture-bucket", Endpoint: provider.URL, Prefix: "original",
		Capabilities: model.DataBackendCapabilities{S3Compatible: true},
		Credentials:  model.DataBackendCredentials{AccessKeyID: "fixture-key", SecretAccessKey: "fixture-secret"},
	}
	var clears int
	fixture := transferExpiryFixture{
		idle: []IdleTransfer{old},
		prepare: func(_ context.Context, item IdleTransfer) (TransferCleanup, error) {
			testkit.Requiref(t, !((calls.Load() == 0 && item != old) || (calls.Load() != 0 && item != canceled)), "unexpected observed transfer: %+v", item)
			return TransferCleanup{
				Transfer: canceled, ClearPlan: true, Backend: backend,
				Multipart: []MultipartHandle{{ObjectKey: "blob", UploadID: "original-upload"}},
			}, nil
		},
		clear: func(_ context.Context, item IdleTransfer) error {
			testkit.Requiref(t, !(item != canceled || calls.Load() != 2), "plan cleared before the exact cancellation and provider result: %+v", item)
			clears++
			return nil
		},
	}
	claim := TransferClaim{Job: model.StorageMaintenanceJob{Execute: true}}
	if got, err := ExecuteTransferExpiry(fixture)(t.Context(), claim); !errors.Is(err, ErrIncomplete) ||
		got.Retired != 0 || clears != 0 || calls.Load() != 1 {
		t.Fatalf("failed attempt did not retain cleanup plan: %+v, %v, clears=%d calls=%d", got, err, clears, calls.Load())
	}
	fixture.idle = []IdleTransfer{canceled}
	if got, err := ExecuteTransferExpiry(fixture)(t.Context(), claim); err != nil || got.Preview ||
		got.Retired != 1 || clears != 1 || calls.Load() != 2 {
		t.Fatalf("retry did not finish original cleanup: %+v, %v, clears=%d", got, err, clears)
	}
}

func TestTransferExpiryDoesNotClearUnresolvedOrStalePlans(t *testing.T) {
	item := IdleTransfer{ID: "data_transfer_1_aaaaaaaaaaaa", UpdatedAt: time.Now()}
	claim := TransferClaim{Job: model.StorageMaintenanceJob{Execute: true}}
	for _, tc := range []struct {
		name    string
		cleanup TransferCleanup
		err     error
		want    error
	}{
		{"foreground wins", TransferCleanup{}, contract.ErrConflict, nil},
		{"lease lost", TransferCleanup{}, ErrClaimLost, ErrClaimLost},
		{"wrong transfer", TransferCleanup{Transfer: IdleTransfer{ID: "different", UpdatedAt: item.UpdatedAt}, ClearPlan: true}, nil, ErrIncomplete},
		{"unknown backend", TransferCleanup{
			Transfer: item, ClearPlan: true, Multipart: []MultipartHandle{{ObjectKey: "blob", UploadID: "upload"}},
		}, nil, ErrIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := ExecuteTransferExpiry(transferExpiryFixture{
				idle: []IdleTransfer{item},
				prepare: func(context.Context, IdleTransfer) (TransferCleanup, error) {
					return tc.cleanup, tc.err
				},
			})
			got, err := run(t.Context(), claim)
			testkit.Requiref(t, !(!errors.Is(err, tc.want) || got.Retired != 0), "run = %+v, %v; want %v", got, err, tc.want)
		})
	}
}

func TestTransferExpiryDoesNotClearAfterCancellation(t *testing.T) {
	item := IdleTransfer{ID: "data_transfer_1_aaaaaaaaaaaa", UpdatedAt: time.Now()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := ExecuteTransferExpiry(transferExpiryFixture{
		idle: []IdleTransfer{item},
		prepare: func(context.Context, IdleTransfer) (TransferCleanup, error) {
			cancel()
			return TransferCleanup{Transfer: item, ClearPlan: true}, nil
		},
	})
	if _, err := run(ctx, TransferClaim{Job: model.StorageMaintenanceJob{Execute: true}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled transfer returned %v", err)
	}
}
