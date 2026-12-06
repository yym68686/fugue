package workspaceworker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestAPIandContendedWorkerDoNotClaim(t *testing.T) {
	for _, owner := range []string{"api", "worker", "invalid"} {
		t.Run(owner, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery(ownerQuery).WillReturnRows(sqlmock.NewRows([]string{"owner"}).AddRow(owner))
			if owner == "worker" {
				mock.ExpectQuery(lockQuery).WithArgs(maintenanceLock).
					WillReturnRows(sqlmock.NewRows([]string{"held"}).AddRow(false))
			}
			ran, err := RunTransferExpiryPass(t.Context(), db, func(context.Context, TransferClaim) (TransferExpiryEvidence, error) {
				t.Fatal("callback ran without owner and fence")
				return TransferExpiryEvidence{}, nil
			})
			if ran || (err != nil) != (owner == "invalid") {
				t.Fatalf("ran=%v err=%v", ran, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTransferExpiryCompletesOnlyExactClaim(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	lease := now.Add(5 * time.Minute)
	const jobID = "storage_job_1_aaaaaaaaaaaa"
	const token = "12345678-0000-4000-8000-123456789012"
	job := model.StorageMaintenanceJob{
		ID: jobID, Kind: "transfer-expiry", CreatedAt: now, UpdatedAt: now, RetryAt: &lease,
		Status: "running", Attempts: 1,
	}
	raw, err := json.Marshal(map[string]any{"job": job, "claim_token": token})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		status   string
		message  string
		provider error
		accepted bool
		want     error
	}{
		{"success", "succeeded", "", nil, true, nil},
		{"lost claim", "succeeded", "", nil, false, ErrClaimLost},
		{"retry", "retrying", ErrIncomplete.Error(), errors.New("unredacted provider payload"), true, ErrIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery(ownerQuery).WillReturnRows(sqlmock.NewRows([]string{"owner"}).AddRow("worker"))
			mock.ExpectQuery(lockQuery).WithArgs(maintenanceLock).
				WillReturnRows(sqlmock.NewRows([]string{"held"}).AddRow(true))
			mock.ExpectQuery(claimQuery).WithArgs(sqlmock.AnyArg()).
				WillReturnRows(sqlmock.NewRows([]string{"claim"}).AddRow(raw))
			mock.ExpectQuery(finishQuery).WithArgs(jobID, now, token, tc.status, tc.message,
				`{"transfer_ids":[],"idle_days":30,"preview":true,"retired":0}`).
				WillReturnRows(sqlmock.NewRows([]string{"accepted"}).AddRow(tc.accepted))
			mock.ExpectQuery(unlockQuery).WithArgs(maintenanceLock).
				WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(true))
			ran, err := RunTransferExpiryPass(t.Context(), db, func(_ context.Context, claim TransferClaim) (TransferExpiryEvidence, error) {
				if claim.Job.ID != jobID || claim.Job.Execute || claim.conn == nil || claim.token != token {
					t.Fatalf("callback received wrong claim: id=%s, execute=%v", claim.Job.ID, claim.Job.Execute)
				}
				return TransferExpiryEvidence{IdleDays: 30, Preview: true}, tc.provider
			})
			if !ran || !errors.Is(err, tc.want) {
				t.Fatalf("ran=%v err=%v", ran, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTransferExpiryCanceledCallbackDoesNotComplete(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	lease := now.Add(5 * time.Minute)
	raw, err := json.Marshal(map[string]any{
		"job": model.StorageMaintenanceJob{
			ID: "storage_job_1_aaaaaaaaaaaa", Kind: "transfer-expiry", Status: "running", UpdatedAt: now, RetryAt: &lease,
		},
		"claim_token": "12345678-0000-4000-8000-123456789012",
	})
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectQuery(ownerQuery).WillReturnRows(sqlmock.NewRows([]string{"owner"}).AddRow("worker"))
	mock.ExpectQuery(lockQuery).WithArgs(maintenanceLock).WillReturnRows(sqlmock.NewRows([]string{"held"}).AddRow(true))
	mock.ExpectQuery(claimQuery).WithArgs(sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"claim"}).AddRow(raw))
	mock.ExpectQuery(unlockQuery).WithArgs(maintenanceLock).WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(true))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ran, err := RunTransferExpiryPass(ctx, db, func(_ context.Context, _ TransferClaim) (TransferExpiryEvidence, error) {
		cancel()
		return TransferExpiryEvidence{IdleDays: 30, Preview: true}, nil
	})
	if !ran || !errors.Is(err, context.Canceled) {
		t.Fatalf("ran=%v err=%v", ran, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
