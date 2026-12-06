package storagemaintenance

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestIdleTransferRetirementResumesProviderCleanup(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/fixture-bucket/objects/fixture" || r.URL.Query().Get("uploadId") != "fixture-upload" {
			t.Errorf("unexpected provider request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code></Error>`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `<Error><Code>NoSuchUpload</Code></Error>`)
	}))
	defer server.Close()
	fixture := &idleTransferFixture{
		transfer: model.DataTransfer{
			ID: "fixture", WorkspaceID: "workspace", Status: model.DataTransferStatusPlanned,
			UpdatedAt: time.Now().Add(-31 * 24 * time.Hour),
			PlanBlobs: []model.DataTransferPlanBlob{{ObjectKey: "objects/fixture", UploadID: "fixture-upload"}},
		},
		backend: model.DataBackend{
			Provider: model.DataBackendProviderS3, Bucket: "fixture-bucket", Endpoint: server.URL,
			Region: "us-east-1", Capabilities: model.DataBackendCapabilities{S3Compatible: true},
			Credentials: model.DataBackendCredentials{AccessKeyID: "fixture-key", SecretAccessKey: "fixture-secret"},
		},
	}
	if result, err := RetireIdleDataTransfers(t.Context(), fixture, false); err != nil || result["preview"] != true || calls.Load() != 0 || fixture.updates != 0 {
		t.Fatalf("preview changed the transfer: result=%v err=%v", result, err)
	}
	if _, err := RetireIdleDataTransfers(t.Context(), fixture, true); err == nil || calls.Load() != 1 || fixture.transfer.Status != model.DataTransferStatusCanceled || fixture.updates != 1 || fixture.clears != 0 || len(fixture.transfer.PlanBlobs) != 1 {
		t.Fatalf("failed provider cleanup lost its durable plan: status=%s updates=%d clears=%d err=%v", fixture.transfer.Status, fixture.updates, fixture.clears, err)
	}
	if result, err := RetireIdleDataTransfers(t.Context(), fixture, true); err != nil || result["retired"] != 1 || fixture.updates != 1 || fixture.clears != 1 || len(fixture.transfer.PlanBlobs) != 0 || calls.Load() != 2 {
		t.Fatalf("recovery did not reuse the existing cancellation and clear the plan: result=%v err=%v", result, err)
	}
}

type idleTransferFixture struct {
	transfer        model.DataTransfer
	backend         model.DataBackend
	updates, clears int
}

func (f *idleTransferFixture) ListIdleDataTransferIDs(context.Context, time.Time, time.Time) ([]string, error) {
	return []string{f.transfer.ID}, nil
}

func (f *idleTransferFixture) GetDataTransfer(string) (model.DataTransfer, error) {
	return f.transfer, nil
}

func (f *idleTransferFixture) CancelIdleDataTransfer(id string, observed, _, now time.Time) (model.DataTransfer, error) {
	v := f.transfer
	if id != v.ID || !observed.Equal(v.UpdatedAt) {
		return model.DataTransfer{}, fmt.Errorf("stale transfer observation")
	}
	f.updates++
	v.Status, v.ErrorCode = model.DataTransferStatusCanceled, "idle_retired"
	v.UpdatedAt = now
	f.transfer = v
	return v, nil
}

func (*idleTransferFixture) GetDataWorkspace(string, string, bool) (model.DataWorkspace, error) {
	return model.DataWorkspace{StorageBackendID: "fixture-backend"}, nil
}

func (f *idleTransferFixture) GetDataBackendForUse(string, string, bool) (model.DataBackend, error) {
	return f.backend, nil
}

func (f *idleTransferFixture) ClearIdleDataTransferPlan(id string, observed time.Time) error {
	if id != f.transfer.ID || !observed.Equal(f.transfer.UpdatedAt) {
		return fmt.Errorf("stale transfer plan observation")
	}
	f.clears++
	f.transfer.PlanBlobs = nil
	return nil
}
