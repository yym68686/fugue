package store

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
)

func TestResizeCheckpointBelongsToClaimedAttempt(t *testing.T) {
	f := newManagedPostgresResizeFixture(t)
	s := f.store
	op, err := s.CreateOperation(managedPostgresResizeOperation(f, managedPostgresResizeTarget()))
	mustNoErr(t, err)
	op, ok, err := queuetest.Start(s.OperationQueue(), op)
	if !ok || err != nil {
		t.Fatalf("claim resize: %t %v", ok, err)
	}
	evidence := model.OperationEvidence{OperationID: op.ID, AppID: op.AppID, TenantID: op.TenantID, Type: model.OperationEvidenceTypePostgresResizeAccepted, Source: model.OperationEvidenceSourceKubernetesAPI, SubjectUID: "pod", Payload: map[string]any{"stage_name": "limit_upscale"}}
	if _, err := s.RecordOperationEvidence(evidence); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("generic evidence bypassed ownership: %v", err)
	}
	stale := op
	previous := op.StartedAt.Add(-time.Second)
	stale.StartedAt = &previous
	if err := s.RecordResizeCheckpoint(stale, evidence); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale attempt wrote checkpoint: %v", err)
	}
	current, err := s.LatestResizeCheckpoint(op)
	if err != nil || current.ID != "" {
		t.Fatalf("stale checkpoint escaped rollback: %v %v", current, err)
	}
	mustNoErr(t, s.RecordResizeCheckpoint(op, evidence))
	evidence.Type = model.OperationEvidenceTypePostgresResizeApplying
	evidence.Payload["stage_name"] = "request_upscale"
	mustNoErr(t, s.RecordResizeCheckpoint(op, evidence))
	latest, err := s.LatestResizeCheckpoint(op)
	if err != nil || latest.Type != evidence.Type || latest.Payload["stage_name"] != "request_upscale" {
		t.Fatalf("accepted stage hid subsequent intent: %v %v", latest, err)
	}
	if _, err := s.RequeueManagedOperationGuarded(op, "interrupted"); !errors.Is(err, ErrConflict) {
		t.Fatalf("requeued an unsettled resize: %v", err)
	}
}
