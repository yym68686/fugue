package releaseflow

import (
	"testing"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
)

func TestExplanationSeparatesOperationRuntimeAndTraffic(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	earlier := at.Add(-time.Minute)
	app := model.App{TenantID: "tenant", ID: "app", Spec: model.AppSpec{Replicas: 1, Ports: []int{8080}}, Status: model.AppStatus{LastOperationID: "later"}}
	app.ObservedStatus = &model.AppObservedStatus{Fresh: true, ObservedAt: at, Phase: "deployed", EvidenceSource: "workload", ServingReleaseID: "running"}
	op := model.Operation{ID: "later", TenantID: app.TenantID, AppID: app.ID, Status: model.OperationStatusFailed, StartedAt: &earlier, CompletedAt: &at}
	selected := releasevalues.Promoted{
		Policy:  model.AppTrafficPolicy{TenantID: app.TenantID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableWeight: 100, StableReleaseID: "running", UpdatedAt: at},
		Release: model.AppRelease{ID: "running", TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing, PromotedAt: &earlier, RevisionWorkload: &model.AppReleaseWorkload{OperationID: "original"}},
	}
	x := ExplainAppRelease(app, op, selected, &earlier)
	if x.FirstUnmet != "edge_delivery" || x.EdgeVerifiedAt != nil || x.OperationStatus != model.OperationStatusFailed || x.RevisionOperationID != "original" || x.OperationID != "later" || x.RuntimeReleaseID != "running" {
		t.Fatalf("prior policy receipt or failed operation supplanted current runtime evidence: %+v", x)
	}
	x = ExplainAppRelease(app, op, selected, &at)
	if x.FirstUnmet != "request" || x.RequestEvidence != "unknown" || x.EdgeVerifiedAt == nil {
		t.Fatalf("Edge receipt confused with a real request: %+v", x)
	}
	op.TenantID = "other"
	x = ExplainAppRelease(app, op, releasevalues.Promoted{}, nil)
	if x.OperationID != "" || x.FirstUnmet != "traffic_intent" || x.StableReleaseID != "" {
		t.Fatalf("unrelated operation or fabricated traffic selection: %+v", x)
	}
	selected.Release.AppID = "other"
	x = ExplainAppRelease(app, op, selected, &at)
	if x.FirstUnmet != "release_identity" || x.EdgeVerifiedAt != nil || x.RevisionOperationID != "" {
		t.Fatalf("cross-app traffic attribution: %+v", x)
	}
	op.TenantID = app.TenantID
	app.ObservedStatus.Fresh = false
	if x := ExplainAppRelease(app, op, selected, nil); x.FirstUnmet != "execution" || x.Category != "terminal" {
		t.Fatalf("missing runtime and terminal operation: %+v", x)
	}
	op.Status = model.OperationStatusWaitingAgent
	if x := ExplainAppRelease(app, op, selected, nil); x.Category != "external_dependency" {
		t.Fatalf("agent wait lost: %+v", x)
	}
	app.Spec.Replicas = 0
	app.ObservedStatus.Phase = "disabled"
	app.ObservedStatus.Fresh = true
	if x := ExplainAppRelease(app, model.Operation{}, releasevalues.Promoted{}, nil); x.RequestEvidence != "not_applicable" || x.Category != "stopped" {
		t.Fatalf("disabled app requires serving evidence: %+v", x)
	}
}
