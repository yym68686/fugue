package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestAdminProjectTransferPostgres(t *testing.T) {
	s := New(testpostgres.Database(t, ""))
	testkit.NoErr(t, s.Init())
	t.Cleanup(func() { _ = s.db.Close() })
	ctx := t.Context()
	actor := model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "test-platform", Scopes: map[string]struct{}{"platform.admin": {}}}
	suffix := model.NewID("test")
	src := testkit.Must(s.CreateTenant("source-" + suffix))(t)
	dst := testkit.Must(s.CreateTenant("owner-" + suffix))(t)
	for _, v := range []model.Tenant{src, dst} {
		testkit.Must(s.TopUpTenantBilling(v.ID, 10000, "fixture"))(t)
	}
	rt, _ := testkit.Must2(s.CreateRuntime("", "transfer-"+suffix, model.RuntimeTypeManagedShared, "", nil))(t)
	project := testkit.Must(s.CreateProject(src.ID, "transfer-"+suffix, "", rt.ID))(t)
	spec := model.AppSpec{Image: "example.invalid/test:1", RuntimeID: rt.ID, Replicas: 1, Ports: []int{8080}, Env: map[string]string{"SETTING": "configuration"}}
	upload := testkit.Must(s.CreateSourceUpload(src.ID, "app.tar.gz", "application/gzip", []byte("fixture")))(t)
	app := testkit.Must(s.CreateImportedAppWithoutRoute(src.ID, project.ID, "frontend", "", spec, model.AppSource{Type: "upload", UploadID: upload.ID, UploadFilename: upload.Filename}))(t)
	second := testkit.Must(s.CreateApp(src.ID, project.ID, "worker", "", spec))(t)
	db := testkit.Must(s.CreateBackingService(src.ID, project.ID, "catalog", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: rt.ID, StorageSize: "5Gi", Instances: 1, Database: "catalog", User: "catalog", Password: "testfixture"}}))(t)
	binding := testkit.Must(s.BindBackingService(src.ID, app.ID, db.ID, "postgres", nil))(t)
	// The source fixture has two separately billed databases. The destination
	// retains its original cap and must fit just the transferred database.
	sourceCap := model.DefaultTenantFreeManagedCap()
	sourceCap.MemoryMebibytes *= 2
	testkit.Must(s.UpdateTenantBilling(src.ID, sourceCap))(t)
	other := testkit.Must(s.CreateProject(src.ID, "other-"+suffix, "", rt.ID))(t)
	outside := testkit.Must(s.CreateApp(src.ID, other.ID, "outside", "", spec))(t)
	additional := *db.Spec.Postgres
	additional.ServiceName = "available-postgres"
	available := testkit.Must(s.CreateBackingService(src.ID, other.ID, "available", "", model.BackingServiceSpec{Postgres: &additional}))(t)
	req := model.ProjectTransferRequest{SourceTenantID: src.ID, TargetTenantID: dst.ID}
	_, err := s.AdminProjectTransfer(ctx, model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "tenant", Scopes: map[string]struct{}{"project.write": {}}}, project.ID, req)
	testkit.Require(t, errors.Is(err, ErrInvalidInput), "tenant writer could preview an admin transfer")
	_, err = s.CreateOperation(model.Operation{Type: model.OperationTypeProjectTransfer, TenantID: src.ID, AppID: app.ID})
	testkit.Require(t, errors.Is(err, ErrInvalidInput), "regular admission accepted project transfer")
	preview := testkit.Must(s.AdminProjectTransfer(ctx, actor, project.ID, req))(t)
	testkit.Requiref(t, len(preview.Blockers) == 0 && len(preview.ServiceIDs) == 1 && len(preview.AppIDs) == 2 && preview.OperationID == "", "unexpected plan: %+v", preview)
	req.Confirm = true
	req.PlanDigest = strings.Repeat("0", 64)
	_, err = s.AdminProjectTransfer(ctx, actor, project.ID, req)
	testkit.Require(t, errors.Is(err, ErrConflict), "stale plan accepted")
	req.PlanDigest = preview.PlanDigest
	admitted := testkit.Must(s.AdminProjectTransfer(ctx, actor, project.ID, req))(t)
	testkit.Require(t, testkit.Must(s.GetProject(project.ID))(t).TenantID == src.ID, "admission moved ownership before verification")
	_, err = s.CreateApp(src.ID, project.ID, "late", "", spec)
	testkit.Require(t, errors.Is(err, ErrConflict), "new application bypassed transfer gate")
	_, err = s.CreateBackingService(src.ID, project.ID, "late-db", "", db.Spec)
	testkit.Require(t, errors.Is(err, ErrConflict), "new service bypassed transfer gate")
	_, err = s.MoveAppProject(outside.ID, AppProjectMoveOptions{TargetProjectID: project.ID})
	testkit.ErrIs(t, err, ErrConflict, "an application moved into an active transfer")
	_, err = s.BindBackingService(src.ID, second.ID, available.ID, "extra", nil)
	testkit.ErrIs(t, err, ErrConflict, "binding to an external service bypassed the application gate")
	_, err = s.UnbindBackingService(binding.ID)
	testkit.Require(t, errors.Is(err, ErrConflict), "unbinding bypassed transfer gate")
	_, err = s.UpdateBackingServiceSpec(db.ID, db.Spec)
	testkit.Require(t, errors.Is(err, ErrConflict), "database update bypassed transfer gate")
	_, _, err = s.MarkProjectDeleteRequested(project.ID)
	testkit.Require(t, errors.Is(err, ErrConflict), "project deletion request bypassed transfer gate")
	_, err = s.CreateAutomationPolicy(testAutomationPolicy(src.ID, project.ID, "during-transfer"))
	testkit.Require(t, errors.Is(err, ErrConflict), "automation bypassed transfer gate")
	for _, id := range []string{app.ID, second.ID} {
		testkit.Require(t, testkit.Must(s.HasActiveOperationByApp(src.ID, false, id))(t), "app missing shared transfer fence")
		_, err = s.CreateOperation(model.Operation{TenantID: src.ID, AppID: id, Type: model.OperationTypeDeploy, DesiredSpec: &spec, TargetRuntimeID: rt.ID})
		testkit.Require(t, errors.Is(err, ErrConflict), "concurrent deployment bypassed transfer")
	}
	pending := testkit.Must(s.GetOperation(admitted.OperationID))(t)
	summaries := testkit.Must(s.ListOperationSummariesFiltered(src.ID, false, OperationListFilter{ProjectID: project.ID}))(t)
	testkit.Require(t, len(summaries) == 1 && summaries[0].ID == pending.ID && summaries[0].ProjectTransfer == nil && summaries[0].DesiredSpec == nil, "summary must omit the plan without breaking operation history")
	summary := testkit.Must(s.OperationViews().AppOperationSummary(ctx, src.ID, pending.AppID, pending.ID))(t)
	testkit.Require(t, summary.Type == model.OperationTypeProjectTransfer && summary.ProjectTransfer == nil && pending.ProjectTransfer != nil, "summary and full projection contract diverged")
	op, claimed := testkit.Must2(s.pgTryClaimPendingOperation(pending))(t)
	testkit.Require(t, claimed && op.ProjectTransfer != nil, "lost transfer intent")
	snap := testkit.Must(s.LoadProjectTransfer(ctx, op))(t)
	testkit.Require(t, len(snap.Apps) == 2 && snap.Services[0].ID == db.ID, "missing project resources")
	stale := op
	// Claims may retain nanoseconds in memory. Use the closest distinct
	// durable timestamp, even if the claim falls between microsecond ticks.
	timestamp := op.StartedAt.Truncate(time.Microsecond).Add(-time.Microsecond)
	stale.StartedAt = &timestamp
	err = s.CommitProjectTransfer(ctx, stale)
	testkit.Requiref(t, errors.Is(err, ErrConflict), "wanted a stale attempt conflict, got %v", err)
	testkit.NoErr(t, s.CommitProjectTransfer(ctx, op))
	testkit.Require(t, errors.Is(s.CommitProjectTransfer(ctx, op), ErrConflict), "replayed ownership change")
	testkit.Require(t, testkit.Must(s.GetProject(project.ID))(t).TenantID == dst.ID, "project owner mismatch")
	result := testkit.Must(s.GetOperation(op.ID))(t)
	testkit.Require(t, result.TenantID == dst.ID && result.Status == model.OperationStatusCompleted, "completion was not atomic")
	for _, id := range []string{app.ID, second.ID} {
		moved := testkit.Must(s.GetApp(id))(t)
		testkit.Require(t, moved.TenantID == dst.ID && moved.ProjectID == project.ID && moved.Spec.Env["SETTING"] == "configuration", "app state lost")
		deployment := testkit.Must(s.GetOperation(moved.Status.LastOperationID))(t)
		testkit.Require(t, deployment.Type == model.OperationTypeDeploy && deployment.TenantID == dst.ID && deployment.Status == model.OperationStatusPending, "deployment not queued")
		testkit.Require(t, moved.Spec.Replicas == 0 && moved.Status.CurrentReplicas == 0 && moved.Status.CurrentRuntimeID == "" && moved.Status.CurrentReleaseReadyAt == nil, "destination inherited a running source")
		testkit.Require(t, deployment.DesiredSpec != nil && deployment.DesiredSpec.Replicas == spec.Replicas && deployment.DesiredSpec.Replicas > 0, "queued deployment lost the requested replicas")
		if id == app.ID {
			testkit.Require(t, len(moved.Bindings) == 1 && moved.Bindings[0].ID == binding.ID && moved.Bindings[0].TenantID == dst.ID && len(moved.BackingServices) == 1 && moved.BackingServices[0].TenantID == dst.ID, "binding or data service lost")
		}
	}
	var oldToken bool
	testkit.NoErr(t, s.db.QueryRow("SELECT download_token=$1 FROM fugue_source_uploads WHERE id=$2 AND tenant_id=$3", upload.DownloadToken, upload.ID, dst.ID).Scan(&oldToken))
	testkit.Require(t, !oldToken, "source download token not invalidated")
}
