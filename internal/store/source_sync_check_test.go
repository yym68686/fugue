package store

import (
	"context"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

func TestSourceSyncCheckOnlyChangesFactsAndFencesLateChecks(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, fmt.Sprintf("Source check %d", time.Now().UnixNano()))
	project := mustCreateProject(t, st, tenant.ID, "source-check", "")
	app := testkit.Must(st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "source-check", "", model.AppSpec{Image: "registry.example.test/app:stable", Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"SETTING": "keep"}}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/source", RepoBranch: "main", CommitSHA: "stable", BuildStrategy: model.AppBuildStrategyDockerfile}))(t)
	app = testkit.Must(st.GetAppMetadata(app.ID))(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	fact := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedAt: &now, LastSuccessAt: &now}
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), app, fact); err != nil || !ok {
		t.Fatalf("record=%v err=%v", ok, err)
	}
	got := testkit.Must(st.GetAppMetadata(app.ID))(t)
	testkit.Require(t, !(got.Status.SourceSync == nil || !got.Status.SourceSync.LastCheckedAt.Equal(now)), "check fact missing")
	testkit.Require(t, !(!reflect.DeepEqual(got.Spec, app.Spec) || !reflect.DeepEqual(got.Source, app.Source) || !reflect.DeepEqual(got.OriginSource, app.OriginSource) || !got.UpdatedAt.Equal(app.UpdatedAt) || got.Status.Phase != app.Status.Phase), "fact update mutated serving configuration or revision")
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), app, fact); err != nil || ok {
		t.Fatal("late observation overwrote newer fact")
	}
	testkit.NoErr(t, testkit.Err(st.UpdateAppSourceSyncStatus(app.ID, nil)))
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), got, fact); err != nil || ok {
		t.Fatal("late observation undid resume")
	}
	fresh := testkit.Must(st.GetAppMetadata(app.ID))(t)
	rebound := *model.AppOriginSource(fresh)
	rebound.RepoBranch = "replacement"
	testkit.NoErr(t, testkit.Err(st.UpdateAppOriginSource(app.ID, rebound)))
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), fresh, fact); err != nil || ok {
		t.Fatal("late observation crossed source rebind")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := st.RecordAppSourceSyncCheck(ctx, fresh, fact); err != context.Canceled {
		t.Fatalf("canceled check err=%v", err)
	}
}

func TestSourceSyncCheckKeepsExactAcceptedReleaseAcrossUnrelatedOperations(t *testing.T) {
	f := newManagedPostgresResizeFixture(t)
	st, app := f.store, f.app
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/source", RepoBranch: "main", CommitSHA: "before", BuildStrategy: model.AppBuildStrategyDockerfile}
	app = testkit.Must(st.UpdateAppOriginSource(app.ID, source))(t)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	check := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedAt: &now, LastCheckedCommitSHA: "target"}
	if ok, err := st.RecordAppSourceSyncCheck(ctx, app, check); err != nil || !ok {
		t.Fatalf("record source check: %v, %v", ok, err)
	}
	source.CommitSHA = "target"
	syncOp := testkit.Must(st.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSpec: &app.Spec, DesiredSource: &source, DesiredOriginSource: &source}))(t)
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(st, syncOp.ID, "synthetic failure")))
	resize := testkit.Must(st.CreateOperation(managedPostgresResizeOperation(f, managedPostgresResizeTarget())))(t)
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(st, resize.ID, "synthetic failure")))
	spec := app.Spec
	spec.Env = map[string]string{"SETTING": "new-value"}
	testkit.NoErr(t, testkit.Err(st.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeAPIKey, DesiredSpec: &spec})))
	app = testkit.Must(st.GetAppMetadata(app.ID))(t)
	later := now.Add(time.Minute)
	check.LastCheckedAt = &later
	check.LastCheckedCommitSHA = "different-head"
	if ok, err := st.RecordAppSourceSyncCheck(ctx, app, check); err != nil || !ok {
		t.Fatalf("record no-deploy check: %v, %v", ok, err)
	}
	app = testkit.Must(st.GetAppMetadata(app.ID))(t)
	if s := app.Status.SourceSync; s == nil || s.LastReleaseOperationID != syncOp.ID || s.LastReleaseCommitSHA != "target" || s.LastCheckedCommitSHA != "different-head" || !s.LastCheckedAt.Equal(later) {
		t.Fatalf("source check and accepted release should be independent: %+v", s)
	}
}
