package store

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestSourceSyncCheckOnlyChangesFactsAndFencesLateChecks(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, fmt.Sprintf("Source check %d", time.Now().UnixNano()))
	project := mustCreateProject(t, st, tenant.ID, "source-check", "")
	app, err := st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "source-check", "", model.AppSpec{Image: "registry.example.test/app:stable", Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"SETTING": "keep"}}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/source", RepoBranch: "main", CommitSHA: "stable", BuildStrategy: model.AppBuildStrategyDockerfile})
	mustNoErr(t, err)
	app, err = st.GetAppMetadata(app.ID)
	mustNoErr(t, err)
	now := time.Now().UTC().Truncate(time.Microsecond)
	fact := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedAt: &now, LastSuccessAt: &now}
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), app, fact); err != nil || !ok {
		t.Fatalf("record=%v err=%v", ok, err)
	}
	got, err := st.GetAppMetadata(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, !(got.Status.SourceSync == nil || !got.Status.SourceSync.LastCheckedAt.Equal(now)), "check fact missing")
	testkit.Require(t, !(!reflect.DeepEqual(got.Spec, app.Spec) || !reflect.DeepEqual(got.Source, app.Source) || !reflect.DeepEqual(got.OriginSource, app.OriginSource) || !got.UpdatedAt.Equal(app.UpdatedAt) || got.Status.Phase != app.Status.Phase), "fact update mutated serving configuration or revision")
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), app, fact); err != nil || ok {
		t.Fatal("late observation overwrote newer fact")
	}
	if _, err := st.UpdateAppSourceSyncStatus(app.ID, nil); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.RecordAppSourceSyncCheck(context.Background(), got, fact); err != nil || ok {
		t.Fatal("late observation undid resume")
	}
	fresh, err := st.GetAppMetadata(app.ID)
	mustNoErr(t, err)
	rebound := *model.AppOriginSource(fresh)
	rebound.RepoBranch = "replacement"
	if _, err := st.UpdateAppOriginSource(app.ID, rebound); err != nil {
		t.Fatal(err)
	}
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
	app, err := st.UpdateAppOriginSource(app.ID, source)
	mustNoErr(t, err)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	check := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedAt: &now, LastCheckedCommitSHA: "target"}
	if ok, err := st.RecordAppSourceSyncCheck(ctx, app, check); err != nil || !ok {
		t.Fatalf("record source check: %v, %v", ok, err)
	}
	source.CommitSHA = "target"
	syncOp, err := st.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap,
		RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSpec: &app.Spec, DesiredSource: &source, DesiredOriginSource: &source})
	mustNoErr(t, err)
	if _, err := st.FailOperation(syncOp.ID, "synthetic failure"); err != nil {
		t.Fatal(err)
	}
	resize, err := st.CreateOperation(managedPostgresResizeOperation(f, managedPostgresResizeTarget()))
	mustNoErr(t, err)
	if _, err := st.FailOperation(resize.ID, "synthetic failure"); err != nil {
		t.Fatal(err)
	}
	spec := app.Spec
	spec.Env = map[string]string{"SETTING": "new-value"}
	if _, err := st.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeAPIKey, DesiredSpec: &spec}); err != nil {
		t.Fatal(err)
	}
	app, err = st.GetAppMetadata(app.ID)
	mustNoErr(t, err)
	later := now.Add(time.Minute)
	check.LastCheckedAt = &later
	check.LastCheckedCommitSHA = "different-head"
	if ok, err := st.RecordAppSourceSyncCheck(ctx, app, check); err != nil || !ok {
		t.Fatalf("record no-deploy check: %v, %v", ok, err)
	}
	app, err = st.GetAppMetadata(app.ID)
	mustNoErr(t, err)
	if s := app.Status.SourceSync; s == nil || s.LastReleaseOperationID != syncOp.ID || s.LastReleaseCommitSHA != "target" || s.LastCheckedCommitSHA != "different-head" || !s.LastCheckedAt.Equal(later) {
		t.Fatalf("source check and accepted release should be independent: %+v", s)
	}
}
