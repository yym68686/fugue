package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func importBuildFixture(t *testing.T, s *Store) (model.App, model.Operation) {
	t.Helper()
	mustNoErr(t, s.Init())
	tenant := mustCreateTenant(t, s, model.NewID("build_result_tenant"))
	if s.db != nil {
		t.Cleanup(func() {
			testkit.CheckNoErr(t, testkit.Err(s.db.Exec(`DELETE FROM fugue_tenants WHERE id=$1`, tenant.ID)))
		})
	}
	project := mustCreateProject(t, s, tenant.ID, "release", "")
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", CommitSHA: "old"}, model.AppRoute{})
	mustNoErr(t, err)
	source := *app.Source
	source.CommitSHA = "next"
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: &app.Spec, DesiredSource: &source})
	mustNoErr(t, err)
	op, claimed, err := queuetest.Start(s.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), err)
	return app, op
}

func testImportBuildResult(t *testing.T, s *Store) {
	t.Helper()
	app, op := importBuildFixture(t, s)
	before, _ := s.GetApp(app.ID)
	spec, source := *cloneAppSpec(op.DesiredSpec), *model.CloneAppSource(op.DesiredSource)
	spec.Image, source.ResolvedImageRef = "registry.example/service@sha256:verified", "registry.example/service:build"
	testkit.NoErr(t, testkit.Err(s.RecordImportBuildResult(op, spec, source, &source)))
	testkit.NoErr(t, testkit.Err(s.FailManagedOperationGuarded(op, errors.New("queue deploy after import: billing balance depleted"))))
	persisted := testkit.Must(s.GetOperation(op.ID))(t)
	testkit.Require(t, !(persisted.DesiredSpec.Image != spec.Image || persisted.DesiredSource.ResolvedImageRef != source.ResolvedImageRef || persisted.DesiredOriginSource.CommitSHA != source.CommitSHA || persisted.ConfigBaseSpec == nil), "build identity lost after admission failure", persisted)
	after, _ := s.GetApp(app.ID)
	testkit.Require(t, !(!reflect.DeepEqual(before.Spec, after.Spec) || !reflect.DeepEqual(before.Source, after.Source)), "saving build changed serving intent")
	if _, err := s.RecordImportBuildResult(op, spec, source, &source); !errors.Is(err, ErrConflict) {
		t.Fatal("stale worker rewrote terminal result", err)
	}
}

func TestImportBuildResultSurvivesAdmissionFailure(t *testing.T) {
	testImportBuildResult(t, newStoreTestDatabase(t, ""))
}

func TestImportBuildResultPostgres(t *testing.T) {
	s := billingBatchPGStore(t)
	prepareImportBuildPostgres(t, s)
	testImportBuildResult(t, s)
}

func prepareImportBuildPostgres(t *testing.T, s *Store) {
	t.Helper()
	testkit.NoErr(t, testkit.Err(s.db.Exec(postgresSchemaBatch())))
	mustNoErr(t, schemamigrate.MigrateEdgeInstanceFencing(context.Background(), s.databaseURL))
}
