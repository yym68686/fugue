package releaseflow

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func newStoreTestDatabase(t testing.TB, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	s.ConfigureDataBlobDir(t.TempDir())
	testkit.NoErr(t, s.Init(), "init isolated PostgreSQL store")
	return s
}

func seedReleaseflowApp(t testing.TB, s *store.Store, app model.App) model.App {
	t.Helper()
	tenant := testkit.Must(s.CreateTenant("release-flow"))(t)
	project := testkit.Must(s.CreateProject(tenant.ID, "release-flow", "", ""))(t)
	spec := app.Spec
	spec.RuntimeID = model.DefaultManagedRuntimeID
	if spec.Replicas == 0 {
		spec.Replicas = 1
	}
	saved := testkit.Must(s.CreateApp(tenant.ID, project.ID, app.Name, "", spec))(t)
	app.ID, app.TenantID, app.ProjectID = saved.ID, saved.TenantID, saved.ProjectID
	return app
}
