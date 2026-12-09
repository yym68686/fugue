package cli

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
)

func TestAppPostgresRuntimeIDFallsBackToBackingServiceProjection(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:   "app-a",
		Spec: model.AppSpec{},
		BackingServices: []model.BackingService{{
			Type: "postgres", OwnerAppID: "app-a", Provisioner: "managed",
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "runtime-db"}},
		}},
	}
	testkit.Equal(t, appPostgresRuntimeID(app), "runtime-db", "appPostgresRuntimeID()")
}

func TestAppPostgresRuntimeIDPrefersDesiredSpec(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec: model.AppSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "runtime-spec"}},
		BackingServices: []model.BackingService{{
			Type: "postgres", OwnerAppID: "app-a", Provisioner: "managed",
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "runtime-db"}},
		}},
	}
	testkit.Equal(t, appPostgresRuntimeID(app), "runtime-spec", "appPostgresRuntimeID()")
}

func TestPostgresStatusDoesNotChooseUnrelatedService(t *testing.T) {
	app := model.App{ID: "app-a", Spec: model.AppSpec{RuntimeID: "runtime-app"}, BackingServices: []model.BackingService{
		{ID: "unrelated", OwnerAppID: "app-b", Type: "postgres", Provisioner: "managed", Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "wrong"}}},
		{ID: "owned", OwnerAppID: "app-a", Type: "postgres", Provisioner: "managed", Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "runtime-db"}}},
	}}
	testkit.Equal(t, appPostgresRuntimeID(app), "runtime-db")
	app.BackingServices = app.BackingServices[:1]
	testkit.Equal(t, appPostgresRuntimeID(app), "")
}
