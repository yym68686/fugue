package api

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
)

func TestMergedAppEnvRepairsLegacyManagedPostgresBindingHost(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Env: map[string]string{"APP_ENV": "prod"}}, BackingServices: []model.BackingService{{ID: "service_demo", Type: model.BackingServiceTypePostgres, Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "demo", User: "root", Password: "secret", ServiceName: "demo-postgres"}}}}, Bindings: []model.ServiceBinding{{ServiceID: "service_demo", Env: map[string]string{"DB_TYPE": "postgres", "DB_HOST": "demo-postgres", "DB_PORT": "5432", "DB_USER": "legacy", "DB_PASSWORD": "legacy-secret", "DB_NAME": "legacy", "KEEP": "custom"}}}}
	env := mergedAppEnv(app)
	testkit.Equal(t, env["DB_HOST"], "demo-postgres")
	testkit.Equal(t, env["DB_USER"], "root")
	testkit.Equal(t, env["DB_NAME"], "demo")
	testkit.Equal(t, env["KEEP"], "custom")
	testkit.Equal(t, env["APP_ENV"], "prod")
}
