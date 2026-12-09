package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestGeneratedEnvCreatedAndReused(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Generated Env")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")

	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		GeneratedEnv: map[string]model.AppGeneratedEnvSpec{
			"APP_SECRET": {
				Generate: model.AppGeneratedEnvGenerateRandom,
				Encoding: model.AppGeneratedEnvEncodingHex,
				Length:   12,
			},
		},
	})
	mustNoErr(t, err)
	first := app.Spec.Env["APP_SECRET"]
	testkit.Require(t, first != "", "expected generated APP_SECRET")
	testkit.Requiref(t, len(first) == 24, "expected 12 random bytes encoded as 24 hex chars, got %q", first)

	deploySpec := model.AppSpec{
		Image:     app.Spec.Image,
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: app.Spec.RuntimeID,
		GeneratedEnv: map[string]model.AppGeneratedEnvSpec{
			"APP_SECRET": {},
		},
	}
	op, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Env["APP_SECRET"] != first {
		t.Fatalf("expected deploy desired spec to reuse generated secret, got %+v", op.DesiredSpec)
	}

	deploySpec.Env = nil
	updated, err := s.SyncObservedManagedAppBaseline(app.ID, deploySpec, nil)
	mustNoErr(t, err)
	if got := updated.Spec.Env["APP_SECRET"]; got != first {
		t.Fatalf("expected baseline sync to reuse %q, got %q", first, got)
	}
}
