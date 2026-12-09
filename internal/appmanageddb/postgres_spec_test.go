package appmanageddb

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestOwnedPostgresSpecSelection(t *testing.T) {
	service := func(id, owner, provisioner, status string) model.BackingService {
		return model.BackingService{
			ID: id, OwnerAppID: owner, Type: model.BackingServiceTypePostgres,
			Provisioner: provisioner, Status: status,
			Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: id}},
		}
	}
	legacy := service("legacy", "", "", "")
	owned := service("owned", " app-1 ", " MANAGED ", "")
	foreign := service("foreign", "app-2", "", "")
	deleted := service("deleted", "app-1", "", " DELETED ")
	external := service("external", "app-1", model.BackingServiceProvisionerExternal, "")
	unbound := service("unbound", "", "", "")
	for _, tt := range []struct {
		name     string
		inline   *model.AppPostgresSpec
		services []model.BackingService
		want     string
	}{
		{"inline wins", &model.AppPostgresSpec{Database: "inline"}, []model.BackingService{legacy, owned}, "inline"},
		{"owned wins without a binding", nil, []model.BackingService{deleted, external, legacy, owned}, "owned"},
		{"bound legacy is the fallback", nil, []model.BackingService{foreign, deleted, external, unbound, legacy}, "legacy"},
		{"no eligible database", nil, []model.BackingService{foreign, deleted, external, unbound}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			app := model.App{
				ID: "app-1", Name: "Example", Spec: model.AppSpec{RuntimeID: " runtime-1 ", Postgres: tt.inline},
				BackingServices: tt.services,
				Bindings:        []model.ServiceBinding{{ServiceID: "legacy"}, {ServiceID: "foreign"}},
			}
			got := OwnedPostgresSpec(app)
			if tt.want == "" {
				if got != nil {
					t.Fatalf("selected ineligible database %q", got.Database)
				}
				return
			}
			testkit.Requiref(t, !(got == nil || got.Database != tt.want || got.RuntimeID != "runtime-1"), "got %#v; want %q on runtime-1", got, tt.want)
		})
	}
}

func TestNormalizePostgresSpecDefaultsAndDetachesResources(t *testing.T) {
	input := model.AppPostgresSpec{
		Image: " postgres:16 ", FailoverTargetRuntimeID: " standby ",
		Resources: &model.ResourceSpec{CPUMilliCores: 700}, RuntimeResources: &model.ResourceSpec{CPUMilliCores: 800},
	}
	got := NormalizePostgresSpec("My Example", "primary", input)
	defaults := model.DefaultManagedPostgresResources()
	testkit.Requiref(t, !(got.Database != "my-example" || got.ServiceName != "my-example-postgres" || got.User != model.DefaultManagedPostgresUser("My Example") ||
		got.Image != "" || got.StorageSize != model.DefaultManagedPostgresStorageSize || got.RuntimeID != "primary" ||
		got.FailoverTargetRuntimeID != "standby" || got.Instances != 2 || got.SynchronousReplicas != 1 ||
		got.Resources == nil || got.Resources.CPUMilliCores != 700 || got.Resources.MemoryMebibytes != defaults.MemoryMebibytes), "unexpected normalized spec: %#v", got)
	got.Resources.CPUMilliCores = 1
	got.RuntimeResources.CPUMilliCores = 1
	testkit.Require(t, !(input.Resources.CPUMilliCores != 700 || input.Resources.MemoryMebibytes != 0 || input.RuntimeResources.CPUMilliCores != 800), "normalization shared mutable resources with the source")
	invalid := model.ResourceSpec{CPUMilliCores: 700, CPULimitMilliCores: 699}
	if value, ok := NormalizePostgresResources(&invalid, defaults); ok || value != nil {
		t.Fatal("accepted a limit below its request")
	}
	got = NormalizePostgresSpec("My Example", "primary", model.AppPostgresSpec{Resources: &invalid})
	if got.Resources == nil || *got.Resources != defaults {
		t.Fatalf("did not apply fallback resources: %#v", got.Resources)
	}
}
