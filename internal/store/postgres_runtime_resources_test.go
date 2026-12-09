package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReconcileManagedPostgresRuntimeResourcesIsServerOwned(t *testing.T) {
	t.Parallel()

	current := &model.AppPostgresSpec{
		RuntimeResources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 768},
	}
	omitted := &model.AppPostgresSpec{}
	mustNoErr(t, reconcileManagedPostgresRuntimeResources(omitted, current))
	if omitted.RuntimeResources == nil || *omitted.RuntimeResources != *current.RuntimeResources {
		t.Fatalf("runtime target was not preserved: %+v", omitted.RuntimeResources)
	}
	testkit.Require(t, omitted.RuntimeResources != current.RuntimeResources, "preserved runtime target aliases persisted state")

	roundTrip := &model.AppPostgresSpec{RuntimeResources: model.CloneResourceSpec(current.RuntimeResources)}
	mustNoErr(t, reconcileManagedPostgresRuntimeResources(roundTrip, current))

	changed := &model.AppPostgresSpec{RuntimeResources: &model.ResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 768}}
	if err := reconcileManagedPostgresRuntimeResources(changed, current); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected changed runtime target to fail closed, got %v", err)
	}
	created := &model.AppPostgresSpec{RuntimeResources: model.CloneResourceSpec(current.RuntimeResources)}
	if err := reconcileManagedPostgresRuntimeResources(created, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected client-created runtime target to fail closed, got %v", err)
	}
}

func TestNormalizePostgresSpecResourcesKeepsBootstrapAndRuntimeTargetsSeparate(t *testing.T) {
	t.Parallel()

	spec := &model.AppPostgresSpec{
		Resources: &model.ResourceSpec{
			CPUMilliCores:   100,
			MemoryMebibytes: 512,
		},
		RuntimeResources: &model.ResourceSpec{
			CPUMilliCores:        250,
			MemoryMebibytes:      768,
			CPULimitMilliCores:   500,
			MemoryLimitMebibytes: 1024,
		},
	}
	mustNoErr(t, normalizePostgresSpecResources(spec))
	testkit.Requiref(t, !(spec.Resources.CPUMilliCores != 100 || spec.Resources.MemoryMebibytes != 512), "bootstrap resources drifted: %+v", spec.Resources)
	testkit.Requiref(t, !(spec.RuntimeResources.CPUMilliCores != 250 || spec.RuntimeResources.MemoryMebibytes != 768), "runtime resources drifted: %+v", spec.RuntimeResources)
	testkit.Require(t, spec.Resources != spec.RuntimeResources, "bootstrap and runtime resources must not alias")
}

func TestNormalizePostgresSpecResourcesRejectsInvalidRuntimeTarget(t *testing.T) {
	t.Parallel()

	spec := &model.AppPostgresSpec{
		Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 512},
		RuntimeResources: &model.ResourceSpec{
			CPUMilliCores:      500,
			MemoryMebibytes:    512,
			CPULimitMilliCores: 250,
		},
	}
	if err := normalizePostgresSpecResources(spec); err == nil {
		t.Fatal("expected runtime request above limit to fail closed")
	}
}

func TestPostgresEffectiveResourcesUsesRuntimeTarget(t *testing.T) {
	t.Parallel()

	bootstrap := model.ResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 1024}
	runtimeTarget := model.ResourceSpec{CPUMilliCores: 150, MemoryMebibytes: 640}
	got := postgresEffectiveResources(model.AppPostgresSpec{
		Resources:        &bootstrap,
		RuntimeResources: &runtimeTarget,
		StorageSize:      "20Gi",
	})
	testkit.Requiref(t, !(got.CPUMilliCores != 150 || got.MemoryMebibytes != 640 || got.StorageGibibytes != 20), "expected runtime target to drive effective resources, got %+v", got)
}

func TestCloneBackingServiceDetachesRuntimeResources(t *testing.T) {
	t.Parallel()

	service := model.BackingService{Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{
		Resources:        &model.ResourceSpec{CPUMilliCores: 100},
		RuntimeResources: &model.ResourceSpec{CPUMilliCores: 250},
	}}}
	cloned := cloneBackingService(service)
	cloned.Spec.Postgres.RuntimeResources.CPUMilliCores = 500
	testkit.Requiref(t, service.Spec.Postgres.RuntimeResources.CPUMilliCores == 250, "cloned runtime resources alias original: original=%+v clone=%+v", service, cloned)
}

func TestCreateManagedPostgresRejectsClientRuntimeResources(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "client-runtime-target")
	project := mustCreateProject(t, s, tenant.ID, "client-runtime-target", "")
	target := &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 512}
	if _, err := s.CreateBackingService(tenant.ID, project.ID, "runtime-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{RuntimeResources: target},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected backing-service runtime target to be rejected, got %v", err)
	}
	if _, err := s.CreateApp(tenant.ID, project.ID, "app", "", model.AppSpec{
		Image:    "nginx:1.27",
		Replicas: 1,
		Postgres: &model.AppPostgresSpec{RuntimeResources: target},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected app runtime target to be rejected, got %v", err)
	}
}
