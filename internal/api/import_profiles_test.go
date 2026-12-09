package api

import (
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestNormalizeAppFilesUsesDefaultConfigPath(t *testing.T) {
	files, err := normalizeAppFiles("providers: []", nil)
	mustNoErr(t, err)
	testkit.Requiref(t, len(files) == 1, "expected 1 file, got %d", len(files))
	if files[0].Path != "/home/api.yaml" {
		t.Fatalf("unexpected file path: %s", files[0].Path)
	}
	if files[0].Mode != 0o600 {
		t.Fatalf("unexpected file mode: %d", files[0].Mode)
	}
}

func TestNormalizeAppFilesAllowsEmptyInput(t *testing.T) {
	files, err := normalizeAppFiles("", nil)
	mustNoErr(t, err)
	testkit.Requiref(t, files == nil, "expected nil files, got %#v", files)
}

func TestNormalizeGenericPostgresSpecDefaultsToAppScopedUserForCNPG(t *testing.T) {
	spec, err := normalizeGenericPostgresSpec("fugue-web", nil)
	mustNoErr(t, err)
	testkit.Requiref(t, spec.Image == "", "expected generic managed postgres image to stay empty, got %q", spec.Image)
	testkit.Requiref(t, spec.User == "fugue_web", "expected app-scoped user fugue_web, got %q", spec.User)
}

func TestNormalizeGenericPostgresSpecStripsOfficialPostgresImage(t *testing.T) {
	spec, err := normalizeGenericPostgresSpec("fugue-web", &model.AppPostgresSpec{
		Image: "postgres:17.6-alpine",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, spec.Image == "", "expected official postgres image to be stripped, got %q", spec.Image)
}

func TestNormalizeGenericPostgresSpecKeepsCNPGImage(t *testing.T) {
	spec, err := normalizeGenericPostgresSpec("fugue-web", &model.AppPostgresSpec{
		Image: "ghcr.io/cloudnative-pg/postgresql:18.3-system-trixie",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, spec.Image == "ghcr.io/cloudnative-pg/postgresql:18.3-system-trixie", "expected CNPG image to be preserved, got %q", spec.Image)
}

func TestNormalizeGenericPostgresSpecKeepsManagedPostgresOverrides(t *testing.T) {
	resources := &model.ResourceSpec{
		CPUMilliCores:   300,
		MemoryMebibytes: 768,
	}
	spec, err := normalizeGenericPostgresSpec("fugue-web", &model.AppPostgresSpec{
		RuntimeID:                        "runtime_primary",
		FailoverTargetRuntimeID:          "runtime_failover",
		PrimaryNodeName:                  "node-a",
		PrimaryPlacementPendingRebalance: true,
		StorageSize:                      "5Gi",
		StorageClassName:                 "fast-rwo",
		Instances:                        2,
		SynchronousReplicas:              1,
		Resources:                        resources,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, spec.RuntimeID == "runtime_primary", "expected runtime override to be preserved, got %q", spec.RuntimeID)
	testkit.Requiref(t, spec.FailoverTargetRuntimeID == "runtime_failover", "expected failover runtime override to be preserved, got %q", spec.FailoverTargetRuntimeID)
	testkit.Requiref(t, spec.PrimaryNodeName == "node-a", "expected primary node override to be preserved, got %q", spec.PrimaryNodeName)
	testkit.Require(t, spec.PrimaryPlacementPendingRebalance, "expected primary placement rebalance override to be preserved")
	testkit.Requiref(t, spec.StorageSize == "5Gi", "expected storage size override 5Gi, got %q", spec.StorageSize)
	testkit.Requiref(t, spec.StorageClassName == "fast-rwo", "expected storage class override fast-rwo, got %q", spec.StorageClassName)
	testkit.Requiref(t, spec.Instances == 2, "expected instances override 2, got %d", spec.Instances)
	testkit.Requiref(t, spec.SynchronousReplicas == 1, "expected synchronous replicas override 1, got %d", spec.SynchronousReplicas)
	if spec.Resources == nil || spec.Resources.CPUMilliCores != 300 || spec.Resources.MemoryMebibytes != 768 {
		t.Fatalf("expected resource override to be preserved, got %+v", spec.Resources)
	}
	testkit.Require(t, spec.Resources != resources, "expected resources override to be cloned")
}

func TestNormalizeGenericPostgresSpecRejectsReservedCNPGUser(t *testing.T) {
	_, err := normalizeGenericPostgresSpec("fugue-web", &model.AppPostgresSpec{
		User: "postgres",
	})
	testkit.Require(t, err != nil, "expected reserved user error")
	testkit.Requiref(t, strings.Contains(err.Error(), `managed CNPG postgres user "postgres" is reserved`), "unexpected error: %v", err)
}
