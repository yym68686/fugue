package store

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
)

func TestNormalizeManagedPostgresSpecUsesDNS1035ServiceName(t *testing.T) {
	t.Parallel()
	spec := normalizeManagedPostgresSpec("001-demo", "runtime_demo", model.AppPostgresSpec{Password: "secret"})
	testkit.Equal(t, spec.ServiceName, "postgres-001-demo-postgres", "expected DNS-1035 postgres service name, got")
	testkit.Equal(t, defaultPostgresBindingEnv(spec)["DB_HOST"], "postgres-001-demo-postgres")
}
