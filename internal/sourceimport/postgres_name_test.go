package sourceimport

import (
	"fugue/internal/model"
	"strings"
	"testing"
)

func TestManagedPostgresClusterNameBeforeEnvironmentResolution(t *testing.T) {
	owner := strings.Repeat("tenant-", 10) + "app"
	spec := &model.AppPostgresSpec{User: "appuser", Database: "db", Password: "fixture"}
	first, err := ManagedPostgresSpec(ComposeService{Name: "database-one", Postgres: spec}, owner)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ManagedPostgresSpec(ComposeService{Name: "database-two", Postgres: spec}, owner)
	if err != nil {
		t.Fatal(err)
	}
	if first.ServiceName == second.ServiceName || len(first.ServiceName) > 50 || len(second.ServiceName) > 50 || spec.ServiceName != "" {
		t.Fatalf("invalid cluster identities %q %q", first.ServiceName, second.ServiceName)
	}
	if first.ServiceName != model.NewPostgresClusterName(owner+"-database-one-postgres", "") {
		t.Fatal(first.ServiceName)
	}
}
