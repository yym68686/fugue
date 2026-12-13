package appmanageddb

import (
	"fugue/internal/model"
	"strings"
	"testing"
)

func TestNewPostgresClusterNamePreservesPersistedSpec(t *testing.T) {
	legacy := strings.Repeat("x", 55)
	before := model.AppPostgresSpec{ServiceName: legacy, EndpointServiceName: "app-endpoint", CredentialSecretName: "existing-credential"}
	got := NormalizePostgresSpec("app", "runtime", before)
	if got.ServiceName != legacy || model.PostgresEndpointName(got) != before.EndpointServiceName || got.CredentialSecretName != before.CredentialSecretName {
		t.Fatal("changed a persisted database identity")
	}
	if len(NewPostgresServiceName(legacy, "")) > 50 || NewPostgresServiceName(legacy, "") == NewPostgresServiceName(legacy+"new", "") {
		t.Fatal("new database identity collision")
	}
}
