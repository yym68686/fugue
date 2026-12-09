package api

import (
	"fugue/internal/testkit"
	"net/http"
	"testing"
)

func TestPlatformStateReadRequiresArtifactAuthority(t *testing.T) {
	s, server, _, admin, app, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	const path = "/v1/platform-state/artifacts/release_set"
	for _, tc := range []struct {
		scope string
		want  int
	}{{"app.read", 403}, {"artifact.read", 200}} {
		_, key := mustCreateAPIKey(t, s, app.TenantID, tc.scope, []string{tc.scope})
		r := performJSONRequest(t, server, http.MethodGet, path, key, nil)
		testkit.Requiref(t, r.Code == tc.want, "%s: %d", tc.scope, r.Code)
	}
	if r := performJSONRequest(t, server, http.MethodGet, path, admin, nil); r.Code != 200 {
		t.Fatal(r.Code)
	}
}
