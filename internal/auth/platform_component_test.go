package auth

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRequirePlatformComponentBindsVerifiedClaims(t *testing.T) {
	t.Parallel()
	keyring := platformComponentAuthTestKeyring()
	now := time.Now().UTC()
	token, err := platformcontrol.IssuePlatformComponentIdentity(keyring, platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-credential-1", Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-node-1", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle}}, now, time.Minute)
	testkit.NoErrf(t, err, "issue platform component identity: %v", err)
	authenticator := &Authenticator{PlatformComponentIdentityKeyring: keyring}
	handler := authenticator.RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := PlatformComponentIdentityFromContext(r.Context())
		testkit.Require(t, ok, "verified platform component claims are missing from context")
		testkit.Requiref(t, !(claims.CredentialID != "edge-credential-1" || claims.Component != model.PlatformConsumerComponentEdgeWorker || claims.NodeID != "edge-node-1" || claims.ScopeKey != "global"), "unexpected platform component claims: %+v", claims)
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/platform-state/consumers/trusted-heartbeat", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	testkit.Requiref(t, recorder.Code == http.StatusNoContent, "expected status %d, got %d body=%s", http.StatusNoContent, recorder.Code, recorder.Body.String())
}

func TestRequirePlatformComponentRejectsOtherBearerCredentials(t *testing.T) {
	t.Parallel()
	authenticator := &Authenticator{PlatformComponentIdentityKeyring: platformComponentAuthTestKeyring()}
	handler := authenticator.RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("handler must not run for a non-component bearer credential")
	}))
	for _, token := range []string{"tenant-api-key", "runtime-key", "node-updater-key", ""} {
		req := httptest.NewRequest(http.MethodPost, "/v1/platform-state/consumers/trusted-heartbeat", nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		testkit.Requiref(t, recorder.Code == http.StatusUnauthorized, "token %q: expected status %d, got %d", token, http.StatusUnauthorized, recorder.Code)
		testkit.Equal(t, recorder.Header().Get("Content-Type"), "application/json", "token")
		var response struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatalf("token %q: decode JSON error response: %v", token, err)
		}
		testkit.Requiref(t, !(response.Error != "unauthorized" || response.Code != "auth_required"), "token %q: unexpected JSON error response: %+v", token, response)
	}
}

func TestRequirePlatformComponentIsFailClosedWithoutKeyring(t *testing.T) {
	t.Parallel()
	handler := (&Authenticator{}).RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("handler must not run without a configured keyring")
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/platform-state/consumers/trusted-heartbeat", nil)
	req.Header.Set("Authorization", "Bearer fugue_pc_v1.invalid.invalid.invalid")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	testkit.Requiref(t, recorder.Code == http.StatusUnauthorized, "expected status %d, got %d", http.StatusUnauthorized, recorder.Code)
}

func TestEdgeRouteIntentKeyringCannotAuthenticateTheGeneralComponentSurface(t *testing.T) {
	t.Parallel()
	routeKeyring := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "route-key", Keys: map[string]string{"route-key": "route-secret"}}
	generalKeyring := platformComponentAuthTestKeyring()
	now := time.Now().UTC()
	token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(routeKeyring, platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-control-route-intent-reader", Component: model.PlatformConsumerComponentEdgeControl, NodeID: "edge-group-test", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteIntent}}, now, time.Minute))(t)
	authenticator := &Authenticator{PlatformComponentIdentityKeyring: generalKeyring, EdgeRouteIntentIdentityKeyring: routeKeyring}
	request := func(handler http.Handler) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		return recorder.Code
	}
	terminal := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	testkit.Equal(t, request(authenticator.RequireEdgeRouteIntentComponent(terminal)), http.StatusNoContent, "route keyring rejected its endpoint")
	testkit.Equal(t, request(authenticator.RequirePlatformComponent(terminal)), http.StatusUnauthorized, "route keyring escaped onto the general component surface")
}

func platformComponentAuthTestKeyring() platformcontrol.PlatformComponentIdentityKeyring {
	return platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "component-key-1", Keys: map[string]string{"component-key-1": "component-signing-secret"}}
}

func TestHostShadowCredentialCannotWriteServingEvidence(t *testing.T) {
	ring := platformComponentAuthTestKeyring()
	claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-host:observed", HostShadowReleaseID: "shadow-first", Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-b", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}}
	token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(ring, claims, time.Now(), time.Minute))(t)
	auth := &Authenticator{PlatformComponentIdentityKeyring: ring}
	handler := auth.RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stored, ok := PlatformComponentIdentityFromContext(r.Context())
		if !ok || stored.HostShadowReleaseID != claims.HostShadowReleaseID {
			t.Fatal("lost signed shadow scope")
		}
		w.WriteHeader(204)
	}))
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"POST", "shadow-heartbeat", 204}, {"POST", "shadow-heartbeat?token=test", 403}, {"GET", "shadow-heartbeat", 403},
		{"POST", "trusted-heartbeat", 403}, {"GET", "assignment?serving_only=true", 403}, {"GET", "artifacts/member", 403},
	} {
		req := httptest.NewRequest(tc.method, "/v1/platform-state/consumers/"+tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s %s status %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
	}
}

func TestHostCredentialIsBoundToSelectedReadAndTrustedReport(t *testing.T) {
	ring := platformComponentAuthTestKeyring()
	token, err := platformcontrol.IssuePlatformComponentIdentity(ring, platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-host:observation",
		Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "node-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}}, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	auth := &Authenticator{PlatformComponentIdentityKeyring: ring}
	handler := auth.RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "assignment?serving_only=true", 204}, {"POST", "trusted-heartbeat", 204},
		{"GET", "assignment", 403}, {"GET", "assignment?serving_only=false", 403}, {"GET", "artifacts/member", 403},
		{"POST", "shadow-heartbeat", 403}, {"GET", "trusted-heartbeat", 403}, {"POST", "trusted-heartbeat?token=test", 403},
	} {
		req := httptest.NewRequest(tc.method, "/v1/platform-state/consumers/"+tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Errorf("%s %s status %d, want %d", tc.method, tc.path, rec.Code, tc.status)
		}
	}
}
