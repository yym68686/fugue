package auth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
)

func TestRequirePlatformComponentBindsVerifiedClaims(t *testing.T) {
	t.Parallel()

	keyring := platformComponentAuthTestKeyring()
	now := time.Now().UTC()
	token, err := platformcontrol.IssuePlatformComponentIdentity(keyring, platformcontrol.PlatformComponentIdentityClaims{
		CredentialID:  "edge-credential-1",
		Component:     model.PlatformConsumerComponentEdgeWorker,
		NodeID:        "edge-node-1",
		ScopeKey:      "global",
		ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteBundle},
	}, now, time.Minute)
	testkit.NoErrf(t, err, "issue platform component identity: %v", err)

	authenticator := &Authenticator{PlatformComponentIdentityKeyring: keyring}
	handler := authenticator.RequirePlatformComponent(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := PlatformComponentIdentityFromContext(r.Context())
		testkit.Require(t, ok, "verified platform component claims are missing from context")
		testkit.Requiref(t, !(claims.CredentialID != "edge-credential-1" ||
			claims.Component != model.PlatformConsumerComponentEdgeWorker ||
			claims.NodeID != "edge-node-1" ||
			claims.ScopeKey != "global"), "unexpected platform component claims: %+v", claims)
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
		if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json" {
			t.Fatalf("token %q: expected JSON error response, got content type %q", token, contentType)
		}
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
	token, err := platformcontrol.IssuePlatformComponentIdentity(routeKeyring, platformcontrol.PlatformComponentIdentityClaims{
		CredentialID: "edge-control-route-intent-reader", Component: model.PlatformConsumerComponentEdgeControl,
		NodeID: "edge-group-test", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindEdgeRouteIntent},
	}, now, time.Minute)
	testkit.NoErr(t, err)
	authenticator := &Authenticator{PlatformComponentIdentityKeyring: generalKeyring, EdgeRouteIntentIdentityKeyring: routeKeyring}
	request := func(handler http.Handler) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		return recorder.Code
	}
	terminal := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	if got := request(authenticator.RequireEdgeRouteIntentComponent(terminal)); got != http.StatusNoContent {
		t.Fatalf("route keyring rejected its endpoint: %d", got)
	}
	if got := request(authenticator.RequirePlatformComponent(terminal)); got != http.StatusUnauthorized {
		t.Fatalf("route keyring escaped onto the general component surface: %d", got)
	}
}

func platformComponentAuthTestKeyring() platformcontrol.PlatformComponentIdentityKeyring {
	return platformcontrol.PlatformComponentIdentityKeyring{
		ActiveKeyID: "component-key-1",
		Keys: map[string]string{
			"component-key-1": "component-signing-secret",
		},
	}
}
