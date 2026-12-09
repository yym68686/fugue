package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/trafficoverride"
)

func TestTrafficOverrideAdminLifecycleIsSignedCASAndSecretSafe(t *testing.T) {
	t.Parallel()
	stateStore, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	hostname := "app.example.com"
	server.trafficOverrideRouteProbe = func(_ context.Context, route, answer string) error {
		testkit.Requiref(t, !(route != hostname || answer != "192.0.2.10"), "unexpected route probe %s -> %s", answer, route)
		return nil
	}
	request := map[string]any{
		"answers":              []string{"192.0.2.10"},
		"required_host_routes": []string{hostname},
		"route_generation":     "route-generation-1",
		"route_digest":         "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"activate_at":          time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
		"expires_at":           time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"reason":               "emergency route verification",
		"expected_generation":  0,
	}
	mustJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/"+hostname, "", request, http.StatusUnauthorized)
	created := mustJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/"+hostname, adminKey, request, http.StatusOK)
	var createdBody struct {
		Override model.TrafficOverride `json:"override"`
	}
	mustNoErr(t, json.Unmarshal(created.Body.Bytes(), &createdBody))
	keyring, err := stateStore.GetTrafficOverrideSigningKeyring()
	testkit.Requiref(t, !(err != nil || trafficoverride.VerifyWithKeyring(createdBody.Override, keyring) != nil), "created override is not signed by the independent keyring: %v", err)
	mustJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/"+hostname, adminKey, request, http.StatusConflict)
	listed := performJSONRequest(t, server, http.MethodGet, "/v1/admin/traffic-overrides", adminKey, nil)
	if listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), hostname) {
		t.Fatalf("list override: %d body=%s", listed.Code, listed.Body.String())
	}
	keyStatus := performJSONRequest(t, server, http.MethodGet, "/v1/admin/traffic-override-signing-key", adminKey, nil)
	if keyStatus.Code != http.StatusOK || strings.Contains(keyStatus.Body.String(), keyring.CurrentPrivateKey) || !strings.Contains(keyStatus.Body.String(), keyring.CurrentPublicKey) {
		t.Fatalf("signing key status leaked secret material: %d body=%s", keyStatus.Code, keyStatus.Body.String())
	}
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/traffic-override-signing-key/rotate", adminKey, map[string]any{"expected_generation": keyring.Generation}, http.StatusOK)
	rotatedKeyring, err := stateStore.GetTrafficOverrideSigningKeyring()
	testkit.Requiref(t, !(err != nil || trafficoverride.VerifyWithKeyring(createdBody.Override, rotatedKeyring) != nil), "previous key did not verify existing artifact after rotation: %v", err)
	revoked := performJSONRequest(t, server, http.MethodPost, "/v1/admin/traffic-overrides/"+hostname+"/revoke", adminKey, map[string]any{"reason": "incident resolved safely", "expected_generation": 1})
	if revoked.Code != http.StatusOK || !strings.Contains(revoked.Body.String(), `"state":"revoked"`) {
		t.Fatalf("revoke override: %d body=%s", revoked.Code, revoked.Body.String())
	}
	events, err := stateStore.ListAuditEvents("", true, 100)
	mustNoErr(t, err)
	actions := map[string]bool{}
	for _, event := range events {
		if event.TargetType == "traffic_override" || event.TargetType == "traffic_override_signing_key" {
			actions[event.Action] = true
			encoded, err := json.Marshal(event)
			mustNoErr(t, err)
			testkit.Require(t, !strings.Contains(string(encoded), keyring.CurrentPrivateKey), "traffic override audit metadata leaked private signing key")
		}
	}
	for _, action := range []string{"traffic_override.stage", "traffic_override.signing_key.rotate", "traffic_override.revoke"} {
		testkit.Requiref(t, actions[action], "missing traffic override audit action %q: %+v", action, actions)
	}
}

func TestDNSTrafficOverrideFeedIsScopedSignedAndExcludesRevokedArtifacts(t *testing.T) {
	t.Parallel()
	stateStore, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	hostname := "app.example.com"
	server.trafficOverrideRouteProbe = func(_ context.Context, route, answer string) error {
		testkit.Requiref(t, !(route != hostname || answer != "192.0.2.10"), "unexpected route probe %s -> %s", answer, route)
		return nil
	}
	request := map[string]any{
		"answers":              []string{"192.0.2.10"},
		"required_host_routes": []string{hostname},
		"route_generation":     "route-generation-feed-1",
		"route_digest":         "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		"activate_at":          time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
		"expires_at":           time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"reason":               "emergency feed verification",
		"expected_generation":  0,
	}
	mustJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/"+hostname, adminKey, request, http.StatusOK)
	feed := httptest.NewRecorder()
	feedReq := httptest.NewRequest(http.MethodGet, "/v1/dns/traffic-overrides?token=edge-secret&zone=example.com", nil)
	server.Handler().ServeHTTP(feed, feedReq)
	mustStatus(t, feed, http.StatusOK)
	var feedBody struct {
		Feed dnsTrafficOverrideFeed `json:"feed"`
	}
	mustDecodeJSON(t, feed, &feedBody)
	testkit.Requiref(t, !(len(feedBody.Feed.Overrides) != 1 || feedBody.Feed.Overrides[0].Hostname != hostname), "unexpected override feed: %+v", feedBody.Feed)
	keyring, err := stateStore.GetTrafficOverrideSigningKeyring()
	mustNoErr(t, err)
	testkit.Require(t, !strings.Contains(feed.Body.String(), keyring.CurrentPrivateKey), "DNS override feed leaked private signing material")
	mustNoErr(t, trafficoverride.Verify(feedBody.Feed.Overrides[0], feedBody.Feed.SigningKey.CurrentPublicKey, feedBody.Feed.SigningKey.CurrentKeyID))
	revoked := performJSONRequest(t, server, http.MethodPost, "/v1/admin/traffic-overrides/"+hostname+"/revoke", adminKey, map[string]any{
		"reason":              "feed test completed",
		"expected_generation": 1,
	})
	mustStatus(t, revoked, http.StatusOK)
	feed = httptest.NewRecorder()
	feedReq = httptest.NewRequest(http.MethodGet, "/v1/dns/traffic-overrides?token=edge-secret&zone=example.com", nil)
	server.Handler().ServeHTTP(feed, feedReq)
	mustDecodeJSON(t, feed, &feedBody)
	testkit.Requiref(t, len(feedBody.Feed.Overrides) == 0, "revoked override remained in DNS feed: %+v", feedBody.Feed.Overrides)
}

func TestTrafficOverrideRejectsCandidateWithoutVerifiedHostRoute(t *testing.T) {
	t.Parallel()
	_, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	server.trafficOverrideRouteProbe = func(context.Context, string, string) error {
		return errors.New("route not loaded")
	}
	recorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/alias.example.com", adminKey, map[string]any{
		"answers":              []string{"192.0.2.10"},
		"required_host_routes": []string{"app.example.com"},
		"route_generation":     "route-generation-probe-failure",
		"route_digest":         "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"activate_at":          time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
		"expires_at":           time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"reason":               "candidate route probe failure",
		"expected_generation":  0,
	})
	mustStatus(t, recorder, http.StatusUnprocessableEntity)
}

func TestTrafficOverrideRejectsMismatchedPreparedDigestAsInputError(t *testing.T) {
	t.Parallel()
	_, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.com")
	server.trafficOverrideRouteProbe = func(context.Context, string, string) error { return nil }
	recorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/traffic-overrides/alias.example.com", adminKey, map[string]any{
		"answers":              []string{"192.0.2.10"},
		"required_host_routes": []string{"app.example.com"},
		"route_generation":     "route-generation-prepared-digest",
		"route_digest":         "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"prepared_digest":      "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		"activate_at":          time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
		"expires_at":           time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"reason":               "prepared digest validation",
		"expected_generation":  0,
	})
	testkit.Requiref(t, !(recorder.Code != http.StatusUnprocessableEntity || !strings.Contains(recorder.Body.String(), "prepared_digest")), "expected prepared digest input error, got %d body=%s", recorder.Code, recorder.Body.String())
}
