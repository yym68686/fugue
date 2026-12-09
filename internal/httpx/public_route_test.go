package httpx

import (
	"context"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIsFugueRouteNotFound(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		body   string
		miss   bool
	}{
		{"worker", 404, "edge route not found\n", true},
		{"caddy", 404, "fugue route not found\n", true},
		{"app 404", 404, "404 page not found\n", false},
		{"diagnostic page quotes message", 404, "<p>fugue route not found</p>", false},
		{"different status", 200, "fugue route not found\n", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsFugueRouteNotFound(tt.status, []byte(tt.body)); got != tt.miss {
				t.Fatalf("route miss = %t, want %t", got, tt.miss)
			}
		})
	}
}

func TestPublicRouteProbeDoesNotFollowRedirectOrSendCredentials(t *testing.T) {
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		testkit.Checkf(t, !(r.Method != "HEAD" || r.URL.Path != "/app/" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != ""), "unexpected request: %s %s", r.Method, r.URL.Path)
		w.Header().Set("Location", "/private")
		w.WriteHeader(302)
	}))
	defer server.Close()
	got := ObservePublicRoute(context.Background(), server.URL+"/app/", server.Client())
	testkit.Requiref(t, !(!got.Reachable || hits != 1), "redirect was followed or rejected: %+v hits=%d", got, hits)
}
func TestPublicRouteAvailabilityDistinguishesAuthFromMissingAndFailedRoutes(t *testing.T) {
	for _, code := range []int{200, 204, 301, 401, 403, 404, 405, 500, 502, 503} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }))
		got := ObservePublicRoute(context.Background(), server.URL, server.Client())
		server.Close()
		want := code < 500 && code != 404
		testkit.Checkf(t, !(got.Reachable != want || got.StatusCode != code), "code=%d got=%+v", code, got)
	}
	for _, target := range []string{"file:///etc/passwd", "https://user:secret@example.test/", "https://example.test/?token=secret"} {
		if got := ObservePublicRoute(context.Background(), target, nil); got.Reachable || got.Reason != "invalid public route URL" {
			t.Fatal(got)
		}
	}
}
func TestPublicRouteDefaultTransportRejectsPrivateTargets(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("private target was contacted") }))
	defer server.Close()
	if got := ObservePublicRoute(context.Background(), server.URL, nil); got.Reachable || got.StatusCode != 0 {
		t.Fatal(got)
	}
}

func TestPublicRouteApplication404RequiresOriginResponseEvidence(t *testing.T) {
	for _, test := range []struct {
		name, requestID, timing string
		reachable               bool
	}{
		{name: "missing-route"},
		{name: "edge-request-only", requestID: "edge_probe"},
		{name: "origin-timing-only", timing: "fugue_origin_ttfb;dur=2"},
		{name: "connection-without-response", requestID: "edge_probe", timing: "fugue_origin_connect;dur=2"},
		{name: "application-not-found", requestID: "edge_probe", timing: "fugue_origin_connect;dur=1, fugue_origin_ttfb;dur=2", reachable: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Fugue-Edge-Request-Id", test.requestID)
				w.Header().Set("Server-Timing", test.timing)
				w.WriteHeader(http.StatusNotFound)
			}))
			defer server.Close()
			if got := ObservePublicRoute(context.Background(), server.URL, server.Client()); got.Reachable != test.reachable {
				t.Fatalf("wrong availability: %+v", got)
			}
		})
	}
}
