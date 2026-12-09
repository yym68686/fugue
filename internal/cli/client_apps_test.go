package cli

import (
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListAppsIncludesLiveStatusByDefault(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodGet || r.URL.Path != "/v1/apps"), "unexpected request %s %s", r.Method, r.URL.Path)
		testkit.Equal(t, r.URL.Query().Get("include_live_status"), "true", "expected include_live_status=true, got")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apps":[]}`))
	}))
	defer server.Close()

	client := testkit.Must(newClientWithOptions(server.URL, "token", clientOptions{RequireToken: true, ReadRetryCount: 0}))(t)

	testkit.NoErr(t, testkit.Err(client.ListApps()), "list apps")
}

func TestGetAppIncludesLiveStatusByDefault(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodGet || r.URL.Path != "/v1/apps/app_123"), "unexpected request %s %s", r.Method, r.URL.Path)
		testkit.Equal(t, r.URL.Query().Get("include_live_status"), "true", "expected include_live_status=true, got")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"app":{"id":"app_123"}}`))
	}))
	defer server.Close()

	client := testkit.Must(newClientWithOptions(server.URL, "token", clientOptions{RequireToken: true}))(t)
	testkit.NoErr(t, testkit.Err(client.GetApp("app_123")), "get app")
}
