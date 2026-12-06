package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubeletMetricsRelayFixedRoutesAndTokenRotation(t *testing.T) {
	var paths, authorities []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.Method+" "+r.RequestURI)
		authorities = append(authorities, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "text/plain;version=0.0.4")
		_, _ = io.WriteString(w, "metric 1\n")
	}))
	defer up.Close()
	token := filepath.Join(t.TempDir(), "token")
	handler := kubeletMetricsHandler(up.Client(), up.URL, token)
	writeToken := func(value string) {
		t.Helper()
		if err := os.WriteFile(token, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(method, path string, code int) {
		t.Helper()
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Authorization", "Bearer ignored")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != code || (code != 200 && strings.Contains(w.Body.String(), "Bearer")) {
			t.Fatalf("%s %s: got %d, expected %d", method, path, w.Code, code)
		}
	}
	check("GET", "/kubelet-metrics", 502)
	writeToken("old.projection\n")
	check("GET", "/pods", 404)
	check("GET", "/kubelet-metrics?path=/pods", 404)
	check("GET", "/kubelet-%6detrics", 404)
	check("POST", "/kubelet-metrics", 405)
	check("GET", "/kubelet-metrics", 200)
	writeToken("fresh.projection")
	check("GET", "/kubelet-cadvisor", 200)
	writeToken(strings.Repeat("x", 8193))
	check("GET", "/kubelet-cadvisor", 502)
	if strings.Join(paths, ",") != "GET /metrics,GET /metrics/cadvisor" ||
		strings.Join(authorities, ",") != "Bearer old.projection,Bearer fresh.projection" {
		t.Fatal("the relay did not use exactly the allowed upstream paths and current per-scrape credentials")
	}
}
