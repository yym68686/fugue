package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAdminEdgeCacheCheckCommandReportsSecondHit(t *testing.T) {
	t.Parallel()

	var count atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodGet || r.URL.Path != "/_next/static/chunks/app.js"), "unexpected request %s %s", r.Method, r.URL.Path)
		seen := count.Add(1)
		if seen == 1 {
			w.Header().Set("X-Fugue-Cache", "miss")
		} else {
			w.Header().Set("X-Fugue-Cache", "hit")
		}
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("app.js"))
	}))
	defer server.Close()
	parsedServerURL := testkit.Must(url.Parse(server.URL))(t)
	targetURL := "http://asset.example.com:" + parsedServerURL.Port() + "/_next/static/chunks/app.js"

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	testkit.NoErr(t, runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "token",
		"--json",
		"admin", "edge", "cache-check",
		targetURL,
		"--edge-ip", "127.0.0.1",
	}, &stdout, &stderr))

	var report edgeCacheCheckReport
	mustNoErr(t, json.Unmarshal(stdout.Bytes(), &report))
	testkit.Requiref(t, report.Pass, "expected cache check to pass, got %+v", report)
	testkit.Requiref(t, len(report.Attempts) == 2, "expected 2 attempts, got %+v", report.Attempts)
	if got := strings.ToLower(strings.TrimSpace(report.Attempts[0].CacheStatus)); got != "miss" {
		t.Fatalf("expected first attempt miss, got %+v", report.Attempts[0])
	}
	if got := strings.ToLower(strings.TrimSpace(report.Attempts[1].CacheStatus)); got != "hit" {
		t.Fatalf("expected second attempt hit, got %+v", report.Attempts[1])
	}
	testkit.Requiref(t, count.Load() == 2, "expected two upstream requests, got %d", count.Load())
}
