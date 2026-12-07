package main

import (
	"compress/gzip"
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
	handler := kubeletMetricsHandler(up.Client(), up.URL, token, controlCADvisorLimit, false)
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

func TestWorkerCADvisorPreservesLargeScrapeWithoutRemovingBounds(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("projected-fixture-token"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		limit  int64
		size   int
		status int
	}{
		{"control-rejects-large", controlCADvisorLimit, 9 << 20, http.StatusBadGateway},
		{"worker-preserves-large", workerCADvisorLimit, 9 << 20, http.StatusOK},
		{"worker-rejects-oversize", workerCADvisorLimit, workerCADvisorLimit + 1, http.StatusBadGateway},
	} {
		t.Run(test.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/metrics/cadvisor" {
					t.Error("unexpected upstream path")
				}
				w.Header().Set("Content-Type", "text/plain;version=0.0.4")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush() // exercise the limit without Content-Length
				_, _ = io.Copy(w, io.LimitReader(strings.NewReader(strings.Repeat("x", test.size)), int64(test.size)))
			}))
			defer up.Close()
			w := httptest.NewRecorder()
			kubeletMetricsHandler(up.Client(), up.URL, token, test.limit, true).ServeHTTP(w, httptest.NewRequest("GET", "/kubelet-cadvisor", nil))
			if w.Code != test.status || (w.Code == http.StatusOK && w.Body.Len() != test.size) {
				t.Fatalf("response code=%d size=%d; want code=%d for input size=%d", w.Code, w.Body.Len(), test.status, test.size)
			}
		})
	}
}

func TestWorkerMetricsCompressionIsNegotiatedWithoutChangingSamples(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("fixture-token"), 0600); err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("container_cpu_usage_seconds_total{container=\"fixture\"} 1\n", 12000)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain;version=0.0.4")
		_, _ = io.WriteString(w, body)
	}))
	defer up.Close()
	for _, c := range []struct {
		worker bool
		accept string
		want   bool
	}{
		{true, "gzip", true}, {true, "zstd, gzip; q=0.9", true},
		{true, "gzip;q=0, identity", false}, {true, "gzip;q=not-a-number", false},
		{true, "identity", false}, {false, "gzip", false},
	} {
		r := httptest.NewRequest("GET", "/kubelet-cadvisor", nil)
		r.Header.Set("Accept-Encoding", c.accept)
		w := httptest.NewRecorder()
		kubeletMetricsHandler(up.Client(), up.URL, token, workerCADvisorLimit, c.worker).ServeHTTP(w, r)
		if w.Code != http.StatusOK || (w.Header().Get("Content-Encoding") == "gzip") != c.want ||
			(w.Header().Get("Vary") == "Accept-Encoding") != c.worker {
			t.Fatalf("worker=%v accept=%q code=%d headers=%v", c.worker, c.accept, w.Code, w.Header())
		}
		if c.want {
			if w.Body.Len() >= len(body)/10 {
				t.Fatal("fixture did not materially reduce wire bytes")
			}
			z, err := gzip.NewReader(w.Body)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := io.ReadAll(z)
			_ = z.Close()
			if err != nil || string(decoded) != body {
				t.Fatalf("decoded response changed: %v", err)
			}
		} else if w.Body.String() != body {
			t.Fatal("identity response changed")
		}
	}
}
