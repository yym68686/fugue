package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminDiagnosticsStartSendsPlatformMemoryProbe(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != opListPlatformDiagnosticSessions.Path {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var request platformDiagnosticStartRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if request.Target.Type != "platform_component" || request.Target.Component != "api" || request.Kind != "memory-profile" || request.DurationSeconds != 300 || request.SampleIntervalMilliseconds != 500 {
			t.Fatalf("unexpected request: %+v", request)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"session":{"id":"diagnostic-test","kind":"memory-profile","status":"queued","target":{"type":"platform_component","component":"api","namespace":"fugue-system","pod":"api-1","container":"api","node":"node-1"},"control_path":"api","duration_seconds":300,"frequency_hz":19,"sample_interval_milliseconds":500,"created_at":"2026-09-05T00:00:00Z"}}`))
	}))
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL, "--token", "bootstrap", "--json", "admin", "diagnostics", "start",
		"--component", "api", "--kind", "memory-profile", "--duration", "300", "--sample-interval-ms", "500",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("run diagnostics start: %v stderr=%s", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"control_path": "api"`) {
		t.Fatalf("unexpected output: %s", stdout.String())
	}
}

func TestUnifiedRegisteredProbeSendsPinnedReferenceAndParameters(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req platformDiagnosticStartRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatal(err)
		}
		if req.Kind != "probe" || req.ProbeRef != "observer-test" || req.Parameters["scope"] != "status" || req.Target.Type != "node" {
			t.Fatalf("wrong registered probe request: %+v", req)
		}
		_, _ = w.Write([]byte(`{"session":{"id":"diagnostic-test","kind":"probe","status":"queued","probe_ref":"observer-test","target":{"type":"node","node":"node-test"}}}`))
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	if err := runWithStreams([]string{"--base-url", server.URL, "--token", "bootstrap", "--json", "diagnostics", "run", "--probe", "observer-test", "--target-type", "node", "--node", "node-test", "--param", "scope=status"}, &stdout, &stderr); err != nil {
		t.Fatal(err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"probe_ref": "observer-test"`) {
		t.Fatal("missing probe identity", stdout.String())
	}
}
