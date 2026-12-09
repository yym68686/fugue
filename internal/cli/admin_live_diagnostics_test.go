package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminDiagnosticsStartSendsPlatformMemoryProbe(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodPost || r.URL.Path != opListPlatformDiagnosticSessions.Path), "unexpected request %s %s", r.Method, r.URL.Path)
		var request platformDiagnosticStartRequest
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&request))
		testkit.Requiref(t, !(request.Target.Type != "platform_component" || request.Target.Component != "api" || request.Kind != "memory-profile" || request.DurationSeconds != 300 || request.SampleIntervalMilliseconds != 500), "unexpected request: %+v", request)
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
	mustNoErr(t, err)
	testkit.Requiref(t, strings.Contains(stdout.String(), `"control_path": "api"`), "unexpected output: %s", stdout.String())
}

func TestUnifiedRegisteredProbeSendsPinnedReferenceAndParameters(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req platformDiagnosticStartRequest
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&req))
		testkit.Requiref(t, !(req.Kind != "probe" || req.ProbeRef != "observer-test" || req.Parameters["scope"] != "status" || req.Target.Type != "node"), "wrong registered probe request: %+v", req)
		_, _ = w.Write([]byte(`{"session":{"id":"diagnostic-test","kind":"probe","status":"queued","probe_ref":"observer-test","target":{"type":"node","node":"node-test"}}}`))
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	mustNoErr(t, runWithStreams([]string{"--base-url", server.URL, "--token", "bootstrap", "--json", "diagnostics", "run", "--probe", "observer-test", "--target-type", "node", "--node", "node-test", "--param", "scope=status"}, &stdout, &stderr))
	testkit.Require(t, strings.Contains(stdout.String(), `"probe_ref": "observer-test"`), "missing probe identity", stdout.String())
}
