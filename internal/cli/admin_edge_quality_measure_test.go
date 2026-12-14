package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestQualityMeasureExplainsPartialOutputWithoutResubmitting(t *testing.T) {
	t.Setenv("FUGUE_CONFIG_DIR", t.TempDir())
	t.Setenv("FUGUE_CLI_UPDATE_CHECK", "off")
	for _, tc := range []struct {
		stage           string
		status, reports int
	}{{"plan", http.StatusServiceUnavailable, 0}, {"measure", http.StatusOK, 1}} {
		t.Run(tc.stage, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "POST" || r.URL.Path != "/v1/admin/edge-quality/client-probes" {
					t.Error("unexpected measurement request", r.Method, r.URL)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("{}"))
			}))
			defer server.Close()
			out, _, err := runCLICapture("--base-url", server.URL, "--token", "test", "admin", "edge", "quality-measure", "app.example.test", "--traffic-class", "streaming", "--observer", "test", "--rounds", "2", "--json")
			var result struct {
				Stage    string            `json:"stopped_at"`
				Reports  []json.RawMessage `json:"reports"`
				Accepted []string          `json:"accepted_digests"`
			}
			mustNoErr(t, json.Unmarshal([]byte(out), &result))
			if err == nil || result.Stage != tc.stage || len(result.Reports) != tc.reports || len(result.Accepted) != 0 || calls.Load() != 1 {
				t.Fatalf("unexpected partial result %s, error %v, calls %d", out, err, calls.Load())
			}
		})
	}
}
