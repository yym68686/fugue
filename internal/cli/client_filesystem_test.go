package cli

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const fixtureFilesystemRequestID = "fsreq_12345678_00112233445566778899aabbccddeeff"

func TestAuditCommandFiltersByRequestID(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/audit-events" || r.URL.Query().Get("request_id") != fixtureFilesystemRequestID {
			t.Error("missing exact audit query")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"audit_events":[{"metadata":{"outcome":"unknown"}}]}`)
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	err := runWithStreams([]string{"--base-url", server.URL, "--token", "fixture-token", "operation", "audit", "--request-id", fixtureFilesystemRequestID, "--json"}, &stdout, &stderr)
	if err != nil || !strings.Contains(stdout.String(), `"outcome": "unknown"`) {
		t.Fatalf("audit receipt: %s %s %v", &stdout, &stderr, err)
	}
}

func TestFilesystemClientStopsAtFirstResponse(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path == "/different-endpoint" {
			t.Error("file client followed a redirect")
			return
		}
		w.Header().Set("Location", "/different-endpoint")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.PutAppFilesystemFile("app_fixture", "app", "/business/file", "fixture", "utf-8", "", 0, false)
	if err == nil || ExitCodeForError(err) != ExitCodeIndeterminate || requests.Load() != 1 {
		t.Fatalf("mutation: calls=%d err=%v", requests.Load(), err)
	}
	_, err = client.GetAppFilesystemFile("app_fixture", "app", "/business/file", "", 0)
	if err == nil || requests.Load() != 2 {
		t.Fatalf("read: calls=%d err=%v", requests.Load(), err)
	}
}

func TestFilesystemClientReportsUnconfirmedMutation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, id, body string
		status         int
		unknown        bool
	}{
		{"executor result unresolved", fixtureFilesystemRequestID, `{"error":"unknown", "code":"filesystem_outcome_unknown"}`, 409, true},
		{"acknowledgement invalid", fixtureFilesystemRequestID, `not JSON`, 200, true},
		{"acknowledgement has no receipt", "", `{"path":"/business/file"}`, 200, true},
		{"request timed out", fixtureFilesystemRequestID, `{"error":"request timed out"}`, 408, true},
		{"upstream unavailable", "", `{"error":"upstream unavailable"}`, 502, true},
		{"audit admission rejected", fixtureFilesystemRequestID, `{"error":"filesystem mutation unavailable"}`, 503, false},
		{"untrusted receipt", "untrusted-request-id", `{"error":"unknown"}`, 503, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewClient("https://api.example.test", "fixture-token")
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			client.httpClient.Transport = retryRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.GetBody != nil {
					t.Error("request body is replayable")
				}
				headers := make(http.Header)
				headers.Set("X-Request-ID", tt.id)
				return &http.Response{StatusCode: tt.status, Header: headers, Body: io.NopCloser(strings.NewReader(tt.body))}, nil
			})
			_, err = client.PutAppFilesystemFile("app_fixture", "app", "/business/file", "fixture", "utf-8", "", 0, false)
			if err == nil || calls != 1 {
				t.Fatalf("expected one failed attempt, calls=%d err=%v", calls, err)
			}
			result := describeCommandError(err)
			wantID := ""
			if tt.id == fixtureFilesystemRequestID {
				wantID = tt.id
			}
			if result.RequestID != wantID || result.Retryable || (result.Code == filesystemOutcomeUnknownCode) != tt.unknown ||
				(result.ExitCode == ExitCodeIndeterminate) != tt.unknown || (wantID != "" && !strings.Contains(err.Error(), wantID)) {
				t.Fatalf("unexpected filesystem result: %+v (%v)", result, err)
			}
		})
	}
}
