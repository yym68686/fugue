package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestBackupRunWaitPollsInsteadOfServerWait(t *testing.T) {
	var mu sync.Mutex
	postSeen := false
	getCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/backups/runs":
			var body map[string]any
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&body))
			if body["wait"] != false {
				t.Fatalf("expected CLI wait to send wait=false to API, got %+v", body)
			}
			mu.Lock()
			postSeen = true
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"run":{"id":"backup_run_test","target":{"type":"control-plane-db"},"status":"pending","trigger":"manual","created_at":"2026-06-13T12:00:00Z","updated_at":"2026-06-13T12:00:00Z"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/backups/runs/backup_run_test":
			mu.Lock()
			getCount++
			mu.Unlock()
			_, _ = w.Write([]byte(`{"run":{"id":"backup_run_test","target":{"type":"control-plane-db"},"status":"succeeded","trigger":"manual","bytes_written":123,"artifact_count":1,"created_at":"2026-06-13T12:00:00Z","updated_at":"2026-06-13T12:00:02Z","finished_at":"2026-06-13T12:00:02Z"}}`))
		default:
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := runWithStreams([]string{
		"--base-url", server.URL,
		"--token", "token",
		"--color", "never",
		"admin", "backup", "run", "--wait",
	}, &stdout, &stderr)
	mustNoErr(t, err)
	mu.Lock()
	defer mu.Unlock()
	testkit.Require(t, postSeen, "expected backup run POST")
	testkit.Require(t, getCount != 0, "expected CLI to poll backup run")
	testkit.Requiref(t, bytes.Contains(stdout.Bytes(), []byte("status: succeeded")), "expected succeeded run output, got %s", stdout.String())
}
