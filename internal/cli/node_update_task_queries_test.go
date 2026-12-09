package cli

import (
	"bytes"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNodeUpdateTaskShowUsesExactBoundedLookup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, !(r.Method != "GET" || r.URL.Path != "/v1/node-update-tasks" || r.URL.Query().Get("task_id") != "task-sample" || r.URL.Query().Get("limit") != "1" || r.URL.Query().Get("details") != "true"), "unexpected lookup: %s %s", r.Method, r.URL)
		_, _ = w.Write([]byte(`{"tasks":[{"id":"task-sample","status":"completed"}]}`))
	}))
	defer server.Close()
	var out, errout bytes.Buffer
	mustNoErr(t, runWithStreams([]string{"--base-url", server.URL, "--token", "test", "admin", "node-updater", "task", "show", "task-sample", "--json"}, &out, &errout))
}
