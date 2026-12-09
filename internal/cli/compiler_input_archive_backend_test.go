package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPlatformArchiveCLIRequiresExplicitExecution(t *testing.T) {
	for _, action := range []string{"status", "enable", "execute"} {
		t.Run(action, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				testkit.Check(t, r.URL.Path == "/v1/admin/storage/compiler-input-archive", "wrong platform endpoint")
				if action == "status" {
					testkit.Check(t, r.Method == "GET", "status mutated")
				} else {
					var body struct {
						Execute bool `json:"execute"`
					}
					_ = json.NewDecoder(r.Body).Decode(&body)
					testkit.Check(t, !(r.Method != "POST" || body.Execute != (action == "execute")), "execution intent changed")
				}
				_, _ = w.Write([]byte(`{"configured":false,"executed":false,"state":"unconfigured"}`))
			}))
			defer srv.Close()
			command := action
			if action == "execute" {
				command = "enable"
			}
			args := []string{"--base-url", srv.URL, "--token", "fixture", "admin", "storage", "archive", command, "--json"}
			if action == "execute" {
				args = append(args, "--execute")
			}
			var stdout, stderr bytes.Buffer
			mustNoErr(t, runWithStreams(args, &stdout, &stderr))
		})
	}
}
