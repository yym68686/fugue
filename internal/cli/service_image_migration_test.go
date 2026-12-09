package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServicePostgresImageMigrationDefaultsToReadOnlyPlan(t *testing.T) {
	var request postgresImageMigrationRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/backing-services":
			w.Write([]byte(resizeServiceListJSON))
		case "/v1/backing-services/svc_pg/migrate-image":
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&request))
			w.Write([]byte(`{"dry_run":true,"plan":{"service_id":"svc_pg","app_id":"app_123","ownership":"independent","target_image":"verified","config_hash":"config-hash","requires_downtime":true,"live_preflight_pending":true,"stages":[]}}`))
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	mustNoErr(t, runWithStreams([]string{"--base-url", server.URL, "--token", "test", "--json", "service", "postgres", "migrate-image", "main-db"}, &stdout, &stderr))
	testkit.Requiref(t, !(request.Apply || request.Acknowledge || request.Expected != ""), "default plan requested mutation: %+v", request)
	var response postgresImageMigrationResponse
	mustNoErr(t, json.Unmarshal(stdout.Bytes(), &response))
	testkit.Require(t, !(!response.DryRun || response.Operation != nil || response.Plan.Ownership != "independent" || response.Plan.AppID != "app_123"), "plan returned an operation")
}

func TestServicePostgresImageMigrationRejectsUnacknowledgedApplyLocally(t *testing.T) {
	for _, flags := range [][]string{
		{"--apply"},
		{"--apply", "--acknowledge-downtime"},
		{"--apply", "--expected-config-hash", "hash"},
		{"--apply", "--acknowledge-downtime", "--expected-config-hash", "hash", "--drain-budget-seconds", "15"},
		{"--acknowledge-connection-termination"},
		{"--drain-budget-seconds", "0"},
		{"--drain-budget-seconds", "16"},
	} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"--base-url", "http://127.0.0.1:1", "--token", "test", "service", "postgres", "migrate-image", "main-db"}, flags...)
		if err := runWithStreams(args, &stdout, &stderr); err == nil {
			t.Fatalf("unsafe apply accepted: %v", flags)
		}
	}
}
