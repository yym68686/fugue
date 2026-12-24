package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/testkit"
)

func TestDomainVerificationCommands(t *testing.T) {
	t.Parallel()
	const path = "/v1/apps/app_example/route/site-verifications"
	const value = "google-site-verification=example_0123456789"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/v1/apps" {
			fmt.Fprint(w, `{"apps":[{"id":"app_example","name":"demo","route":{"hostname":"assigned.example.org"}}]}`)
			return
		}
		var status string
		switch r.Method + " " + r.URL.RequestURI() {
		case "POST " + path:
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 2 || body["expected_hostname"] != "assigned.example.org" || body["value"] != value {
				t.Errorf("expected only the resolved hostname and complete TXT value, got %v (%v)", body, err)
			}
			status = "pending"
		case "GET " + path:
			status = "published"
		case "DELETE " + path + "/site_example":
			status = "withdrawing"
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"hostname":"assigned.example.org","eligibility":"eligible","checked_at":"2026-02-01T00:00:00Z","records":[{"id":"site_example","status":%q,"value":%q}]}`, status, value)
	}))
	defer server.Close()
	args := []string{"--base-url", server.URL, "--token", "token", "app", "domain", "verification"}
	added, _ := mustRunCLI(t, append(args, "add", "demo", "--value", " "+value+" ")...)
	testkit.ContainsAll(t, added, "hostname=assigned.example.org", "eligibility=eligible", "records=1", "site_example", "pending", value)
	listed, _ := mustRunCLI(t, append(args, "ls", "demo", "--json")...)
	var result appSiteVerifications
	mustNoErr(t, json.Unmarshal([]byte(listed), &result))
	if result.Hostname != "assigned.example.org" || result.Eligibility != "eligible" || result.CheckedAt != "2026-02-01T00:00:00Z" || len(result.Records) != 1 {
		t.Fatalf("missing DNS observation in JSON output: %s", listed)
	}
	record := result.Records[0]
	if record.ID != "site_example" || record.Value != value || record.Status != "published" {
		t.Fatalf("unexpected verification record: %+v", record)
	}
	removed, _ := mustRunCLI(t, append(args, "delete", "demo", record.ID)...)
	testkit.ContainsAll(t, removed, record.ID, "withdrawing", value)
}

func TestDomainVerificationNoRouteOrInvalidInputDoesNotMutate(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/apps":
			fmt.Fprint(w, `{"apps":[{"id":"app_example","name":"demo"}]}`)
		case "GET /v1/apps/app_example/route/site-verifications":
			fmt.Fprint(w, `{"hostname":"","eligibility":"not_platform_root","records":[],"checked_at":"2026-02-01T00:00:00Z"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	args := []string{"--base-url", server.URL, "--token", "token", "app", "domain", "verification"}
	out, _ := mustRunCLI(t, append(args, "ls", "demo")...)
	testkit.ContainsAll(t, out, "eligibility=not_platform_root", "records=0")
	for _, tc := range []struct {
		args   []string
		reason string
	}{
		{[]string{"add", "demo"}, "value"},
		{[]string{"add", "demo", "--value", " "}, "--value"},
		{[]string{"add", "demo", "--value", "google-site-verification=example_0123456789"}, "no assigned hostname"},
		{[]string{"delete", "demo", "../other"}, "record ID"},
	} {
		_, _, err := runCLICapture(append(args, tc.args...)...)
		if err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Errorf("%v should fail with %q, got %v", tc.args, tc.reason, err)
		}
	}
}

func TestDomainVerificationDoesNotResubmitAfterHostnameChange(t *testing.T) {
	t.Parallel()
	posts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/apps":
			fmt.Fprint(w, `{"apps":[{"id":"app_example","name":"demo","route":{"hostname":"old.example.org"}}]}`)
		case "POST /v1/apps/app_example/route/site-verifications":
			posts++
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"error":"hostname changed"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	_, _, err := runCLICapture("--base-url", server.URL, "--token", "token", "app", "domain", "verification", "add", "demo", "--value", "google-site-verification=example_0123456789")
	server.Close()
	if posts != 1 || err == nil || !strings.Contains(err.Error(), "hostname changed") {
		t.Fatalf("expected a single conflicting submission, got %d requests and error %v", posts, err)
	}
}
