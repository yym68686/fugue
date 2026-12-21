package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sc "fugue/internal/storagecapacity"
)

func TestStorageReadinessIsReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name, placement        string
		frozen, missing, fails bool
	}{
		{"inspect", "", false, false, false},
		{"match", "account_node", false, false, false},
		{"local is insufficient", "cross_node", false, false, true},
		{"frozen", "account_node", true, false, true},
		{"old server", "account_node", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := sc.Disabled("managed")
			p.Stage, p.Contract, p.DefaultMode = "explicit", sc.AccountContract, sc.AccountContract
			p.Include = sc.PilotTenants{"private-workspace"}
			p.Freeze = tc.frozen
			r := sc.PolicyReview{Current: p, Registered: 1, Ready: 1, Eligible: 1, EvaluatedAt: time.Now().UTC()}
			r.Describe(p)
			if tc.missing {
				r.Blockers = nil
			}
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				calls++
				if req.Method != http.MethodGet || req.URL.RequestURI() != "/v1/admin/storage/policies/managed" {
					t.Errorf("unexpected request %s %s", req.Method, req.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(r)
			}))
			defer srv.Close()
			args := []string{"--base-url", srv.URL, "--token", "test", "admin", "storage", "readiness", "managed", "--json"}
			if tc.placement != "" {
				args = append(args, "--require-placement", tc.placement)
			}
			out, _, err := runCLICapture(args...)
			if calls != 1 || (err != nil) != tc.fails || strings.Contains(out, "private-workspace") {
				t.Fatalf("calls=%d err=%v output=%s", calls, err, out)
			}
			if !tc.missing && (!strings.Contains(out, "account_node") || !strings.Contains(out, "admission_blockers")) {
				t.Fatalf("missing readiness evidence %q", out)
			}
		})
	}
}

func TestStorageNodeAndAdoptionEvidenceCLI(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" {
			t.Error("expected a read-only request")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.RequestURI() {
		case "/v1/admin/storage/elastic-readiness?node_name=node&runtime_id=shared":
			_ = json.NewEncoder(w).Encode(map[string]any{"node_name": "node", "runtime_id": "shared", "observed_at": time.Now().UTC(), "longhorn_blockers": []string{"unknown"}})
		case "/v1/admin/storage/apps/first/adoption?copy_peak_bytes=8192&target_pool_id=pool":
			_ = json.NewEncoder(w).Encode(sc.AdoptionPlan{At: time.Now().UTC(), App: "first", Pool: "pool", Retain: true, Blockers: []sc.Blocker{*sc.Unsupported("unknown")}})
		default:
			t.Errorf("unexpected request %s", r.URL)
		}
	}))
	defer srv.Close()
	for _, args := range [][]string{{"readiness", "shared", "--node", "node"}, {"adoption-preview", "first", "--target-pool-id", "pool", "--copy-peak-bytes", "8192"}} {
		out, _, err := runCLICapture(append([]string{"--base-url", srv.URL, "--token", "test", "--json", "admin", "storage"}, args...)...)
		if err != nil || !strings.Contains(out, "unknown") {
			t.Fatalf("CLI evidence %s %v", out, err)
		}
	}
	if calls != 2 {
		t.Fatal(calls)
	}
}
