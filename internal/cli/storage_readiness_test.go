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

func TestElasticDefaultReadinessRequiresActivePolicyAndLocalEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*nodeReadiness)
	}{
		{"ready", nil},
		{"explicit only", func(n *nodeReadiness) { n.Policy.Current.Stage = "explicit" }},
		{"observe", func(n *nodeReadiness) { n.Policy.Current.Stage = "observe" }},
		{"partial rollout", func(n *nodeReadiness) { n.Policy.Current.Percent = 99 }},
		{"pilot", func(n *nodeReadiness) {
			n.Policy.Current.Percent = 0
			n.Policy.Current.Include = sc.PilotTenants{"one"}
		}},
		{"exclusion", func(n *nodeReadiness) { n.Policy.Current.Exclude = []string{"one"} }},
		{"frozen", func(n *nodeReadiness) { n.Policy.Current.Freeze = true }},
		{"preview", func(n *nodeReadiness) { n.Policy.Proposed = &n.Policy.Current }},
		{"no cohort", func(n *nodeReadiness) { n.Policy.Eligible = 0 }},
		{"missing policy evidence", func(n *nodeReadiness) { n.Policy.Blockers = nil }},
		{"incomplete node evidence", func(n *nodeReadiness) { n.Blockers = nil }},
		{"pressure", func(n *nodeReadiness) { n.Blockers = []sc.Blocker{{Code: "storage_pool_insufficient"}} }},
		{"unverified quota", func(n *nodeReadiness) { n.QuotaClass = false }},
		{"other node ready", func(n *nodeReadiness) { n.Local = nil }},
		{"reused node name", func(n *nodeReadiness) { n.Local[0].Device.NodeUID = "previous" }},
		{"other runtime", func(n *nodeReadiness) { n.Local[0].Device.Runtime = "elsewhere" }},
		{"draining", func(n *nodeReadiness) { n.Local[0].State = "draining" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			p := sc.Disabled("shared")
			p.Revision, p.Contract, p.Stage, p.Percent = 2, "shared_ceiling", "default", 100
			r := sc.PolicyReview{Current: p, Registered: 1, Ready: 1, Eligible: 2, EvaluatedAt: now}
			r.Describe(p)
			device := sc.Device{Runtime: p.Runtime, Node: "node", NodeUID: "uid"}
			n := nodeReadiness{Runtime: p.Runtime, Node: device.Node, UID: device.NodeUID, At: now, Policy: r, QuotaClass: true,
				Local: []sc.NodePool{{ID: "pool", State: "ready", Device: device}}, Blockers: []sc.Blocker{}}
			if tc.change != nil {
				tc.change(&n)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != "GET" || req.URL.RequestURI() != "/v1/admin/storage/elastic-readiness?node_name=node&runtime_id=shared" {
					t.Errorf("unexpected request %s %s", req.Method, req.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(n)
			}))
			defer srv.Close()
			out, _, err := runCLICapture("--base-url", srv.URL, "--token", "test", "admin", "storage", "readiness", "shared", "--node", "node", "--require-elastic-default", "--json")
			if (err != nil) != (tc.change != nil) || !strings.Contains(out, "quota_class_verified") {
				t.Fatalf("unexpected readiness result: err=%v output=%.250s", err, out)
			}
		})
	}
}

func TestRootPilotUsesExactNodeWorkspaceAndHeadroom(t *testing.T) {
	now := time.Now().UTC()
	p := sc.Disabled("shared")
	p.Revision, p.Contract, p.Stage = 2, "shared_ceiling", "default"
	p.Include, p.Capabilities, p.RootNodeUID = sc.PilotTenants{"pilot"}, []string{sc.RootProject}, "uid"
	d := sc.Device{Runtime: p.Runtime, Cluster: "cluster", Node: "node", NodeUID: "uid", Epoch: "epoch",
		Device: "252:3", FS: "fs", Driver: sc.NodeDriver, PVs: []string{},
		Root:         &sc.RootDirectory{HostID: "a23d006bb020a81dfd1afa15968e07dcae8a9e0016934b97496d839b8aac8fea", Directory: 9, Reserve: 11 << 30, Budget: 1 << 30, Inodes: 10000},
		Capabilities: []string{"boot_guard", sc.EagerAllocation, "ext4_project", "idmap", sc.RootProject, sc.GrantTask}}
	o := &sc.Observation{At: now, NodeUID: "uid", FS: "fs", Device: 40 << 30, FSTotal: 40 << 30, Free: 15 << 30,
		FreeInodes: 50000, TotalInodes: 60000, Quota: true, Complete: true, Root: &sc.RootUsage{}, Volumes: []sc.Volume{}}
	pool := sc.NodePool{ID: "pool", State: "ready", Device: d, Fingerprint: sc.Digest(d), Pressure: "normal", Snapshot: o,
		Limits: sc.PoolLimits{MaxVolumes: 1, Device: o.Device, Inodes: d.Root.Inodes, Logical: d.Root.Budget}}
	r := sc.PolicyReview{Current: p, Registered: 1, Ready: 1, Eligible: 1, EvaluatedAt: now}
	r.Describe(p)
	n := nodeReadiness{At: now, Runtime: p.Runtime, Node: d.Node, UID: d.NodeUID, Policy: r, QuotaClass: true, Local: []sc.NodePool{pool}, Blockers: []sc.Blocker{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" || strings.Contains(req.URL.RawQuery, "pilot") {
			t.Error("pilot check must be read-only and local")
		}
		_ = json.NewEncoder(w).Encode(n)
	}))
	defer srv.Close()
	_, _, err := runCLICapture("--base-url", srv.URL, "--token", "test", "admin", "storage", "readiness", "shared", "--node", "node", "--require-root-pilot", "pilot", "--json")
	if err != nil {
		t.Fatal(err)
	}
	if n.requireElasticDefault() == nil || n.requireElastic("other") == nil {
		t.Fatal("scope leaked")
	}
	o.Free = 11 << 30
	if n.requireElastic("pilot") == nil {
		t.Fatal("missing headroom")
	}
	o.Free = 15 << 30
	n.UID = "replaced"
	if n.requireElastic("pilot") == nil {
		t.Fatal("node was replaced")
	}
	n.UID = d.NodeUID
	p.Include, p.Percent = nil, 100
	p.Capabilities = []string{sc.RootProject, sc.RootShared}
	d.Root.Budget = 2 << 30
	d.Root.Sharing = &sc.RootSharing{MaxVolumes: 4, VolumeLimit: 10 << 30, ProtectedProject: 10000, ProtectedBytes: 1 << 30}
	d.Capabilities = []string{"boot_guard", sc.EagerAllocation, "ext4_project", "idmap", sc.RootProject, sc.RootShared, sc.GrantTask}
	used := int64(268439552)
	pool.Device, pool.Fingerprint, pool.Limits = d, sc.Digest(d), d.Root.Limits(o.Device)
	pool.Count, pool.Logical, pool.SharedGranted = 2, 11<<30, &used
	n.Local[0], n.Policy.Current, n.Policy.Eligible = pool, p, 4
	_, _, err = runCLICapture("--base-url", srv.URL, "--token", "test", "admin", "storage", "readiness", "shared", "--node", "node", "--require-elastic-default", "--json")
	if err != nil {
		t.Fatal("all workspaces on occupied pool", err)
	}
	used = 1 << 30
	if n.requireElasticDefault() == nil {
		t.Fatal("spent shared grant accepted")
	}
	used = 0
	n.Local[0].Fingerprint = "obsolete"
	if n.requireElasticDefault() == nil {
		t.Fatal("old profile accepted")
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

func TestStorageAdoptionApplyCLI(t *testing.T) {
	calls := 0
	hash, digest := strings.Repeat("a", 64), strings.Repeat("b", 64)
	end := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var got sc.AdoptionConfirmation
		if r.Method != "POST" || r.URL.RequestURI() != "/v1/admin/storage/apps/source/adoption" || r.Header.Get("If-Match") != "\""+hash+"\"" || r.Header.Get("Idempotency-Key") != "unique" || json.NewDecoder(r.Body).Decode(&got) != nil || got.Validate(time.Now()) != nil || got.Digest != digest || got.Pool != "pool" || got.Peak != 8192 || !got.End.Equal(end) {
			t.Errorf("wrong confirmation %+v", got)
		}
		if calls == 2 && (got.ServiceID != "svc" || !got.Resume || got.SystemID != "18446744073709551615") {
			t.Error("database approval lost service, resume or system identity")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"operation": map[string]any{"type": sc.Action, "id": "op", "app_id": "source", "status": "pending"}})
	}))
	defer srv.Close()
	args := []string{"--base-url", srv.URL, "--token", "test", "--json", "admin", "storage", "adoption-apply", "source", "--expect", hash, "--idempotency-key", "unique", "--plan-digest", digest, "--target-pool-id", "pool", "--copy-peak-bytes", "8192", "--recovery-evidence", "drill", "--zero-cost-evidence", "ledger", "--isolation-evidence", "stopped", "--maintenance-ends-at", end.Format(time.RFC3339), "--allow-downtime", "--retain-source"}
	if _, _, err := runCLICapture(args[:len(args)-1]...); err == nil || calls != 0 {
		t.Fatal("unconfirmed request was sent")
	}
	if out, _, err := runCLICapture(args...); err != nil || calls != 1 || !strings.Contains(out, "pending") {
		t.Fatal(out, err, calls)
	}
	args = append(args, "--postgres-service-id", "svc", "--resume-database")
	for _, id := range []string{"", "0", "0123", "18446744073709551616"} {
		if _, _, err := runCLICapture(append(args, "--postgres-system-id", id)...); err == nil || calls != 1 {
			t.Fatalf("unverified database approval with system id %q reached the API", id)
		}
	}
	if _, _, err := runCLICapture(append(args, "--postgres-system-id", "18446744073709551615")...); err != nil || calls != 2 {
		t.Fatal("confirmed database operation was not submitted", err)
	}
}
