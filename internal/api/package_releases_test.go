package api

import (
	"encoding/json"
	"fugue/internal/auth"
	pkg "fugue/internal/packagerelease"
	"strings"
	"testing"
)

func TestPackageReleaseIsolationAndLease(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Source Tenant")
	p := mustCreateProject(t, s, tenant.ID, "sample", "")
	other := mustCreateTenant(t, s, "Other Tenant")
	_, otherKey := mustCreateAPIKey(t, s, other.ID, "other", []string{"project.write"})
	_, manager := mustCreateAPIKey(t, s, tenant.ID, "manager", []string{"project.write"})
	_, worker := mustCreateAPIKey(t, s, tenant.ID, "linux", []string{"package.worker:" + p.ID + ":linux-x64"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	endpoint := "/v1/projects/" + p.ID + "/package-releases"
	request := func(key, method, suffix string, body any, want int) string {
		t.Helper()
		rr := performJSONRequest(t, server, method, endpoint+suffix, key, body)
		if rr.Code != want {
			t.Fatalf("%s %s expected %d, got %d: %.180s", method, suffix, want, rr.Code, rr.Body.String())
		}
		return rr.Body.String()
	}
	a := pkg.Action{Action: "enqueue", Repository: "example/tool", Revision: strings.Repeat("a", 40), Version: "1.0.0", Targets: []string{"linux-x64"}}
	request(otherKey, "POST", "", a, 403)
	request(worker, "POST", "", a, 403)
	request(manager, "POST", "", a, 200)
	request(manager, "POST", "", a, 200)
	w := pkg.Worker{Action: "claim", Repository: a.Repository, Target: "linux-x64"}
	request(manager, "POST", "/worker", w, 403)
	var assigned pkg.Assignment
	if err := json.Unmarshal([]byte(request(worker, "POST", "/worker", w, 200)), &assigned); err != nil || assigned.Lease == "" {
		t.Fatal("no assignment")
	}
	if got := strings.TrimSpace(request(worker, "POST", "/worker", w, 200)); got != "{}" {
		t.Fatal("duplicate claim")
	}
	w.Target = "publish"
	request(worker, "POST", "/worker", w, 403)
	request(otherKey, "GET", "", nil, 403)
	if got := performJSONRequest(t, server, "GET", "/v1/projects", worker, nil); got.Code != 403 {
		t.Fatal("worker reached tenant inventory", got.Code)
	}
	listing := request(manager, "GET", "", nil, 200)
	if !strings.Contains(listing, "last_contact") {
		t.Fatal("missing worker contact")
	}
	if strings.Contains(listing, assigned.Lease) || strings.Contains(listing, "owners") || strings.Count(listing, a.Revision) != 1 {
		t.Fatal("lease exposure or duplicate")
	}
	w.Target = "linux-x64"
	w.Action = "heartbeat"
	w.Version = a.Version
	w.Lease = assigned.Lease
	request(worker, "POST", "/worker", w, 200)
	request(manager, "POST", "", pkg.Action{Action: "cancel", Version: a.Version}, 200)
	request(worker, "POST", "/worker", w, 409)
}
