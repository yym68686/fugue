package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
)

type fleetKeyStore struct {
	CredentialStore
	principal model.Principal
}

func (s fleetKeyStore) AuthenticateAPIKey(string) (model.Principal, error) { return s.principal, nil }

func TestFleetKeyRequestScope(t *testing.T) {
	const scope = "fleet.host:machine-a:updater-a:sender-a:receiver-b"
	p := model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "publisher", Scopes: map[string]struct{}{scope: {}}}
	a := New(fleetKeyStore{principal: p}, "unrelated")
	mux := http.NewServeMux()
	served := 0
	handler := a.RequireAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := PrincipalFromContext(r.Context())
		if !ok || got.IsPlatformAdmin() || !FleetRequest(r, got) {
			t.Fatalf("incorrect Fleet identity on %s", r.Pattern)
		}
		served++
		w.WriteHeader(http.StatusNoContent)
	}))
	for _, pattern := range []string{
		"GET /v1/node-updaters", "POST /v1/node-update-tasks", "GET /v1/node-update-tasks", "GET /v1/dns/nodes",
		"GET /v1/admin/artifacts/{artifact_id}", "GET /v1/admin/platform-state/dns-runtime-facts/{node_id}",
		"GET /v1/edge/nodes/{edge_id}", "GET /v1/admin/edge/nodes/{edge_id}/desired-state",
		"GET /v1/admin/ssh/front-acknowledgements/{edge_id}/{instance_uid}",
		"GET /v1/admin/edge/nodes/{edge_id}/dns-maintenance", "POST /v1/admin/edge/nodes/{edge_id}/dns-maintenance",
		"POST /v1/admin/edge/nodes/{edge_id}/drain", "POST /v1/admin/edge/nodes/{edge_id}/undrain",
		"POST /v1/admin/edge/nodes/{edge_id}/canary", "GET /v1/api-keys", "GET /v1/apps", "GET /v1/admin/artifacts/{artifact_id}/compiler-input",
	} {
		mux.Handle(pattern, handler)
	}
	for _, tt := range []struct {
		method, path string
		allowed      bool
	}{
		{"GET", "/v1/node-updaters", true},
		{"GET", "/v1/node-update-tasks?task_id=operation-1&limit=1", true},
		{"GET", "/v1/node-update-tasks?node_updater_id=updater-a&limit=100&details=false", true},
		{"GET", "/v1/admin/ssh/front-acknowledgements/receiver-b/instance", true},
		{"GET", "/v1/admin/edge/nodes/sender-a/desired-state", true},
		{"GET", "/v1/edge/nodes/receiver-b", true},
		{"GET", "/v1/dns/nodes", true},
		{"GET", "/v1/admin/artifacts/dns-1", true},
		{"GET", "/v1/admin/platform-state/dns-runtime-facts/authority", true},
		{"POST", "/v1/node-update-tasks", true},
		{"GET", "/v1/admin/edge/nodes/sender-a/dns-maintenance", true},
		{"POST", "/v1/admin/edge/nodes/sender-a/dns-maintenance", true},
		{"GET", "/v1/admin/edge/nodes/receiver-b/dns-maintenance", false},
		{"POST", "/v1/admin/edge/nodes/receiver-b/dns-maintenance", false},
		{"GET", "/v1/admin/edge/nodes/sender-a/dns-maintenance?override=true", false},
		{"POST", "/v1/admin/edge/nodes/sender-a/drain", true},
		{"POST", "/v1/admin/edge/nodes/sender-a/undrain", true},
		{"POST", "/v1/admin/edge/nodes/receiver-b/drain", false},
		{"POST", "/v1/admin/edge/nodes/sender-a/canary", false},
		{"GET", "/v1/admin/ssh/front-acknowledgements/foreign/instance", false},
		{"GET", "/v1/admin/artifacts/dns-1/compiler-input", false},
		{"GET", "/v1/edge/nodes/other", false},
		{"GET", "/v1/node-update-tasks?task_id=%20&limit=1", false},
		{"GET", "/v1/node-update-tasks?task_id=a&task_id=b&limit=1", false},
		{"GET", "/v1/node-update-tasks?node_updater_id=other&limit=50&details=false", false},
		{"GET", "/v1/node-update-tasks?node_updater_id=updater-a&limit=20", false},
		{"GET", "/v1/node-update-tasks?node_updater_id=updater-a&details=false", false},
		{"GET", "/v1/node-update-tasks", false},
		{"GET", "/v1/api-keys", false}, {"GET", "/v1/apps", false},
		{"HEAD", "/v1/node-updaters", false},
	} {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			before := served
			r := httptest.NewRequest(tt.method, tt.path, nil)
			r.Header.Set("Authorization", "Bearer fixture")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if tt.allowed && (w.Code != 204 || served != before+1) {
				t.Fatalf("authorized request failed, %d", w.Code)
			}
			if !tt.allowed && (w.Code != 403 || served != before) {
				t.Fatalf("unscoped request reached handler, %d", w.Code)
			}
		})
	}
	r := httptest.NewRequest("GET", "/optional", nil)
	r.Header.Set("Authorization", "Bearer fixture")
	a.Optional(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := PrincipalFromContext(r.Context()); ok {
			t.Fatal("optional route inherited Fleet credentials")
		}
	})).ServeHTTP(httptest.NewRecorder(), r)
	p.Scopes["platform.admin"] = struct{}{}
	w := httptest.NewRecorder()
	unsafe := httptest.NewRequest("GET", "/v1/apps", nil)
	unsafe.Header = r.Header
	mux.ServeHTTP(w, unsafe)
	if w.Code != 403 {
		t.Fatalf("mixed grant accepted, %d", w.Code)
	}
}
