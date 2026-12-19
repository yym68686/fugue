package api

import (
	"encoding/json"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func TestAccountStorageAuthorization(t *testing.T) {
	s, srv, limited, app := setupAppConfigTestServer(t, appObservabilityTestSpec())
	_, reader := mustCreateAPIKey(t, s, app.TenantID, "storage-reader", []string{"storage.read"})
	_, admin := mustCreateAPIKey(t, s, app.TenantID, "billing-owner", []string{"platform.admin"})
	const path = "/v1/storage/capacity"
	mustJSONRequest(t, srv, "GET", path, limited, nil, 403)
	mustJSONRequest(t, srv, "GET", path+"?tenant_id=foreign", reader, nil, 403)
	mustJSONRequest(t, srv, "GET", path+"?tenant_id="+app.TenantID+"&tenant_id=foreign", reader, nil, 400)
	get := mustJSONRequest(t, srv, "GET", path, reader, nil, 200)
	var v sc.AccountCapacity
	if json.Unmarshal(get.Body.Bytes(), &v) != nil || v.State != "unconfigured" || v.Used != nil || v.Remaining != nil || v.Runtime != "" || get.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("invalid empty view %s", get.Body)
	}
	const orders = path + "/changes"
	mustJSONRequest(t, srv, "GET", orders+"/unknown?tenant_id="+app.TenantID, reader, nil, 403)
	body := map[string]any{"tenant_id": app.TenantID, "runtime_id": model.DefaultManagedRuntimeID, "capacity_gibibytes": 60, "preview": true}
	mustJSONRequest(t, srv, "POST", orders, reader, body, 403)
	quote := mustJSONRequest(t, srv, "POST", orders, admin, body, 200)
	var c sc.AccountChange
	if json.Unmarshal(quote.Body.Bytes(), &c) != nil || c.Executable || c.Blocker == nil || c.ID != "" || quote.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("disabled policy failed open: %s", quote.Body)
	}
	for _, p := range []model.Principal{{ActorType: model.ActorTypeWorkload}, {AppID: "a"}, {ProjectID: "p"}} {
		p.Scopes = map[string]struct{}{"storage.read": {}, "platform.admin": {}}
		if accountStorageAllowed(p, false) || accountStorageAllowed(p, true) {
			t.Fatal("scoped identity read a workspace or changed billing")
		}
	}
	if authorizeStorageReservation(model.Principal{ActorType: model.ActorTypeWorkload}, nil, &model.AppPersistentStorageSpec{CapacityScope: "account"}) == nil {
		t.Fatal("workload created a new workspace member")
	}
}
