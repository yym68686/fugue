package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func TestNodeStorageReadOnlyAndAdminBoundary(t *testing.T) {
	spec := appObservabilityTestSpec()
	spec.RuntimeID = model.DefaultManagedRuntimeID
	spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, StorageSize: "2Gi", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
	s, server, _, app := setupAppConfigTestServer(t, spec)
	_, reader, err := s.CreateAPIKey(app.TenantID, "app-reader", []string{"app.read"})
	if err != nil {
		t.Fatal(err)
	}
	_, admin, err := s.CreateAPIKey(app.TenantID, "observer", []string{"platform.admin"})
	if err != nil {
		t.Fatal(err)
	}
	path := "/v1/apps/" + app.ID + "/storage/capacity"
	original := mustJSONRequest(t, server, "GET", path, reader, nil, 200)
	extended := mustJSONRequest(t, server, "GET", path+"?view=allocation", reader, nil, 200)
	if original.Body.String() != extended.Body.String() {
		t.Fatal("legacy shape changed or budget leaked")
	}
	mustJSONRequest(t, server, "GET", path+"?view=allocation&view=allocation", reader, nil, 400)
	mustJSONRequest(t, server, "GET", path+"?view=physical", admin, nil, 400)
	for _, path := range []string{"/v1/admin/storage/node-pools", "/v1/admin/storage/policies/" + model.DefaultManagedRuntimeID, "/v1/admin/storage/tenants/" + app.TenantID + "/capacity"} {
		mustJSONRequest(t, server, "GET", path, reader, nil, http.StatusForbidden)
		response := mustJSONRequest(t, server, "GET", path, admin, nil, 200)
		if path == "/v1/admin/storage/node-pools" {
			var page sc.PoolPage
			if err = json.Unmarshal(response.Body.Bytes(), &page); err != nil || page.Items == nil || len(page.Items) > 0 {
				t.Fatal("read created a candidate")
			}
		}
	}
	mustJSONRequest(t, server, "GET", "/v1/admin/storage/node-pools?limit=999", admin, nil, 400)
	policyPath := "/v1/admin/storage/policies/" + model.DefaultManagedRuntimeID
	mustJSONRequest(t, server, "PUT", policyPath, admin, map[string]any{}, 403)
	_, config, err := s.CreateAPIKey(app.TenantID, "storage-review", []string{"platform.admin", "storage.configure"})
	if err != nil {
		t.Fatal(err)
	}
	var review sc.PolicyReview
	resp := mustJSONRequest(t, server, "GET", policyPath, config, nil, 200)
	if err = json.Unmarshal(resp.Body.Bytes(), &review); err != nil {
		t.Fatal(err)
	}
	if review.Current.Stage != "disabled" || review.Current.Revision != 0 {
		t.Fatal("unexpected active policy")
	}
	mustJSONRequest(t, server, "PUT", policyPath, config, sc.PolicyUpdate{Preview: true, Policy: review.Current}, 200)
	_, other, err := s.CreateAPIKey(mustCreateTenant(t, s, "other").ID, "unrelated", []string{"app.read", "storage.read"})
	if err != nil {
		t.Fatal(err)
	}
	mustJSONRequest(t, server, "GET", path+"?view=allocation", other, nil, http.StatusForbidden)
}

func TestNodeStorageGuaranteeAuthority(t *testing.T) {
	app := model.Principal{Scopes: map[string]struct{}{"app.deploy": {}}}
	reserver := model.Principal{Scopes: map[string]struct{}{"app.deploy": {}, "runtime.reserve": {}}}
	child := reserver
	child.ActorType = model.ActorTypeWorkload
	volume := func(r sc.Quantity) *model.AppPersistentStorageSpec {
		return &model.AppPersistentStorageSpec{StorageSize: "2Gi", StorageReservation: r}
	}
	for _, test := range []struct {
		actor     model.Principal
		old, next *model.AppPersistentStorageSpec
		ok        bool
	}{
		{app, nil, volume("0"), true},
		{app, nil, volume("2Gi"), false},
		{app, nil, &model.AppPersistentStorageSpec{StorageClassName: sc.NodeFullClass}, false},
		{app, volume("1Gi"), volume("2Gi"), false},
		{app, volume("2Gi"), volume("2048Mi"), true},
		{child, nil, volume("2Gi"), false},
		{child, volume("2Gi"), volume("2Gi"), true},
		{reserver, nil, volume("2Gi"), true},
	} {
		if err := authorizeStorageReservation(test.actor, test.old, test.next); (err == nil) != test.ok {
			t.Fatalf("unexpected grant decision for %+v: %v", test, err)
		}
	}
}
