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
	adopt := "/v1/admin/storage/apps/" + app.ID + "/adoption"
	inspect := "/v1/admin/storage/elastic-readiness?node_name=worker&runtime_id=" + model.DefaultManagedRuntimeID
	for _, path := range []string{adopt, inspect} {
		mustJSONRequest(t, server, "GET", path, reader, nil, 403)
		mustJSONRequest(t, server, "GET", path, admin, nil, 200)
	}
	got := mustJSONRequest(t, server, "GET", adopt, admin, nil, 200)
	var plan sc.AdoptionPlan
	if json.Unmarshal(got.Body.Bytes(), &plan) != nil || plan.Executable || plan.Digest != "" || len(plan.Blockers) == 0 || !plan.Retain || plan.Hash != model.AppSpecSHA256(app.Spec) {
		t.Fatalf("legacy preview lacks blocker: %s", got.Body.String())
	}
	mustJSONRequest(t, server, "GET", adopt+"?copy_peak_bytes=1", admin, nil, 400)
	mustJSONRequest(t, server, "GET", inspect+"&node_name=other", admin, nil, 400)
	mustJSONRequest(t, server, "POST", adopt, admin, map[string]any{}, 403)
	mustJSONRequest(t, server, "PUT", "/v1/admin/storage/delegations/nonexistent", admin, map[string]any{}, 403)
	mustJSONRequest(t, server, "POST", "/v1/admin/storage/adoptions/nonexistent/settlement", admin, map[string]any{}, 403)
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
	if review.Placement != "legacy" || review.Registered != 0 || review.Ready != 0 || review.EvaluatedAt.IsZero() ||
		len(review.Blockers) != 2 || review.Blockers[0].Code != "storage_pool_missing" || review.Blockers[1].Code != "storage_policy_inactive" {
		t.Fatalf("incomplete readiness for unconfigured runtime: %+v", review)
	}
	desired := review.Current
	desired.Stage, desired.Contract, desired.DefaultMode = "explicit", sc.AccountContract, sc.AccountContract
	desired.Include = sc.PilotTenants{app.TenantID}
	req := sc.PolicyUpdate{Preview: true, Policy: desired}
	preview := mustJSONRequest(t, server, "PUT", policyPath, config, req, 200)
	var pilot sc.PolicyReview
	if err := json.Unmarshal(preview.Body.Bytes(), &pilot); err != nil || pilot.Eligible != 1 || pilot.Ready != 0 ||
		pilot.Placement != "account_node" || pilot.Digest == "" || pilot.Proposed == nil || len(pilot.Proposed.Include) != 1 {
		t.Fatalf("pilot preview did not explain local placement: %+v %v", pilot, err)
	}
	req.Preview, req.Digest = false, pilot.Digest
	blocked := mustJSONRequest(t, server, "PUT", policyPath, config, req, 409)
	var refusal struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(blocked.Body.Bytes(), &refusal); err != nil || refusal.Code != pilot.Blockers[0].Code {
		t.Fatal("confirmation diverged from the preview")
	}
	req.Preview, req.Policy.Percent = true, 100
	mustJSONRequest(t, server, "PUT", policyPath, config, req, 400)
	var unchanged sc.PolicyReview
	get := mustJSONRequest(t, server, "GET", policyPath, admin, nil, 200)
	if err := json.Unmarshal(get.Body.Bytes(), &unchanged); err != nil || unchanged.Current.Revision != 0 || unchanged.Current.Stage != "disabled" {
		t.Fatal("refused pilot changed policy")
	}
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

func TestImportedMovableRWOClassSelection(t *testing.T) {
	s := &Server{movableRWOStorageClass: "local"}
	for _, tc := range []struct {
		mode, class, want string
		defaulted         bool
	}{
		{"", "", "local", true}, {"movable_rwo", "", "local", true}, {"movable_rwo", "pinned", "pinned", false}, {"dedicated_pvc", "", "", false},
	} {
		input := &model.AppPersistentStorageSpec{Mode: tc.mode, StorageClassName: tc.class, StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Path: "/data", Kind: "directory"}}}
		normalized, err := s.normalizeImportedPersistentStorage(input, nil)
		if err != nil || normalized == nil || normalized.StorageClassName != tc.want || normalized.DefaultedClass != tc.defaulted {
			t.Fatalf("mode %q class %q: %+v %v", tc.mode, tc.class, normalized, err)
		}
		if tc.mode == "movable_rwo" {
			direct := s.applyPersistentStorageDefaultsForDeploy(model.AppSpec{}, model.AppSpec{PersistentStorage: input}).PersistentStorage
			if direct.StorageClassName != normalized.StorageClassName || direct.DefaultedClass != normalized.DefaultedClass {
				t.Fatal("import chose a different contract from deploy")
			}
		}
	}
}
