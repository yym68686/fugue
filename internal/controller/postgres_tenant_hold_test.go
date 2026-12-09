package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"testing"

	"fugue/internal/model"
	"fugue/internal/pgretire"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestTenantHoldReconcilesAttachedStandaloneAndRetainedPostgres(t *testing.T) {
	state, app := livePostgresFixture(t)
	attached := app.BackingServices[0]
	standalone, err := state.CreateBackingService(app.TenantID, app.ProjectID, "standalone", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "independent", RuntimeID: model.DefaultManagedRuntimeID, StorageSize: "1Gi"}})
	mustNoErr(t, err)
	ns := runtime.NamespaceForTenant(app.TenantID)
	objects := map[string]map[string]any{}
	add := func(name, hibernation, owner string, db model.BackingService) {
		objects[name] = map[string]any{"metadata": map[string]any{"name": name, "uid": "uid-" + name, "resourceVersion": "1", "namespace": ns,
			"labels":      map[string]string{runtime.FugueLabelTenantID: app.TenantID, runtime.FugueLabelProjectID: app.ProjectID, runtime.FugueLabelBackingServiceID: db.ID, runtime.FugueLabelOwnerAppID: owner},
			"annotations": map[string]any{runtime.CloudNativePGHibernationAnno: hibernation, "example.org/keep": "yes"}}}
	}
	add("current", "off", attached.OwnerAppID, attached)
	add("independent", "off", "", standalone)
	add("old-generation", "off", attached.OwnerAppID, attached)
	add("already-asleep", "on", "", standalone)
	add("foreign-owner", "off", "other", attached)
	f := newBootstrapJobFixture(t, ns, "independent", "uid-independent", 1, "initdb")
	objects[f.cluster]["status"] = map[string]any{"phase": "Setting up primary"}
	writes := 0
	c := &kubeClient{baseURL: "http://kube.test", client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/apis/postgresql.cnpg.io/v1/clusters":
			var items []map[string]any
			for _, obj := range objects {
				items = append(items, obj)
			}
			return bootstrapList(t, items...), nil
		case req.Method == http.MethodGet && req.URL.Path == cloudNativePGClusterAPIPath(ns, path.Base(req.URL.Path)):
			data, err := json.Marshal(objects[path.Base(req.URL.Path)])
			return okJSONResponse(string(data)), err
		case req.Method == http.MethodGet && req.URL.Path == postgresJobPath(ns, ""):
			if req.URL.Query().Get("labelSelector") == "cnpg.io/cluster="+f.cluster {
				return bootstrapList(t, f.job), nil
			}
			return bootstrapList(t), nil
		case req.Method == http.MethodGet && req.URL.Path == pgretire.Path(ns, "pods", ""):
			return bootstrapList(t, f.pod), nil
		case req.Method == http.MethodPatch && req.URL.Path == postgresJobPath(ns, f.name):
			next, err := patchBootstrapFixture(t, req, f.job)
			mustNoErr(t, err)
			f.job = next
		case req.Method == http.MethodPatch && req.URL.Path == cloudNativePGClusterAPIPath(ns, path.Base(req.URL.Path)):
			meta := pgretire.Meta(objects[path.Base(req.URL.Path)])
			var patch map[string]any
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			m := pgretire.Meta(patch)
			testkit.Requiref(t, !(len(patch) != 1 || len(m) != 3 || m["uid"] != meta["uid"] || m["resourceVersion"] != meta["resourceVersion"]), "unexpected Cluster mutation: %v", patch)
			for k, v := range pgretire.Object(m["annotations"]) {
				testkit.Requiref(t, !(k != postgresTenantHold && k != runtime.CloudNativePGHibernationAnno), "unexpected annotation %s", k)
				a := pgretire.Object(meta["annotations"])
				if v == nil {
					delete(a, k)
				} else {
					a[k] = v
				}
			}
			meta["resourceVersion"] = meta["resourceVersion"].(string) + "1"
		default:
			t.Fatalf("unexpected Kubernetes request %s %s", req.Method, req.URL)
		}
		writes++
		return okJSONResponse("{}"), nil
	})}}
	s := &Service{Store: state}
	ctx := context.Background()
	run := func(held bool) {
		t.Helper()
		mustNoErr(t, state.SetTenantAccessHold(ctx, app.TenantID, held))
		mustNoErr(t, s.reconcileLivePostgres(ctx, c))
	}
	check := func(name, hib, previous string) {
		t.Helper()
		a := pgretire.Object(pgretire.Meta(objects[name])["annotations"])
		testkit.Requiref(t, !(a[runtime.CloudNativePGHibernationAnno] != hib || pgretire.String(a, postgresTenantHold) != previous || a["example.org/keep"] != "yes"), "%s annotations: %v", name, a)
	}
	run(true)
	for _, name := range []string{"current", "independent", "old-generation"} {
		check(name, "on", "off")
	}
	check("already-asleep", "on", "on")
	check("foreign-owner", "off", "")
	testkit.Require(t, postgresBootstrapJobHeld(f.job, "tenant-hold:"+f.clusterUID), "pending bootstrap was not suspended")
	f.settle(t)
	testkit.Requiref(t, writes == 5, "hold writes = %d", writes)
	run(true)
	testkit.Requiref(t, writes == 5, "repeated hold wrote again: %d", writes)
	run(false)
	check("current", "off", "")
	check("independent", "off", "")
	check("old-generation", "on", "")
	check("already-asleep", "on", "")
	check("foreign-owner", "off", "")
	testkit.Require(t, pgretire.Object(f.job["spec"])["suspend"] == false, "owned pending bootstrap did not resume")
	run(false)
	testkit.Requiref(t, writes == 10, "total writes = %d", writes)
}
