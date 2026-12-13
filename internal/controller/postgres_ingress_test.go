package controller

import (
	"context"
	"encoding/json"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func livePostgresFixture(t *testing.T) (*store.Store, model.App) {
	t.Helper()
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "ingress fixture")
	testkit.NoErr(t, testkit.Err(state.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 40})))
	project := mustCreateProject(t, state, tenant.ID, "fixture", "")
	app := testkit.Must(state.CreateApp(tenant.ID, project.ID, "fixture", "", model.AppSpec{Image: "example.invalid/fixture:1", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Postgres: &model.AppPostgresSpec{ServiceName: "current", Database: "demo", User: "demo", Password: "fixture"}}))(t)
	app = testkit.Must(state.GetApp(app.ID))(t)
	return state, app
}

func TestLivePostgresIngressIncludesRetainedGenerations(t *testing.T) {
	state, app := livePostgresFixture(t)
	db := app.BackingServices[0]
	ns := runtime.NamespaceForTenant(app.TenantID)
	labels := map[string]string{runtime.FugueLabelTenantID: app.TenantID, runtime.FugueLabelOwnerAppID: db.OwnerAppID, runtime.FugueLabelProjectID: app.ProjectID, runtime.FugueLabelBackingServiceID: db.ID}
	names := []string{db.Spec.Postgres.ServiceName, "retained", "incident"}
	policies := map[string]bool{}
	importPolicies := map[string]bool{}
	backupPolicies := map[string]bool{}
	handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cluster := func(name string) map[string]any {
			return map[string]any{"metadata": map[string]any{"name": name, "namespace": ns, "uid": "uid-" + name, "labels": labels}}
		}
		switch {
		case r.URL.Path == "/apis/postgresql.cnpg.io/v1/clusters":
			items := []map[string]any{}
			for _, name := range names {
				items = append(items, cluster(name))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case strings.HasPrefix(r.URL.Path, cloudNativePGClusterCollectionAPIPath(ns)+"/"):
			_ = json.NewEncoder(w).Encode(cluster(strings.TrimPrefix(r.URL.Path, cloudNativePGClusterCollectionAPIPath(ns)+"/")))
		case strings.HasSuffix(r.URL.Path, "/networkpolicies") && r.Method == "GET":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"incident-policy"},"spec":{"podSelector":{"matchLabels":{"cnpg.io/cluster":"incident"}},"policyTypes":["Ingress"]}}]}`))
		case strings.HasSuffix(r.URL.Path, "/networkpolicies") && r.Method == "POST":
			var policy networkingv1.NetworkPolicy
			if err := json.NewDecoder(r.Body).Decode(&policy); err != nil {
				t.Error(err)
				return
			}
			name := policy.Spec.PodSelector.MatchLabels["cnpg.io/cluster"]
			policies[name] = false
			importPolicies[name] = false
			backupPolicies[name] = false
			for _, peer := range policy.Spec.Ingress[0].From {
				if peer.PodSelector != nil && peer.PodSelector.MatchLabels["app.kubernetes.io/component"] == "database-import-worker" {
					testkit.Checkf(t, !(peer.NamespaceSelector == nil || peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "fugue-system" || peer.PodSelector.MatchLabels["app.kubernetes.io/name"] != "fugue-database-import-worker" || *policy.Spec.Ingress[0].Ports[0].Port != intstr.FromInt(5432)), "expected only the isolated import worker's PostgreSQL grant, got %#v", peer)
					importPolicies[name] = true
				}
				if peer.PodSelector != nil && peer.PodSelector.MatchLabels["app.kubernetes.io/component"] == "backup-execution-worker" {
					testkit.Checkf(t, !(peer.NamespaceSelector == nil || peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "fugue-system" || peer.PodSelector.MatchLabels["app.kubernetes.io/name"] != "fugue-backup-execution-worker" || *policy.Spec.Ingress[0].Ports[0].Port != intstr.FromInt(5432)), "invalid backup worker PostgreSQL grant: %#v", peer)
					backupPolicies[name] = true
				}
				if peer.PodSelector != nil && peer.PodSelector.MatchLabels[runtime.FugueLabelTenantID] == app.TenantID {
					testkit.Checkf(t, !(peer.NamespaceSelector != nil || len(peer.PodSelector.MatchExpressions) != 1 || peer.PodSelector.MatchExpressions[0].Key != runtime.FugueLabelAppID || peer.PodSelector.MatchExpressions[0].Operator != "Exists"), "expected a grant for applications inside the workspace only, got %#v", peer)
					policies[name] = true
				}
			}
			w.WriteHeader(http.StatusCreated)
		default:
			http.NotFound(w, r)
		}
	}))
	defer handler.Close()
	s := &Service{Store: state, Config: config.ControllerConfig{ControlPlaneNamespace: "fugue-system"}}
	mustNoErr(t, s.reconcileLivePostgres(context.Background(), &kubeClient{client: handler.Client(), baseURL: handler.URL}))
	retained, created := policies["retained"]
	testkit.Requiref(t, !(len(policies) != 2 || !policies[names[0]] || !created || retained), "unexpected application grants: %v", policies)
	testkit.Requiref(t, !(len(importPolicies) != 2 || !importPolicies[names[0]] || importPolicies["retained"]), "unexpected import worker grants: %v", importPolicies)
	testkit.Requiref(t, !(len(backupPolicies) != 2 || !backupPolicies[names[0]] || backupPolicies["retained"]), "unexpected backup worker grants: %v", backupPolicies)
	db.Spec.Postgres.Suspended = true
	mustNoErr(t, s.reconcilePostgresIngress(context.Background(), &kubeClient{client: handler.Client(), baseURL: handler.URL}, metav1.ObjectMeta{Namespace: ns, Name: names[0]}, db, true))
	testkit.Require(t, !(importPolicies[names[0]]), "suspended database admitted the import worker")
	testkit.Require(t, !(backupPolicies[names[0]]), "suspended database admitted the backup worker")
	db.Spec.Postgres.Suspended = false
	mustNoErr(t, s.reconcilePostgresIngress(context.Background(), &kubeClient{client: handler.Client(), baseURL: handler.URL}, metav1.ObjectMeta{Namespace: ns, Name: names[0]}, db, false))
	testkit.Require(t, !(importPolicies[names[0]]), "held tenant admitted the import worker")
	testkit.Require(t, !(backupPolicies[names[0]]), "held tenant admitted the backup worker")
}
