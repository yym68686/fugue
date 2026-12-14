package controller

import (
	"context"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTenantAccessHoldStatusWaitsForRetainedServiceEndpoints(t *testing.T) {
	for _, test := range []struct {
		name             string
		retainedReady    bool
		terminatingPod   bool
		legacyZeroTarget bool
		wantManaged      string
		wantStoredPhase  string
	}{
		{name: "serving retained release", retainedReady: true, wantManaged: runtime.ManagedAppPhasePausingForAccess, wantStoredPhase: "pausing_for_access"},
		{name: "terminating pod remains", terminatingPod: true, wantManaged: runtime.ManagedAppPhasePausingForAccess, wantStoredPhase: "pausing_for_access"},
		{name: "previously scaled to zero with a positive saved target", legacyZeroTarget: true, wantManaged: runtime.ManagedAppPhasePausedForAccess, wantStoredPhase: "paused_for_access"},
		{name: "all revisions stopped", wantManaged: runtime.ManagedAppPhasePausedForAccess, wantStoredPhase: "paused_for_access"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			db := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, db, "access hold tenant")
			project := mustCreateProject(t, db, tenant.ID, "apps", "")
			app := testkit.Must(db.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
				Image: "registry.example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
			}))(t)
			testkit.NoErr(t, db.SetTenantAccessHold(ctx, tenant.ID, true))
			namespace := runtime.NamespaceForTenant(tenant.ID)
			desiredReplicas, podReplicas, readyReplicas := 1, 0, 0
			if test.legacyZeroTarget {
				desiredReplicas = 0
			}
			var patched runtime.ManagedAppStatus
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments":
					_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo-deploy"}}]}`)
				case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/demo-deploy":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"metadata": map[string]any{"name": "demo-deploy", "uid": "uid-demo", "resourceVersion": "7", "generation": 3,
							"labels": map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: tenant.ID}},
						"spec":   map[string]any{"replicas": desiredReplicas},
						"status": map[string]any{"observedGeneration": 3, "replicas": podReplicas, "readyReplicas": readyReplicas, "updatedReplicas": podReplicas, "availableReplicas": readyReplicas},
					})
				case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/"+namespace+"/deployments/demo-deploy":
					if test.legacyZeroTarget {
						t.Error("an already stopped Deployment should not be patched")
					}
					desiredReplicas = 0
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
					if test.terminatingPod {
						_, _ = io.WriteString(w, `{"items":[{"metadata":{"deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Running"}}]}`)
						return
					}
					_, _ = io.WriteString(w, `{"items":[]}`)
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+namespace+"/services":
					_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"demo-service"}},{"metadata":{"name":"retained-release-service"}}]}`)
				case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/discovery.k8s.io/v1/namespaces/"+namespace+"/endpointslices"):
					if test.retainedReady && r.URL.Query().Get("labelSelector") == "kubernetes.io/service-name=retained-release-service" {
						_, _ = io.WriteString(w, `{"items":[{"endpoints":[{"addresses":["10.0.0.7"],"conditions":{"ready":true,"terminating":false}}]}]}`)
					} else {
						_, _ = io.WriteString(w, `{"items":[]}`)
					}
				case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/managedapps/"+runtime.ManagedAppResourceName(app)+"/status"):
					var body struct {
						Metadata runtime.ManagedAppMeta   `json:"metadata"`
						Status   runtime.ManagedAppStatus `json:"status"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode ManagedApp status patch: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if body.Metadata.UID != "managed-uid" || body.Metadata.ResourceVersion != "16" {
						t.Errorf("status patch lost the identity or resource version: %+v", body.Metadata)
					}
					patched = body.Status
					w.WriteHeader(http.StatusOK)
				default:
					t.Errorf("unexpected Kubernetes request %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			managed := runtime.ManagedAppObject{
				Metadata: runtime.ManagedAppMeta{Name: runtime.ManagedAppResourceName(app), Namespace: namespace, Generation: 3, UID: "managed-uid", ResourceVersion: "16"},
				Spec:     runtime.ManagedAppSpec{AppID: app.ID, TenantID: tenant.ID, AppSpec: app.Spec},
				Status:   runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, DesiredReplicas: 1, ReadyReplicas: 1, ObservedGeneration: 3},
			}
			if test.legacyZeroTarget {
				managed.Spec.AppSpec.Replicas = 0
				managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseDisabled, ObservedGeneration: 3}
			}
			originalTarget := managed.Spec.AppSpec.Replicas
			client := &kubeClient{baseURL: server.URL, client: server.Client()}
			service := &Service{Store: db}
			testkit.NoErr(t, service.reconcileManagedAppObject(ctx, client, managed))

			stored := testkit.Must(db.GetApp(app.ID))(t)
			if stored.Spec.Replicas != 1 || stored.Status.Phase != test.wantStoredPhase || stored.Status.CurrentReplicas != 0 {
				t.Fatalf("stored intent/status changed incorrectly: spec=%d status=%+v", stored.Spec.Replicas, stored.Status)
			}
			if desiredReplicas != 0 || patched.Phase != test.wantManaged || patched.DesiredReplicas != 0 || patched.ObservedGeneration != 3 {
				t.Fatalf("ManagedApp status/Deployment scale differ: replicas=%d patched=%+v", desiredReplicas, patched)
			}
			if managed.Spec.AppSpec.Replicas != originalTarget {
				t.Fatalf("saved ManagedApp replica intent changed: %d", managed.Spec.AppSpec.Replicas)
			}
		})
	}
}
