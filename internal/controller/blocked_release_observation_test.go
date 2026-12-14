package controller

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestBlockedReleaseOnlyCorroboratesExistingReadyRevision(t *testing.T) {
	app := model.App{ID: "app_example", TenantID: "tenant_example", Spec: model.AppSpec{Replicas: 1}}
	ns := runtime.NamespaceForTenant(app.TenantID)
	m := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: runtime.ManagedAppResourceName(app), Namespace: ns, UID: "owner", ResourceVersion: "123", Generation: 3},
		Spec:     runtime.ManagedAppSpec{AppID: app.ID, TenantID: app.TenantID, AppSpec: app.Spec},
		Status:   runtime.ManagedAppStatus{ReadyReplicas: 1, CurrentReleaseKey: "retained"},
	}
	d := kubeDeployment{}
	d.Metadata.Name, d.Metadata.Namespace, d.Metadata.UID = runtime.RuntimeAppResourceName(app), ns, "live"
	d.Metadata.Generation, d.Status.ObservedGeneration = 2, 2
	d.Metadata.OwnerReferences = []runtime.OwnerReference{*runtime.ManagedAppOwnerReference(m)}
	d.Metadata.Annotations = map[string]string{runtime.FugueAnnotationReleaseKey: "retained"}
	d.Spec.Template.Metadata.Labels = map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID}
	d.Spec.Template.Metadata.Annotations = map[string]string{runtime.FugueAnnotationReleaseKey: "retained"}
	d.Spec.Replicas = &app.Spec.Replicas
	d.Status.Replicas, d.Status.UpdatedReplicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = 1, 1, 1, 1
	check := func(want bool) {
		t.Helper()
		n, ok, err := blockedReleaseReadiness(t.Context(), nil, ns, m, app, d)
		if err != nil || ok != want || (ok && n != 1) {
			t.Fatalf("blocked readiness = %d, %v, %v, want proven=%v", n, ok, err, want)
		}
	}
	check(true)
	m.Status.ReadyReplicas = 0
	check(false)
	m.Status.ReadyReplicas = 1
	d.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "different"
	check(false)
}

func TestBlockedReleaseCorrectsOnlyProvenZero(t *testing.T) {
	app := model.App{ID: "app_example", TenantID: "tenant_example", Spec: model.AppSpec{Replicas: 2}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 2}}
	ns, name := runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppResourceName(app)
	m := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: runtime.ManagedAppResourceName(app), Namespace: ns, UID: "owner", ResourceVersion: "123", Generation: 3},
		Spec:     runtime.ManagedAppSpec{AppID: app.ID, TenantID: app.TenantID, AppSpec: app.Spec},
		Status:   runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 2, ObservedGeneration: 3, CurrentReleaseKey: "retained", Conditions: []runtime.ManagedAppCondition{{Type: "ZeroDowntimeBlocked", Status: "True", Reason: "UnsupportedRolloutTopology"}}},
	}
	for _, tt := range []string{"empty", "foreign owner", "stale", "handoff", "pending pod", "ready endpoint", "conflict"} {
		t.Run(tt, func(t *testing.T) {
			d := kubeDeployment{}
			d.Metadata.Name, d.Metadata.Namespace, d.Metadata.UID = name, ns, "deployment"
			d.Metadata.Generation, d.Status.ObservedGeneration = 4, 4
			d.Metadata.OwnerReferences = []runtime.OwnerReference{*runtime.ManagedAppOwnerReference(m)}
			d.Spec.Template.Metadata.Labels = map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID}
			d.Spec.Replicas = new(int)
			switch tt {
			case "foreign owner":
				d.Metadata.OwnerReferences[0].UID = "other"
			case "stale":
				d.Status.ObservedGeneration--
			case "handoff":
				d.Metadata.Annotations = map[string]string{safeCanonicalHandoffAnnotation: "in-progress"}
			}
			writes := 0
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				path := req.URL.Path
				if req.Method == http.MethodPatch && path == managedAppAPIPath(ns, m.Metadata.Name)+"/status" {
					writes++
					var body struct {
						Metadata map[string]string
						Status   map[string]int
					}
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					if n, ok := body.Status["readyReplicas"]; !ok || n != 0 || len(body.Status) != 1 || body.Metadata["uid"] != "owner" || body.Metadata["resourceVersion"] != "123" {
						t.Fatalf("unfenced or broad patch: %+v", body)
					}
					resp := okJSONResponse("{}")
					if tt == "conflict" {
						resp.StatusCode = http.StatusConflict
					}
					return resp, nil
				}
				if req.Method != http.MethodGet {
					t.Fatalf("unexpected write %s", req.URL)
				}
				switch {
				case path == deploymentAPIPath(ns, name):
					payload, err := json.Marshal(d)
					if err != nil {
						t.Fatal(err)
					}
					return okJSONResponse(string(payload)), nil
				case strings.HasSuffix(path, "/pods"):
					if req.URL.Query().Get("labelSelector") != runtime.FugueLabelAppID+"="+app.ID {
						t.Fatal("must include other revisions")
					}
					if tt == "pending pod" {
						return okJSONResponse(`{"items":[{"status":{"phase":"Pending"}}]}`), nil
					}
					return okJSONResponse(`{"items":[]}`), nil
				case strings.HasSuffix(path, "/endpointslices"):
					if tt == "ready endpoint" {
						return okJSONResponse(`{"items":[{"endpoints":[{"addresses":["192.0.2.1"],"conditions":{"ready":true}}]}]}`), nil
					}
					return okJSONResponse(`{"items":[{"endpoints":[]}]}`), nil
				default:
					t.Fatalf("unexpected read %s", req.URL)
					return nil, nil
				}
			})
			client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: ns}
			err := (&Service{}).reconcileManagedAppZeroDowntimeBlock(t.Context(), client, ns, m, app, nil)
			if (err != nil) != (tt == "conflict") {
				t.Fatalf("status error: %v", err)
			}
			want := 0
			if tt == "empty" || tt == "conflict" {
				want = 1
			}
			if writes != want {
				t.Fatalf("patches=%d want %d", writes, want)
			}
		})
	}
}
