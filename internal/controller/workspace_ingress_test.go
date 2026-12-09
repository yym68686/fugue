package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"

	"fugue/internal/testkit"
	networkingv1 "k8s.io/api/networking/v1"
)

func TestWorkspaceApplicationIngress(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Spec: model.AppSpec{Ports: []int{8080}}}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	managed, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{}))
	mustNoErr(t, err)
	managed.Metadata.UID = "app-uid"
	owner := runtime.ManagedAppOwnerReference(managed)
	const controlNamespace = "platform-system"
	const policyName = "app-demo-workspace-ingress"
	var latest map[string]any
	writes := 0
	handler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/"+namespace+"/networkpolicies") {
			t.Errorf("unexpected path: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if latest == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(latest)
		case http.MethodPost:
			writes++
			if err := json.NewDecoder(r.Body).Decode(&latest); err != nil {
				t.Error(err)
				return
			}
			metadata := objectMapField(latest, "metadata")
			metadata["uid"], metadata["resourceVersion"] = "policy-uid", "1"
			w.WriteHeader(http.StatusCreated)
		case http.MethodPatch:
			writes++
			var patch []map[string]any
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
				t.Error(err)
				return
			}
			if len(patch) != 3 || patch[0]["value"] != "policy-uid" || patch[1]["value"] != "1" || patch[2]["path"] != "/spec" {
				t.Errorf("patch is missing exact identity: %v", patch)
				return
			}
			latest["spec"] = patch[2]["value"]
		default:
			t.Errorf("unexpected mutation: %s", r.Method)
		}
	}))
	defer handler.Close()
	client := &kubeClient{client: handler.Client(), baseURL: handler.URL}
	service := &Service{Config: config.ControllerConfig{ControlPlaneNamespace: controlNamespace}}
	reconcile := func() {
		t.Helper()
		mustNoErr(t, service.reconcileWorkspaceAppIngress(context.Background(), client, namespace, managed, app))
	}
	reconcile()
	reconcile()
	testkit.Requiref(t, !(writes != 1 || !workspaceAppIngressOwned(latest, owner, app) || objectMapField(latest, "metadata")["name"] != policyName), "expected a single owned policy: writes=%d policy=%#v", writes, latest)
	var policy networkingv1.NetworkPolicy
	wire, _ := json.Marshal(latest)
	mustNoErr(t, json.Unmarshal(wire, &policy))
	testkit.Requiref(t, len(policy.Spec.Ingress) == 2, "expected platform and workspace ingress, got %#v", policy.Spec.Ingress)
	platform := policy.Spec.Ingress[0].From[0]
	testkit.Requiref(t, !(platform.NamespaceSelector == nil || platform.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != controlNamespace), "expected the configured control plane namespace, got %#v", platform)
	workspace := policy.Spec.Ingress[1]
	peer := workspace.From[0]
	testkit.Requiref(t, !(peer.NamespaceSelector != nil || peer.PodSelector == nil || peer.PodSelector.MatchLabels[runtime.FugueLabelTenantID] != app.TenantID || len(workspace.Ports) != 1 || workspace.Ports[0].Port.IntVal != 8080), "expected only same-workspace apps on the declared port, got %#v", workspace)
	app.Spec.NetworkPolicy = &model.AppNetworkPolicySpec{Ingress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted}}
	reconcile()
	reconcile()
	testkit.Requiref(t, !(writes != 2 || objectMapField(latest, "spec")["ingress"] != nil), "expected the default grants to be removed for restricted ingress: %#v", latest)
	managed.Metadata.UID = "replacement-app-uid"
	if err := service.reconcileWorkspaceAppIngress(context.Background(), client, namespace, managed, app); err == nil || writes != 2 {
		t.Fatalf("expected a foreign policy to be left untouched: writes=%d error=%v", writes, err)
	}
}
