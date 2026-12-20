package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	networkingv1 "k8s.io/api/networking/v1"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func publicIngressTestService() map[string]any {
	var service map[string]any
	_ = json.Unmarshal([]byte(`{"apiVersion":"v1","kind":"Service","metadata":{"name":"public-front","namespace":"platform-system","uid":"service-one","resourceVersion":"9","labels":{"app.kubernetes.io/managed-by":"fugue-front-serving-transport"},"annotations":{"transport.fugue.dev/phase":"serving","transport.fugue.dev/generation":"2"}},"spec":{"type":"ClusterIP","selector":{"role":"public-front","node":"node-a"},"ports":[{"name":"http","protocol":"TCP","port":80,"targetPort":80},{"name":"https","protocol":"TCP","port":443,"targetPort":443}],"externalIPs":["8.8.8.8"],"externalTrafficPolicy":"Local","publishNotReadyAddresses":false}}`), &service)
	raw, _ := json.Marshal(service["spec"])
	digest := sha256.Sum256(raw)
	objectMapField(objectMapField(service, "metadata"), "annotations")["transport.fugue.dev/digest"] = "sha256:" + hex.EncodeToString(digest[:])
	return service
}

func publicIngressTestApp() (model.App, runtime.ManagedAppObject) {
	app := model.App{ID: "app-one", TenantID: "tenant-one", Name: "sample", Spec: model.AppSpec{NetworkPolicy: &model.AppNetworkPolicySpec{Egress: &model.AppNetworkPolicyDirectionSpec{Mode: model.AppNetworkPolicyModeRestricted, AllowPublicInternet: true}}}}
	managed := runtime.ManagedAppObject{}
	managed.Metadata.Name, managed.Metadata.UID = "app-one", "managed-one"
	return app, managed
}

func TestPublicIngressEgressAllowsOnlyPublishedFrontPortsAndNamespace(t *testing.T) {
	app, managed := publicIngressTestApp()
	service := publicIngressTestService()
	object := testkit.Must(publicIngressEgressPolicy(runtime.NamespaceForTenant(app.TenantID), "platform-system", managed, app, []map[string]any{service, service}))(t)
	raw, _ := json.Marshal(object)
	var policy networkingv1.NetworkPolicy
	mustNoErr(t, json.Unmarshal(raw, &policy))
	testkit.Requiref(t, !(len(policy.Spec.Egress) != 1 || len(policy.Spec.Egress[0].To) != 1 || len(policy.Spec.Egress[0].Ports) != 2 || len(policy.Spec.Ingress) != 0), "unexpected permissions: %+v", policy.Spec)
	peer := policy.Spec.Egress[0].To[0]
	testkit.Requiref(t, !(peer.IPBlock != nil || peer.NamespaceSelector == nil || peer.PodSelector == nil || peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "platform-system" || len(peer.PodSelector.MatchLabels) != 2 || peer.PodSelector.MatchLabels["node"] != "node-a"), "private destinations are not isolated: %+v", peer)
	testkit.Require(t, !(policy.Spec.Egress[0].Ports[0].Port.IntValue() != 80 || policy.Spec.Egress[0].Ports[1].Port.IntValue() != 443), "management port exposed")
	testkit.Require(t, !(policy.Spec.PodSelector.MatchLabels[runtime.FugueLabelAppID] != app.ID || policy.Labels[runtime.FugueLabelAppID] != "" || len(policy.OwnerReferences) != 1 || string(policy.OwnerReferences[0].UID) != managed.Metadata.UID), "companion policy lost exact owner or entered workload pruning")
	var live map[string]any
	_ = json.Unmarshal(raw, &live)
	testkit.Require(t, publicIngressPolicyOwned(live, managed, app), "exact owner not recognized")
	managed.Metadata.UID = "replacement"
	testkit.Require(t, !publicIngressPolicyOwned(live, managed, app), "recreated ManagedApp inherited foreign policy")
}

func TestPublicIngressServiceRejectsDriftAndPrivateOrBroadTargets(t *testing.T) {
	for name, change := range map[string]func(map[string]any){
		"private IP":        func(s map[string]any) { objectMapField(s, "spec")["externalIPs"] = []any{"10.0.0.2"} },
		"foreign namespace": func(s map[string]any) { objectMapField(s, "metadata")["namespace"] = "tenant-other" },
		"foreign owner": func(s map[string]any) {
			objectMapField(objectMapField(s, "metadata"), "labels")["app.kubernetes.io/managed-by"] = "foreign"
		},
		"empty selector": func(s map[string]any) { objectMapField(s, "spec")["selector"] = map[string]any{} },
		"selector drift": func(s map[string]any) { objectMapField(s, "spec")["selector"] = map[string]any{"role": "database"} },
		"management port": func(s map[string]any) {
			objectMapField(s, "spec")["ports"].([]any)[1].(map[string]any)["targetPort"] = 7831
		},
		"UDP": func(s map[string]any) {
			objectMapField(s, "spec")["ports"].([]any)[1].(map[string]any)["protocol"] = "UDP"
		},
		"unready": func(s map[string]any) { objectMapField(s, "spec")["publishNotReadyAddresses"] = true },
		"missing digest": func(s map[string]any) {
			delete(objectMapField(objectMapField(s, "metadata"), "annotations"), "transport.fugue.dev/digest")
		},
		"missing generation": func(s map[string]any) {
			delete(objectMapField(objectMapField(s, "metadata"), "annotations"), "transport.fugue.dev/generation")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := publicIngressTestService()
			change(s)
			testkit.WantErr(t, testkit.Err(publicIngressServiceRule(s, "platform-system")), "invalid public transport widened private egress")
		})
	}
	staged := publicIngressTestService()
	objectMapField(objectMapField(staged, "metadata"), "annotations")["transport.fugue.dev/phase"] = "staged"
	if rule, err := publicIngressServiceRule(staged, "platform-system"); err != nil || rule != nil {
		t.Fatal("staged transport granted egress")
	}
}

func TestPublicIngressEgressRequiresOptIn(t *testing.T) {
	app, managed := publicIngressTestApp()
	for _, mode := range []string{"no policy", "no egress", "public disabled", "unrestricted"} {
		candidate := app
		policy := *app.Spec.NetworkPolicy
		egress := *policy.Egress
		policy.Egress = &egress
		candidate.Spec.NetworkPolicy = &policy
		switch mode {
		case "no policy":
			candidate.Spec.NetworkPolicy = nil
		case "no egress":
			policy.Egress = nil
		case "public disabled":
			egress.AllowPublicInternet = false
		case "unrestricted":
			egress.Mode = "unrestricted"
		}
		testkit.WantErrf(t, testkit.Err(publicIngressEgressPolicy(runtime.NamespaceForTenant(app.TenantID), "platform-system", managed, candidate, []map[string]any{publicIngressTestService()})), "%s granted private egress", mode)
	}
}

func TestPublicIngressRawAPIListItemsMayOmitTypeMeta(t *testing.T) {
	service := publicIngressTestService()
	delete(service, "apiVersion")
	delete(service, "kind")
	testkit.NoErr(t, testkit.Err(publicIngressServiceRule(service, "platform-system")), "raw v1 ServiceList item rejected")
	service["kind"] = "Pod"
	testkit.WantErr(t, testkit.Err(publicIngressServiceRule(service, "platform-system")), "contradictory item kind accepted")
}

func TestPublicIngressReconcileReadsRawServiceListAndOnlyCreatesNetworkPolicy(t *testing.T) {
	app, managed := publicIngressTestApp()
	namespace := runtime.NamespaceForTenant(app.TenantID)
	service := publicIngressTestService()
	delete(service, "kind")
	delete(service, "apiVersion")
	writes := 0
	var created map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/networkpolicies/"):
			if created == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(created)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/platform-system/services":
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ServiceList", "metadata": map[string]any{}, "items": []any{service}})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/"+namespace+"/networkpolicies":
			writes++
			_ = json.NewDecoder(r.Body).Decode(&created)
			meta := objectMapField(created, "metadata")
			meta["uid"] = "policy-one"
			meta["resourceVersion"] = "1"
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(created)
		default:
			t.Errorf("unexpected Kubernetes operation %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL}
	s := &Service{Config: config.ControllerConfig{ControlPlaneNamespace: "platform-system"}}
	for i := 0; i < 2; i++ {
		mustNoErr(t, s.reconcilePublicIngressEgress(context.Background(), client, namespace, managed, app))
	}
	testkit.Requiref(t, !(writes != 1 || created["kind"] != "NetworkPolicy"), "reconcile did not converge without workload writes: writes=%d object=%+v", writes, created)
}

func publicIngressTestProbe() map[string]any {
	service := publicIngressTestService()
	meta, spec := objectMapField(service, "metadata"), objectMapField(service, "spec")
	objectMapField(meta, "labels")["app.kubernetes.io/managed-by"] = publicIngressProbeManager
	annotations := objectMapField(meta, "annotations")
	delete(annotations, "transport.fugue.dev/phase")
	spec["internalTrafficPolicy"] = "Local"
	spec["ports"] = []any{map[string]any{"name": "https-probe", "protocol": "TCP", "port": 15443, "targetPort": 443}}
	raw, _ := json.Marshal(spec)
	digest := sha256.Sum256(raw)
	annotations["transport.fugue.dev/digest"] = "sha256:" + hex.EncodeToString(digest[:])
	return service
}

func TestPublicProbeEgressAllowsOnlyItsPublishedTLSBackend(t *testing.T) {
	service := publicIngressTestProbe()
	spec := objectMapField(service, "spec")
	rule := testkit.Must(publicIngressServiceRule(service, "platform-system"))(t)
	ports := rule["ports"].([]map[string]any)
	testkit.Requiref(t, !(len(ports) != 1 || ports[0]["port"] != 443), "probe widened its backend ports: %+v", ports)
	spec["ports"].([]any)[0].(map[string]any)["targetPort"] = 7831
	testkit.WantErr(t, testkit.Err(publicIngressServiceRule(service, "platform-system")), "probe enabled management port")
}

func TestPublicIngressEgressReadFailurePreservesPolicyAndOptOutDeletesExactOwner(t *testing.T) {
	for _, optOut := range []bool{false, true} {
		app, managed := publicIngressTestApp()
		namespace := runtime.NamespaceForTenant(app.TenantID)
		object, _ := publicIngressEgressPolicy(namespace, "platform-system", managed, app, []map[string]any{publicIngressTestService()})
		meta := objectMapField(object, "metadata")
		meta["uid"] = "policy-one"
		meta["resourceVersion"] = "14"
		if optOut {
			app.Spec.NetworkPolicy.Egress.AllowPublicInternet = false
		}
		writes := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/networkpolicies/") {
				_ = json.NewEncoder(w).Encode(object)
				return
			}
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/services") {
				http.Error(w, "observation unavailable", 503)
				return
			}
			writes++
			if !optOut || r.Method != http.MethodDelete {
				t.Errorf("unexpected write %s %s", r.Method, r.URL.Path)
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			conditions := objectMapField(body, "preconditions")
			testkit.Checkf(t, !(conditions["uid"] != "policy-one" || conditions["resourceVersion"] != "14"), "missing exact delete preconditions: %+v", body)
			_, _ = w.Write([]byte(`{}`))
		}))
		client := &kubeClient{client: server.Client(), baseURL: server.URL}
		s := &Service{Config: config.ControllerConfig{ControlPlaneNamespace: "platform-system"}}
		err := s.reconcilePublicIngressEgress(context.Background(), client, namespace, managed, app)
		server.Close()
		testkit.Requiref(t, !(optOut && (err != nil || writes != 1) || !optOut && (err == nil || writes != 0)), "optOut=%t error=%v writes=%d", optOut, err, writes)
	}
}

func TestPublicIngressWithdrawnBindingLifecycle(t *testing.T) {
	app, managed := publicIngressTestApp()
	active := publicIngressTestService()
	policy := func(t *testing.T, services ...map[string]any) map[string]any {
		t.Helper()
		return testkit.Must(publicIngressEgressPolicy(runtime.NamespaceForTenant(app.TenantID), "platform-system", managed, app, services))(t)
	}
	expected := policy(t, active)
	for name, fixture := range map[string]func() map[string]any{"front": publicIngressTestService, "probe": publicIngressTestProbe} {
		t.Run(name, func(t *testing.T) {
			service := fixture()
			meta, spec := objectMapField(service, "metadata"), objectMapField(service, "spec")
			meta["name"], meta["uid"] = "other-"+name, "other-uid"
			annotations := objectMapField(meta, "annotations")
			const key = "fugue.io/withdrawn-edge-binding"
			marker := "machine_1700000000_abcdef123456/" + strings.Repeat("a", 64)
			ips := spec["externalIPs"]
			annotations[key] = marker
			reject := func(reason string) {
				t.Helper()
				testkit.WantErr(t, testkit.Err(publicIngressServiceRule(service, "platform-system")), reason)
			}
			// Only a complete withdrawal may remove the target from the policy.
			// The marker must never authorize a still-attached endpoint.
			_, attachedErr := publicIngressServiceRule(service, "platform-system")
			delete(spec, "externalIPs")
			_, partialErr := publicIngressServiceRule(service, "platform-system")
			delete(spec, "externalTrafficPolicy")
			if rule, err := publicIngressServiceRule(service, "platform-system"); err != nil || rule != nil {
				t.Fatalf("withdrawn transport must grant nothing: rule=%v err=%v", rule, err)
			}
			testkit.WantErr(t, attachedErr, "attached transport also marked withdrawn")
			testkit.WantErr(t, partialErr, "partial detachment accepted")
			testkit.Require(t, publicIngressPolicySpecEqual(expected, policy(t, service, active)), "withdrawal changed another transport's permissions")
			annotations[key] = "bad-marker"
			reject("invalid withdrawal marker accepted")
			delete(annotations, key)
			reject("missing public binding accepted without withdrawal")
			spec["externalIPs"], spec["externalTrafficPolicy"] = ips, "Local"
			rule := testkit.Must(publicIngressServiceRule(service, "platform-system"))(t)
			testkit.Require(t, rule != nil, "restored transport did not resume normal validation")
		})
	}
}
