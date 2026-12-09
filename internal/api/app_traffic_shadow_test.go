package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAppTrafficShadowProposalPreservesExactSignedRevision(t *testing.T) {
	const revision = "9007199254740993" // Not exactly representable as float64.
	proposal, err := decodeAppTrafficShadowProposal(json.RawMessage(`{"signed_plan":{"content":{"policy_revision":` + revision + `}}}`))
	if err != nil || proposal.Plan == nil || proposal.Plan.Content["policy_revision"] != json.Number(revision) {
		t.Fatalf("signed revision changed on decode: %+v, %v", proposal.Plan, err)
	}
	if _, err := decodeAppTrafficShadowProposal(json.RawMessage(`{} {}`)); err == nil {
		t.Fatal("accepted multiple shadow proposal documents")
	}
}

func TestAppTrafficShadowPreservesRouteAndUsesObservedVersions(t *testing.T) {
	now := time.Now().UTC()
	app := model.App{ID: "app", TenantID: "tenant", Status: model.AppStatus{LastOperationID: "deploy-next"}}
	policy := model.AppTrafficPolicy{ID: "policy", AppID: app.ID, TenantID: app.TenantID, Mode: model.AppTrafficModeCanary,
		StableReleaseID: "old", CandidateReleaseID: "new", StableWeight: 70, CandidateWeight: 30}
	prior := platformconfig.CompiledRoute{RouteIntent: platformconfig.RouteIntent{
		AppID: app.ID, TenantID: app.TenantID, Hostname: "app.example.test", PathPrefix: "/api", Enabled: true,
		RoutePolicy: model.EdgeRoutePolicyEnabled, CachePolicyID: "assets", CacheNamespace: "app_deploy-old",
		DeploymentGeneration: "deploy-old", RuntimeID: "runtime", ServicePort: 8080,
		Upstreams: []platformconfig.UpstreamIntent{{ReleaseID: "old", Weight: 100}},
	}, ExcludedEdgeIDs: []string{"excluded"}}
	facts := []platformconfig.ReleaseObservation{
		{ID: "old", AppID: app.ID, TenantID: app.TenantID, RuntimeID: "runtime", ObservedAt: now, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://stable:8080"},
		{ID: "new", AppID: app.ID, TenantID: app.TenantID, RuntimeID: "runtime", ObservedAt: now, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://candidate:8080"},
	}
	routes, err := calculateAppTrafficShadow(app, policy, []platformconfig.CompiledRoute{prior}, facts, now)
	mustNoErr(t, err)
	got := routes[0]
	testkit.Requiref(t, !(got.Hostname != prior.Hostname || got.PathPrefix != prior.PathPrefix || got.ExcludedEdgeIDs[0] != "excluded" ||
		got.DeploymentGeneration != "deploy-next" || got.CacheNamespace != "app_deploy-next" || got.Upstreams[0].Weight != 70 ||
		got.Upstreams[1].ReleaseID != "new" || got.Upstreams[1].Weight != 30 || prior.Upstreams[0].Weight != 100), "unexpected application traffic proposal: %+v", got)
	facts[1].Status = model.EdgeRouteStatusUnavailable
	if _, err := calculateAppTrafficShadow(app, policy, []platformconfig.CompiledRoute{prior}, facts, now); err == nil {
		t.Fatal("computed the requested weights without a ready candidate")
	}
	facts[1].Status = model.EdgeRouteStatusActive
	facts[1].TenantID = "other"
	if _, err := calculateAppTrafficShadow(app, policy, []platformconfig.CompiledRoute{prior}, facts, now); err == nil {
		t.Fatal("accepted a foreign release")
	}
}

func TestAppTrafficShadowRouteScopeIncludesSharedHostAuthority(t *testing.T) {
	route := model.PlatformArtifact{Content: map[string]any{
		"routes": []any{
			map[string]any{"app_id": "app", "tenant_id": "tenant", "hostname": "example.test", "cache_policy_id": "images"},
			map[string]any{"app_id": "sibling", "tenant_id": "tenant", "hostname": "example.test", "path_prefix": "/other"},
			map[string]any{"app_id": "foreign", "tenant_id": "other", "hostname": "other.example.test"},
		},
		"tls_allowlist": []any{
			map[string]any{"hostname": "example.test", "status": "verified"},
			map[string]any{"hostname": "other.example.test", "status": "verified"},
		},
		"cache_policies": []any{map[string]any{"id": "images", "kind": "disabled"}},
	}}
	w := store.AppTrafficShadowWork{AppID: "app", TenantID: "tenant"}
	parent := model.PlatformArtifact{}
	routes, original, err := appTrafficShadowRouteScope(w, parent, route)
	testkit.Requiref(t, !(err != nil || len(routes) != 1 || original == ""), "expected exactly one application route and its authority, got %v %q %v", routes, original, err)
	tls := route.Content["tls_allowlist"].([]any)
	tls[1].(map[string]any)["status"] = "pending"
	_, unrelated, err := appTrafficShadowRouteScope(w, parent, route)
	testkit.Requiref(t, !(err != nil || unrelated != original), "unrelated TLS change altered the authority: %q %v", unrelated, err)
	tls[0].(map[string]any)["status"] = "pending"
	_, changed, err := appTrafficShadowRouteScope(w, parent, route)
	testkit.Requiref(t, !(err != nil || changed == original), "shared host TLS change missed: %q %v", changed, err)
	tls[0].(map[string]any)["status"] = "verified"
	route.Content["routes"].([]any)[1].(map[string]any)["app_id"] = "replacement"
	_, changed, err = appTrafficShadowRouteScope(w, parent, route)
	testkit.Requiref(t, !(err != nil || changed == original), "shared host path ownership change missed: %q %v", changed, err)
}

func TestAppTrafficShadowDoesNotObserveZeroWeightTargets(t *testing.T) {
	releases := []model.AppRelease{{ID: "old"}, {ID: "new"}, {ID: "unrelated"}}
	policy := model.AppTrafficPolicy{Mode: model.AppTrafficModeCanary, StableReleaseID: "old", CandidateReleaseID: "new", CandidateWeight: 100}
	if targets := appTrafficShadowReleaseTargets(policy, releases); len(targets) != 1 || targets[0].ID != "new" {
		t.Fatalf("candidate-only route included a different workload: %+v", targets)
	}
	policy.Mode = model.AppTrafficModePaused
	if targets := appTrafficShadowReleaseTargets(policy, releases); len(targets) != 1 || targets[0].ID != "old" {
		t.Fatalf("paused route did not use only its stable workload: %+v", targets)
	}
}

func TestAppTrafficShadowLocalRuntimeRequiresMatchingClusterPlacement(t *testing.T) {
	const named = "runtime-location"
	for _, tt := range []struct {
		name, desired, current string
		runtime                model.Runtime
		eligible               bool
	}{
		{"legacy default", model.DefaultManagedRuntimeID, "", model.Runtime{ID: model.DefaultManagedRuntimeID, Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive}, true},
		{"named local shared pool", named, named, model.Runtime{ID: named, Type: model.RuntimeTypeManagedOwned, PoolMode: model.RuntimePoolModeInternalShared, ConnectionMode: model.MachineConnectionModeCluster, Status: model.RuntimeStatusActive}, true},
		{"migration in progress", named, "old-runtime", model.Runtime{ID: named, Type: model.RuntimeTypeManagedOwned, PoolMode: model.RuntimePoolModeInternalShared, ConnectionMode: model.MachineConnectionModeCluster, Status: model.RuntimeStatusActive}, false},
		{"agent connected", named, named, model.Runtime{ID: named, Type: model.RuntimeTypeManagedOwned, PoolMode: model.RuntimePoolModeInternalShared, ConnectionMode: model.MachineConnectionModeAgent, Status: model.RuntimeStatusActive}, false},
		{"dedicated", named, named, model.Runtime{ID: named, Type: model.RuntimeTypeManagedOwned, PoolMode: model.RuntimePoolModeDedicated, ConnectionMode: model.MachineConnectionModeCluster, Status: model.RuntimeStatusActive}, false},
		{"missing metadata", named, "", model.Runtime{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			app := model.App{Spec: model.AppSpec{RuntimeID: tt.desired, Replicas: 1}, Status: model.AppStatus{CurrentRuntimeID: tt.current}}
			if got := appTrafficShadowUsesLocalRuntime(app, tt.runtime); got != tt.eligible {
				t.Fatalf("eligibility = %v, want %v", got, tt.eligible)
			}
		})
	}
}

func TestAppTrafficShadowWaitHonorsItsOwnCadence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	testkit.Require(t, waitAppTrafficShadow(ctx, time.Millisecond), "queue did not wake at its own interval")
	cancel()
	testkit.Require(t, !waitAppTrafficShadow(ctx, time.Minute), "canceled worker waited for a new interval")
}

func TestAppTrafficShadowReadsOnlySelectedWorkload(t *testing.T) {
	app, candidate, snapshot := releaseReadinessFixture(t, true)
	app.Spec.Replicas = 1
	ns := runtime.NamespaceForTenant(app.TenantID)
	nsPath := "/api/v1/namespaces/" + ns
	workloads := "/apis/apps/v1/namespaces/" + ns
	discovery := "/apis/discovery.k8s.io/v1/namespaces/" + ns
	serviceKey := kubeNamespacedKey(ns, candidate.ServiceName)
	endpoints := snapshot.releaseEndpointSlices[serviceKey]
	for i := range endpoints {
		endpoints[i].Metadata.Labels = map[string]string{"kubernetes.io/service-name": candidate.ServiceName}
	}
	var pods []kubeReleasePodEvidence
	for _, pod := range snapshot.releasePods {
		pods = append(pods, pod)
	}
	responses := map[string]any{
		"/api/v1/namespaces/kube-system": map[string]any{"metadata": map[string]string{"uid": "cluster"}},
		nsPath:                           map[string]any{"metadata": map[string]string{"uid": "tenant-namespace"}},
		workloads + "/deployments/" + candidate.DeploymentName: snapshot.deployments[kubeNamespacedKey(ns, candidate.DeploymentName)],
		nsPath + "/services/" + candidate.ServiceName:          snapshot.serviceDetails[serviceKey],
		discovery + "/endpointslices":                          map[string]any{"items": endpoints},
		nsPath + "/pods":                                       map[string]any{"items": pods},
	}
	for _, rs := range snapshot.releaseReplicaSets {
		responses[workloads+"/replicasets/"+rs.Metadata.Name] = rs
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, ok := responses[r.URL.Path]
		if !ok {
			t.Errorf("unexpected request outside selected workload: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		switch r.URL.Path {
		case discovery + "/endpointslices":
			if r.URL.Query().Get("labelSelector") != "kubernetes.io/service-name="+candidate.ServiceName {
				t.Errorf("observed endpoints without the Service selector")
			}
		case nsPath + "/pods":
			if r.URL.Query().Get("labelSelector") != runtime.FugueLabelAppID+"="+app.ID {
				t.Errorf("observed Pods without the application selector")
			}
		}
		_ = json.NewEncoder(w).Encode(data)
	}))
	defer server.Close()
	s := &Server{newManagedAppStatusClient: func() (*managedAppStatusClient, error) {
		return &managedAppStatusClient{client: server.Client(), baseURL: server.URL}, nil
	}}
	policy := model.AppTrafficPolicy{Mode: model.AppTrafficModeCanary, CandidateReleaseID: candidate.ID, CandidateWeight: 100}
	facts, err := s.observeAppTrafficReleases(context.Background(), app, policy, []model.AppRelease{candidate})
	testkit.Requiref(t, !(err != nil || len(facts) != 1 || facts[0].ID != candidate.ID || facts[0].Status != model.EdgeRouteStatusActive), "scoped readiness did not reproduce valid candidate evidence: %+v, %v", facts, err)
}
