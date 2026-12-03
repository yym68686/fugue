package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

func TestReleaseReadinessDiagnosticIsBoundedAndPreservesFailure(t *testing.T) {
	cause := fmt.Errorf("stable release is not ready for traffic")
	proofs := []releaseRuntimeReadiness{{ReleaseID: "healthy", Ready: true}}
	for i := range 12 {
		proofs = append(proofs, releaseRuntimeReadiness{ReleaseID: fmt.Sprintf("release-%d", i), Reason: "release service ownership differs"})
	}
	err := releaseReadinessDiagnostic(cause, proofs)
	if !errors.Is(err, cause) {
		t.Fatal("diagnostic lost the original readiness failure")
	}
	if !strings.Contains(err.Error(), cause.Error()) || !strings.Contains(err.Error(), "release_id=release-0 reason=release service ownership differs") || strings.Contains(err.Error(), "healthy") || strings.Contains(err.Error(), "release-8") {
		t.Fatal(err)
	}
	if releaseReadinessDiagnostic(cause, nil) != cause {
		t.Fatal("lost original failure")
	}
}

func releaseReadinessFixture(t *testing.T, candidate bool, independentStable ...bool) (model.App, model.AppRelease, managedAppKubeSnapshot) {
	t.Helper()
	app := model.App{ID: "app-a", TenantID: "tenant-a", Name: "sample", Spec: model.AppSpec{Image: "registry.example/app@sha256:" + strings.Repeat("a", 64), Replicas: 2, RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}}}
	app.Route = &model.AppRoute{Hostname: "app.example.test", ServicePort: 8080}
	target := app
	role := model.AppReleaseRoleStable
	revision := runtime.AppRevisionRenderOptions{}
	id := "stable-release"
	if candidate {
		id = "candidate-release"
		role = model.AppReleaseRoleCandidate
		target.Spec.Image = "registry.example/app@sha256:" + strings.Repeat("b", 64)
		revision = runtime.AppRevisionRenderOptions{Role: runtime.AppRevisionRoleCandidate, ReleaseID: id}
	}
	if !candidate && len(independentStable) > 0 && independentStable[0] {
		revision = runtime.AppRevisionRenderOptions{Role: runtime.AppRevisionRoleCandidate, ReleaseID: id, Suffix: "previous-candidate"}
	}
	options := runtime.RenderOptions{Revision: revision}
	release := model.AppRelease{ID: id, AppID: app.ID, TenantID: app.TenantID, Role: role, Status: model.AppReleaseStatusReady, RuntimeID: app.Spec.RuntimeID, ResolvedImageRef: target.Spec.Image, SpecSnapshot: &target.Spec, DeploymentName: runtime.RuntimeAppResourceNameWithOptions(target, options), ServiceName: runtime.RuntimeAppServiceNameWithOptions(target, options), UpstreamURL: runtime.AppRevisionServiceURL(target, options)}
	ns := runtime.NamespaceForTenant(app.TenantID)
	snapshot := managedAppKubeSnapshot{namespaces: map[string]struct{}{ns: {}}, deployments: map[string]kubeDeploymentRuntimeEvidence{}, services: map[string]struct{}{}, serviceDetails: map[string]kubeServiceRuntimeEvidence{}, endpointSlicesAvailable: true}
	renderer := runtime.Renderer{}
	for _, object := range renderer.BuildManagedAppRevisionChildObjects(target, runtime.SchedulingConstraints{}, nil, nil, revision) {
		metadata := object["metadata"].(map[string]any)
		metadata["uid"] = id + "-" + object["kind"].(string)
		switch object["kind"] {
		case "Deployment":
			metadata["generation"] = int64(3)
			object["status"] = map[string]any{"observedGeneration": 3, "replicas": 2, "updatedReplicas": 2, "readyReplicas": 2, "availableReplicas": 2}
			raw, _ := json.Marshal(object)
			var d kubeDeploymentRuntimeEvidence
			if err := json.Unmarshal(raw, &d); err != nil {
				t.Fatal(err)
			}
			snapshot.deployments[kubeNamespacedKey(ns, d.Metadata.Name)] = d
		case "Service":
			raw, _ := json.Marshal(object)
			var service kubeServiceRuntimeEvidence
			if err := json.Unmarshal(raw, &service); err != nil {
				t.Fatal(err)
			}
			key := kubeNamespacedKey(ns, service.Metadata.Name)
			snapshot.serviceDetails[key] = service
			snapshot.services[key] = struct{}{}
		}
	}
	populateReleaseEndpointFixture(t, &snapshot, release, 2)
	return app, release, snapshot
}

func populateReleaseEndpointFixture(t *testing.T, snapshot *managedAppKubeSnapshot, release model.AppRelease, replicas int) {
	t.Helper()
	ns := runtime.NamespaceForTenant(release.TenantID)
	d := snapshot.deployments[kubeNamespacedKey(ns, release.DeploymentName)]
	svc := snapshot.serviceDetails[kubeNamespacedKey(ns, release.ServiceName)]
	controller := true
	rs := kubeReleaseReplicaSetEvidence{}
	rs.Metadata.Namespace, rs.Metadata.Name, rs.Metadata.UID = ns, d.Metadata.Name+"-rs", d.Metadata.UID+"-rs"
	rs.Metadata.Labels = maps.Clone(d.Spec.Template.Metadata.Labels)
	rs.Metadata.OwnerReferences = []kubeOwnerReferenceEvidence{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Metadata.Name, UID: d.Metadata.UID, Controller: &controller}}
	rs.Spec.Template.Metadata.Labels = maps.Clone(d.Spec.Template.Metadata.Labels)
	rs.Spec.Template.Metadata.Annotations = d.Spec.Template.Metadata.Annotations
	snapshot.releaseReplicaSets = map[string]kubeReleaseReplicaSetEvidence{kubeNamespacedKey(ns, rs.Metadata.Name): rs}
	snapshot.releasePods = map[string]kubeReleasePodEvidence{}
	slice := kubeEndpointSliceEvidence{}
	slice.Metadata.Name, slice.Metadata.Namespace, slice.Metadata.UID = svc.Metadata.Name+"-slice", ns, svc.Metadata.UID+"-slice"
	slice.Metadata.Labels = map[string]string{"kubernetes.io/service-name": svc.Metadata.Name}
	slice.Metadata.OwnerReferences = []kubeOwnerReferenceEvidence{{APIVersion: "v1", Kind: "Service", Name: svc.Metadata.Name, UID: svc.Metadata.UID, Controller: &controller}}
	for i := 0; i < replicas; i++ {
		pod := kubeReleasePodEvidence{}
		pod.Metadata.Name, pod.Metadata.Namespace, pod.Metadata.UID = fmt.Sprintf("%s-pod-%d", release.ID, i), ns, fmt.Sprintf("%s-pod-uid-%d", release.ID, i)
		pod.Metadata.Labels = maps.Clone(d.Spec.Template.Metadata.Labels)
		pod.Metadata.Annotations = d.Spec.Template.Metadata.Annotations
		pod.Metadata.OwnerReferences = []kubeOwnerReferenceEvidence{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Metadata.Name, UID: rs.Metadata.UID, Controller: &controller}}
		pod.Spec.Containers = d.Spec.Template.Spec.Containers
		pod.Status.Phase = "Running"
		pod.Status.PodIP = fmt.Sprintf("192.0.2.%d", i+10)
		pod.Status.Conditions = []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		}{{Type: "Ready", Status: "True"}}
		snapshot.releasePods[kubeNamespacedKey(ns, pod.Metadata.Name)] = pod
		ep := kubeReleaseEndpointEvidence{Addresses: []string{pod.Status.PodIP}}
		ep.TargetRef.Kind, ep.TargetRef.Name, ep.TargetRef.Namespace, ep.TargetRef.UID = "Pod", pod.Metadata.Name, ns, pod.Metadata.UID
		ep.Conditions.Ready = &controller
		slice.Endpoints = append(slice.Endpoints, ep)
	}
	snapshot.releaseEndpointSlices = map[string][]kubeEndpointSliceEvidence{kubeNamespacedKey(ns, svc.Metadata.Name): {slice}}
}

func TestReleaseRuntimeReadinessUsesExactIndependentWorkload(t *testing.T) {
	for _, candidate := range []bool{false, true} {
		for _, name := range []string{"ready", "scaled up", "scaled down", "other app", "other tenant", "snapshot runtime", "snapshot image", "old generation", "mixed replicas", "wrong image", "missing deployment", "missing UID", "foreign deployment", "foreign template", "foreign release", "missing service", "wrong selector", "wrong port", "foreign upstream", "stale endpoint owner", "no endpoints", "missing endpoint API", "no replicas", "retired"} {
			t.Run(map[bool]string{false: "stable", true: "candidate"}[candidate]+"/"+name, func(t *testing.T) {
				app, r, snap := releaseReadinessFixture(t, candidate)
				ns := runtime.NamespaceForTenant(app.TenantID)
				dk := kubeNamespacedKey(ns, r.DeploymentName)
				sk := kubeNamespacedKey(ns, r.ServiceName)
				d := snap.deployments[dk]
				svc := snap.serviceDetails[sk]
				switch name {
				case "scaled up", "scaled down":
					n := 3
					if name == "scaled down" {
						n = 1
					}
					d.Spec.Replicas = &n
					d.Status.Replicas = n
					d.Status.UpdatedReplicas = n
					d.Status.ReadyReplicas = n
					d.Status.AvailableReplicas = n
					snap.deployments[dk] = d
					populateReleaseEndpointFixture(t, &snap, r, n)
				case "other app":
					app.ID = "app-b"
				case "other tenant":
					app.TenantID = "tenant-b"
				case "snapshot runtime":
					r.SpecSnapshot.RuntimeID = "runtime-other"
				case "snapshot image":
					r.SpecSnapshot.Image = "registry.example/other:tag"
				case "old generation":
					d.Status.ObservedGeneration = 2
				case "mixed replicas":
					d.Status.Replicas = 3
				case "wrong image":
					d.Spec.Template.Spec.Containers[0].Image = "registry.example/other:tag"
				case "missing deployment":
					delete(snap.deployments, dk)
				case "missing UID":
					d.Metadata.UID = ""
				case "foreign deployment":
					d.Metadata.Labels[runtime.FugueLabelTenantID] = "tenant-other"
				case "foreign template":
					d.Spec.Template.Metadata.Labels[runtime.FugueLabelAppID] = "app-other"
				case "foreign release":
					d.Spec.Template.Metadata.Labels[runtime.FugueLabelAppReleaseID] = "release-other"
				case "missing service":
					delete(snap.serviceDetails, sk)
				case "wrong selector":
					svc.Spec.Selector["unmatched"] = "another-workload"
				case "wrong port":
					r.UpstreamURL = strings.TrimSuffix(r.UpstreamURL, ":8080") + ":9999"
				case "foreign upstream":
					r.UpstreamURL = "http://other.example:8080"
				case "stale endpoint owner":
					snap.releaseEndpointSlices[sk][0].Metadata.OwnerReferences[0].UID = "obsolete-service-uid"
				case "no endpoints":
					snap.releaseEndpointSlices[sk] = nil
				case "missing endpoint API":
					snap.endpointSlicesAvailable = false
				case "no replicas":
					n := 0
					d.Spec.Replicas = &n
					d.Status.Replicas = 0
					d.Status.UpdatedReplicas = 0
					d.Status.ReadyReplicas = 0
					d.Status.AvailableReplicas = 0
				case "retired":
					r.Status = model.AppReleaseStatusRetired
				}
				if name != "missing deployment" {
					snap.deployments[dk] = d
				}
				if name != "missing service" {
					snap.serviceDetails[sk] = svc
				}
				observed := time.Now().UTC()
				fact, proof := (&Server{}).observeReleaseRuntimeReadiness(app, r, !candidate, snap, observed)
				if !fact.ObservedAt.Equal(observed) || fact.ID != r.ID {
					t.Fatal("evidence identity/time changed")
				}
				if name == "ready" || name == "scaled up" || name == "scaled down" {
					if fact.Status != model.EdgeRouteStatusActive || !proof.Ready || app.ObservedStatus != nil {
						t.Fatal("ready workload required serving evidence", fact, proof)
					}
				} else if fact.Status == model.EdgeRouteStatusActive || proof.Ready || proof.Reason == "" {
					t.Fatal("invalid workload declared ready", name, fact, proof)
				}
			})
		}
	}
}

func TestReleaseRuntimeReadinessDistinguishesOwnedPreviousEndpoint(t *testing.T) {
	for _, name := range []string{"owned previous", "pod and RS disagree", "foreign deployment", "additional foreign endpoint", "independent revision"} {
		t.Run(name, func(t *testing.T) {
			independent := name == "independent revision"
			app, r, snap := releaseReadinessFixture(t, false, independent)
			app.Spec.Replicas, r.SpecSnapshot.Replicas = 1, 1
			ns := runtime.NamespaceForTenant(app.TenantID)
			dk, sk := kubeNamespacedKey(ns, r.DeploymentName), kubeNamespacedKey(ns, r.ServiceName)
			d, svc := snap.deployments[dk], snap.serviceDetails[sk]
			d.Spec.Replicas = &app.Spec.Replicas
			d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas, d.Status.UpdatedReplicas = 1, 1, 1, 1
			svc.Spec.ClusterIP = "10.96.0.9"
			snap.deployments[dk], snap.serviceDetails[sk] = d, svc
			populateReleaseEndpointFixture(t, &snap, r, 1)
			for podName, pod := range snap.releasePods {
				pod.Metadata.Annotations.ReleaseKey = "owned-previous-key"
				pod.Spec.Containers = append(pod.Spec.Containers[:0:0], pod.Spec.Containers...)
				pod.Spec.Containers[0].Image = "registry.example/app@sha256:" + strings.Repeat("c", 64)
				snap.releasePods[podName] = pod
			}
			for rsName, rs := range snap.releaseReplicaSets {
				if name != "pod and RS disagree" {
					rs.Spec.Template.Metadata.Annotations.ReleaseKey = "owned-previous-key"
				}
				if name == "foreign deployment" {
					rs.Metadata.OwnerReferences[0].UID = "unrelated deployment"
				}
				snap.releaseReplicaSets[rsName] = rs
			}
			if name == "additional foreign endpoint" {
				slice := &snap.releaseEndpointSlices[sk][0]
				foreign := slice.Endpoints[0]
				foreign.TargetRef.UID = "not the owned endpoint"
				slice.Endpoints = append(slice.Endpoints, foreign)
			}
			fact, proof := (&Server{}).observeReleaseRuntimeReadiness(app, r, true, snap, time.Now().UTC())
			if proof.Ready || fact.Status != model.EdgeRouteStatusUnavailable {
				t.Fatal("previous endpoint incorrectly counted toward new release", proof)
			}
			if got := strings.HasPrefix(fact.StatusReason, platformconfig.ManagedHandoffPreviousCohortPrefix); got != (name == "owned previous") {
				t.Fatalf("wrong continuity eligibility: %s", fact.StatusReason)
			}
		})
	}
}

func TestCaptureReleaseRuntimeReadinessAllowsCanaryBeforeServing(t *testing.T) {
	for _, draining := range []bool{false, true} {
		t.Run(fmt.Sprintf("canonical_draining=%v", draining), func(t *testing.T) {
			testCaptureReleaseRuntimeReadiness(t, draining)
		})
	}
}

func testCaptureReleaseRuntimeReadiness(t *testing.T, draining bool) {
	app, stable, stableSnap := releaseReadinessFixture(t, false, draining)
	_, candidate, candidateSnap := releaseReadinessFixture(t, true)
	deployments := []any{}
	if draining {
		_, _, old := releaseReadinessFixture(t, false)
		for _, deployment := range old.deployments {
			deployment.Spec.Template.Spec.Containers[0].Image = "registry.example/app@sha256:" + strings.Repeat("c", 64)
			deployments = append(deployments, deployment)
		}
	}
	services := []any{}
	slices := []any{}
	pods := []any{}
	replicas := []any{}
	for _, snapshot := range []managedAppKubeSnapshot{stableSnap, candidateSnap} {
		for _, d := range snapshot.deployments {
			deployments = append(deployments, d)
		}
		for _, s := range snapshot.serviceDetails {
			services = append(services, s)
		}
		for _, items := range snapshot.releaseEndpointSlices {
			for _, slice := range items {
				slices = append(slices, slice)
			}
		}
		for _, pod := range snapshot.releasePods {
			pods = append(pods, pod)
		}
		for _, rs := range snapshot.releaseReplicaSets {
			replicas = append(replicas, rs)
		}
	}
	for _, scenario := range []string{"ready", "cluster changed", "snapshot denied", "pods denied", "replicas denied", "import snapshot overtaken"} {
		t.Run(scenario, func(t *testing.T) {
			var state *store.Store
			traffic := model.AppTrafficPolicy{ID: "traffic", AppID: app.ID, TenantID: app.TenantID, Mode: model.AppTrafficModeCanary, StableReleaseID: stable.ID, CandidateReleaseID: candidate.ID, StableWeight: 80, CandidateWeight: 20, StickyCookie: "Fugue-Release-Stickiness"}
			business := store.RouteBusinessSnapshot{Apps: []model.App{app}, Releases: []model.AppRelease{stable, candidate}, TrafficPolicies: []model.AppTrafficPolicy{traffic}}
			observedDeployments := deployments
			if scenario == "import snapshot overtaken" {
				const fixture = "route-snapshot-overtaken"
				state = newStoreTestDatabase(t, fixture)
				db := openStoreTestSQL(t, fixture)
				appAtImport := app
				appAtImport.Status = model.AppStatus{Phase: "deployed", LastOperationID: "image-import"}
				business.Apps = []model.App{appAtImport}
				persistHandoffBusiness(t, db, business)
				var err error
				business, err = state.CaptureRouteBusinessSnapshot(t.Context())
				if err != nil || len(business.Operations) != 0 || business.Apps[0].Status.LastOperationID != "image-import" {
					t.Fatal("expected the import-era business snapshot", err)
				}
				appAtDeploy := appAtImport
				appAtDeploy.Status.LastOperationID = "managed-deploy"
				persistHandoffBusiness(t, db, store.RouteBusinessSnapshot{Apps: []model.App{appAtDeploy}, Releases: business.Releases, TrafficPolicies: business.TrafficPolicies,
					Operations: []store.RouteBusinessOperation{{ID: "managed-deploy", AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, Status: model.OperationStatusRunning}}})
				observedDeployments = append([]any(nil), deployments...)
				for i, value := range observedDeployments {
					d := value.(kubeDeploymentRuntimeEvidence)
					if d.Metadata.Name == stable.DeploymentName {
						d.Metadata.Generation++
						observedDeployments[i] = d
					}
				}
			}
			clusterReads := 0
			kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var data any
				switch r.URL.Path {
				case "/api/v1/namespaces/kube-system":
					clusterReads++
					id := "cluster-a"
					if scenario == "cluster changed" && clusterReads > 1 {
						id = "cluster-b"
					}
					data = map[string]any{"metadata": map[string]string{"uid": id}}
				case "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/" + runtime.ManagedAppPlural:
					managed := runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{})
					managed["metadata"].(map[string]any)["generation"] = int64(1)
					managed["status"] = map[string]any{"phase": runtime.ManagedAppPhaseReady, "desiredReplicas": 2, "readyReplicas": 2, "observedGeneration": 1}
					data = map[string]any{"items": []any{managed}}
				case "/api/v1/namespaces":
					data = map[string]any{"items": []any{map[string]any{"metadata": map[string]string{"name": runtime.NamespaceForTenant(app.TenantID)}}}}
				case "/apis/apps/v1/deployments":
					if scenario == "snapshot denied" {
						http.Error(w, "denied", http.StatusForbidden)
						return
					}
					data = map[string]any{"items": observedDeployments}
				case "/api/v1/services":
					data = map[string]any{"items": services}
				case "/api/v1/pods":
					if scenario == "pods denied" {
						http.Error(w, "denied", http.StatusForbidden)
						return
					}
					data = map[string]any{"items": pods}
				case "/apis/apps/v1/replicasets":
					t.Error("release capture listed unrelated ReplicaSet history")
					http.NotFound(w, r)
					return
				case "/api/v1/endpoints":
					data = map[string]any{"items": []any{}}
				case "/apis/discovery.k8s.io/v1/endpointslices":
					data = map[string]any{"items": slices}
				default:
					for _, item := range replicas {
						rs := item.(kubeReleaseReplicaSetEvidence)
						if r.URL.Path != "/apis/apps/v1/namespaces/"+rs.Metadata.Namespace+"/replicasets/"+rs.Metadata.Name {
							continue
						}
						if scenario == "replicas denied" {
							http.Error(w, "denied", http.StatusForbidden)
							return
						}
						json.NewEncoder(w).Encode(rs)
						return
					}
					http.NotFound(w, r)
					return
				}
				json.NewEncoder(w).Encode(data)
			}))
			defer kube.Close()
			server := &Server{store: state, newManagedAppStatusClient: func() (*managedAppStatusClient, error) {
				return &managedAppStatusClient{client: kube.Client(), baseURL: kube.URL}, nil
			}}
			projection := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Generation: "intent", Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", AppID: app.ID, TenantID: app.TenantID, Enabled: true, UpstreamURL: stable.UpstreamURL}}}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{Releases: []platformconfig.ReleaseObservation{{ID: stable.ID}, {ID: candidate.ID}}}}
			policy, err := platformconfig.ProjectPolicySnapshot(platformconfig.PolicySnapshot{Scope: "global", MinimumHealthyEdges: 1, MaxStaleSeconds: 120}, nil, []model.AppTrafficPolicy{traffic}, "policy")
			if err != nil {
				t.Fatal(err)
			}
			projection.Policy = policy
			before, _ := json.Marshal(projection)
			err = server.captureReleaseRuntimeReadiness(context.Background(), &projection, business)
			if scenario != "ready" {
				after, _ := json.Marshal(projection)
				if err == nil || !reflect.DeepEqual(before, after) {
					t.Fatal("failed observation changed compiler input", err)
				}
				if scenario == "import snapshot overtaken" && !strings.Contains(err.Error(), "deployment operation or stable selection changed during observation") {
					t.Fatal("mixed-era observation was not fenced by its business identity", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range projection.RuntimeSnapshot.Releases {
				if r.Status != model.EdgeRouteStatusActive || r.ObservedAt.IsZero() {
					t.Fatal("independent release not ready", r)
				}
			}
			beforeInput, _ := json.Marshal(projection)
			compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: projection.Intent, Policy: projection.Policy, RuntimeSnapshot: projection.RuntimeSnapshot})
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(compiled.RouteArtifact.Content)
			var payload struct {
				Routes []platformconfig.CompiledRoute `json:"routes"`
			}
			json.Unmarshal(raw, &payload)
			if len(payload.Routes) != 1 || len(payload.Routes[0].Upstreams) != 2 || payload.Routes[0].Upstreams[0].Weight != 80 || payload.Routes[0].Upstreams[1].Weight != 20 {
				t.Fatal("compiler lost canary weights", string(raw))
			}
			afterInput, _ := json.Marshal(projection)
			if !reflect.DeepEqual(beforeInput, afterInput) {
				t.Fatal("compile mutated captured facts")
			}
			// Exercise the full business capture with a healthy stable workload
			// while desired code already points to the independent candidate.
			for _, advanceDesired := range []bool{false, true} {
				desired := app
				desired.Status = model.AppStatus{Phase: "deployed", CurrentReplicas: 2}
				if advanceDesired {
					desired.Spec.Image = candidate.ResolvedImageRef
				}
				fixture := fmt.Sprintf("canary-readiness-%t", advanceDesired)
				state := newStoreTestDatabase(t, fixture)
				if err := state.Init(); err != nil {
					t.Fatal(err)
				}
				persistHandoffBusiness(t, openStoreTestSQL(t, fixture), store.RouteBusinessSnapshot{
					Apps: []model.App{desired}, Releases: []model.AppRelease{stable, candidate},
					TrafficPolicies: []model.AppTrafficPolicy{traffic},
				})
				fullServer := NewServer(state, auth.New(state, ""), nil, ServerConfig{AppBaseDomain: "example.test"})
				fullServer.dnsResolver = fakeServiceResolver{}
				fullServer.newManagedAppStatusClient = server.newManagedAppStatusClient
				observed := fullServer.overlayManagedAppStatuses(context.Background(), []model.App{desired})
				if observed[0].ObservedStatus == nil || observed[0].ObservedStatus.ServingReleaseID != "" {
					t.Fatal("canary must not claim a single serving release")
				}

				dnsPolicy, consumers, nodes := pinnedDNSFixture()
				dnsPolicy.DNSPlacementMode = platformconfig.DNSPlacementConsumerReadiness
				dnsPolicy.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120, OrderedProjection: &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}}, Overrides: []platformconfig.DNSOrderOverride{}}}
				if _, _, err := state.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8"}); err != nil {
					t.Fatal(err)
				}
				if _, err := state.UpdateDNSHeartbeat(nodes[0]); err != nil {
					t.Fatal(err)
				}
				fullServer.clusterNodeInventoryCache = newClusterInventory(time.Hour, nil)
				fullServer.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{
					{node: model.ClusterNode{Name: "edge-a"}, labels: map[string]string{runtime.EdgeRoleLabelKey: runtime.NodeRoleLabelValue}},
					{node: model.ClusterNode{Name: "dns-a"}, labels: map[string]string{runtime.DNSRoleLabelKey: runtime.NodeRoleLabelValue}},
				})
				static := platformproducer.StaticIntentInput{Consumers: consumers, ApplicationDomains: &platformconfig.ApplicationDomainsIntent{AppBaseDomain: "example.test", DefaultDNSTTL: 60, ReservedHostnames: []string{}}}
				draft, err := fullServer.capturePlatformIntentWithInputs(context.Background(), platformProducerPrincipal(), static, &dnsPolicy, nil)
				if err != nil {
					t.Fatal("full capture", err)
				}
				if len(draft.RuntimeSnapshot.DNSSelections) == 0 {
					t.Fatal("ready release routes lost owned dynamic DNS queries")
				}
				if len(draft.Intent.Routes) != 1 {
					t.Fatalf("expected one route, got %d", len(draft.Intent.Routes))
				}
				result, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: draft.Intent, Policy: draft.Policy, RuntimeSnapshot: draft.RuntimeSnapshot})
				if err != nil {
					t.Fatal("captured canary", advanceDesired, err)
				}
				raw, _ = json.Marshal(result.RouteArtifact.Content)
				var routes struct {
					Routes []platformconfig.CompiledRoute `json:"routes"`
				}
				json.Unmarshal(raw, &routes)
				if len(routes.Routes[0].Upstreams) != 2 || !routes.Routes[0].Enabled || (routes.Routes[0].Status != "" && routes.Routes[0].Status != model.EdgeRouteStatusActive) {
					t.Fatal("app-level observation blocked independently ready releases", advanceDesired, string(raw))
				}
			}
			proof, ok := projection.RuntimeSnapshot.Facts["release_readiness"].(map[string]any)
			if !ok || proof["cluster_id"] != "cluster-a" {
				t.Fatal("source proof absent")
			}
		})
	}
}
