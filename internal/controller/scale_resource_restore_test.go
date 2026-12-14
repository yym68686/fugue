package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/releaseproof"
	"fugue/internal/runtime"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
)

func TestScaleRestoresVerifiedResourcesBeforeCompletion(t *testing.T) {
	for _, scenario := range []string{
		"start", "infeasible", "public", "endpoint-missing", "add-replica", "lost-response", "allocation-pending", "wrong-owner", "disabled",
		"stale-attempt", "no-headroom", "pending", "changed-uid", "queued-deploy", "drift", "already-restored",
	} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			db := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, db, "Scale tenant")
			project := mustCreateProject(t, db, tenant.ID, "services", "")
			public := scenario == "public" || scenario == "endpoint-missing"
			var ports []int
			if public {
				ports = []int{8080}
			}
			app := testkit.Must(db.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{
				RuntimeID: "runtime_managed_shared", Image: "registry.example/service:stable", Replicas: 1, Ports: ports,
				Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128, MemoryLimitMebibytes: 256},
			}))(t)
			mustNoErr(t, db.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", nil, nil, nil))
			app = testkit.Must(db.GetApp(app.ID))(t)
			resize := func(kind string, resources model.ResourceSpec) {
				desired := app.Spec
				desired.Resources = &resources
				op := testkit.Must(db.CreateAppRequestResizeOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: kind, DesiredSpec: &desired}, app.Spec))(t)
				testkit.Must(storetest.Complete(db, op.ID, "", "verified"))(t)
				app = testkit.Must(db.GetApp(app.ID))(t)
			}
			target := *app.Spec.Resources
			target.CPUMilliCores = 125
			resize(model.OperationTypeAppCPUResize, target)
			if scenario == "add-replica" || scenario == "no-headroom" {
				target.MemoryMebibytes = 96
				resize(model.OperationTypeAppMemoryResize, target)
				limitOp := testkit.Must(db.EnqueueOOMAppMemoryLimitResize(app, model.AppMemoryLimitOOMActor(app.ID, "prior", time.Now().UTC())))(t)
				testkit.Must(storetest.Complete(db, limitOp.ID, "", "verified"))(t)
				app = testkit.Must(db.GetApp(app.ID))(t)
			}
			scale := func(n int) model.Operation {
				return testkit.Must(db.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &n}))(t)
			}
			if scenario != "add-replica" {
				testkit.Must(storetest.Complete(db, scale(0).ID, "", "stopped"))(t)
				app = testkit.Must(db.GetApp(app.ID))(t)
			}
			count := app.Spec.Replicas + 1
			op, claimed := testkit.Must2(queuetest.Start(db.OperationQueue(), scale(count)))(t)
			testkit.Require(t, claimed, "scale was not claimed")
			svc := &Service{Store: db, Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0)}
			plan := testkit.Must(svc.prepareManagedWorkload(ctx, op, app, nil))(t)
			var queued model.Operation
			if scenario == "queued-deploy" {
				queued = testkit.Must(db.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: cloneControllerAppSpec(&plan.desired.Spec)}))(t)
			}
			desired := svc.Renderer.PrepareApp(plan.desired)
			dep, ok := svc.expectedManagedAppDeployment(desired, plan.scheduling)
			testkit.Require(t, ok, "missing scale deployment")
			managedAppLiveGuardMarkReady(&dep, count)
			dep.Metadata.UID = "deployment-one"
			managed := testkit.Must(runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(desired, plan.scheduling)))(t)
			managed.Metadata.Generation = 1
			ns := runtime.NamespaceForTenant(app.TenantID)
			path := managedAppAPIPath(ns, runtime.ManagedAppResourceName(app))
			testkit.Require(t, dep.Spec.Template.Spec.Containers[0].Resources.Requests["cpu"] == "100m", "scale changed the release template")
			pod := appResizeTestPod(t)
			pod.Metadata.Labels = dep.Spec.Template.Metadata.Labels
			owner := true
			pod.Metadata.OwnerReferences = []kubeResizeOwnerReference{{Controller: &owner, Kind: "ReplicaSet", Name: "rs", UID: "rs-uid"}}
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://new"
			var traffic map[string]any
			if public {
				_, traffic = trafficReadinessFixtureWithScheduling(t, desired, plan.scheduling)
				dp := deploymentAPIPath(ns, dep.Metadata.Name)
				proof := traffic[dp].(releaseproof.Deployment)
				dep.Metadata.UID, dep.Metadata.ResourceVersion = proof.Metadata.UID, proof.Metadata.ResourceVersion
				var object map[string]any
				mustNoErr(t, json.Unmarshal(testkit.Must(json.Marshal(dep))(t), &object))
				object["metadata"].(map[string]any)["labels"] = proof.Metadata.Labels
				traffic[dp] = object
				endpoint := traffic["/api/v1/namespaces/"+ns+"/pods/sample-pod"].(releaseproof.Pod)
				pod.Metadata.Name, pod.Metadata.UID, pod.Metadata.Namespace = endpoint.Metadata.Name, endpoint.Metadata.UID, ns
				pod.Metadata.OwnerReferences[0].Name = endpoint.Metadata.OwnerReferences[0].Name
				pod.Metadata.OwnerReferences[0].APIVersion = "apps/v1"
				delete(traffic, "/api/v1/namespaces/"+ns+"/pods/"+pod.Metadata.Name)
			}
			serialize := func(p kubeResizePod) map[string]any {
				spec := readyTemplatePod(p.Metadata.Name, dep, kubeResourceRequirements{}).Spec
				spec.Containers[0].Resources = p.Spec.Containers[0].Resources
				spec.NodeName = p.Spec.NodeName
				var meta map[string]any
				mustNoErr(t, json.Unmarshal(testkit.Must(json.Marshal(p.Metadata))(t), &meta))
				meta["annotations"] = dep.Spec.Template.Metadata.Annotations
				var status map[string]any
				mustNoErr(t, json.Unmarshal(testkit.Must(json.Marshal(p.Status))(t), &status))
				status["podIP"] = "192.0.2.10"
				return map[string]any{"metadata": meta, "spec": spec, "status": status}
			}
			existing := appResizeTestPod(t)
			existing.Metadata = pod.Metadata
			existing.Metadata.Name, existing.Metadata.UID = "existing", "running"
			existing.Status.ContainerStatuses[0].ContainerID = "containerd://existing"
			original := existing.Spec.Containers[0].Resources
			original.Requests["cpu"], original.Requests["memory"], original.Limits["memory"] = "125m", "96Mi", "384Mi"
			existing.Status.ContainerStatuses[0].Resources = &original
			existing.Status.ContainerStatuses[0].AllocatedResources = original.Requests
			if scenario == "pending" {
				pod.Status.Phase = "Pending"
				pod.Spec.NodeName = ""
				pod.Status.Conditions = nil
				pod.Status.ContainerStatuses = nil
				dep.Status.ReadyReplicas = 0
				dep.Status.AvailableReplicas = 0
			}
			if scenario == "drift" {
				pod.Spec.Containers[0].Resources.Requests["cpu"] = "90m"
			}
			if scenario == "already-restored" {
				resources := pod.Spec.Containers[0].Resources
				resources.Requests["cpu"] = "125m"
				pod.Status.ContainerStatuses[0].Resources = &resources
				pod.Status.ContainerStatuses[0].AllocatedResources = resources.Requests
			}
			patches, endpointReads := 0, 0
			respond := func(value any) (*http.Response, error) {
				return okJSONResponse(string(testkit.Must(json.Marshal(value))(t))), nil
			}
			transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				url := r.URL.Path
				switch {
				case r.URL.Query().Get("watch") != "":
					return nil, fmt.Errorf("watch unavailable")
				case r.Method == "PATCH" && url == path+"/status":
					var update struct{ Status runtime.ManagedAppStatus }
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&update))
					managed.Status = update.Status
					return respond(managed)
				case r.Method == "PATCH" && strings.HasSuffix(url, "/pods/"+pod.Metadata.Name+"/resize"):
					patches++
					actual := testkit.Must(db.GetApp(app.ID))(t)
					testkit.Equal(t, actual.Spec.Replicas, app.Spec.Replicas)
					var patch kubeResizePodPatch
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&patch))
					testkit.Equal(t, patch.Metadata.ResourceVersion, pod.Metadata.ResourceVersion)
					next := patch.Spec.Containers[0]
					testkit.Equal(t, next.Name, app.Name)
					if scenario == "add-replica" {
						testkit.Equal(t, next.Resources.Limits["memory"], "384Mi")
						switch patches {
						case 1:
							testkit.Equal(t, next.Resources.Requests["memory"], "128Mi")
						case 2:
							testkit.Equal(t, next.Resources.Requests["memory"], "96Mi")
							testkit.Equal(t, next.Resources.Requests["cpu"], "100m")
						case 3:
							testkit.Equal(t, next.Resources.Requests["cpu"], "125m")
						}
					}
					testkit.Equal(t, next.Resources.Requests["ephemeral-storage"], "1Gi")
					if scenario == "pending" {
						pod.Status = appResizeTestPod(t).Status
						pod.Spec.NodeName = "worker-a"
						managedAppLiveGuardMarkReady(&dep, count)
					}
					pod.Spec.Containers[0].Resources = next.Resources
					pod.Metadata.ResourceVersion += "1"
					pod.Metadata.Generation++
					if scenario != "allocation-pending" {
						pod.Status.ObservedGeneration = pod.Metadata.Generation
						pod.Status.ContainerStatuses[0].Resources = &next.Resources
						pod.Status.ContainerStatuses[0].AllocatedResources = next.Resources.Requests
					}
					if scenario == "infeasible" {
						pod.Status.Conditions = append(pod.Status.Conditions, kubePodCondition{Type: "PodResizePending", Status: "True", Reason: "Infeasible"})
					}
					if scenario == "lost-response" && patches == 1 {
						return nil, io.ErrUnexpectedEOF
					}
					return respond(serialize(pod))
				case r.Method == "POST" && url == kubeSelfSubjectAccessReviewPath:
					var review map[string]any
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&review))
					review["status"] = map[string]bool{"allowed": true}
					return respond(review)
				case r.Method != "GET":
					t.Fatalf("unexpected mutation %s %s", r.Method, url)
				case traffic[url] != nil:
					if strings.HasSuffix(url, "/endpointslices") {
						endpointReads++
						testkit.Equal(t, patches, 1)
						if scenario == "endpoint-missing" {
							return okJSONResponse(`{"items":[]}`), nil
						}
					}
					return respond(traffic[url])
				case url == path:
					return respond(managed)
				case url == deploymentAPIPath(ns, dep.Metadata.Name):
					return respond(dep)
				case url == "/api/v1":
					return okJSONResponse(`{"groupVersion":"v1","resources":[{"name":"pods/resize","kind":"Pod","namespaced":true,"verbs":["patch"]}]}`), nil
				case strings.Contains(url, "/services/"):
					return respond(map[string]any{"spec": map[string]any{"selector": pod.Metadata.Labels}})
				case strings.HasSuffix(url, "/replicasets/rs"):
					uid := dep.Metadata.UID
					if scenario == "wrong-owner" {
						uid = "other"
					}
					return respond(map[string]any{"metadata": map[string]any{"uid": "rs-uid", "ownerReferences": []kubeResizeOwnerReference{{Name: dep.Metadata.Name, UID: uid, Kind: "Deployment", Controller: &owner}}}})
				case url == "/api/v1/nodes/worker-a":
					return okJSONResponse(`{"status":{"allocatable":{"memory":"8Gi"},"conditions":[{"type":"Ready","status":"True"},{"type":"MemoryPressure","status":"False"}]}}`), nil
				case strings.HasSuffix(url, "/proxy/stats/summary"):
					available := 2 * 1024 * mebibyte
					if scenario == "no-headroom" {
						available = 16 * mebibyte
					}
					return respond(map[string]any{"node": map[string]any{"memory": map[string]any{"time": time.Now(), "availableBytes": available}}})
				case url == "/api/v1/pods" || url == "/api/v1/nodes" || strings.HasSuffix(url, "/events"):
					return okJSONResponse(`{"items":[]}`), nil
				case strings.HasSuffix(url, "/pods"):
					items := []any{serialize(pod)}
					if count == 2 {
						items = append(items, serialize(existing))
					}
					return respond(map[string]any{"items": items})
				case strings.HasSuffix(url, "/pods/"+pod.Metadata.Name):
					if scenario == "changed-uid" {
						pod.Metadata.UID = "replacement"
					}
					return respond(serialize(pod))
				case count == 2 && strings.HasSuffix(url, "/pods/existing"):
					return respond(serialize(existing))
				}
				t.Fatalf("unexpected request %s", url)
				return nil, nil
			})
			client := &kubeClient{baseURL: "http://kube.test", client: &http.Client{Transport: transport}, namespace: ns}
			svc.newKubeClient = func(string) (*kubeClient, error) { return client, nil }
			svc.Config = config.ControllerConfig{KubectlApply: true, AppCPURequestResizeEnabled: scenario != "disabled", AppMemoryRequestResizeEnabled: true, ManagedAppRolloutTimeout: 5 * time.Second}
			switch scenario {
			case "allocation-pending", "endpoint-missing", "drift":
				svc.Config.ManagedAppRolloutTimeout = 500 * time.Millisecond
			}
			mustNoErr(t, svc.reconcileManagedAppObject(ctx, client, managed))
			if scenario == "stale-attempt" {
				stale := op.StartedAt.Add(-time.Minute)
				op.StartedAt = &stale
			}
			result := svc.waitForManagedAppRolloutResultWithScheduling(ctx, desired, op, plan.scheduling)
			if public {
				testkit.Require(t, endpointReads > 0, "missing public endpoint proof", result.Error())
			}
			switch scenario {
			case "infeasible", "endpoint-missing", "wrong-owner", "disabled", "allocation-pending", "no-headroom", "stale-attempt", "changed-uid", "drift":
				if scenario == "stale-attempt" {
					testkit.Require(t, errors.Is(result.Error(), errOperationNoLongerActive), "stale execution not fenced", result.Error())
				}
				testkit.WantErr(t, result.Error(), "unsafe operation passed readiness")
				if scenario == "infeasible" {
					testkit.Require(t, strings.Contains(result.Error().Error(), "Infeasible"), "expected terminal allocation failure", result.Error())
				}
				if scenario == "allocation-pending" || scenario == "endpoint-missing" || scenario == "infeasible" {
					testkit.Equal(t, patches, 1)
				} else {
					testkit.Equal(t, patches, 0)
				}
				testkit.Equal(t, testkit.Must(db.GetApp(app.ID))(t).Spec.Replicas, app.Spec.Replicas)
				return
			}
			mustNoErr(t, result.Error())
			want := 1
			if scenario == "already-restored" {
				want = 0
			}
			if count == 2 {
				want = 3
			}
			testkit.Equal(t, patches, want)
			mustNoErr(t, svc.finishManagedWorkload(ctx, op, plan, nil, runtime.Bundle{TenantNamespace: ns}))
			current := testkit.Must(db.GetApp(app.ID))(t)
			testkit.Equal(t, current.Spec.Replicas, count)
			testkit.Equal(t, *current.Spec.CPURequestTemplateMilliCores, int64(100))
			testkit.Equal(t, current.Spec.Resources.CPUMilliCores, int64(125))
			testkit.Equal(t, testkit.Must(db.GetOperation(op.ID))(t).Status, model.OperationStatusCompleted)
			if scenario == "queued-deploy" {
				_, claimed := testkit.Must2(queuetest.Start(db.OperationQueue(), queued))(t)
				testkit.Require(t, claimed, "deployment remained blocked after scale")
			} else {
				testkit.Require(t, !testkit.Must(svc.appHasActiveOperation(current))(t), "scale left a blocked resize")
			}
		})
	}
}
