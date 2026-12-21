package controller

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func exclusiveWriterApp() model.App {
	return managedAppLiveGuardTestApp(&model.AppPersistentStorageSpec{
		Mode:             model.AppPersistentStorageModeDedicatedPVC,
		WriterPolicy:     model.AppStorageWriterPolicyExclusive,
		StorageClassName: model.AppStorageClassFugueLonghornRWO,
		StorageSize:      "1Gi",
		Mounts:           []model.AppPersistentStorageMount{{Path: "/state"}},
	})
}

func TestExclusiveWriterDeploymentWaitsForPreviousWriter(t *testing.T) {
	app := exclusiveWriterApp()
	svc := &Service{Renderer: runtime.Renderer{}}
	objects := svc.Renderer.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
	live, found := svc.expectedManagedAppDeployment(app, runtime.SchedulingConstraints{})
	testkit.Require(t, found, "missing rendered deployment")
	live.Metadata.UID = "uid-previous"
	live.Metadata.Generation = 1
	live.Metadata.ResourceVersion = "17"
	live.Status.ObservedGeneration = 1
	live.Status.Replicas = 1
	live.Status.ReadyReplicas = 1
	live.Status.AvailableReplicas = 1
	var oldPod kubePod
	oldPod.Status.Phase = "Running"
	pods := []kubePod{oldPod}
	patches := 0
	namespace := runtime.NamespaceForTenant(app.TenantID)
	deploymentPath := deploymentAPIPath(namespace, runtime.RuntimeAppResourceName(app))
	client := &kubeClient{
		baseURL: "http://kube.test",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch {
			case req.Method == http.MethodPatch && req.URL.Path == deploymentPath:
				var patch map[string]any
				mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
				meta := objectMapField(patch, "metadata")
				if req.Header.Get("Content-Type") != "application/merge-patch+json" || meta["uid"] != live.Metadata.UID || meta["resourceVersion"] != live.Metadata.ResourceVersion {
					t.Fatalf("expected a conditional merge patch on the observed Deployment: %+v", patch)
				}
				switch deploymentStrategyTypeFromObject(patch) {
				case "RollingUpdate":
					stop := map[string]any{"replicas": 0, "strategy": map[string]any{
						"type": "RollingUpdate", "rollingUpdate": map[string]int{"maxSurge": 0, "maxUnavailable": 1},
					}}
					if !normalizedKubeValueEqual(patch["spec"], stop) {
						t.Fatalf("expected a strategy that drains all ReplicaSets: %+v", patch)
					}
					live.Spec.Replicas = new(int)
				case "Recreate":
					// An omitted key does not delete a foreign manager's values.
					restore := map[string]any{"strategy": map[string]any{"type": "Recreate", "rollingUpdate": nil}}
					if *live.Spec.Replicas != 0 || len(pods) != 0 || !normalizedKubeValueEqual(patch["spec"], restore) {
						t.Fatalf("must explicitly clear rollingUpdate at zero without changing replicas or template: %+v", patch)
					}
				default:
					t.Fatalf("unexpected strategy: %+v", patch)
				}
				live.Spec.Strategy.Type = deploymentStrategyTypeFromObject(patch)
				live.Metadata.ResourceVersion = strconv.Itoa(18 + patches)
				live.Metadata.Generation++
				patches++
				return okJSONResponse("{}"), nil
			case req.Method == http.MethodGet && req.URL.Path == deploymentPath:
				body, err := json.Marshal(struct {
					kubeDeployment
					APIVersion string `json:"apiVersion"`
					Kind       string `json:"kind"`
				}{live, "apps/v1", "Deployment"})
				mustNoErr(t, err)
				return okJSONResponse(string(body)), nil
			case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
				want := runtime.FugueLabelAppID + "=" + app.ID + "," + runtime.FugueLabelTenantID + "=" + app.TenantID + ",!" + runtime.FugueLabelBackingServiceID
				if got := req.URL.Query().Get("labelSelector"); got != want {
					t.Fatalf("expected all app revisions and no backing services, selector %q", got)
				}
				body, err := json.Marshal(kubePodList{Items: pods})
				mustNoErr(t, err)
				return okJSONResponse(string(body)), nil
			default:
				t.Fatalf("unexpected Kubernetes request %s %s", req.Method, req.URL)
				return nil, nil
			}
		})},
	}
	check := func(wantPending bool) {
		t.Helper()
		err := svc.prepareExclusiveWriterDeployment(t.Context(), client, namespace, app, objects)
		if wantPending {
			testkit.ErrIs(t, err, errExclusiveWriterStopping, "prior writer has not drained")
			return
		}
		mustNoErr(t, err)
	}
	check(false) // An unchanged serving template does not restart.
	live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "failed-revision"
	check(true) // A rollback scales its predecessor down.
	check(true) // The controller has yet to observe zero.
	testkit.Requiref(t, patches == 1, "conditionally stopped Deployment %d times, want 1", patches)
	// Recover a previous attempt that already requested zero using Recreate.
	live.Spec.Strategy.Type = "Recreate"
	live.Status.Replicas = 2
	live.Status.ObservedGeneration = live.Metadata.Generation
	check(true)
	testkit.Requiref(t, patches == 2, "expected one repair of the stuck scale-to-zero, got %d total patches", patches)
	live.Status.ObservedGeneration = live.Metadata.Generation
	live.Status.Replicas, live.Status.ReadyReplicas, live.Status.AvailableReplicas = 0, 0, 0
	pods[0].Metadata.DeletionTimestamp = "2026-01-01T00:00:00Z"
	check(true) // Zero reported replicas can still have a terminating writer.
	pods = []kubePod{}
	check(true) // Restore Recreate before allowing the new template.
	if patches != 3 || live.Spec.Strategy.Type != "Recreate" {
		t.Fatalf("expected two stops and a single Recreate transition, got %d patches, strategy %s", patches, live.Spec.Strategy.Type)
	}
	check(true) // No further write while the strategy change is unobserved.
	live.Status.ObservedGeneration = live.Metadata.Generation
	check(false)
	if patches != 3 {
		t.Fatalf("repeated a completed transition, got %d patches", patches)
	}
	m := objectMapField(firstManagedAppDeploymentObject(objects, runtime.RuntimeAppResourceName(app)), "metadata")
	if m["uid"] != live.Metadata.UID || m["resourceVersion"] != live.Metadata.ResourceVersion {
		t.Fatal("the new writer must be pinned to the observed zero-replica predecessor")
	}
}

func TestExclusiveWriterRequiresAuthoritativeDrain(t *testing.T) {
	for _, tc := range []string{"no UID", "no version", "wrong tenant", "other fence", "replaced owner", "deleting", "missing replicas", "partial list", "missing list", "unexpected namespace", "two writers"} {
		t.Run(tc, func(t *testing.T) {
			app := exclusiveWriterApp()
			svc := &Service{Renderer: runtime.Renderer{}}
			ns, name := runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppResourceName(app)
			objects := svc.Renderer.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
			desired := firstManagedAppDeploymentObject(objects, name)
			live := normalizeKubeMap(desired)
			meta := objectMapField(live, "metadata")
			meta["uid"], meta["resourceVersion"], meta["generation"] = "original", "7", 3
			objectMapField(live, "spec")["replicas"] = 0
			live["status"] = map[string]any{"observedGeneration": 3}
			switch tc {
			case "no UID":
				delete(meta, "uid")
			case "no version":
				delete(meta, "resourceVersion")
			case "wrong tenant":
				objectMapField(meta, "labels")[runtime.FugueLabelTenantID] = "other"
			case "other fence":
				objectMapField(meta, "labels")[runtime.FugueLabelFenceEpoch] = "new-epoch"
			case "replaced owner":
				meta["ownerReferences"] = []any{map[string]any{"uid": "other"}}
			case "deleting":
				meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
			case "missing replicas":
				delete(objectMapField(live, "spec"), "replicas")
			case "unexpected namespace":
				objectMapField(desired, "metadata")["namespace"] = "another"
			case "two writers":
				objectMapField(desired, "spec")["replicas"] = 2
			}
			client := &kubeClient{baseURL: "http://kube.test", namespace: ns, client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodGet && r.URL.Path == deploymentAPIPath(ns, name) {
					body, err := json.Marshal(live)
					mustNoErr(t, err)
					return okJSONResponse(string(body)), nil
				}
				if r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+ns+"/pods" {
					switch tc {
					case "partial list":
						return okJSONResponse(`{"metadata":{"continue":"next"},"items":[]}`), nil
					case "missing list":
						return okJSONResponse("{}"), nil
					}
				}
				t.Fatalf("unexpected %s %s with uncertain writer state", r.Method, r.URL.Path)
				return nil, nil
			})}}
			if err := svc.prepareExclusiveWriterDeployment(t.Context(), client, ns, app, objects); err == nil || errors.Is(err, errExclusiveWriterStopping) {
				t.Fatalf("missing identity or inventory must fail closed, got %v", err)
			}
		})
	}
}

func TestExclusiveWriterPreservesOperatorIntent(t *testing.T) {
	app := exclusiveWriterApp()
	svc := &Service{Renderer: runtime.Renderer{}}
	ns := runtime.NamespaceForTenant(app.TenantID)
	app.Spec.Replicas = 0
	mustNoErr(t, svc.prepareExclusiveWriterDeployment(t.Context(), nil, ns, app, nil))
	app.Spec.Replicas = 1
	app.Spec.PersistentStorage.WriterPolicy = model.AppStorageWriterPolicyAllowOverlap
	mustNoErr(t, svc.prepareExclusiveWriterDeployment(t.Context(), nil, ns, app, nil))
}

func TestExclusiveWriterConditionalApplyAndReplace(t *testing.T) {
	for _, tc := range []string{"status only", "new revision", "remove stale fields", "stopped", "different UID", "new owner", "rejected apply", "invalid receipt"} {
		t.Run(tc, func(t *testing.T) {
			app := exclusiveWriterApp()
			ns, name := runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppResourceName(app)
			objs := (runtime.Renderer{}).BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
			desired := firstManagedAppDeploymentObject(objs, name)
			meta := objectMapField(desired, "metadata")
			meta["uid"], meta["resourceVersion"] = "previous", "17"
			live := normalizeKubeMap(desired)
			liveMeta := objectMapField(live, "metadata")
			liveMeta["resourceVersion"], liveMeta["generation"] = "18", 4
			requests := 0
			client := &kubeClient{namespace: ns, baseURL: "http://kube.test", client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				requests++
				if r.URL.Path != deploymentAPIPath(ns, name) {
					t.Fatalf("unexpected path %s", r.URL.Path)
				}
				switch {
				case requests == 1 && r.Method == http.MethodPatch && r.Header.Get("Content-Type") == "application/apply-patch+yaml":
					var req map[string]any
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&req))
					if m := objectMapField(req, "metadata"); m["uid"] != "previous" || m["resourceVersion"] != "17" {
						t.Fatalf("unconditional start: %v", m)
					}
					if tc == "rejected apply" {
						return invalidDeployment(name, "spec.selector", "FieldValueInvalid"), nil
					}
					if tc == "invalid receipt" {
						return okJSONResponse(`{"metadata":{"uid":"foreign","resourceVersion":"18","generation":4}}`), nil
					}
				case requests == 2 && r.Method == http.MethodGet:
					liveMeta["resourceVersion"] = "19"
					switch tc {
					case "new revision":
						liveMeta["generation"] = 5
						liveMeta["annotations"] = map[string]any{"deployment.kubernetes.io/revision": "2"}
						for _, toleration := range mapSlice(nestedObjectValue(live, "spec", "template", "spec", "tolerations")) {
							delete(toleration, "value")
						}
					case "stopped":
						liveMeta["generation"] = 5
						objectMapField(live, "spec")["replicas"] = 0
					case "different UID":
						liveMeta["uid"] = "different"
					case "new owner":
						objectMapField(liveMeta, "labels")[runtime.FugueLabelTenantID] = "another"
					case "remove stale fields":
						objectMapField(live, "spec")["minReadySeconds"] = 33
					}
				case requests == 3 && tc == "remove stale fields" && r.Method == http.MethodPatch && r.Header.Get("Content-Type") == "application/json-patch+json":
					var ops []map[string]any
					mustNoErr(t, json.NewDecoder(r.Body).Decode(&ops))
					want := []map[string]any{
						{"op": "test", "path": "/metadata/uid", "value": "previous"},
						{"op": "test", "path": "/metadata/resourceVersion", "value": "19"},
						{"op": "replace", "path": "/spec", "value": desired["spec"]},
					}
					if !normalizedKubeValueEqual(ops, want) {
						t.Fatal("full-spec repair lacks observed identity or version")
					}
				default:
					t.Fatalf("unexpected request %d %s %s", requests, r.Method, r.URL.Path)
				}
				body, err := json.Marshal(live)
				mustNoErr(t, err)
				return okJSONResponse(string(body)), nil
			})}}
			ctx := withManagedAppWriteObservation(t.Context(), &client.writeStats)
			err := client.applyObject(ctx, desired, nil)
			if tc == "rejected apply" || tc == "invalid receipt" {
				if err == nil || requests != 1 {
					t.Fatalf("wanted a single failed start without repair, got %d requests, %v", requests, err)
				}
				return
			}
			mustNoErr(t, err)
			err = client.replaceObjectSpec(ctx, desired)
			switch tc {
			case "status only", "new revision":
				mustNoErr(t, err)
				testkit.Require(t, requests == 2, "must not rewrite an unchanged spec")
			case "remove stale fields":
				mustNoErr(t, err)
				testkit.Require(t, requests == 3, "missing conditional spec repair")
			default:
				testkit.ErrIs(t, err, errKubeConflict, "superseded deployment")
			}
		})
	}
}
