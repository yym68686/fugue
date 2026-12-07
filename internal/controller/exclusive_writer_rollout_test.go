package controller

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestExclusiveWriterDeploymentWaitsForPreviousWriter(t *testing.T) {
	app := managedAppLiveGuardTestApp(&model.AppPersistentStorageSpec{
		Mode: model.AppPersistentStorageModeDedicatedPVC, WriterPolicy: model.AppStorageWriterPolicyExclusive,
		StorageClassName: model.AppStorageClassFugueLonghornRWO,
		StorageSize:      "1Gi", Mounts: []model.AppPersistentStorageMount{{Path: "/state"}},
	})
	svc := &Service{Renderer: runtime.Renderer{}}
	objects := svc.Renderer.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
	live, found := svc.expectedManagedAppDeployment(app, runtime.SchedulingConstraints{})
	if !found {
		t.Fatal("missing rendered deployment")
	}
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
				var patch struct {
					Metadata struct{ ResourceVersion string }
					Spec     struct{ Replicas *int }
				}
				if err := json.NewDecoder(req.Body).Decode(&patch); err != nil {
					t.Fatal(err)
				}
				if patch.Metadata.ResourceVersion != "17" || patch.Spec.Replicas == nil || *patch.Spec.Replicas != 0 {
					t.Fatalf("expected a conditional scale-to-zero patch: %+v", patch)
				}
				live.Spec.Replicas = patch.Spec.Replicas
				live.Metadata.Generation++
				patches++
				return okJSONResponse("{}"), nil
			case req.Method == http.MethodGet && req.URL.Path == deploymentPath:
				body, err := json.Marshal(live)
				if err != nil {
					t.Fatal(err)
				}
				return okJSONResponse(string(body)), nil
			case req.Method == http.MethodGet && req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
				body, err := json.Marshal(kubePodList{Items: pods})
				if err != nil {
					t.Fatal(err)
				}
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
		if (wantPending && !errors.Is(err, errExclusiveWriterStopping)) || (!wantPending && err != nil) {
			t.Fatalf("handoff pending=%v, got %v", wantPending, err)
		}
	}
	check(false) // An unchanged serving template does not restart.
	live.Spec.Template.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "failed-revision"
	check(true) // A rollback scales its predecessor down.
	check(true) // The controller has yet to observe zero.
	live.Status.ObservedGeneration = live.Metadata.Generation
	live.Status.Replicas, live.Status.ReadyReplicas, live.Status.AvailableReplicas = 0, 0, 0
	pods[0].Metadata.DeletionTimestamp = "2026-01-01T00:00:00Z"
	check(true) // Zero reported replicas can still have a terminating writer.
	pods = nil
	check(false)
	if patches != 1 {
		t.Fatalf("conditionally stopped Deployment %d times, want 1", patches)
	}
}
