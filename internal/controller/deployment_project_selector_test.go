package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

func TestApplyObjectPreservesMovedProjectDeploymentSelectorUnderZeroDowntime(t *testing.T) {
	t.Parallel()

	liveDeployment := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "app-demo",
			"namespace": "fg-tenant-demo",
		},
		"spec": map[string]any{
			"selector": map[string]any{
				"matchLabels": map[string]string{
					runtime.FugueLabelManagedBy:  runtime.FugueLabelManagedByValue,
					runtime.FugueLabelName:       "demo",
					runtime.FugueLabelTenantID:   "tenant-demo",
					runtime.FugueLabelProjectID:  "project-old",
					runtime.FugueLabelAppID:      "app-demo",
					runtime.FugueLabelOwnerAppID: "app-demo",
				},
			},
		},
	}

	var requests []string
	var patchedObjects []map[string]any
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch {
		case req.Method == http.MethodPatch && len(patchedObjects) == 0:
			var body map[string]any
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Fatalf("decode first patch: %v", err)
			}
			patchedObjects = append(patchedObjects, body)
			return &http.Response{
				StatusCode: http.StatusUnprocessableEntity,
				Body:       io.NopCloser(strings.NewReader(`{"message":"Deployment.apps \"app-demo\" is invalid: spec.selector: field is immutable"}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet:
			raw, _ := json.Marshal(liveDeployment)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(string(raw))),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch && len(patchedObjects) == 1:
			var body map[string]any
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Fatalf("decode retry patch: %v", err)
			}
			patchedObjects = append(patchedObjects, body)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Deployment"}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "fg-tenant-demo",
	}
	desired := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "app-demo",
			"namespace": "fg-tenant-demo",
			"labels": map[string]string{
				runtime.FugueLabelManagedBy:  runtime.FugueLabelManagedByValue,
				runtime.FugueLabelName:       "demo",
				runtime.FugueLabelTenantID:   "tenant-demo",
				runtime.FugueLabelProjectID:  "project-new",
				runtime.FugueLabelAppID:      "app-demo",
				runtime.FugueLabelOwnerAppID: "app-demo",
			},
			"annotations": map[string]string{
				runtime.FugueAnnotationZeroDowntimeRequired: "true",
			},
		},
		"spec": map[string]any{
			"selector": map[string]any{
				"matchLabels": map[string]string{
					runtime.FugueLabelManagedBy:  runtime.FugueLabelManagedByValue,
					runtime.FugueLabelName:       "demo",
					runtime.FugueLabelTenantID:   "tenant-demo",
					runtime.FugueLabelProjectID:  "project-new",
					runtime.FugueLabelAppID:      "app-demo",
					runtime.FugueLabelOwnerAppID: "app-demo",
				},
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]string{
						runtime.FugueLabelManagedBy:   runtime.FugueLabelManagedByValue,
						runtime.FugueLabelName:        "demo",
						runtime.FugueLabelTenantID:    "tenant-demo",
						runtime.FugueLabelProjectID:   "project-new",
						runtime.FugueLabelAppID:       "app-demo",
						runtime.FugueLabelOwnerAppID:  "app-demo",
						runtime.FugueLabelAppWorkload: "app-demo",
					},
				},
			},
		},
	}

	if err := client.applyObject(context.Background(), desired, nil); err != nil {
		t.Fatalf("expected moved-project selector preservation to succeed without delete/recreate: %v", err)
	}
	if len(patchedObjects) != 2 {
		t.Fatalf("expected initial patch and preserved retry patch, got %d (%v)", len(patchedObjects), requests)
	}
	retry := patchedObjects[1]
	if got := objectStringMapValue(nestedObjectValue(retry, "metadata", "labels"))[runtime.FugueLabelProjectID]; got != "project-new" {
		t.Fatalf("expected Deployment metadata project label to update to project-new, got %q", got)
	}
	if got := objectStringMapValue(nestedObjectValue(retry, "spec", "selector", "matchLabels"))[runtime.FugueLabelProjectID]; got != "project-old" {
		t.Fatalf("expected preserved immutable selector project label project-old, got %q", got)
	}
	if got := objectStringMapValue(nestedObjectValue(retry, "spec", "template", "metadata", "labels"))[runtime.FugueLabelProjectID]; got != "project-old" {
		t.Fatalf("expected matching pod template project label project-old, got %q", got)
	}
	if got := objectStringMapValue(nestedObjectValue(retry, "spec", "template", "metadata", "labels"))[runtime.FugueLabelAppWorkload]; got != "app-demo" {
		t.Fatalf("expected pod template workload label preserved, got %q", got)
	}
}

func TestPreserveMovedProjectDeploymentSelectorRejectsNonProjectChanges(t *testing.T) {
	t.Parallel()

	base := func(tenant, project, app, epoch string) map[string]any {
		selector := map[string]string{
			runtime.FugueLabelManagedBy:  runtime.FugueLabelManagedByValue,
			runtime.FugueLabelTenantID:   tenant,
			runtime.FugueLabelProjectID:  project,
			runtime.FugueLabelAppID:      app,
			runtime.FugueLabelOwnerAppID: app,
		}
		if epoch != "" {
			selector[runtime.FugueLabelFenceEpoch] = epoch
		}
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"spec": map[string]any{
				"selector": map[string]any{"matchLabels": selector},
			},
		}
	}

	if preserveMovedProjectDeploymentSelectorFromLive(base("t1", "p1", "a1", ""), base("t2", "p2", "a1", "")) {
		t.Fatal("different tenant must not be preserved")
	}
	if preserveMovedProjectDeploymentSelectorFromLive(base("t1", "p1", "a1", ""), base("t1", "p2", "a2", "")) {
		t.Fatal("different app must not be preserved")
	}
	if preserveMovedProjectDeploymentSelectorFromLive(base("t1", "p1", "a1", "1"), base("t1", "p2", "a1", "2")) {
		t.Fatal("different fence epoch must not be preserved")
	}
}

func TestRolloutIntentClassifiesProjectMoveOnlyAsOnlineEnvironmentUpdate(t *testing.T) {
	t.Parallel()

	current := model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_old",
		Name:      "demo",
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}
	desired := current
	desired.ProjectID = "project_new"
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}
	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineEnvironmentUpdate {
		t.Fatalf("expected project-move-only rollout intent %q, got %q", model.AppRolloutIntentOnlineEnvironmentUpdate, got)
	}
}

func TestManagedAppLiveGuardRecoversMovedProjectServingBaselineAfterFailedDeploy(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	if err := state.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := state.CreateTenant("Moved project recovery tenant")
	if err != nil {
		t.Fatal(err)
	}
	sourceProject, err := state.CreateProject(tenant.ID, "source-proj", "")
	if err != nil {
		t.Fatal(err)
	}
	targetProject, err := state.CreateProject(tenant.ID, "target-proj", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := state.CreateImportedAppWithoutRoute(
		tenant.ID,
		sourceProject.ID,
		"moved-recovery",
		"",
		managedAppLiveGuardTestApp(nil).Spec,
		model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:v1"},
	)
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{Store: state, Renderer: runtime.Renderer{}}
	// Live Deployment was deployed under sourceProject before move-project.
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	if !found {
		t.Fatal("expected live deployment")
	}
	managedAppLiveGuardMarkReady(&live, 1)

	// Move the app in store to targetProject.
	if _, err := state.MoveAppProject(app.ID, store.AppProjectMoveOptions{TargetProjectID: targetProject.ID}); err != nil {
		t.Fatal(err)
	}
	movedApp, err := state.GetApp(app.ID)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate ManagedApp.spec having advanced during a failed deploy attempt
	// before Deployment apply succeeded.
	failed := movedApp
	failed.Spec.Image = "registry.example/live-guard:failed-attempt"
	managed := managedAppLiveGuardObject(t, failed, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{
		Phase:             runtime.ManagedAppPhaseError,
		ReadyReplicas:     1,
		CurrentReleaseKey: live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey],
	}

	desired := movedApp
	desired.Spec.Image = "registry.example/live-guard:v2"
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	prepared, err := svc.prepareManagedAppReconcileRolloutWithEvidence(
		context.Background(),
		client,
		managed.Metadata.Namespace,
		managed,
		desired,
		model.OperationTypeDeploy,
		managed.Spec.Scheduling,
	)
	if err != nil {
		t.Fatalf("expected moved-project serving baseline to recover from live project label: %v", err)
	}
	if prepared.Spec.Image != desired.Spec.Image {
		t.Fatalf("expected desired image %q, got %q", desired.Spec.Image, prepared.Spec.Image)
	}
	if prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected online image update rollout intent, got %q", prepared.Spec.RolloutIntent)
	}
}

func TestManagedAppLiveGuardRecoversMovedProjectServingBaselineFromEnvAfterSecondMove(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	if err := state.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := state.CreateTenant("Multi-move recovery tenant")
	if err != nil {
		t.Fatal(err)
	}
	projectA, err := state.CreateProject(tenant.ID, "proj-a", "")
	if err != nil {
		t.Fatal(err)
	}
	projectB, err := state.CreateProject(tenant.ID, "proj-b", "")
	if err != nil {
		t.Fatal(err)
	}
	projectC, err := state.CreateProject(tenant.ID, "proj-c", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := state.CreateImportedAppWithoutRoute(
		tenant.ID,
		projectB.ID,
		"multi-move-recovery",
		"",
		managedAppLiveGuardTestApp(nil).Spec,
		model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:v1"},
	)
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{Store: state, Renderer: runtime.Renderer{}}
	// Simulate an app originally created in projectA, moved and deployed in projectB
	// (so Deployment preserves projectA selector/template label while running projectB release),
	// then moved again to projectC before Deployment updates.
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	if !found {
		t.Fatal("expected live deployment")
	}
	live.Spec.Template.Metadata.Labels[runtime.FugueLabelProjectID] = projectA.ID
	managedAppLiveGuardMarkReady(&live, 1)

	if _, err := state.MoveAppProject(app.ID, store.AppProjectMoveOptions{TargetProjectID: projectC.ID}); err != nil {
		t.Fatal(err)
	}
	movedApp, err := state.GetApp(app.ID)
	if err != nil {
		t.Fatal(err)
	}

	failed := movedApp
	failed.Spec.Image = "registry.example/live-guard:failed-attempt"
	managed := managedAppLiveGuardObject(t, failed, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{
		Phase:             runtime.ManagedAppPhaseError,
		ReadyReplicas:     1,
		CurrentReleaseKey: live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey],
	}

	desired := movedApp
	desired.Spec.Image = "registry.example/live-guard:v2"
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	prepared, err := svc.prepareManagedAppReconcileRolloutWithEvidence(
		context.Background(),
		client,
		managed.Metadata.Namespace,
		managed,
		desired,
		model.OperationTypeDeploy,
		managed.Spec.Scheduling,
	)
	if err != nil {
		t.Fatalf("expected second-move serving baseline to recover from live FUGUE_PROJECT_ID env: %v", err)
	}
	if prepared.Spec.Image != desired.Spec.Image {
		t.Fatalf("expected desired image %q, got %q", desired.Spec.Image, prepared.Spec.Image)
	}
	if prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected online image update rollout intent, got %q", prepared.Spec.RolloutIntent)
	}
}
