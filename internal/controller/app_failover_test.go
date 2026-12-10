package controller

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestDecorateManagedAppObjectsWithFenceEpochUpdatesServiceAndDeploymentSelectors(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo"}}
	objects := runtime.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
	decorateManagedAppObjectsWithFenceEpoch(objects, app, "7")
	deployment := objects[0]
	service := objects[1]
	deploymentSelector := deployment["spec"].(map[string]any)["selector"].(map[string]any)["matchLabels"].(map[string]string)
	testkit.Equal(t, deploymentSelector[runtime.FugueLabelFenceEpoch], "7")
	serviceSelector := service["spec"].(map[string]any)["selector"].(map[string]string)
	testkit.Equal(t, serviceSelector[runtime.FugueLabelFenceEpoch], "7")
}
