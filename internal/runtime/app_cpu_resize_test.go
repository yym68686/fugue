package runtime

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestAppCPUResizeLeavesTheDeploymentTemplateUnchanged(t *testing.T) {
	app := model.App{ID: "app_example", TenantID: "tenant_example", Name: "service", Spec: model.AppSpec{
		Image: "registry.example/service:one", Replicas: 1, RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128, MemoryLimitMebibytes: 256},
	}}
	before := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
	cpu := int64(100)
	app.Spec.CPURequestTemplateMilliCores = &cpu
	app.Spec.Resources.CPUMilliCores = 75
	after := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
	testkit.Require(t, reflect.DeepEqual(before, after), "verified resize changed the Deployment/release template")
	app.Spec.CPURequestTemplateMilliCores = nil
	testkit.Require(t, !reflect.DeepEqual(before, buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)), "a new release did not fold the effective target")
}

func TestAppMemoryResizeLeavesImplicitLimitAndTemplateUnchanged(t *testing.T) {
	for _, limit := range []int64{0, 256} {
		app := model.App{ID: "app_example", TenantID: "tenant_example", Name: "service", Spec: model.AppSpec{Image: "registry.example/service:one", Replicas: 1, RuntimeID: "runtime_managed_shared", Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128, MemoryLimitMebibytes: limit}}}
		before := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
		memory := int64(128)
		app.Spec.MemoryRequestTemplateMebibytes = &memory
		app.Spec.Resources.MemoryMebibytes = 96
		after := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
		testkit.Require(t, reflect.DeepEqual(before, after), "memory resize changed release template or implicit limit")
		app.Spec.MemoryRequestTemplateMebibytes = nil
		testkit.Require(t, !reflect.DeepEqual(before, buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)), "new release did not fold verified memory")
	}
}

func TestAppMemoryLimitResizePreservesTheDeploymentTemplate(t *testing.T) {
	for _, limit := range []int64{0, 256} {
		app := model.App{ID: "app_example", TenantID: "tenant_example", Name: "service", Spec: model.AppSpec{
			Image: "registry.example/service:one", Replicas: 1, RuntimeID: "runtime_managed_shared",
			Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128, MemoryLimitMebibytes: limit},
		}}
		before := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
		template := model.EffectiveAppMemoryLimitMebibytes(app.Spec)
		app.Spec.MemoryLimitTemplateMebibytes = &template
		app.Spec.Resources.MemoryLimitMebibytes = 384
		after := buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)
		testkit.Require(t, reflect.DeepEqual(before, after), "verified memory limit resize mutated the Deployment template")
		app.Spec.MemoryLimitTemplateMebibytes = nil
		testkit.Require(t, !reflect.DeepEqual(before, buildAppDeploymentObject("tenant_example", app, nil, SchedulingConstraints{}, nil)), "new release did not fold the verified memory limit into the template")
	}
}
