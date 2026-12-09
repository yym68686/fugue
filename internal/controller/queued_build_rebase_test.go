package controller

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"log"
	"testing"
)

func TestQueuedBuildExecutionPreservesScaleAfterEnqueue(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	if e := st.Init(); e != nil {
		t.Fatal(e)
	}
	tenant, _ := st.CreateTenant("queue merge")
	project, _ := st.CreateProject(tenant.ID, "demo", "")
	app, e := st.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/app:old", RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}, Replicas: 1})
	testkit.Require(t, e == nil, e)
	parent, e := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: &app.Spec, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "example/app:new"}})
	testkit.Require(t, e == nil, e)
	built := app.Spec
	built.Image = "example/app:new"
	deploy, e := st.CreateDeployOperationAfterImport(parent.ID, model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &built, DesiredSource: parent.DesiredSource})
	testkit.Require(t, e == nil, e)
	n := 2
	scale, e := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeScale, DesiredReplicas: &n})
	testkit.Require(t, e == nil, e)
	if _, e = st.CompleteManagedOperation(scale.ID, "", "scaled"); e != nil {
		t.Fatal(e)
	}
	op, ok, e := st.TryClaimPendingOperation(deploy.ID)
	testkit.Require(t, !(e != nil || !ok), "claim", e)
	svc := &Service{Store: st, Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0)}
	if e = svc.executeManagedOperation(context.Background(), op); e != nil {
		t.Fatal(e)
	}
	result, e := st.GetApp(app.ID)
	testkit.Require(t, e == nil, e)
	testkit.Requiref(t, !(result.Spec.Replicas != 2 || result.Spec.Image != built.Image), "activation lost latest intent: replicas=%d image=%s", result.Spec.Replicas, result.Spec.Image)
}

func TestQueuedConfigurationEditSurvivesEarlierDeployCompletingLater(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	if e := st.Init(); e != nil {
		t.Fatal(e)
	}
	tenant, _ := st.CreateTenant("queued configuration")
	project, _ := st.CreateProject(tenant.ID, "demo", "")
	app, e := st.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "example/app:old", RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}, Replicas: 1, Env: map[string]string{"BOOTSTRAP": "initial"}})
	testkit.Require(t, e == nil, e)
	earlier := app.Spec
	earlier.Env = map[string]string{"BOOTSTRAP": "initial", "ORIGIN": "https://console.example"}
	first, e := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &earlier})
	testkit.Require(t, e == nil, e)
	later := app.Spec
	later.Env = map[string]string{}
	second, e := st.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &later})
	testkit.Require(t, e == nil, e)
	if _, e = st.CompleteManagedOperation(first.ID, "", "earlier completed"); e != nil {
		t.Fatal(e)
	}
	op, ok, e := st.TryClaimPendingOperation(second.ID)
	testkit.Require(t, !(e != nil || !ok), "claim", e)
	svc := &Service{Store: st, Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0)}
	if e = svc.executeManagedOperation(context.Background(), op); e != nil {
		t.Fatal(e)
	}
	result, e := st.GetApp(app.ID)
	testkit.Require(t, e == nil, e)
	if _, present := result.Spec.Env["BOOTSTRAP"]; present || result.Spec.Env["ORIGIN"] != "https://console.example" {
		t.Fatalf("independent config edit was dropped: %+v", result.Spec.Env)
	}
}
