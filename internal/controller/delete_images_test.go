package controller

import (
	"context"
	"fugue/internal/appimages"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"io"
	"log"
	"reflect"
	"testing"
)

func TestExecuteManagedDeleteOperationDeletesOnlyExclusiveManagedImages(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Delete Images Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "gallery", "")
	const (
		pushBase = "registry.push.example"
		pullBase = "registry.pull.example"
	)
	oldSource := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", ResolvedImageRef: pushBase + "/fugue-apps/example-demo:git-old"}
	oldSpec := model.AppSpec{Image: pullBase + "/fugue-apps/example-demo:git-old", Ports: []int{80}, Replicas: 1, RuntimeID: "runtime_managed_shared"}
	app := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", oldSpec, oldSource, model.AppRoute{Hostname: "demo.apps.example.com", BaseDomain: "apps.example.com", PublicURL: "https://demo.apps.example.com", ServicePort: 80}))(t)
	oldDeployOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &oldSpec, DesiredSource: &oldSource}))(t)
	testkit.NoErr(t, testkit.Err(storetest.CompleteWithResult(stateStore, oldDeployOp.ID, "/tmp/old.yaml", "old deployed", &oldSpec, &oldSource)), "complete old deploy operation")
	currentSource := oldSource
	currentSource.ResolvedImageRef = pushBase + "/fugue-apps/example-demo:git-current"
	currentSpec := oldSpec
	currentSpec.Image = pullBase + "/fugue-apps/example-demo:git-current"
	currentDeployOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &currentSpec, DesiredSource: &currentSource}))(t)
	testkit.NoErr(t, testkit.Err(storetest.CompleteWithResult(stateStore, currentDeployOp.ID, "/tmp/current.yaml", "current deployed", &currentSpec, &currentSource)), "complete current deploy operation")
	sharedAppSpec := currentSpec
	sharedAppSource := currentSource
	testkit.NoErr(t, testkit.Err(stateStore.CreateImportedApp(tenant.ID, project.ID, "prod", "", sharedAppSpec, sharedAppSource, model.AppRoute{Hostname: "prod.apps.example.com", BaseDomain: "apps.example.com", PublicURL: "https://prod.apps.example.com", ServicePort: 80})), "create shared app")
	app = testkit.Must(stateStore.GetApp(app.ID))(t)
	deleteOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDelete, AppID: app.ID}))(t)
	claimed, found := testkit.Must2(queuetest.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate))(t)
	testkit.Require(t, found, "expected delete operation to be claimable")
	testkit.Requiref(t, claimed.ID == deleteOp.ID, "expected claimed delete operation %s, got %s", deleteOp.ID, claimed.ID)
	deletedRefs := make(chan string, 4)
	svc := &Service{
		Store:            stateStore,
		Renderer:         runtime.Renderer{BaseDir: t.TempDir()},
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: pushBase,
		registryPullBase: pullBase,
		deleteManagedImage: func(_ context.Context, imageRef string) (appimages.DeleteResult, error) {
			deletedRefs <- imageRef
			return appimages.DeleteResult{ImageRef: imageRef, Deleted: true}, nil
		},
	}
	mustNoErr(t, svc.executeManagedOperation(context.Background(), claimed))
	wantDeletedRefs := []string{pushBase + "/fugue-apps/example-demo:git-old"}
	gotDeletedRefs := waitForDeletedRefs(t, deletedRefs, len(wantDeletedRefs))
	testkit.Requiref(t, reflect.DeepEqual(gotDeletedRefs, wantDeletedRefs), "expected deleted refs %v, got %v", wantDeletedRefs, gotDeletedRefs)
}
