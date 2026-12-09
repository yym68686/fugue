package controller

import (
	"context"
	"io"
	"log"
	"reflect"
	"testing"

	"fugue/internal/appimages"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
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

	oldSource := model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		ResolvedImageRef: pushBase + "/fugue-apps/example-demo:git-old",
	}
	oldSpec := model.AppSpec{
		Image:     pullBase + "/fugue-apps/example-demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", oldSpec, oldSource, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	oldDeployOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &oldSpec,
		DesiredSource: &oldSource,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperationWithResult(oldDeployOp.ID, "/tmp/old.yaml", "old deployed", &oldSpec, &oldSource); err != nil {
		t.Fatalf("complete old deploy operation: %v", err)
	}

	currentSource := oldSource
	currentSource.ResolvedImageRef = pushBase + "/fugue-apps/example-demo:git-current"
	currentSpec := oldSpec
	currentSpec.Image = pullBase + "/fugue-apps/example-demo:git-current"
	currentDeployOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &currentSpec,
		DesiredSource: &currentSource,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperationWithResult(currentDeployOp.ID, "/tmp/current.yaml", "current deployed", &currentSpec, &currentSource); err != nil {
		t.Fatalf("complete current deploy operation: %v", err)
	}

	sharedAppSpec := currentSpec
	sharedAppSource := currentSource
	if _, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "prod", "", sharedAppSpec, sharedAppSource, model.AppRoute{
		Hostname:    "prod.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://prod.apps.example.com",
		ServicePort: 80,
	}); err != nil {
		t.Fatalf("create shared app: %v", err)
	}

	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)

	deleteOp, err := stateStore.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	claimed, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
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

	wantDeletedRefs := []string{
		pushBase + "/fugue-apps/example-demo:git-old",
	}
	gotDeletedRefs := waitForDeletedRefs(t, deletedRefs, len(wantDeletedRefs))
	testkit.Requiref(t, reflect.DeepEqual(gotDeletedRefs, wantDeletedRefs), "expected deleted refs %v, got %v", wantDeletedRefs, gotDeletedRefs)
}
