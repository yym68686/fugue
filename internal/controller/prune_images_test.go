package controller

import (
	"context"
	"io"
	"log"
	"testing"
	"time"

	"fugue/internal/appimages"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestExecuteManagedDeployOperationBlocksWhenLiveImageScanIncomplete(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Prune Images Tenant")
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
		Image:            pullBase + "/fugue-apps/example-demo:git-old",
		ImageMirrorLimit: 1,
		Ports:            []int{80},
		Replicas:         1,
		RuntimeID:        "runtime_managed_shared",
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
	claimed, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected current deploy operation to be claimable")
	testkit.Requiref(t, claimed.ID == currentDeployOp.ID, "expected claimed deploy operation %s, got %s", currentDeployOp.ID, claimed.ID)

	existingRefs := map[string]bool{
		pushBase + "/fugue-apps/example-demo:git-old":     true,
		pushBase + "/fugue-apps/example-demo:git-current": true,
		pullBase + "/fugue-apps/example-demo:git-current": true,
	}
	deletedRefs := make(chan string, 4)
	svc := &Service{
		Store:            stateStore,
		Renderer:         runtime.Renderer{BaseDir: t.TempDir()},
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: pushBase,
		registryPullBase: pullBase,
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			return existingRefs[imageRef], nil, nil
		},
		deleteManagedImage: func(_ context.Context, imageRef string) (appimages.DeleteResult, error) {
			deletedRefs <- imageRef
			return appimages.DeleteResult{ImageRef: imageRef, Deleted: true}, nil
		},
	}

	mustNoErr(t, svc.executeManagedOperation(context.Background(), claimed))

	select {
	case ref := <-deletedRefs:
		t.Fatalf("deleted %q despite incomplete live reference scan", ref)
	case <-time.After(150 * time.Millisecond):
	}
}
