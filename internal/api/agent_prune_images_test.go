package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAgentCompleteDeployOperationPrunesExcessAppImages(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Agent Prune Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	token, secret, err := stateStore.CreateEnrollmentToken(tenant.ID, "default", time.Hour)
	mustNoErr(t, err)
	testkit.Require(t, !(token.ID == "" || secret == ""), "expected enrollment token secret")
	externalRuntime, runtimeKey, err := stateStore.ConsumeEnrollmentToken(secret, "worker-1", "https://worker-1.example.com", nil, "", "")
	mustNoErr(t, err)

	const (
		pushBase = "registry.push.example"
		pullBase = "registry.pull.example"
	)
	oldImageRef := pushBase + "/fugue-apps/example-demo:git-old"
	oldRuntimeImageRef := pullBase + "/fugue-apps/example-demo:git-old"
	currentImageRef := pushBase + "/fugue-apps/example-demo:git-current"
	currentRuntimeImageRef := pullBase + "/fugue-apps/example-demo:git-current"

	oldSpec := model.AppSpec{
		Image:            oldRuntimeImageRef,
		ImageMirrorLimit: 1,
		Ports:            []int{80},
		Replicas:         1,
		RuntimeID:        externalRuntime.ID,
	}
	oldSource := model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		ResolvedImageRef: oldImageRef,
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
	claimedOld, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected old deploy operation to be claimable")
	testkit.Requiref(t, claimedOld.ID == oldDeployOp.ID, "expected claimed old deploy operation %s, got %s", oldDeployOp.ID, claimedOld.ID)
	if _, err := stateStore.CompleteAgentOperation(oldDeployOp.ID, externalRuntime.ID, "/tmp/old.yaml", "old deployed"); err != nil {
		t.Fatalf("complete old deploy operation: %v", err)
	}

	currentSpec := oldSpec
	currentSpec.Image = currentRuntimeImageRef
	currentSource := oldSource
	currentSource.ResolvedImageRef = currentImageRef
	currentDeployOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &currentSpec,
		DesiredSource: &currentSource,
	})
	mustNoErr(t, err)
	claimedCurrent, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected current deploy operation to be claimable")
	testkit.Requiref(t, claimedCurrent.ID == currentDeployOp.ID, "expected claimed current deploy operation %s, got %s", currentDeployOp.ID, claimedCurrent.ID)
	testkit.Requiref(t, !(claimedCurrent.Status != model.OperationStatusWaitingAgent || claimedCurrent.AssignedRuntimeID != externalRuntime.ID), "expected waiting agent deploy operation assigned to %s, got %+v", externalRuntime.ID, claimedCurrent)

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{
		ControlPlaneNamespace:       "fugue-system",
		ControlPlaneReleaseInstance: "fugue",
		RegistryPushBase:            pushBase,
		RegistryPullBase:            pullBase,
	})
	fakeRegistry := &fakeAppImageRegistry{
		images: map[string]appImageRegistryInspectResult{
			oldImageRef: {
				ImageRef: oldImageRef,
				Digest:   "sha256:manifest-old",
				Exists:   true,
				BlobSizes: map[string]int64{
					"sha256:manifest-old": 10,
					"sha256:config-old":   20,
				},
			},
			currentImageRef: {
				ImageRef: currentImageRef,
				Digest:   "sha256:manifest-current",
				Exists:   true,
				BlobSizes: map[string]int64{
					"sha256:manifest-current": 10,
					"sha256:config-current":   20,
				},
			},
		},
	}
	server.appImageRegistry = fakeRegistry

	gcRequests := 0
	server.requestRegistryGC = func(context.Context, string) error {
		gcRequests++
		return nil
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+currentDeployOp.ID+"/complete", strings.NewReader(`{"manifest_path":"/tmp/demo.yaml","message":"deployed"}`))
	req.Header.Set("Authorization", "Bearer "+runtimeKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	testkit.Requiref(t, !(len(fakeRegistry.deleted) != 1 || fakeRegistry.deleted[0] != oldImageRef), "expected deleted image ref %q, got %#v", oldImageRef, fakeRegistry.deleted)
	testkit.Requiref(t, gcRequests == 1, "expected one registry GC request, got %d", gcRequests)
}
