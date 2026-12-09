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

func TestAgentCompleteDeleteOperationBlocksWhenLiveReferenceScanIncomplete(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Agent Delete Tenant")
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
	imageRef := pushBase + "/fugue-apps/example-demo:git-current"
	runtimeImageRef := pullBase + "/fugue-apps/example-demo:git-current"

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     runtimeImageRef,
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: externalRuntime.ID,
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		ResolvedImageRef: imageRef,
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 80,
	})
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
	testkit.Requiref(t, !(claimed.Status != model.OperationStatusWaitingAgent || claimed.AssignedRuntimeID != externalRuntime.ID), "expected waiting agent delete operation assigned to %s, got %+v", externalRuntime.ID, claimed)

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{
		ControlPlaneNamespace:       "fugue-system",
		ControlPlaneReleaseInstance: "fugue",
		RegistryPushBase:            pushBase,
		RegistryPullBase:            pullBase,
	})
	fakeRegistry := &fakeAppImageRegistry{
		images: map[string]appImageRegistryInspectResult{
			imageRef: {
				ImageRef: imageRef,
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

	req := httptest.NewRequest(http.MethodPost, "/v1/agent/operations/"+deleteOp.ID+"/complete", strings.NewReader(`{"manifest_path":"/tmp/demo.yaml","message":"deleted"}`))
	req.Header.Set("Authorization", "Bearer "+runtimeKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)
	testkit.Requiref(t, len(fakeRegistry.deleted) == 0, "deleted image despite incomplete live scan: %#v", fakeRegistry.deleted)
	testkit.Requiref(t, gcRequests == 0, "queued registry GC despite incomplete live scan: %d", gcRequests)
}
