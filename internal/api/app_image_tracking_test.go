package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestSyncAppImageReturnsActiveOperationWhenTrackedDigestMatchesDesiredSource(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, digest := setupAppImageSyncTestServer(t)
	desiredSpec := cloneAppSpec(app.Spec)
	deployOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		AppID:           app.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByImageTracking,
		DesiredSpec:     &desiredSpec,
	})
	mustNoErr(t, err)

	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/image-sync", apiKey, nil, http.StatusAccepted)

	var response appImageSyncResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.AlreadyCurrent, "expected sync response to remain already_current")
	testkit.Require(t, response.RolloutPending, "expected sync response to mark rollout pending")
	if response.Operation == nil || response.Operation.ID != deployOp.ID {
		t.Fatalf("expected active deploy operation %s, got %+v", deployOp.ID, response.Operation)
	}
	testkit.Requiref(t, response.Digest == digest, "expected digest %q, got %q", digest, response.Digest)
	testkit.Requiref(t, !strings.Contains(strings.ToLower(response.Message), "already deployed"), "message must not claim deployment completed, got %q", response.Message)
}

func TestGetAppImageTrackingHistoryReturnsRecordedChecks(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, _ := setupAppImageSyncTestServer(t)
	tracking, err := stateStore.ImageTracking().GetAppImageTracking(app.TenantID, true, app.ID)
	mustNoErr(t, err)
	recorded, err := stateStore.ImageTracking().CreateAppImageTrackingCheck(model.AppImageTrackingCheck{
		TenantID:         app.TenantID,
		AppID:            app.ID,
		TrackingID:       tracking.ID,
		ImageRef:         tracking.ImageRef,
		ObservedDigest:   "sha256:new",
		CurrentAppDigest: "sha256:old",
		Decision:         model.AppImageTrackingDecisionActiveOperation,
		SkipReason:       "app has an active operation",
	})
	mustNoErr(t, err)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/image-tracking/history?limit=5", apiKey, nil, http.StatusOK)
	var response appImageTrackingHistoryResponse
	mustDecodeJSON(t, recorder, &response)
	if response.Tracking == nil || response.Tracking.ID != tracking.ID {
		t.Fatalf("expected tracking in history response, got %+v", response.Tracking)
	}
	testkit.Requiref(t, !(len(response.Checks) != 1 || response.Checks[0].ID != recorded.ID), "expected recorded check, got %+v", response.Checks)
}

func TestGetAppImageTrackingDiagnosisResolvesRemoteDigest(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app, digest := setupAppImageSyncTestServer(t)
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/image-tracking/diagnosis", apiKey, nil, http.StatusOK)
	var response appImageTrackingDiagnosisResponse
	mustDecodeJSON(t, recorder, &response)
	if response.Diagnosis.Tracking == nil {
		t.Fatalf("expected tracking diagnosis, got %+v", response.Diagnosis)
	}
	testkit.Requiref(t, response.Diagnosis.RemoteDigest == digest, "expected remote digest %q, got %+v", digest, response.Diagnosis)
}

func setupAppImageSyncTestServer(t *testing.T) (*store.Store, *Server, string, model.App, string) {
	t.Helper()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Sync Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "image-sync", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "tenant-admin", []string{"app.deploy"})

	imageRef := "ghcr.io/acme/api:main"
	digest := "sha256:abc123456789"
	source := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         imageRef,
		ResolvedImageRef: "registry.fugue.internal:5000/fugue-apps/acme-api:image-abc123456789",
		ImageNameSuffix:  "api",
		ComposeService:   "api",
		DetectedProvider: "docker-image",
	}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "api", "", model.AppSpec{
		Image:     source.ResolvedImageRef,
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, source)
	mustNoErr(t, err)
	if _, err := stateStore.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		TenantID: tenant.ID,
		AppID:    app.ID,
		ImageRef: imageRef,
		Enabled:  true,
	}); err != nil {
		t.Fatalf("upsert tracking: %v", err)
	}

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	server.resolveRemoteImageDigest = func(context.Context, string) (string, error) {
		return digest, nil
	}
	return stateStore, server, apiKey, app, digest
}
