package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPatchAppContinuityQueuesDeploy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			Password: "secret",
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"app_failover": map[string]any{
			"enabled":           true,
			"target_runtime_id": targetRuntime.ID,
		},
		"database_failover": map[string]any{
			"enabled":           true,
			"target_runtime_id": targetRuntime.ID,
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Failover == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired continuity spec on operation, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, !(op.DesiredSpec.Failover.TargetRuntimeID != targetRuntime.ID || !op.DesiredSpec.Failover.Auto), "unexpected app failover desired spec: %+v", op.DesiredSpec.Failover)
	testkit.Requiref(t, op.DesiredSpec.Postgres.FailoverTargetRuntimeID == targetRuntime.ID, "unexpected postgres failover target: %+v", op.DesiredSpec.Postgres)
	testkit.Requiref(t, !(op.DesiredSpec.Postgres.Instances != 2 || op.DesiredSpec.Postgres.SynchronousReplicas != 1), "expected two-instance postgres failover pair, got %+v", op.DesiredSpec.Postgres)
	testkit.Requiref(t, op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance, "expected enable to preserve live placement pending rebalance, got %+v", op.DesiredSpec.Postgres)
}

func TestPatchAppContinuityZeroDowntimeQueuesDeployWithoutDatabaseFailover(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtime, _, err := s.CreateRuntime(tenant.ID, "runtime-a", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: runtime.ID,
		Replicas:  1,
		Ports:     []int{8080},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{AppSafeZeroDowntimePublicEnabled: true})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"zero_downtime": map[string]any{
			"enabled":  true,
			"mode":     model.AppZeroDowntimeModeSafe,
			"strategy": model.AppZeroDowntimeStrategyStableCandidate,
			"canary": map[string]any{
				"enabled":                 true,
				"initial_weight":          1,
				"max_weight":              100,
				"step_weights":            []int{1, 5, 25, 50, 100},
				"min_observation_seconds": 60,
			},
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		ZeroDowntime          *model.AppZeroDowntimePolicy `json:"zero_downtime"`
		ZeroDowntimeEffective bool                         `json:"zero_downtime_effective"`
		ZeroDowntimeSource    string                       `json:"zero_downtime_source"`
		Operation             struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	if response.ZeroDowntime == nil || !response.ZeroDowntime.Enabled || response.ZeroDowntime.Mode != model.AppZeroDowntimeModeSafe {
		t.Fatalf("expected zero downtime response, got %+v", response.ZeroDowntime)
	}
	testkit.Requiref(t, !(!response.ZeroDowntimeEffective || response.ZeroDowntimeSource != model.AppZeroDowntimeRequirementSourceServicePolicy), "expected effective service-policy response, got effective=%t source=%q", response.ZeroDowntimeEffective, response.ZeroDowntimeSource)
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Continuity == nil || op.DesiredSpec.Continuity.ZeroDowntime == nil {
		t.Fatalf("expected desired zero downtime spec on operation, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, !(op.DesiredSpec.Continuity.ZeroDowntime.Mode != model.AppZeroDowntimeModeSafe || op.DesiredSpec.Continuity.ZeroDowntime.Strategy != model.AppZeroDowntimeStrategyStableCandidate), "unexpected zero downtime desired spec: %+v", op.DesiredSpec.Continuity.ZeroDowntime)
}

func TestPatchAppContinuitySafeZeroDowntimeRequiresPublicFlagForTenant(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtime, _, err := s.CreateRuntime(tenant.ID, "runtime-a", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: runtime.ID,
		Replicas:  1,
		Ports:     []int{8080},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, safeZeroDowntimeContinuityPatch(), http.StatusForbidden)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "not open"), "expected public rollout gate message, got %s", recorder.Body.String())
}

func TestPatchAppContinuitySafeZeroDowntimeAllowsPlatformAdminDuringPrivateRollout(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtime, _, err := s.CreateRuntime(tenant.ID, "runtime-a", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: runtime.ID,
		Replicas:  1,
		Ports:     []int{8080},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, "bootstrap-secret"), nil, ServerConfig{})
	mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", "bootstrap-secret", safeZeroDowntimeContinuityPatch(), http.StatusAccepted)
}

func TestPatchAppContinuityReturnsAlreadyCurrent(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                "demo",
			Password:                "secret",
			FailoverTargetRuntimeID: targetRuntime.ID,
		},
		Failover: &model.AppFailoverSpec{
			TargetRuntimeID: targetRuntime.ID,
			Auto:            true,
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"app_failover": map[string]any{
			"enabled":           true,
			"target_runtime_id": targetRuntime.ID,
		},
		"database_failover": map[string]any{
			"enabled":           true,
			"target_runtime_id": targetRuntime.ID,
		},
	})
	mustStatus(t, recorder, http.StatusOK)
	if body := recorder.Body.String(); !strings.Contains(body, `"already_current":true`) {
		t.Fatalf("expected already_current response, got %s", body)
	}
}

func TestPatchAppContinuityDisableDatabaseFailoverQueuesPendingPlacementRebalance(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                "demo",
			Password:                "secret",
			FailoverTargetRuntimeID: targetRuntime.ID,
			Instances:               2,
			SynchronousReplicas:     1,
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"database_failover": map[string]any{
			"enabled": false,
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec on operation, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, op.DesiredSpec.Postgres.FailoverTargetRuntimeID == "", "expected failover target to be cleared, got %+v", op.DesiredSpec.Postgres)
	testkit.Requiref(t, !(op.DesiredSpec.Postgres.Instances != 1 || op.DesiredSpec.Postgres.SynchronousReplicas != 0), "expected single-instance postgres after disable, got %+v", op.DesiredSpec.Postgres)
	testkit.Requiref(t, op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance, "expected primary placement rebalance to stay pending, got %+v", op.DesiredSpec.Postgres)
}

func TestPatchAppContinuityDisableDatabaseFailoverRebalanceNowClearsPendingPlacement(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                         "demo",
			Password:                         "secret",
			Instances:                        1,
			PrimaryPlacementPendingRebalance: true,
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"database_failover": map[string]any{
			"enabled":       false,
			"rebalance_now": true,
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec on operation, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, !op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance, "expected rebalance_now to clear pending placement hold, got %+v", op.DesiredSpec.Postgres)
}

func TestPatchAppContinuityEnableDatabaseFailoverRebalanceNowClearsPendingPlacement(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Continuity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-node", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                         "demo",
			Password:                         "secret",
			PrimaryPlacementPendingRebalance: true,
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", apiKey, map[string]any{
		"database_failover": map[string]any{
			"enabled":           true,
			"target_runtime_id": targetRuntime.ID,
			"rebalance_now":     true,
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec on operation, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, !op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance, "expected rebalance_now to clear pending placement hold on enable, got %+v", op.DesiredSpec.Postgres)
}

func safeZeroDowntimeContinuityPatch() map[string]any {
	return map[string]any{
		"zero_downtime": map[string]any{
			"enabled":  true,
			"mode":     model.AppZeroDowntimeModeSafe,
			"strategy": model.AppZeroDowntimeStrategyStableCandidate,
			"canary": map[string]any{
				"enabled":                 true,
				"initial_weight":          1,
				"max_weight":              100,
				"step_weights":            []int{1, 5, 25, 50, 100},
				"min_observation_seconds": 60,
			},
		},
	}
}
