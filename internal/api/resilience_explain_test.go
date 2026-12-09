package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReleaseGuardStatusDetectsPlatformConsumerDrift(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindTrafficSafetyPolicy,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "traffic_safety_gen_1",
		Content:      map[string]any{"min_healthy_edges": 1},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)

	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, model.PlatformArtifactValidateRequest{DryRun: false}, http.StatusOK)
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)

	heartbeat := performJSONRequest(t, server, http.MethodPost, "/v1/platform-state/consumers/heartbeat", platformAdminKey, model.PlatformConsumerHeartbeatRequest{
		ConsumerID:        "edge-worker-drift-test",
		Component:         "edge-worker",
		ArtifactKind:      model.PlatformArtifactKindTrafficSafetyPolicy,
		ScopeKey:          "global",
		DesiredGeneration: created.Artifact.Generation,
		ActualGeneration:  "traffic_safety_old",
		ApplyStatus:       "applied",
		ProbeStatus:       "passed",
	})
	mustStatus(t, heartbeat, http.StatusOK)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/release-guard/status", platformAdminKey, nil, http.StatusOK)
	var response model.ReleaseGuardStatusResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Status.PlatformConsumerDrift != 1 || !response.Status.BlockRollout), "expected consumer drift to block rollout, got %+v", response.Status)
	testkit.Requiref(t, stringSliceContains(response.Status.BlockedReasons, "platform consumer generation drift: 1"), "expected drift blocked reason, got %+v", response.Status.BlockedReasons)
}

func TestReleaseGuardAutonomyBlockedReasonsExposeHardFailures(t *testing.T) {
	t.Parallel()

	autonomy := &model.PlatformAutonomyStatus{
		BlockRollout: true,
		Checks: []model.StoreInvariantCheck{
			{Name: "node_policy", Pass: false, Message: "soft degradation"},
			{Name: "registry", Pass: false, Message: "connection refused"},
			{Name: "headscale", Pass: false, Message: "context deadline exceeded"},
		},
	}
	reasons := releaseGuardAutonomyBlockedReasons(autonomy)
	testkit.Requiref(t, stringSliceContains(reasons, "platform autonomy registry failed: error_class=connection_refused"), "expected registry blocker, got %+v", reasons)
	testkit.Requiref(t, stringSliceContains(reasons, "platform autonomy headscale failed: error_class=timeout"), "expected headscale blocker, got %+v", reasons)
	for _, reason := range reasons {
		testkit.Requiref(t, !strings.Contains(reason, "node_policy"), "soft autonomy failures must not be reported as rollout blockers: %+v", reasons)
	}
	steps := releaseGuardRecommendedSteps(true, reasons)
	for _, step := range steps {
		testkit.Requiref(t, !strings.Contains(step, "release guard passed"), "blocked release guard must not recommend continuing rollout: %+v", steps)
	}
}

func TestReleaseGuardAutonomyBlockedReasonsClassifyStoreInvariants(t *testing.T) {
	t.Parallel()

	autonomy := &model.PlatformAutonomyStatus{
		BlockRollout: true,
		ControlPlaneStore: model.ControlPlaneStoreStatus{
			BlockRollout: true,
			GateReason:   "do not copy raw store detail secret-value",
			Invariants: []model.StoreInvariantCheck{
				{Name: "permission_verification", Pass: false, Message: "secret-value"},
				{Name: "schema", Pass: true},
			},
		},
	}
	reasons := releaseGuardAutonomyBlockedReasons(autonomy)
	testkit.Requiref(t, stringSliceContains(reasons, "control plane store blocked rollout: failed_invariants=permission_verification"), "expected exact failed store invariant, got %+v", reasons)
	testkit.Requiref(t, !strings.Contains(strings.Join(reasons, " "), "secret-value"), "blocked reasons must not copy raw store messages: %+v", reasons)
}

func TestReleaseGuardAutonomyBlockedReasonsFailClosedOnInconsistentStatus(t *testing.T) {
	t.Parallel()

	reasons := releaseGuardAutonomyBlockedReasons(&model.PlatformAutonomyStatus{BlockRollout: true})
	testkit.Requiref(t, stringSliceContains(reasons, "platform autonomy reported block_rollout=true without a failing blocking check"), "expected classified invariant failure, got %+v", reasons)
	steps := releaseGuardRecommendedSteps(true, reasons)
	testkit.Requiref(t, !(len(steps) == 0 || strings.Contains(strings.Join(steps, " "), "continue normal rollout")), "inconsistent blocked status must remain fail closed, got %+v", steps)
}

func TestPlatformSafetyKernelTreatsForcePublishAsBoundedSoftOverride(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "route_bundle_invalid",
		Content:      map[string]any{"metadata": "missing routes"},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)

	release := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/release", platformAdminKey, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		ForcePublish:   true,
		Reason:         "test legacy force publish is bounded soft override",
	})
	mustStatus(t, release, http.StatusOK)
	var released model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, release, &released)
	testkit.Requiref(t, !(released.Release.OverrideMode != model.PlatformArtifactOverrideModeSoft ||
		len(released.Release.BypassedInvariants) != 1 ||
		released.Release.BypassedInvariants[0] != "artifact.validated"), "unexpected bounded soft override ledger: %+v", released.Release)

	hardInvariant := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/release", platformAdminKey, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelGray,
		CanaryRuleRef:  "*",
		ForcePublish:   true,
		Reason:         "test legacy force publish cannot bypass canary isolation",
	})
	mustStatus(t, hardInvariant, http.StatusConflict)
}

func TestReleaseGuardStatusIncludesExplicitReleaseSignals(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindReleaseGuardPolicy,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "release_guard_policy_signal_test",
		Content: map[string]any{
			"version": "v1",
			"signals": []any{map[string]any{
				"id":          "sig_missing_app",
				"enabled":     true,
				"owner_scope": "tenant_workload",
				"gate_scope":  "control_plane",
				"mode":        "hard_gate",
				"subject":     "app:missing-app",
				"check_name":  "app_continuity_invariant",
				"reason":      "test signal blocks if not observable",
			}},
		},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)

	validate := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, model.PlatformArtifactValidateRequest{DryRun: false}, http.StatusOK)
	var validation model.PlatformArtifactValidationResponse
	mustDecodeJSON(t, validate, &validation)
	testkit.Requiref(t, validation.Pass, "expected release guard policy validation to pass, got %+v", validation.Results)

	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/release-guard/status", platformAdminKey, nil, http.StatusOK)
	var response model.ReleaseGuardStatusResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(len(response.Status.ReleaseSignals) != 1 || response.Status.ReleaseSignals[0].ID != "sig_missing_app"), "expected release guard status to include active signal, got %+v", response.Status.ReleaseSignals)
	testkit.Requiref(t, response.Status.BlockRollout, "expected missing hard-gated release signal to block rollout, got %+v", response.Status)
	testkit.Requiref(t, stringSliceContains(response.Status.BlockedReasons, "release_signal_observed: release signal sig_missing_app did not match any current robustness check"), "expected release signal blocked reason, got %+v", response.Status.BlockedReasons)
}

func TestGatePolicyRegistryPromotionAndReleaseGuard(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	listRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/gates", platformAdminKey, nil, http.StatusOK)
	var listed model.GatePolicyListResponse
	mustDecodeJSON(t, listRecorder, &listed)
	if _, ok := gatePolicyByID(listed.Policies, "node.kubernetes_service_dns"); !ok {
		t.Fatalf("expected default node.kubernetes_service_dns gate policy, got %+v", listed.Policies)
	}

	rejected := performJSONRequest(t, server, http.MethodPost, "/v1/admin/gates/node.kube_proxy_rules/promote", platformAdminKey, model.GatePolicyPromoteRequest{
		Mode: model.GatePolicyModeEnforced,
	})
	mustStatus(t, rejected, http.StatusBadRequest)

	promoted := performJSONRequest(t, server, http.MethodPost, "/v1/admin/gates/node.kube_proxy_rules/promote", platformAdminKey, model.GatePolicyPromoteRequest{
		Mode:         model.GatePolicyModeCanary,
		Reason:       "test canary promotion",
		CanaryScopes: []string{"node:test-canary"},
	})
	mustStatus(t, promoted, http.StatusOK)
	var promotion model.GatePolicyPromotionResponse
	mustDecodeJSON(t, promoted, &promotion)
	testkit.Requiref(t, !(promotion.Policy.Mode != model.GatePolicyModeCanary || promotion.Artifact.ArtifactKind != model.PlatformArtifactKindGatePolicyRegistry || promotion.Release.ID == ""), "unexpected gate promotion response: %+v", promotion)
	testkit.Requiref(t, promotion.Release.ReleaseChannel == model.PlatformArtifactReleaseChannelShadow, "first gate policy artifact must bootstrap through shadow, got %+v", promotion.Release)
	verifyPlatformArtifactReleaseAPI(t, server, platformAdminKey, promotion.Release, true)
	activeGate := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/gates/node.kube_proxy_rules", platformAdminKey, nil, http.StatusOK)
	var activeGateResponse model.GatePolicyResponse
	mustDecodeJSON(t, activeGate, &activeGateResponse)
	testkit.Requiref(t, activeGateResponse.Policy.Mode == model.GatePolicyModeCanary, "verified gate policy did not become active: %+v", activeGateResponse.Policy)

	statusRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/release-guard/status", platformAdminKey, nil, http.StatusOK)
	var status model.ReleaseGuardStatusResponse
	mustDecodeJSON(t, statusRecorder, &status)
	testkit.Requiref(t, !(status.Status.GatePolicyCount == 0 || status.Status.EnforcedGateCount == 0), "expected release guard to include gate policy counts, got %+v", status.Status)
	testkit.Requiref(t, len(status.Status.GatePolicyViolations) == 0, "expected valid gate policy registry, got violations %+v", status.Status.GatePolicyViolations)
}

func TestEdgeRouteInventoryBlastRadiusKeepsLastHealthyGroups(t *testing.T) {
	t.Parallel()

	beforeHealthy := map[string]bool{
		"edge-group-country-us": true,
		"edge-group-country-jp": true,
	}
	beforeIDs := map[string][]string{
		"edge-group-country-us": []string{"edge-us-1"},
		"edge-group-country-jp": []string{"edge-jp-1"},
	}
	afterHealthy := map[string]bool{
		"edge-group-country-us": false,
		"edge-group-country-jp": false,
	}
	afterIDs := map[string][]string{}

	healthy, ids := applyEdgeRouteInventoryBlastRadiusCap(beforeHealthy, beforeIDs, afterHealthy, afterIDs)
	testkit.Requiref(t, !(!healthy["edge-group-country-us"] || !healthy["edge-group-country-jp"]), "blast-radius cap must preserve previously healthy edge groups, got healthy=%v ids=%v", healthy, ids)
	testkit.Requiref(t, !(!stringSliceContains(ids["edge-group-country-us"], "edge-us-1") || !stringSliceContains(ids["edge-group-country-jp"], "edge-jp-1")), "blast-radius cap must preserve previous healthy edge ids, got %+v", ids)
}

func TestTrafficSafetyExplainReportsUnroutedHostname(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/traffic-safety/explain/missing.fugue.pro", platformAdminKey, nil, http.StatusOK)
	var response model.TrafficSafetyExplainResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.State.Pass || response.State.RouteExplain.ServingMode != "unrouted"), "expected unrouted traffic safety failure, got %+v", response.State)
	testkit.Require(t, !(response.State.EvaluationScope != "inventory_and_route_policy" || response.State.PublicDNSVerification != "not_evaluated" || response.State.ConsumerProofVerification != "see_route_explain"), "traffic safety hid its evidence scope", response.State)
	testkit.Requiref(t, stringSliceContains(response.State.Blockers, "hostname has no generated edge route"), "expected unrouted blocker, got %+v", response.State.Blockers)
}
