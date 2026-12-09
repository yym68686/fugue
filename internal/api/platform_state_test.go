package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
)

func TestPlatformExpectedConsumerSetListAPIIsReadOnlyAndAdminScoped(t *testing.T) {
	t.Parallel()

	storeState, server, tenantKey, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	set, err := platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{
		ReleaseSetID:      "release-set-api-test",
		ArtifactReleaseID: "artifact-release-api-test",
		ArtifactKind:      model.PlatformArtifactKindCaddyRouteConfig,
		Scope:             model.PlatformArtifactScope{ScopeType: "global"},
		ScopeKey:          "global",
		Generation:        "generation-api-test",
		Revision:          1,
		PreparedAt:        time.Date(2026, 7, 10, 10, 0, 0, 0, time.UTC),
		Topology: platformcontrol.ExpectedConsumerTopology{
			EdgeNodes: []model.EdgeNode{{ID: "edge-api-test", EdgeGroupID: "edge-group-api-test", Country: "US"}},
		},
	})
	mustNoErr(t, err)
	if _, err := storeState.CreatePlatformExpectedConsumerSet(set); err != nil {
		t.Fatalf("persist expected consumer set: %v", err)
	}

	response := performJSONRequest(t, server, http.MethodGet,
		"/v1/admin/expected-consumer-sets?release_set_id=release-set-api-test&artifact_kind=caddy_route_config&scope_key=GLOBAL&limit=1",
		platformAdminKey, nil)
	mustStatus(t, response, http.StatusOK)
	var listed model.PlatformExpectedConsumerSetListResponse
	mustDecodeJSON(t, response, &listed)
	testkit.Requiref(t, !(len(listed.ExpectedConsumerSets) != 1 || listed.ExpectedConsumerSets[0].ID != set.ID || listed.GeneratedAt.IsZero()), "unexpected expected consumer set response: %+v", listed)
	convergence := performJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-state/convergence?release_set_id=release-set-api-test&limit=1", platformAdminKey, nil)
	if convergence.Code != http.StatusOK || !strings.Contains(convergence.Body.String(), `"convergence"`) || !strings.Contains(convergence.Body.String(), set.ID) {
		t.Fatalf("unexpected convergence response: %d %s", convergence.Code, convergence.Body.String())
	}
	facts := performJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-state/runtime-facts?artifact_kind=caddy_route_config", platformAdminKey, nil)
	if facts.Code != http.StatusOK || !strings.Contains(facts.Body.String(), `"runtime_facts"`) {
		t.Fatalf("unexpected runtime facts response: %d %s", facts.Code, facts.Body.String())
	}
	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/expected-consumer-sets?limit=0", platformAdminKey, nil, http.StatusBadRequest)

	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/expected-consumer-sets", tenantKey, nil, http.StatusForbidden)
}

func TestReleaseSetFullPromotionRequiresExpectedConsumerSets(t *testing.T) {
	state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	artifact := model.PlatformArtifact{ID: "release-without-consumers", ArtifactKind: model.PlatformArtifactKindReleaseSet, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, ScopeKey: "global", Status: model.PlatformArtifactStatusValidated, Content: map[string]any{}}
	if _, err := state.CreatePlatformArtifact(artifact); err != nil {
		t.Fatal(err)
	}
	result := server.validateReleaseSetConvergence(context.Background(), artifact)
	testkit.Requiref(t, !(result.Pass || !strings.Contains(result.Message, "expected consumer sets are missing")), "missing expected consumers must block full promotion: %+v", result)
}

func TestPreparePlatformReleaseSetConsumersBindsAllTrafficArtifacts(t *testing.T) {
	_, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	compiled := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, map[string]any{
		"intent": map[string]any{"generation": "consumer-intent", "scope": "global", "routes": []any{map[string]any{"hostname": "consumer.example", "upstream_url": "http://origin:8080", "enabled": true}}},
		"policy": map[string]any{"generation": "consumer-policy", "scope": "global", "minimum_healthy_edges": 1, "max_stale_seconds": 86400, "dependency_order": []string{"route", "tls", "dns"}},
	})
	mustStatus(t, compiled, http.StatusCreated)
	var result platformConfigCompileResponse
	mustDecodeJSON(t, compiled, &result)
	release := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+result.ReleaseArtifact.ID+"/release", admin, model.PlatformArtifactReleaseRequest{ReleaseChannel: model.PlatformArtifactReleaseChannelShadow, IdempotencyKey: "consumer-shadow", Reason: "prepare consumer expectations"}, http.StatusOK)
	var released model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, release, &released)
	prepared := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/release-set/prepare-consumers", admin, map[string]any{"release_set_id": result.ReleaseArtifact.ID, "artifact_release_id": released.Release.ID})
	if prepared.Code != http.StatusCreated || !strings.Contains(prepared.Body.String(), "expected_consumer_sets") {
		t.Fatalf("prepare: %d %s", prepared.Code, prepared.Body.String())
	}
	var body struct {
		Expected []model.PlatformExpectedConsumerSet `json:"expected_consumer_sets"`
	}
	mustDecodeJSON(t, prepared, &body)
	testkit.Requiref(t, len(body.Expected) == 3, "expected route, DNS and TLS sets, got %d", len(body.Expected))
	for _, set := range body.Expected {
		testkit.Requiref(t, !(set.ReleaseSetID != result.ReleaseArtifact.ID || set.ArtifactReleaseID != released.Release.ID || set.ExpectedGeneration == ""), "unbound expected set: %+v", set)
	}
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/release-set/prepare-consumers", admin, map[string]any{"release_set_id": result.ReleaseArtifact.ID, "artifact_release_id": released.Release.ID}, http.StatusCreated)
}

func TestPlatformArtifactAPIReleaseConsumerAndFailureContracts(t *testing.T) {
	t.Parallel()

	_, server, tenantKey, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRankingPolicy,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "rank_api_gen_1",
		Content:      map[string]any{"weights": map[string]any{"ttfb": 1, "error_rate": 2}},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	testkit.Requiref(t, !(created.Artifact.ContentHash == "" || created.Artifact.ScopeKey != "global"), "unexpected created artifact: %+v", created.Artifact)

	validate := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false}, http.StatusOK)
	var validation model.PlatformArtifactValidationResponse
	mustDecodeJSON(t, validate, &validation)
	testkit.Requiref(t, !(!validation.Pass || validation.Artifact.Status != model.PlatformArtifactStatusValidated), "expected persisted validation pass, got %+v", validation)

	seeded := seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	released := releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	testkit.Requiref(t, !(released.Release.Generation != created.Artifact.Generation ||
		released.Release.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		released.LKG == nil ||
		released.LKG.Generation != created.Artifact.Generation ||
		seeded.LKG == nil), "expected explicitly verified full release and LKG, seeded=%+v released=%+v", seeded, released)

	pull := mustJSONRequest(t, server, http.MethodGet, "/v1/platform-state/artifacts/edge_ranking_policy?scope_key=global", platformAdminKey, nil, http.StatusOK)
	var pulled model.PlatformStateArtifactResponse
	mustDecodeJSON(t, pull, &pulled)
	testkit.Require(t, !strings.Contains(pull.Body.String(), "current_rollback_message"), "default feed unexpectedly included historical proof")
	testkit.Requiref(t, !(pulled.Artifact == nil || pulled.Artifact.Generation != created.Artifact.Generation || pulled.LKG == nil), "expected active artifact and LKG in pull response, got %+v", pulled)

	heartbeatIssuedAt := time.Now().UTC().Add(-time.Second).Truncate(time.Millisecond)
	for suffix, want := range map[string]int{
		"channel=full&include_current_rollback_message=true":                           http.StatusOK,
		"channel=gray&include_current_rollback_message=true":                           http.StatusBadRequest,
		"include_current_rollback_message=maybe":                                       http.StatusBadRequest,
		"include_current_rollback_message=false&include_current_rollback_message=true": http.StatusBadRequest,
	} {
		got := performJSONRequest(t, server, http.MethodGet, "/v1/platform-state/artifacts/edge_ranking_policy?"+suffix, platformAdminKey, nil)
		if got.Code != want || strings.Contains(got.Body.String(), `"current_rollback_message":`) {
			t.Fatalf("normal forward selection %s: %d %s", suffix, got.Code, got.Body.String())
		}
	}
	heartbeat := performJSONRequest(t, server, http.MethodPost, "/v1/platform-state/consumers/heartbeat", platformAdminKey, model.PlatformConsumerHeartbeatRequest{
		ConsumerID:                "edge-worker-api-test",
		Component:                 "edge-worker",
		ArtifactKind:              model.PlatformArtifactKindEdgeRankingPolicy,
		ScopeKey:                  "global",
		ReleaseSetID:              "release-set-api-test",
		ExpectedConsumerSetID:     "expected-set-api-test",
		FencingToken:              9,
		ProtocolVersion:           model.PlatformConsumerProtocolVersionV1,
		SchemaVersion:             model.PlatformConsumerSchemaVersionV1,
		CompatibilityCapabilities: []string{"route-bundle-v1"},
		Sequence:                  3,
		IssuedAt:                  &heartbeatIssuedAt,
		Nonce:                     "nonce-value-api-1",
		GenerationSequence:        created.Artifact.GenerationSequence,
		EvidenceHash:              "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		DesiredGeneration:         created.Artifact.Generation,
		ActualGeneration:          created.Artifact.Generation,
		ApplyStatus:               "applied",
		ProbeStatus:               "passed",
	})
	mustStatus(t, heartbeat, http.StatusOK)
	if !strings.Contains(heartbeat.Body.String(), `"identity_verified":false`) {
		t.Fatalf("legacy admin heartbeat must be explicitly marked unverified, body=%s", heartbeat.Body.String())
	}
	consumers := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/artifacts/"+created.Artifact.ID+"/consumers", platformAdminKey, nil, http.StatusOK)
	var consumerResponse model.PlatformArtifactConsumersResponse
	mustDecodeJSON(t, consumers, &consumerResponse)
	testkit.Requiref(t, !(len(consumerResponse.Consumers) != 1 || consumerResponse.Consumers[0].ConsumerID != "edge-worker-api-test"), "expected heartbeat consumer, got %+v", consumerResponse.Consumers)
	consumer := consumerResponse.Consumers[0]
	testkit.Requiref(t, !(consumer.ReleaseSetID != "release-set-api-test" ||
		consumer.ExpectedConsumerSetID != "expected-set-api-test" ||
		consumer.FencingToken != 9 ||
		consumer.ProtocolVersion != model.PlatformConsumerProtocolVersionV1 ||
		consumer.SchemaVersion != model.PlatformConsumerSchemaVersionV1 ||
		consumer.Sequence != 3 ||
		consumer.IssuedAt == nil || !consumer.IssuedAt.Equal(heartbeatIssuedAt) ||
		consumer.GenerationSequence != created.Artifact.GenerationSequence ||
		consumer.EvidenceHash == "" ||
		consumer.IdentityVerified), "expected unverified shadow heartbeat envelope, got %+v", consumer)
	rejectedHeartbeat := performJSONRequest(t, server, http.MethodPost, "/v1/platform-state/consumers/heartbeat", tenantKey, model.PlatformConsumerHeartbeatRequest{
		ConsumerID:   "forged-edge-worker",
		ArtifactKind: model.PlatformArtifactKindEdgeRankingPolicy,
		ScopeKey:     "global",
	})
	mustStatus(t, rejectedHeartbeat, http.StatusForbidden)

	contracts := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/failure-contracts", platformAdminKey, nil, http.StatusOK)
	var contractList model.SubsystemFailureContractListResponse
	mustDecodeJSON(t, contracts, &contractList)
	testkit.Requiref(t, len(contractList.Contracts) >= 16, "expected critical subsystem contracts, got %d", len(contractList.Contracts))
}

func TestPlatformKernelBreakGlassRequiresExplicitScopeAndDualConfirmation(t *testing.T) {
	t.Parallel()

	s, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindTrafficSafetyPolicy,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "kernel-break-glass-api",
		Content:      map[string]any{"min_healthy_edges": 1},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)

	validRequest := model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		KernelBreakGlass: &model.PlatformKernelBreakGlassRequest{
			ExpiresAt:          time.Now().UTC().Add(5 * time.Minute),
			Confirmation:       platformsafety.KernelBreakGlassConfirmation,
			TargetConfirmation: created.Artifact.ID,
		},
		Reason: "test API emergency release",
	}
	forbidden := performJSONRequest(
		t,
		server,
		http.MethodPost,
		"/v1/admin/artifacts/"+created.Artifact.ID+"/release",
		platformAdminKey,
		validRequest,
	)
	mustStatus(t, forbidden, http.StatusForbidden)

	_, breakGlassKey, err := s.CreateAPIKey(app.TenantID, "kernel-break-glass", []string{
		"platform.admin",
		"artifact.kernel_break_glass",
	})
	mustNoErr(t, err)

	badConfirmation := validRequest
	badConfirmation.KernelBreakGlass = &model.PlatformKernelBreakGlassRequest{
		ExpiresAt:          time.Now().UTC().Add(5 * time.Minute),
		Confirmation:       "BYPASS",
		TargetConfirmation: created.Artifact.ID,
	}
	rejected := performJSONRequest(
		t,
		server,
		http.MethodPost,
		"/v1/admin/artifacts/"+created.Artifact.ID+"/release",
		breakGlassKey,
		badConfirmation,
	)
	mustStatus(t, rejected, http.StatusBadRequest)

	tooLong := validRequest
	tooLong.KernelBreakGlass = &model.PlatformKernelBreakGlassRequest{
		ExpiresAt:          time.Now().UTC().Add(platformsafety.KernelBreakGlassMaxTTL + time.Minute),
		Confirmation:       platformsafety.KernelBreakGlassConfirmation,
		TargetConfirmation: created.Artifact.ID,
	}
	rejected = performJSONRequest(
		t,
		server,
		http.MethodPost,
		"/v1/admin/artifacts/"+created.Artifact.ID+"/release",
		breakGlassKey,
		tooLong,
	)
	mustStatus(t, rejected, http.StatusBadRequest)

	accepted := performJSONRequest(
		t,
		server,
		http.MethodPost,
		"/v1/admin/artifacts/"+created.Artifact.ID+"/release",
		breakGlassKey,
		validRequest,
	)
	mustStatus(t, accepted, http.StatusOK)
	var released model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, accepted, &released)
	if released.Release.OverrideMode != model.PlatformArtifactOverrideModeKernelBreakGlass ||
		released.Release.OverrideExpiresAt == nil ||
		!stringSliceContains(released.Release.BypassedInvariants, platformsafety.InvariantArtifactValidated) ||
		!stringSliceContains(released.Release.BypassedInvariants, platformsafety.InvariantFullPinnedRollback) {
		t.Fatalf("unexpected break-glass release ledger: %+v", released.Release)
	}
}

func seedVerifiedPlatformArtifactAPI(t *testing.T, server *Server, platformAdminKey, artifactID string) model.PlatformArtifactReleaseResponse {
	t.Helper()
	release := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+artifactID+"/release", platformAdminKey, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		IdempotencyKey: "seed-" + artifactID,
		Reason:         "test initial shadow seed",
	})
	mustStatus(t, release, http.StatusOK)
	var released model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, release, &released)
	return verifyPlatformArtifactReleaseAPI(t, server, platformAdminKey, released.Release, true)
}

func releaseAndVerifyFullPlatformArtifactAPI(t *testing.T, server *Server, platformAdminKey, artifactID string) model.PlatformArtifactReleaseResponse {
	t.Helper()
	release := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+artifactID+"/release", platformAdminKey, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "full-" + artifactID,
		Reason:         "test full release",
	})
	mustStatus(t, release, http.StatusOK)
	var released model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, release, &released)
	return verifyPlatformArtifactReleaseAPI(t, server, platformAdminKey, released.Release, false)
}

func verifyPlatformArtifactReleaseAPI(t *testing.T, server *Server, platformAdminKey string, release model.PlatformArtifactRelease, allowInitial bool) model.PlatformArtifactReleaseResponse {
	t.Helper()
	verify := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifact-releases/"+release.ID+"/verify-lkg", platformAdminKey, model.PlatformArtifactVerifyLKGRequest{
		FencingToken:    release.FencingToken,
		Reason:          "test verification completed",
		AllowInitialLKG: allowInitial,
		Evidence: model.PlatformArtifactVerificationEvidence{
			ConsumerConvergence:        true,
			LocalProbe:                 true,
			PlatformEvidence:           true,
			WatchWindow:                true,
			BaselineMonotonic:          true,
			DatabaseRollbackCompatible: true,
			EvidenceRefs:               []string{"test:evidence"},
		},
	})
	mustStatus(t, verify, http.StatusOK)
	var verified model.PlatformArtifactReleaseResponse
	mustDecodeJSON(t, verify, &verified)
	return verified
}
