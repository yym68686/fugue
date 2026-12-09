package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
)

func TestCompilePlatformConfigPersistsLineageAndReleaseSet(t *testing.T) {
	_, server, tenantKey, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	request := map[string]any{
		"intent": map[string]any{
			"generation": "intent-api-0001",
			"scope":      "global",
			"routes": []any{map[string]any{
				"hostname": "app.fugue.pro", "upstream_url": "http://app:8080", "enabled": true,
			}},
		},
		"policy": map[string]any{
			"generation":            "policy-api-0001",
			"scope":                 "global",
			"require_tls_ready":     true,
			"minimum_healthy_edges": 1,
			"dependency_order":      []string{"route", "tls", "dns"},
		},
		"input_snapshot": map[string]any{"topology_revision": "topology-api-1"},
	}
	compiled := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", platformAdminKey, request, http.StatusCreated)
	var response struct {
		Lineage         map[string]any         `json:"lineage"`
		ReleaseSet      map[string]any         `json:"release_set"`
		RouteArtifact   model.PlatformArtifact `json:"route_artifact"`
		ReleaseArtifact model.PlatformArtifact `json:"release_artifact"`
	}
	mustDecodeJSON(t, compiled, &response)
	testkit.Requiref(t, !(response.Lineage["intent_digest"] == "" || response.Lineage["policy_digest"] == "" || response.Lineage["compiler_version"] == ""), "lineage missing from compile response: %+v", response.Lineage)
	testkit.Requiref(t, !(response.RouteArtifact.Metadata["intent_digest"] == "" || response.RouteArtifact.Metadata["policy_digest"] == ""), "route artifact missing lineage metadata: %+v", response.RouteArtifact.Metadata)
	testkit.Requiref(t, response.ReleaseArtifact.ArtifactKind == model.PlatformArtifactKindReleaseSet, "expected release set artifact, got %+v", response.ReleaseArtifact)
	testkit.Require(t, len(response.ReleaseSet) != 0, "release set response is empty")

	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/artifacts/"+response.RouteArtifact.ID+"/lineage", platformAdminKey, nil, http.StatusOK)
	releaseLineage := performJSONRequest(t, server, http.MethodGet, "/v1/admin/artifacts/"+response.ReleaseArtifact.ID+"/lineage", platformAdminKey, nil)
	if releaseLineage.Code != http.StatusOK || !strings.Contains(releaseLineage.Body.String(), `"dependencies"`) {
		t.Fatalf("release set lineage must expose child dependencies: %d %s", releaseLineage.Code, releaseLineage.Body.String())
	}
	if forbidden := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", tenantKey, request); forbidden.Code != http.StatusForbidden {
		t.Fatalf("tenant key must not compile platform config, got %d body=%s", forbidden.Code, forbidden.Body.String())
	}
}

func TestReleaseSetInvariantRequiresTrafficArtifactGroup(t *testing.T) {
	valid := model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindReleaseSet,
		Content: map[string]any{
			"artifact_ids":   []any{"route-1", "dns-1", "tls-1"},
			"artifact_kinds": []any{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindDNSAnswerBundle, model.PlatformArtifactKindCaddyRouteConfig},
			"lineage":        map[string]any{"intent_digest": "sha256:intent", "policy_digest": "sha256:policy"},
		},
	}
	if result := platformArtifactInvariantValidation(valid); !result.Pass {
		t.Fatalf("valid traffic release set rejected: %+v", result)
	}
	valid.Content["artifact_kinds"] = []any{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindDNSAnswerBundle}
	if result := platformArtifactInvariantValidation(valid); result.Pass {
		t.Fatalf("incomplete traffic release set unexpectedly passed: %+v", result)
	}
}

func TestReleaseSetReferenceValidationRequiresExistingValidatedChildren(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	artifact := model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindReleaseSet,
		Scope:        model.PlatformArtifactScope{ScopeType: "global", Key: "global"},
		Generation:   "release-invalid-reference",
		Content: map[string]any{
			"artifact_ids":   []any{"missing-route"},
			"artifact_kinds": []any{model.PlatformArtifactKindEdgeRouteBundle},
		},
		Metadata: map[string]string{"intent_digest": "sha256:intent", "policy_digest": "sha256:policy"},
	}
	result := server.validateReleaseSetReferences(artifact)
	testkit.Requiref(t, !(result.Pass || !strings.Contains(result.Message, "unknown artifact")), "expected missing child rejection, got %+v", result)
}

func TestReleaseSetPromotionRejectsMissingChildren(t *testing.T) {
	stateStore, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	artifact, err := stateStore.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindReleaseSet,
		Scope:        model.PlatformArtifactScope{ScopeType: "global", Key: "global"},
		Generation:   "release-promotion-invalid-reference",
		Content: map[string]any{
			"artifact_ids":   []any{"missing-route"},
			"artifact_kinds": []any{model.PlatformArtifactKindEdgeRouteBundle},
		},
		Metadata: map[string]string{"intent_digest": "sha256:intent", "policy_digest": "sha256:policy"},
	})
	mustNoErr(t, err)
	response := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+artifact.ID+"/release", platformAdminKey, map[string]any{
		"release_channel": "full",
		"idempotency_key": "release-invalid-reference",
	})
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "unknown artifact") {
		t.Fatalf("expected missing child rejection at promotion, got %d body=%s", response.Code, response.Body.String())
	}
}

func TestCompilePlatformConfigFailurePreservesPreviousImmutableArtifacts(t *testing.T) {
	stateStore, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	request := map[string]any{
		"intent": map[string]any{
			"generation": "compile-recovery-intent-1",
			"scope":      "global",
			"routes": []any{map[string]any{
				"hostname": "stable.fugue.pro", "upstream_url": "http://stable:8080", "enabled": true,
			}},
		},
		"policy": map[string]any{
			"generation":            "compile-recovery-policy-1",
			"scope":                 "global",
			"require_tls_ready":     true,
			"minimum_healthy_edges": 1,
			"dependency_order":      []string{"route", "tls", "dns"},
		},
		"input_snapshot": map[string]any{"topology_revision": "compile-recovery-topology-1"},
	}
	first := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", platformAdminKey, request, http.StatusCreated)
	var firstResponse struct {
		RouteArtifact model.PlatformArtifact `json:"route_artifact"`
	}
	mustDecodeJSON(t, first, &firstResponse)

	request["intent"].(map[string]any)["routes"] = []any{map[string]any{
		"hostname": "changed.fugue.pro", "upstream_url": "http://changed:8080", "enabled": true,
	}}
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", platformAdminKey, request, http.StatusConflict)
	retained, err := stateStore.GetPlatformArtifact(firstResponse.RouteArtifact.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, retained.Content["routes"].([]any)[0].(map[string]any)["hostname"] == "stable.fugue.pro", "failed compile changed retained artifact: %+v", retained.Content)
}

func TestPolicyArtifactValidationUsesTypedPolicySchema(t *testing.T) {
	artifact := model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot,
		Content:      map[string]any{"generation": "policy-invalid", "dependency_order": []any{"route", "route"}},
		Metadata:     map[string]string{},
	}
	if err := validatePlatformPolicyArtifact(artifact); err == nil || !strings.Contains(err.Error(), "policy snapshot is invalid") {
		t.Fatalf("expected typed policy validation failure, got %v", err)
	}
}

func TestPlatformPolicyLKGBindsVerifiedTypedArtifact(t *testing.T) {
	t.Parallel()
	_, server, tenantKey, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-config/policy-lkg", platformAdminKey, nil, http.StatusNotFound)
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "policy-lkg-api-1",
		Content: map[string]any{
			"generation": "policy-lkg-api-1", "scope": "global", "require_route_ready": true,
			"minimum_healthy_edges": 1, "dependency_order": []any{"route", "tls", "dns"},
		},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false}, http.StatusOK)
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	response := performJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-config/policy-lkg", platformAdminKey, nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), created.Artifact.ID) || !strings.Contains(response.Body.String(), "policy-lkg-api-1") {
		t.Fatalf("unexpected policy LKG response: %d %s", response.Code, response.Body.String())
	}
	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-config/policy-lkg", tenantKey, nil, http.StatusForbidden)
	candidate := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "policy-lkg-api-2",
		Content: map[string]any{
			"generation": "policy-lkg-api-2", "scope": "global", "dependency_order": []any{"route", "route"},
		},
	})
	mustStatus(t, candidate, http.StatusCreated)
	var draft model.PlatformArtifactResponse
	mustDecodeJSON(t, candidate, &draft)
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+draft.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false}, http.StatusConflict)
	retained := performJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-config/policy-lkg", platformAdminKey, nil)
	if retained.Code != http.StatusOK || retained.Body.String() != response.Body.String() {
		t.Fatalf("failed candidate changed verified policy: %d %s", retained.Code, retained.Body.String())
	}
	server.bundleRevokedKeyIDs = append(server.bundleRevokedKeyIDs, created.Artifact.Provenance.KeyID)
	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/platform-config/policy-lkg", platformAdminKey, nil, http.StatusServiceUnavailable)
}

func TestEnvironmentImportPersistsValidatedIntentWithoutPromotion(t *testing.T) {
	state, server, tenantKey, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	t.Setenv("FUGUE_PLATFORM_ROUTES_JSON", `{"routes":[{"hostname":"import.example","upstream_url":"http://import:8080"}]}`)
	t.Setenv("FUGUE_DNS_STATIC_RECORDS_JSON", `{"records":[{"name":"import.example","type":"A","values":["192.0.2.20"]}]}`)
	response := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/import-env", admin, map[string]any{"generation": "env-import-api-1"})
	if response.Code != http.StatusCreated || !strings.Contains(response.Body.String(), "env-migration") {
		t.Fatalf("expected immutable import draft, got %d %s", response.Code, response.Body.String())
	}
	var result struct {
		Artifact model.PlatformArtifact `json:"artifact"`
	}
	mustDecodeJSON(t, response, &result)
	testkit.Requiref(t, !(result.Artifact.Status != model.PlatformArtifactStatusValidated || result.Artifact.ArtifactKind != model.PlatformArtifactKindPlatformIntent), "import draft was not validated platform intent: %+v", result.Artifact)
	if _, err := state.GetPlatformLKG(model.PlatformArtifactKindPlatformIntent, "global"); err != nil {
		t.Fatal(err)
	}
	if lkg, _ := state.GetPlatformLKG(model.PlatformArtifactKindPlatformIntent, "global"); lkg != nil {
		t.Fatal("import must not promote a PlatformIntent LKG")
	}
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/import-env", tenantKey, map[string]any{"generation": "env-import-api-tenant"}, http.StatusForbidden)
}

func TestCompilePlatformConfigFromValidatedArtifactsOnly(t *testing.T) {
	_, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	intentResponse := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", admin, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global"}, Generation: "intent-artifact-input-1",
		Content: map[string]any{"schema_version": "fugue.platform.config/v1", "generation": "intent-artifact-input-1", "scope": "global", "routes": []any{map[string]any{"hostname": "artifact-input.example", "upstream_url": "http://origin:8080", "enabled": true}}},
	})
	policyResponse := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", admin, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global"}, Generation: "policy-artifact-input-1",
		Content: map[string]any{"schema_version": "fugue.platform.config/v1", "generation": "policy-artifact-input-1", "scope": "global", "minimum_healthy_edges": 1, "max_stale_seconds": 86400, "dependency_order": []any{"route", "tls", "dns"}},
	})
	var intent, policy model.PlatformArtifactResponse
	mustDecodeJSON(t, intentResponse, &intent)
	mustDecodeJSON(t, policyResponse, &policy)
	for _, artifact := range []model.PlatformArtifactResponse{intent, policy} {
		mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+artifact.Artifact.ID+"/validate", admin, map[string]any{"dry_run": false}, http.StatusOK)
	}
	mustNoErr(t, validatePlatformIntentArtifact(intent.Artifact))
	mustNoErr(t, validatePlatformPolicyArtifact(policy.Artifact))
	compiled := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile-from-artifacts", admin, map[string]any{"intent_artifact_id": intent.Artifact.ID, "policy_artifact_id": policy.Artifact.ID})
	if compiled.Code != http.StatusCreated || !strings.Contains(compiled.Body.String(), "artifact-input.example") {
		t.Fatalf("artifact compiler failed: %d %s", compiled.Code, compiled.Body.String())
	}
	var firstReplay platformConfigCompileResponse
	mustDecodeJSON(t, compiled, &firstReplay)
	repeated := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile-from-artifacts", admin, map[string]any{"intent_artifact_id": intent.Artifact.ID, "policy_artifact_id": policy.Artifact.ID}, http.StatusCreated)
	var secondReplay platformConfigCompileResponse
	mustDecodeJSON(t, repeated, &secondReplay)
	testkit.Requiref(t, !(firstReplay.RouteArtifact.ID != secondReplay.RouteArtifact.ID || firstReplay.DNSArtifact.ID != secondReplay.DNSArtifact.ID || firstReplay.ReleaseArtifact.ID != secondReplay.ReleaseArtifact.ID), "replay created mutable duplicate artifacts: %s/%s vs %s/%s", firstReplay.RouteArtifact.ID, firstReplay.ReleaseArtifact.ID, secondReplay.RouteArtifact.ID, secondReplay.ReleaseArtifact.ID)
	server.bundleRevokedKeyIDs = append(server.bundleRevokedKeyIDs, intent.Artifact.Provenance.KeyID)
	before, err := server.store.ListPlatformArtifacts(model.PlatformArtifactFilter{Limit: 100})
	mustNoErr(t, err)
	revoked := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile-from-artifacts", admin, map[string]any{
		"intent_artifact_id": intent.Artifact.ID, "policy_artifact_id": policy.Artifact.ID,
		"runtime_snapshot": map[string]any{"intent_generation": intent.Artifact.Generation, "policy_generation": policy.Artifact.Generation, "facts": map[string]any{"topology_revision": "revoked-input-must-not-compile"}},
	})
	mustStatus(t, revoked, http.StatusConflict)
	after, err := server.store.ListPlatformArtifacts(model.PlatformArtifactFilter{Limit: 100})
	testkit.Requiref(t, !(err != nil || len(after) != len(before)), "rejected inputs created artifacts: %d -> %d, %v", len(before), len(after), err)
	draft := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", admin, model.PlatformArtifactCreateRequest{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global"}, Generation: "intent-draft-input-1", Content: map[string]any{"schema_version": "fugue.platform.config/v1", "generation": "intent-draft-input-1"}})
	var draftResponse model.PlatformArtifactResponse
	mustDecodeJSON(t, draft, &draftResponse)
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile-from-artifacts", admin, map[string]any{"intent_artifact_id": draftResponse.Artifact.ID, "policy_artifact_id": policy.Artifact.ID}, http.StatusConflict)
}

func TestPlatformIntentArtifactValidationUsesTypedIntentSchema(t *testing.T) {
	artifact := model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindPlatformIntent,
		Content:      map[string]any{"generation": "intent-invalid", "routes": []any{map[string]any{"hostname": "duplicate", "upstream_url": "http://one"}, map[string]any{"hostname": "duplicate", "upstream_url": "http://two"}}},
		Metadata:     map[string]string{},
	}
	if err := validatePlatformIntentArtifact(artifact); err == nil || !strings.Contains(err.Error(), "platform intent is invalid") {
		t.Fatalf("expected typed intent validation failure, got %v", err)
	}
}

func TestReleaseSetConvergenceBlocksRequiredConsumers(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	set, err := platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{
		ReleaseSetID: "release-set-convergence", ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope: model.PlatformArtifactScope{ScopeType: "global"}, ScopeKey: "global", Generation: "route-1", Revision: 1,
		Topology: platformcontrol.ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "edge-1", EdgeGroupID: "group-1", Country: "US"}}},
	})
	mustNoErr(t, err)
	if _, err := s.CreatePlatformExpectedConsumerSet(set); err != nil {
		t.Fatalf("create expected set: %v", err)
	}
	result := server.validateReleaseSetConvergence(context.Background(), model.PlatformArtifact{ID: "release-set-convergence"})
	testkit.Requiref(t, !(result.Pass || !strings.Contains(result.Message, "have not converged")), "expected convergence block, got %+v", result)
}

func TestPlatformArtifactContentContainsHostname(t *testing.T) {
	content := map[string]any{"routes": []any{map[string]any{"hostname": "Example.Fugue.Pro."}}, "nested": map[string]any{"certificates": []any{map[string]any{"hostname": "tls.fugue.pro"}}}}
	testkit.Requiref(t, !(!platformArtifactContentContainsHostname(content, "example.fugue.pro") || !platformArtifactContentContainsHostname(content, "tls.fugue.pro") || platformArtifactContentContainsHostname(content, "missing.fugue.pro")), "hostname lineage content scan returned an unexpected result")
}
