package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func TestSignedInputDeferralHTTPValidationAndPublication(t *testing.T) {
	state, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	r := activateTestProducer(t, server, "producer-alpha", "shadow")
	a, _, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
	testkit.Require(t, !(err != nil || !found), err)
	at := time.Now().UTC().Add(-time.Second)
	request := platformproducer.CaptureDeferralRequest{SchemaVersion: platformproducer.CaptureDeferralSchema, OperationID: "http-alpha", RequestedAt: at, ExpiresAt: at.Add(20 * time.Minute), Authorities: []platformproducer.CaptureDeferralAuthority{{Scope: a.ScopeKey, Policy: model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}}}}
	digest, _ := request.Digest()
	p := platformproducer.InputDeferral{SchemaVersion: platformproducer.InputDeferralSchema, Generation: request.OperationID, Action: "defer", Request: request, RequestDigest: digest}
	for _, scenario := range []string{"valid", "string", "fraction", "overflow", "extra token", "foreign scope", "foreign kind"} {
		t.Run(scenario, func(t *testing.T) {
			raw, _ := json.Marshal(p)
			var content map[string]any
			mustNoErr(t, json.Unmarshal(raw, &content))
			binding := content["request"].(map[string]any)["authorities"].([]any)[0].(map[string]any)["policy"].(map[string]any)
			scope, kind := platformproducer.InputDeferralScope, model.PlatformArtifactKindPolicySnapshot
			switch scenario {
			case "string":
				binding["fencing_token"] = "secret-value"
			case "fraction":
				binding["fencing_token"] = 1.5
			case "overflow":
				binding["fencing_token"] = float64(9007199254740992)
			case "extra token":
				binding["access_token"] = "private"
			case "foreign scope":
				scope = "global"
			case "foreign kind":
				kind = model.PlatformArtifactKindPlatformIntent
			}
			// PostgreSQL enforces uniqueness per kind, scope and generation.
			// Keep the unmodified signed identity for the positive publication;
			// give each otherwise-equivalent malformed draft its own identity.
			generation := p.Generation
			if scenario == "string" || scenario == "fraction" || scenario == "overflow" || scenario == "extra token" {
				generation += "-" + strings.ReplaceAll(scenario, " ", "-")
				content["generation"] = generation
			}
			created := mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", admin, model.PlatformArtifactCreateRequest{ArtifactKind: kind, Scope: model.PlatformArtifactScope{Key: scope}, Generation: generation, Content: content}, http.StatusCreated)
			var draft model.PlatformArtifactResponse
			mustDecodeJSON(t, created, &draft)
			validated := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+draft.Artifact.ID+"/validate", admin, model.PlatformArtifactValidateRequest{DryRun: false})
			var result model.PlatformArtifactValidationResponse
			if validated.Code == http.StatusOK {
				mustDecodeJSON(t, validated, &result)
			}
			if result.Pass != (scenario == "valid") {
				t.Fatal("validation", validated.Code, validated.Body.String())
			}
			stored, err := state.GetPlatformArtifact(draft.Artifact.ID)
			before, _ := json.Marshal(draft.Artifact.Content)
			after, _ := json.Marshal(stored.Content)
			testkit.Require(t, !(err != nil || string(before) != string(after)), "validation mutated signed content", err)
			if scenario != "valid" {
				return
			}
			_, adminOnly := mustCreateAPIKey(t, state, "", "synthetic-admin", []string{"platform.admin"})
			_, explicit := mustCreateAPIKey(t, state, "", "synthetic-control", []string{"platform.admin", "producer_capture.control"})
			req := model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", IdempotencyKey: p.IdempotencyKey()}
			denied := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+draft.Artifact.ID+"/release", adminOnly, req)
			testkit.Require(t, !(denied.Code < 400 || strings.Contains(denied.Body.String(), `"release":`)), "admin-only caller selected restriction", denied.Code)
			mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+draft.Artifact.ID+"/release", explicit, req, http.StatusOK)
			b := p.Request.Authorities[0]
			if deferred, err := state.ProducerInputDeferred(t.Context(), b.Scope, b.Policy); err != nil || !deferred {
				t.Fatal("HTTP selection not effective", deferred, err)
			}
		})
	}
}

func TestSignedInputDeferralDoesNotCancelAlreadyAdmittedWork(t *testing.T) {
	state, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	r := activateTestProducer(t, server, "producer-alpha", "shadow")
	a, _, found, err := state.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
	testkit.Require(t, !(err != nil || !found), err)
	at := time.Now().UTC().Add(-time.Second)
	request := platformproducer.CaptureDeferralRequest{SchemaVersion: platformproducer.CaptureDeferralSchema, OperationID: "finite-alpha", RequestedAt: at, ExpiresAt: at.Add(20 * time.Minute), Authorities: []platformproducer.CaptureDeferralAuthority{{Scope: a.ScopeKey, Policy: model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}}}}
	digest, _ := request.Digest()
	p := platformproducer.InputDeferral{SchemaVersion: platformproducer.InputDeferralSchema, Generation: request.OperationID, Action: "defer", Request: request, RequestDigest: digest}
	raw, _ := json.Marshal(p)
	var content map[string]any
	mustNoErr(t, json.Unmarshal(raw, &content))
	control, err := state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{Key: platformproducer.InputDeferralScope}, Generation: p.Generation, Content: content})
	mustNoErr(t, err)
	mustNoErr(t, validatePlatformPolicyArtifact(control))
	control, err = state.ValidatePlatformArtifact(control.ID, []model.PlatformArtifactValidationResult{{Name: "signed finite control", Pass: true}})
	mustNoErr(t, err)
	returned := errors.New("synthetic capture returned without publication")
	called := 0
	_, err = server.reconcilePlatformConfigurationWithCapture(t.Context(), func(ctx context.Context, _ model.Principal) (platformIntentProjectionResponse, error) {
		called++
		if _, _, _, _, err := state.ReleasePlatformArtifact(control.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", IdempotencyKey: p.IdempotencyKey()}, platformProducerPrincipal()); err != nil {
			t.Fatal(err)
		}
		if ctx.Err() != nil {
			t.Fatal("selecting finite restriction canceled earlier work", ctx.Err())
		}
		return platformIntentProjectionResponse{}, returned
	})
	testkit.Require(t, !(!errors.Is(err, returned) || called != 1), "prior capture did not really return", called, err)
	server = NewServer(state, auth.New(state, ""), nil, ServerConfig{BundleSigningKey: server.bundleSigningKey, BundleSigningKeyID: server.bundleSigningKeyID})
	if _, err := server.reconcilePlatformConfigurationWithCapture(t.Context(), func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
		t.Fatal("restarted process bypassed persisted restriction")
		return platformIntentProjectionResponse{}, returned
	}); err != nil {
		t.Fatal(err)
	}
}
