package main

import (
	"strings"
	"testing"

	"fugue/internal/testkit"
	"github.com/getkin/kin-openapi/openapi3"
)

func TestInferAuthKindRecognizesPlatformComponentBearer(t *testing.T) {
	t.Parallel()

	security := openapi3.SecurityRequirements{
		openapi3.SecurityRequirement{"PlatformComponentBearerAuth": []string{}},
	}
	got, err := inferAuthKind(&openapi3.T{}, &openapi3.Operation{Security: &security})
	testkit.NoErrf(t, err, "infer platform component auth: %v", err)
	testkit.Requiref(t, got == "platform-component", "expected platform-component auth, got %q", got)
}

func TestInferAuthKindRejectsCombinedBearerSchemes(t *testing.T) {
	t.Parallel()

	security := openapi3.SecurityRequirements{
		openapi3.SecurityRequirement{
			"BearerAuth":                  []string{},
			"PlatformComponentBearerAuth": []string{},
		},
	}
	if _, err := inferAuthKind(&openapi3.T{}, &openapi3.Operation{Security: &security}); err == nil {
		t.Fatal("combined bearer schemes must be rejected")
	}
}

func TestRenderRoutesUsesPlatformComponentMiddleware(t *testing.T) {
	t.Parallel()

	rendered, err := renderRoutesFile([]routeDefinition{{
		Method:      "POST",
		Path:        "/v1/platform-state/consumers/trusted-heartbeat",
		Pattern:     "POST /v1/platform-state/consumers/trusted-heartbeat",
		OperationID: "trustedPlatformConsumerHeartbeat",
		HandlerName: "handleTrustedPlatformConsumerHeartbeat",
		Auth:        "platform-component",
	}})
	testkit.NoErrf(t, err, "render routes: %v", err)
	testkit.Requiref(t, strings.Contains(string(rendered), "s.auth.RequirePlatformComponent(http.HandlerFunc(s.handleTrustedPlatformConsumerHeartbeat))"), "generated route did not use platform component middleware:\n%s", rendered)
}

func TestRenderRoutesUsesDedicatedEdgeRouteIntentMiddleware(t *testing.T) {
	t.Parallel()
	security := openapi3.SecurityRequirements{openapi3.SecurityRequirement{"EdgeRouteIntentComponentBearerAuth": []string{}}}
	auth, err := inferAuthKind(&openapi3.T{}, &openapi3.Operation{Security: &security})
	testkit.Requiref(t, !(err != nil || auth != "edge-route-intent-component"), "infer dedicated route intent auth: %q %v", auth, err)
	rendered, err := renderRoutesFile([]routeDefinition{{Method: "GET", Path: "/v1/edge/route-intents", Pattern: "GET /v1/edge/route-intents", OperationID: "edgeRouteIntents", HandlerName: "handleEdgeRouteIntents", Auth: auth}})
	testkit.Requiref(t, !(err != nil || !strings.Contains(string(rendered), "s.auth.RequireEdgeRouteIntentComponent(http.HandlerFunc(s.handleEdgeRouteIntents))")), "dedicated route middleware was not generated: %v\n%s", err, rendered)
}

func TestRetiredOrUnknownAuthCannotGenerateAnUnauthenticatedRoute(t *testing.T) {
	for _, scheme := range []string{"PendingRootPodBearerAuth", "UnknownBearerAuth"} {
		security := openapi3.SecurityRequirements{{scheme: {}}}
		if _, err := inferAuthKind(&openapi3.T{}, &openapi3.Operation{Security: &security}); err == nil {
			t.Fatalf("unsupported authentication scheme accepted: %s", scheme)
		}
	}
}
