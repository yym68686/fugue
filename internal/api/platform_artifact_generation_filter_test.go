package api

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"testing"
)

func TestPlatformArtifactListAcceptsExactGenerationFilter(t *testing.T) {
	state, server, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	for _, generation := range []string{"target-generation", "later-generation"} {
		testkit.NoErr(t, testkit.Err(state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "authority-cell:cell-filter"}, Generation: generation, Content: map[string]any{"fixture": generation}})))
	}
	path := "/v1/admin/artifacts?kind=platform_intent&scope=authority-cell:cell-filter&generation=target-generation&limit=1"
	response := mustJSONRequest(t, server, http.MethodGet, path, admin, nil, http.StatusOK)
	var result model.PlatformArtifactListResponse
	mustDecodeJSON(t, response, &result)
	testkit.Require(t, !(len(result.Artifacts) != 1 || result.Artifacts[0].Generation != "target-generation" || result.Artifacts[0].Content["fixture"] != "target-generation"), "generation query was ignored or full content lost")
	response = mustJSONRequest(t, server, http.MethodGet, path, tenant, nil, http.StatusForbidden)
}
