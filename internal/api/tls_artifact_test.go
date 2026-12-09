package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeTLSAskUsesVerifiedTLSArtifact(t *testing.T) {
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "tls-artifact-lkg-1",
		Content: map[string]any{
			"routes": []any{map[string]any{"hostname": "artifact.fugue.pro", "upstream_url": "http://artifact:8080"}},
			"certificates": []any{map[string]any{
				"hostname": "artifact.fugue.pro", "policy": "managed",
			}},
		},
	})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false}, http.StatusOK)
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	allowed, found, err := server.edgeTLSAskFromVerifiedArtifact("artifact.fugue.pro")
	testkit.Requiref(t, !(err != nil || !found || !allowed), "expected verified TLS artifact allow, allowed=%v found=%v err=%v", allowed, found, err)
	allowed, found, err = server.edgeTLSAskFromVerifiedArtifact("missing.fugue.pro")
	testkit.Requiref(t, !(err != nil || !found || allowed), "expected verified TLS artifact deny, allowed=%v found=%v err=%v", allowed, found, err)
}
