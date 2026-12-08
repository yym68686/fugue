package api

import (
	"net/http"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestProducerReconfigurationAPIRejectsNullAndForeignArtifactWithoutWrites(t *testing.T) {
	st, s, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	artifact := createTestStaticIntent(t, s, "reconfiguration-api", "http://origin:8080")
	path := "/v1/admin/artifacts/" + artifact.ID + "/release"
	for _, body := range []map[string]any{
		{"release_channel": "shadow", "producer_reconfiguration": nil},
		{"release_channel": "shadow", "producer_reconfiguration": map[string]any{}},
		{"release_channel": "shadow", "producer_reconfiguration": map[string]any{"unrecognized": true}},
		{"release_channel": "shadow", "dns_publication_precondition": nil},
		{"release_channel": "shadow", "dns_publication_precondition": map[string]any{}},
		{"release_channel": "shadow", "dns_publication_precondition": map[string]any{"unrecognized": true}},
	} {
		mustJSONRequest(t, s, http.MethodPost, path, admin, body, http.StatusBadRequest)
	}
	mustJSONRequest(t, s, http.MethodPost, path, tenant, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", ProducerReconfiguration: &model.PlatformProducerReconfiguration{}}, http.StatusForbidden)
	mustJSONRequest(t, s, http.MethodPost, path, tenant, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow", DNSPublicationPrecondition: &model.PlatformDNSPublicationPrecondition{}}, http.StatusForbidden)
	ledger, err := st.ListPlatformReleaseMessages(artifact.ArtifactKind, artifact.ScopeKey, time.Time{}, 100)
	if err != nil || len(ledger) != 0 {
		t.Fatal("rejected requests wrote release messages", err)
	}
}
