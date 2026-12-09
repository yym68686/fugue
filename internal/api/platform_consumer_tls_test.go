package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
)

func TestCellCertificateReferenceAllowsSharedHostnamePlatformPaths(t *testing.T) {
	host := "shared.example.test"
	artifact := model.PlatformArtifact{Content: map[string]any{"certificates": []any{map[string]any{"hostname": host, "policy": "custom-domain", "app_id": "app-one", "tenant_id": "tenant-one"}}}}
	bundle := model.EdgeRouteBundle{Routes: []model.EdgeRouteBinding{
		{Hostname: host, PathPrefix: "/api", TLSPolicy: "platform", RoutePolicy: model.EdgeRoutePolicyEnabled},
		{Hostname: host, PathPrefix: "/", TLSPolicy: "custom-domain", AppID: "app-one", TenantID: "tenant-one", RoutePolicy: model.EdgeRoutePolicyEnabled},
	}, TLSAllowlist: []model.EdgeTLSAllowlistEntry{{Hostname: host, Status: model.AppDomainStatusVerified, AppID: "app-one", TenantID: "tenant-one"}}}
	testkit.NoErr(t, testkit.Err(certificateReferenceForRoutes(artifact, bundle, host)), "unrelated platform path invalidated the signed custom-domain owner")
	artifact.Content["certificates"] = []any{map[string]any{"hostname": host, "policy": "platform"}}
	testkit.NoErr(t, testkit.Err(certificateReferenceForRoutes(artifact, bundle, host)), "shared hostname reference lost the signed custom-domain owner")
	bundle.Routes[1].TenantID = "foreign"
	testkit.WantErr(t, testkit.Err(certificateReferenceForRoutes(artifact, bundle, host)), "foreign custom-domain route owner accepted")
}

func assertCellCertificateAccess(t *testing.T, s *Server, app model.App, parent model.PlatformArtifact, release model.PlatformArtifactRelease, allowed bool) {
	t.Helper()
	s.auth.PlatformComponentIdentityKeyring = edgeRouteIntentTestKeyring()
	sets, err := s.store.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID, ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig})
	testkit.Require(t, !(err != nil || len(sets) != 1), "TLS expectation", err)
	child := testkit.Must(s.consumerAssignmentChild(parent, model.PlatformArtifactKindCaddyRouteConfig))(t)
	base := "/v1/platform-state/consumers/artifacts/" + child.ID + "/tls/"
	path := base + "private.example.net?expected_consumer_set_id=" + sets[0].ID
	issue := func(component, node, cell string) string {
		t.Helper()
		token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(edgeRouteIntentTestKeyring(), platformcontrol.PlatformComponentIdentityClaims{CredentialID: "cell-certificate-worker", Component: component, NodeID: node, AuthorityID: cell, ScopeKey: "authority-cell:" + cell, ArtifactKinds: []string{model.PlatformArtifactKindCaddyRouteConfig}}, time.Now().UTC(), time.Minute))(t)
		return token
	}
	token := issue(model.PlatformConsumerComponentEdgeWorker, "edge-a", "cell-a")
	read := func(token, path string, status int) {
		t.Helper()
		response := performJSONRequest(t, s, http.MethodGet, path, token, nil)
		if response.Code != status {
			t.Fatalf("certificate response %d want %d: %s", response.Code, status, response.Body.String())
		}
		testkit.Require(t, response.Header().Get("Cache-Control") == "private, no-store", "certificate response is cacheable")
		testkit.Require(t, strings.Contains(response.Body.String(), "synthetic-private-key") == (status == http.StatusOK), "certificate disclosure does not match authorization")
	}
	if !allowed {
		read(token, path, http.StatusNotFound)
		return
	}
	read(token, path, http.StatusOK)
	read(token, path+"&expected_consumer_set_id="+sets[0].ID, http.StatusBadRequest)
	read(token, base+"foreign.example.net?expected_consumer_set_id="+sets[0].ID, http.StatusNotFound)
	read(token, base+"private.example.net?expected_consumer_set_id=foreign", http.StatusNotFound)
	read(issue(model.PlatformConsumerComponentEdgeWorker, "edge-other", "cell-a"), path, http.StatusNotFound)
	read(issue(model.PlatformConsumerComponentEdgeWorker, "edge-a", "cell-other"), path, http.StatusNotFound)
	domain := testkit.Must(s.store.GetAppDomain("private.example.net"))(t)
	changed := domain
	changed.Status = model.AppDomainStatusPending
	testkit.NoErr(t, testkit.Err(s.store.PutAppDomain(changed)))
	read(token, path, http.StatusNotFound)
	testkit.NoErr(t, testkit.Err(s.store.PutAppDomain(domain)))
	cert := testkit.Must(s.store.GetEdgeTLSCertificate(domain.Hostname))(t)
	changedCert := cert
	changedCert.TenantID = "foreign-tenant"
	testkit.NoErr(t, testkit.Err(s.store.PutEdgeTLSCertificate(changedCert)))
	read(token, path, http.StatusNotFound)
	testkit.NoErr(t, testkit.Err(s.store.PutEdgeTLSCertificate(cert)))
	read(token, path, http.StatusOK)
}
