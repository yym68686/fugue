package api

import (
	"context"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
	"net/http"
	"reflect"
	"testing"
)

func TestPinnedApplicationDomainsIgnoreAmbientConfiguration(t *testing.T) {
	state, s, _, admin, app, _ := setupAppDomainTestServerWithDomains(t, "apps.example.test")
	s.reservedAppHosts["reserved.customer.test"] = struct{}{}
	for _, host := range []string{"owned.apps.example.test", "alias.customer.test", "reserved.customer.test"} {
		testkit.NoErr(t, testkit.Err(state.PutAppDomain(model.AppDomain{AppID: app.ID, TenantID: app.TenantID, Hostname: host, Status: model.AppDomainStatusVerified, DNSStatus: model.AppDomainDNSStatusReady, TLSStatus: model.AppDomainTLSStatusReady})))
	}
	// A ready status cannot substitute for a certificate belonging to
	// the exact external binding. Register both external names so that
	// only the pinned namespace can exclude the reserved one below.
	before := testkit.Must(s.capturePlatformIntent(context.Background(), platformProducerPrincipal()))(t)
	for _, route := range before.Intent.Routes {
		if route.Hostname == "alias.customer.test" {
			t.Fatal("unenrolled external alias reached the serving projection")
		}
	}
	for _, host := range []string{"alias.customer.test", "reserved.customer.test"} {
		cert, key, meta := generateTestTLSCertificateBundle(t, host)
		_, err := state.PutEdgeTLSCertificate(model.EdgeTLSCertificate{
			Hostname: host, TenantID: app.TenantID, AppID: app.ID, CertificatePEM: cert, PrivateKeyPEM: key, MetadataJSON: meta,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	old := testkit.Must(s.capturePlatformIntent(context.Background(), platformProducerPrincipal()))(t)
	imported := testkit.Must(s.importPlatformEnvironment(map[string]string{}, "domains"))(t)
	base := testkit.Must(state.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: "global"}, Generation: imported.Intent.Generation, Content: mustPlatformIntentContent(imported.Intent)}))(t)
	response := performJSONRequest(t, s, http.MethodPost, "/v1/admin/artifacts/"+base.ID+"/validate", admin, model.PlatformArtifactValidateRequest{})
	testkit.Require(t, response.Code == 200, response.Body.String())
	p := platformproducer.Policy{TargetScope: "global", InputSource: "business-static-intent", StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, RequireApplicationDomains: true}
	s.appBaseDomain, s.customDomainBaseDomain, s.dnsBundleTTL = "changed.test", "changed-dns.test", 1
	s.reservedAppHosts = map[string]struct{}{"alias.customer.test": {}}
	pinned := testkit.Must(s.capturePlatformIntentForProducer(context.Background(), platformProducerPrincipal(), p))(t)
	testkit.Require(t, !(!reflect.DeepEqual(old.Intent, pinned.Intent) || !reflect.DeepEqual(old.Policy, pinned.Policy) || !reflect.DeepEqual(old.DNSExclusions, pinned.DNSExclusions)), "ambient domain configuration changed pinned projection")
	kinds := map[string]string{}
	for _, r := range pinned.Intent.Routes {
		kinds[r.Hostname] = r.Kind
	}
	testkit.Require(t, !(kinds["owned.apps.example.test"] != model.EdgeRouteKindPlatformDomain || kinds["alias.customer.test"] != model.EdgeRouteKindCustomDomain || kinds["reserved.customer.test"] != ""), "explicit namespace not respected", kinds)
	input := testkit.Must(s.loadStaticPlatformIntent(base.ID, base.ContentHash))(t)
	input.ApplicationDomains.DefaultDNSTTL = 180
	changed := testkit.Must(s.capturePlatformIntentWithStatic(context.Background(), platformProducerPrincipal(), input))(t)
	count := 0
	for _, r := range changed.Intent.DNS {
		if r.Route != nil {
			count++
			testkit.Require(t, r.TTL == 180, "explicit TTL clamped", r.Hostname, r.TTL)
		}
	}
	testkit.Require(t, !(count < 3 || reflect.DeepEqual(changed.Intent, pinned.Intent)), "namespace version did not change desired DNS")
	missing := createTestStaticIntent(t, s, "missing-domains", "http://static:8080")
	p.StaticIntentArtifactID, p.StaticIntentDigest = missing.ID, missing.ContentHash
	testkit.WantErr(t, testkit.Err(s.capturePlatformIntentForProducer(context.Background(), platformProducerPrincipal(), p)), "required namespace fell back to ambient config")
	input.ApplicationDomains.DefaultDNSTTL = 0
	testkit.WantErr(t, testkit.Err(s.capturePlatformIntentWithStatic(context.Background(), platformProducerPrincipal(), input)), "invalid namespace fell back")
	// Both public importer paths must expose the identical effective source.
	preview := performJSONRequest(t, s, http.MethodGet, "/v1/admin/platform-config/import-env/preview?generation=effective-domain-import", admin, nil)
	created := performJSONRequest(t, s, http.MethodPost, "/v1/admin/platform-config/import-env", admin, map[string]any{"generation": "effective-domain-import"})
	testkit.Require(t, !(preview.Code != 200 || created.Code != 201), preview.Body.String(), created.Body.String())
	var result platformconfig.EnvironmentImportResult
	mustDecodeJSON(t, preview, &result)
	var out model.PlatformArtifactResponse
	mustDecodeJSON(t, created, &out)
	testkit.Require(t, !(!reflect.DeepEqual(out.Artifact.Content, mustPlatformIntentContent(result.Intent)) || out.Artifact.Metadata["source_digest"] != result.SourceDigest), "importer source audit mismatch")
	raw, _ := json.Marshal(result.Intent.ApplicationDomains)
	testkit.Require(t, string(raw) != "null", "effective application domains missing from importer")
}

func TestApplicationDomainProjectRouteClassificationIsExplicit(t *testing.T) {
	s := &Server{appBaseDomain: "apps.example.test", customDomainBaseDomain: "dns.apps.example.test", reservedAppHosts: map[string]struct{}{"api.apps.example.test": {}}}
	cfg := s.legacyApplicationDomains()
	domains := map[string]model.AppDomain{"customer.test": {Hostname: "customer.test"}, "outside.test": {Hostname: "outside.test"}}
	for _, test := range []struct {
		host, kind, tls string
		allowed, domain bool
	}{
		{"apps.example.test", model.EdgeRouteKindPlatformDomain, model.EdgeRouteTLSPolicyPlatform, true, false},
		{"web.apps.example.test", model.EdgeRouteKindPlatformDomain, model.EdgeRouteTLSPolicyPlatform, true, false},
		{"api.apps.example.test", model.EdgeRouteKindPlatform, model.EdgeRouteTLSPolicyPlatform, true, false},
		{"dns.apps.example.test", model.EdgeRouteKindPlatform, model.EdgeRouteTLSPolicyPlatform, true, false},
		{"customer.test", model.EdgeRouteKindCustomDomain, model.EdgeRouteTLSPolicyCustomDomain, true, true},
		{"unknown.test", "", "", false, false},
	} {
		kind, tls, domain, allowed := cfg.projectRouteEdgePolicy(test.host, domains)
		testkit.Require(t, !(kind != test.kind || tls != test.tls || allowed != test.allowed || (domain != nil) != test.domain), "namespace classification changed", test.host, kind, tls, allowed, domain)
	}
	s.appBaseDomain = "outside.test"
	kind, _, _, ok := cfg.projectRouteEdgePolicy("customer.test", domains)
	testkit.Require(t, !(!ok || kind != model.EdgeRouteKindCustomDomain), "explicit project namespace changed")
}
