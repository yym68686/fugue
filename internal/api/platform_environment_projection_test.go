package api

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func TestImportedEnvironmentMatchesLegacyRouteAndDNSProjection(t *testing.T) {
	routesJSON := `{"routes":[
		{"hostname":"api.example","kind":"control-plane-api","upstream_url":"http://api:8080","upstream_kind":"kubernetes-service","upstream_scope":"cluster","tls_policy":"platform","route_policy":"edge_enabled","edge_group_mode":"region_aware","ttl":60},
		{"hostname":"pinned.example","kind":"control-plane-mesh","upstream_url":"http://mesh:80","route_policy":"edge_canary","edge_group_mode":"pinned","edge_group_id":"edge-group-test-a"},
		{"hostname":"disabled.example","upstream_url":"http://disabled:80","status":"disabled"},
		{"hostname":"unavailable.example","upstream_url":"http://unavailable:80","status":"unavailable","status_reason":"configured maintenance"},
		{"hostname":"origin.example","upstream_url":"http://origin:80","route_policy":"route_a_only"}
	]}`
	dnsJSON := `{"records":[
		{"name":"api.example","type":"A","values":["192.0.2.1","192.0.2.2"],"ttl":60},
		{"name":"example","type":"MX","values":["10 mail.example."],"ttl":300,"record_kind":"hosted","status":"active"},
		{"name":"example","type":"TXT","values":["v=spf1 -all"],"ttl":300},
		{"name":"example","type":"NS","values":["NS.Example."],"ttl":3600}
	]}`
	imported, err := platformconfig.ImportEnvironment(map[string]string{"FUGUE_PLATFORM_ROUTES_JSON": routesJSON, "FUGUE_DNS_STATIC_RECORDS_JSON": dnsJSON}, "migration-comparison")
	mustNoErr(t, err)
	_, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	// The producer's pinned static adapter must preserve the legacy import
	// interpretation, including default route fields and DNS exclusions.
	server.platformRoutes = parsePlatformRoutes(routesJSON, nil)
	server.dnsStaticRecords = parseEdgeDNSStaticRecords(dnsJSON, nil)
	legacyCapture, err := server.capturePlatformIntent(context.Background(), platformProducerPrincipal())
	mustNoErr(t, err)
	staticArtifact := model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPlatformIntent, ScopeKey: "global", Generation: imported.Intent.Generation, Content: mustPlatformIntentContent(imported.Intent)}
	static, err := platformproducer.DecodeStaticIntent(staticArtifact)
	mustNoErr(t, err)
	pinnedCapture, err := server.capturePlatformIntentWithStatic(context.Background(), platformProducerPrincipal(), static)
	mustNoErr(t, err)
	testkit.Require(t, !(!reflect.DeepEqual(legacyCapture.Intent, pinnedCapture.Intent) || !reflect.DeepEqual(legacyCapture.Policy, pinnedCapture.Policy) || !reflect.DeepEqual(legacyCapture.DNSExclusions, pinnedCapture.DNSExclusions)), "pinned import changed legacy desired semantics")
	response := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, platformConfigCompileRequest{
		Intent: imported.Intent, Policy: platformconfig.PolicySnapshot{Generation: "migration-policy", MinimumHealthyEdges: 2},
	})
	mustStatus(t, response, http.StatusCreated)
	var compiled platformConfigCompileResponse
	mustDecodeJSON(t, response, &compiled)
	seedVerifiedPlatformArtifactAPI(t, server, admin, compiled.RouteArtifact.ID)
	snapshot, found, err := server.edgeRouteIntentSnapshotFromVerifiedArtifact()
	testkit.Requiref(t, !(err != nil || !found), "verified projection: found=%v err=%v", found, err)
	byHost := map[string]model.EdgeRouteIntent{}
	for _, route := range snapshot.Routes {
		byHost[route.Hostname] = route
	}
	legacy := parsePlatformRoutes(routesJSON, nil)
	testkit.Require(t, len(legacy) == len(snapshot.Routes), "route inventory changed")
	for _, route := range legacy {
		want := edgeRouteIntentFromPlatformRoute(route)
		want.MinHealthyEdgeNodes = 2 // Explicit changeable policy applies to both paths.
		if route.Status == model.EdgeRouteStatusDisabled {
			want.RoutePolicy = model.EdgeRoutePolicyRouteAOnly
		}
		want.Generation = edgeRouteIntentGeneration(want)
		if got := byHost[route.Hostname]; !reflect.DeepEqual(got, want) {
			t.Fatalf("route semantics changed for %s:\ngot %+v\nwant %+v", route.Hostname, got, want)
		}
	}
	for _, route := range imported.Intent.Routes {
		testkit.Requiref(t, !(route.Hostname == "api.example" && (route.Kind != "control-plane-api" || route.EdgeGroupMode != "region_aware" || route.TTL != 60)), "lost platform metadata: %+v", route)
	}
	legacyDNS := parseEdgeDNSStaticRecords(dnsJSON, nil)
	raw, err := json.Marshal(compiled.DNSArtifact.Content["records"])
	mustNoErr(t, err)
	var records []platformconfig.DNSIntent
	mustNoErr(t, json.Unmarshal(raw, &records))
	testkit.Require(t, len(records) == len(legacyDNS), "DNS inventory changed")
	for _, expected := range legacyDNS {
		found := false
		for _, got := range records {
			if got.Hostname == expected.Name && got.Type == expected.Type {
				found = true
				testkit.Requiref(t, !(!reflect.DeepEqual(got.Values, expected.Values) || got.TTL != expected.TTL || got.RecordKind != expected.RecordKind || got.Status != expected.Status), "DNS semantics changed: %+v != %+v", got, expected)
			}
		}
		testkit.Requiref(t, found, "lost DNS record: %+v", expected)
	}
	// Compiler lineage must remain replayable with the imported snapshot.
	first, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: imported.Intent, Policy: platformconfig.PolicySnapshot{Generation: "policy"}, CreatedAt: time.Now()})
	mustNoErr(t, err)
	second, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: imported.Intent, Policy: platformconfig.PolicySnapshot{Generation: "policy"}, CreatedAt: time.Now().Add(time.Hour)})
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(first.RouteArtifact.Content, second.RouteArtifact.Content)), "compiler replay changed imported route content")
}

func TestStaticTopologySurvivesProducerProjection(t *testing.T) {
	_, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	topology := edgetopology.Intent{SchemaVersion: edgetopology.SchemaVersion,
		Cells: []edgetopology.AuthorityCell{{ID: "cell-a", LegacyGroupID: "edge-group-a"}},
		Pools: []edgetopology.ServingPool{{ID: "pool-a"}},
		Edges: []edgetopology.Edge{{ID: "edge-a", AuthorityCellID: "cell-a", ServingPoolIDs: []string{"pool-a"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "host-a"}}},
	}
	projection, err := server.capturePlatformIntentWithStatic(context.Background(), platformProducerPrincipal(), platformproducer.StaticIntentInput{EdgeTopology: &topology})
	mustNoErr(t, err)
	if projection.Intent.EdgeTopology == nil || !reflect.DeepEqual(*projection.Intent.EdgeTopology, topology) ||
		projection.RuntimeSnapshot.IntentGeneration != projection.Intent.Generation {
		t.Fatalf("topology or generation was lost in projection: %+v", projection.Intent)
	}
}
