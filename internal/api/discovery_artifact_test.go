package api

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
)

func TestDiscoveryPlatformRoutesFailClosedWithoutVerifiedTrafficArtifact(t *testing.T) {
	_, s, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	s.platformRoutes = []model.PlatformRoute{{Hostname: "ambient.example.test", UpstreamURL: "http://ambient:8080"}}
	routes, err := s.publishedDiscoveryPlatformRoutes(t.Context())
	testkit.Require(t, !(err != nil || len(routes) != 0), "ambient routes accepted", routes, err)
	response := performJSONRequest(t, s, http.MethodGet, "/v1/discovery/bundle", "", nil)
	testkit.Require(t, !(response.Code != 200 || strings.Contains(response.Body.String(), "ambient.example.test")), "bootstrap topology blocked or ambient routes exposed", response.Code)
}

func TestDiscoverySummaryPreservesStaticSemanticsAndExcludesPrivateRoutes(t *testing.T) {
	routes := []platformconfig.RouteIntent{
		{Hostname: "platform.example.test", UpstreamURL: "http://platform:8080", Enabled: true, Kind: "control-plane-api", EdgeGroupMode: "pinned", EdgeGroupID: "edge-group-a", TLSPolicy: "platform", RoutePolicy: "edge_enabled", TTL: 180},
		{Hostname: "disabled.example.test", UpstreamURL: "http://disabled:8080", Enabled: false, Kind: "platform", EdgeGroupMode: "region_aware", TTL: 300},
		{Hostname: "tenant.example.test", UpstreamURL: "http://tenant-private:8080", Enabled: true, AppID: "synthetic-app", TenantID: "synthetic-tenant"},
		{Hostname: "platform.example.test", PathPrefix: "/private", UpstreamURL: "http://private-path:8080", Enabled: true, AppID: "synthetic-app", TenantID: "synthetic-tenant"},
		{Hostname: "owned.example.test", UpstreamURL: "http://overridden:8080", Enabled: true, AppID: "synthetic-app", TenantID: "synthetic-tenant"},
	}
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Scope: "global", Generation: "summary", Routes: routes}, Policy: platformconfig.PolicySnapshot{Scope: "global", Generation: "policy"}})
	mustNoErr(t, err)
	declared := []model.PlatformRoute{{Hostname: "platform.example.test"}, {Hostname: "disabled.example.test"}, {Hostname: "owned.example.test"}}
	result, err := discoveryPlatformRouteSummary(compiled.RouteArtifact, declared)
	testkit.Require(t, !(err != nil || len(result) != 2), result, err)
	testkit.Require(t, !(result[0].Hostname != "disabled.example.test" || result[0].Status != "disabled" || result[0].TTL != 300 || result[0].EdgeGroupMode != "region_aware"), "disabled entry lost semantics", result[0])
	testkit.Require(t, !(result[1].Hostname != "platform.example.test" || result[1].UpstreamURL != "http://platform:8080" || result[1].EdgeGroupMode != "pinned" || result[1].EdgeGroupID != "edge-group-a" || result[1].TTL != 180 || result[1].TLSPolicy != "platform"), "platform summary is lossy", result[1])
	weighted := routes[0]
	weighted.Upstreams = []platformconfig.UpstreamIntent{{UpstreamURL: "http://first:8080", Weight: 60}, {UpstreamURL: "http://second:8080", Weight: 40}}
	compiled = testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Scope: "global", Generation: "weighted", Routes: []platformconfig.RouteIntent{weighted}}, Policy: platformconfig.PolicySnapshot{Scope: "global", Generation: "policy"}}))(t)
	testkit.WantErr(t, testkit.Err(discoveryPlatformRouteSummary(compiled.RouteArtifact, declared)), "weighted route collapsed to arbitrary origin")
}

func assertDiscoverySelectionChange(t *testing.T, server *Server, previousLKG *model.PlatformLKGSnapshot) {
	t.Helper()
	ctx := t.Context()
	// Discovery started with the previous verified selection. A full release
	// was verified while it was validating the signed artifacts.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if routes, err := server.discoveryRoutesForSelection(cancelled, previousLKG); !errors.Is(err, errDiscoveryRoutesUnavailable) || routes != nil {
		t.Fatal("cancelled discovery returned stale routes")
	}
	invalid := *previousLKG
	invalid.VerifiedByReleaseID = "not-signed"
	if routes, err := server.discoveryRoutesForSelection(ctx, &invalid); !errors.Is(err, errDiscoveryRoutesUnavailable) || routes != nil {
		t.Fatal("a forged selection must fail even when a newer verified release exists")
	}
	routes, readErr := server.discoveryRoutesForSelection(ctx, previousLKG)
	mustNoErr(t, readErr)
	testkit.Require(t, len(routes) == 1 && routes[0].Hostname == "static.example.test", "lost verified static entry during publication", routes)
	counts := assignmentReadStageCounts(t, server)
	testkit.Require(t, counts["discovery-selection-retry"] == 1 && counts["discovery-selection-recovered"] == 1, "only the verified selection change should retry and recover", counts)
}

func TestDiscoverySelectionConflict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure store.PlatformInputReadFailure
		retry   bool
	}{
		{"selector already changed", store.PlatformInputReadFailure{Phase: "prepare", Check: "read_roots", ErrorClass: "conflict"}, true},
		{"selector moved during admission", store.PlatformInputReadFailure{Phase: "admission", Check: "dependency_changed", Relation: "fugue_platform_lkg_snapshots", ErrorClass: "conflict"}, true},
		{"other input", store.PlatformInputReadFailure{Phase: "admission", Check: "dependency_changed", Relation: "fugue_platform_artifacts", ErrorClass: "conflict"}, false},
		{"database", store.PlatformInputReadFailure{Phase: "prepare", Check: "read_roots", ErrorClass: "database"}, false},
		{"pins", store.PlatformInputReadFailure{Phase: "pins", ErrorClass: "conflict"}, false},
	} {
		if discoverySelectionConflict(tc.failure) != tc.retry {
			t.Errorf("%s: expected selection conflict = %t", tc.name, tc.retry)
		}
	}
}
