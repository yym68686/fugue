package api

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestPublishedTrafficDiagnosticsRejectLegacySourcesAndMissingConsumers(t *testing.T) {
	_, s, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	s.platformRoutes = []model.PlatformRoute{{Hostname: "ambient.example.test", UpstreamURL: "http://ambient:8080"}}
	s.dnsStaticRecords = []model.EdgeDNSRecord{{Name: "ambient.example.test", Type: "A", Values: []string{"8.8.8.8"}, TTL: 60}}
	opts := dnsDelegationPreflightOptions{Zone: "example.test"}
	response, traffic := s.dnsPreflight(context.Background(), discoveryBundlePrincipal(), opts, nil)
	if response.Pass || traffic.invariant().Pass {
		t.Fatal("legacy configuration supplied passing invariant")
	}
	checks := traffic.artifactChecks()
	if len(checks) != 2 {
		t.Fatal("both artifact checks are required")
	}
	for _, c := range checks {
		testkit.Require(t, !(c.Pass || c.Severity != model.RobustnessSeverityBlockPublish), "missing source became passing diagnostics", c)
	}
}
