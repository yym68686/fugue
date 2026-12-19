package api

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestDomainTLSProjectionSeparatesIntentAndOriginalLifecycleFacts(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	verified := now.Add(-100 * 24 * time.Hour)
	checked := now.Add(-30 * 24 * time.Hour)
	domain := model.AppDomain{Hostname: "domain.example.test", AppID: "app", TenantID: "tenant", Status: "verified", TLSStatus: "ready", VerifiedAt: &verified, TLSReadyAt: &verified, TLSLastCheckedAt: &checked}
	entry := model.EdgeTLSAllowlistEntry{Hostname: domain.Hostname, AppID: domain.AppID, TenantID: domain.TenantID, Status: domain.Status, TLSStatus: domain.TLSStatus}
	newProjection := func() platformIntentProjectionResponse {
		return platformIntentProjectionResponse{CapturedAt: now, Intent: platformconfig.PlatformIntent{Generation: "initial", Routes: []platformconfig.RouteIntent{{Hostname: domain.Hostname, AppID: domain.AppID, TenantID: domain.TenantID, UpstreamURL: "http://origin", Enabled: true}}, TLS: []platformconfig.TLSIntent{{Hostname: domain.Hostname, Policy: "custom-domain"}}}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now}}
	}
	projection := newProjection()
	before, _ := json.Marshal(domain)
	if err := projectDomainTLSLifecycle(&projection, []model.EdgeTLSAllowlistEntry{entry}, []model.AppDomain{domain}); err != nil || len(projection.Issues) != 0 {
		t.Fatal("domain projection failed", err, projection.Issues)
	}
	testkit.Require(t, !(projection.Intent.TLS[0].DomainRef == "" || projection.RuntimeSnapshot.IntentGeneration != projection.Intent.Generation), "desired domain reference or generation missing")
	fact := projection.RuntimeSnapshot.TLSDomains[0]
	testkit.Require(t, !(!reflect.DeepEqual(fact.VerifiedAt, domain.VerifiedAt) || !reflect.DeepEqual(fact.TLSLastCheckedAt, domain.TLSLastCheckedAt) || !reflect.DeepEqual(fact.TLSReadyAt, domain.TLSReadyAt)), "snapshot capture renewed original evidence")
	after, _ := json.Marshal(domain)
	testkit.Require(t, string(before) == string(after), "projection modified business snapshot")
	updated := newProjection()
	domain.TLSStatus, entry.TLSStatus = "pending", "pending"
	domain.TLSLastCheckedAt = nil
	mustNoErr(t, projectDomainTLSLifecycle(&updated, []model.EdgeTLSAllowlistEntry{entry}, []model.AppDomain{domain}))
	testkit.Require(t, !(updated.Intent.Generation != projection.Intent.Generation || updated.RuntimeSnapshot.TLSDomains[0].TLSStatus != "pending" || updated.RuntimeSnapshot.TLSDomains[0].TLSLastCheckedAt != nil), "runtime status changed intent or missing check time was invented")
	broken := newProjection()
	domain.VerifiedAt = nil
	if err := projectDomainTLSLifecycle(&broken, []model.EdgeTLSAllowlistEntry{entry}, []model.AppDomain{domain}); err != nil || len(broken.Issues) != 1 || broken.Issues[0].Code != "tls_domain_lifecycle_evidence_requires_repair" {
		t.Fatal("missing verification evidence was not exposed", err, broken.Issues)
	}
	for _, domains := range [][]model.AppDomain{nil, {domain, domain}, {{Hostname: domain.Hostname, AppID: "other", TenantID: domain.TenantID, Status: domain.Status, TLSStatus: domain.TLSStatus}}} {
		broken := newProjection()
		testkit.Require(t, projectDomainTLSLifecycle(&broken, []model.EdgeTLSAllowlistEntry{entry}, domains) != nil, "unbound domain source accepted")
	}
}

func TestExternalCertificateWaitDoesNotBlockSharedTarget(t *testing.T) {
	cfg := customDNSTestServer().legacyApplicationDomains()
	app := customDNSApp("app", "tenant", "site.apps.example.test")
	target := cfg.primaryCustomDomainTarget(app)
	pending := customDNSDomain("new.customer.test", app.ID, app.TenantID, target, model.AppDomainDNSModeExternal)
	pending.DNSStatus = model.AppDomainDNSStatusReady
	pending.TLSStatus = model.AppDomainTLSStatusPending
	now := time.Now().UTC()
	pending.VerifiedAt = &now
	active := pending
	active.Hostname = "ready.customer.test"
	active.TLSStatus = model.AppDomainTLSStatusReady
	active.TLSReadyAt = &now
	registered := []string{active.Hostname}
	project := func(all []model.AppDomain, want ...string) {
		t.Helper()
		signed := sharedTLSDomains(all, registered, cfg)
		hosts := map[string]model.AppDomain{}
		result := platformIntentProjectionResponse{}
		route := func(host string) platformconfig.RouteIntent {
			return platformconfig.RouteIntent{Hostname: host, AppID: app.ID, TenantID: app.TenantID, PathPrefix: "/", Enabled: true, UpstreamURL: "http://origin"}
		}
		result.Intent.Routes = append(result.Intent.Routes, route(app.Route.Hostname))
		for _, d := range signed {
			hosts[d.Hostname] = d
			result.Intent.Routes = append(result.Intent.Routes, route(d.Hostname))
		}
		if _, _, _, ok := cfg.projectRouteEdgePolicy(pending.Hostname, hosts); ok != slices.Contains(want, pending.Hostname) {
			t.Fatalf("project path selected=%v, wanted %v", ok, want)
		}
		if err := projectCustomDomainDNSWithDomains(&result, signed, map[string]model.App{app.ID: app}, cfg); err != nil {
			t.Fatal(err)
		}
		if len(result.Issues) > 0 || len(result.Intent.DNS) != 1 {
			t.Fatalf("lost shared target: issues=%v, records=%v", result.Issues, result.Intent.DNS)
		}
		r := result.Intent.DNS[0]
		if r.Hostname != target || !slices.Equal(r.Route.Hostnames, want) {
			t.Fatalf("target %q dependencies %v, want %q %v", r.Hostname, r.Route.Hostnames, target, want)
		}
	}
	project([]model.AppDomain{pending}, app.Route.Hostname)
	both := []model.AppDomain{pending, active}
	project(both, active.Hostname)
	if both[0].Hostname != pending.Hostname {
		t.Fatal("changed stored ownership during projection")
	}
	// Readiness alone cannot grant the first certificate binding.
	both[0].TLSStatus = model.AppDomainTLSStatusReady
	both[0].TLSReadyAt = &now
	project(both, active.Hostname)
	registered = append(registered, pending.Hostname)
	project(both, pending.Hostname, active.Hostname)
	// A subsequent failure can clear both readiness fields while the
	// same certificate registration remains. Keep all dependencies.
	both[1].TLSStatus = model.AppDomainTLSStatusError
	both[1].TLSReadyAt = nil
	project(both, pending.Hostname, active.Hostname)
	managed := pending
	managed.DNSMode = model.AppDomainDNSModeManaged
	if len(sharedTLSDomains([]model.AppDomain{managed}, nil, cfg)) != 1 {
		t.Fatal("managed DNS must keep its independent issuance lifecycle")
	}
}
