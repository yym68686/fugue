package api

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestBusinessDNSProjectionExcludesDeletedAndUnownedRecords(t *testing.T) {
	zones := []model.HostedZone{{ID: "active", ZoneName: "example", TenantID: "tenant", Status: model.HostedZoneStatusActive}, {ID: "deleted", ZoneName: "deleted.example", TenantID: "tenant", Status: model.HostedZoneStatusDeleted}}
	records := []model.DNSRecord{
		{ID: "a", ZoneID: "active", TenantID: "tenant", FQDN: "app.example", Type: "A", TTL: 60, Values: []string{"192.0.2.1"}},
		{ID: "deleted-row", ZoneID: "deleted", TenantID: "tenant", FQDN: "deleted.example", Type: "A", TTL: 60, Values: []string{"192.0.2.2"}},
		{ID: "orphan", ZoneID: "missing", TenantID: "tenant", FQDN: "orphan.example", Type: "A", TTL: 60, Values: []string{"192.0.2.3"}},
		{ID: "foreign", ZoneID: "active", TenantID: "other", FQDN: "foreign.example", Type: "A", TTL: 60, Values: []string{"192.0.2.4"}},
		{ID: "outside", ZoneID: "active", TenantID: "tenant", FQDN: "other.test", Type: "A", TTL: 60, Values: []string{"192.0.2.5"}},
	}
	result := platformIntentProjectionResponse{}
	dns, excluded := projectBusinessDNSDraft(&result, nil, zones, records, nil)
	testkit.Requiref(t, !(len(dns) != 1 || len(excluded) != 4 || dns[0].RecordKind != model.EdgeDNSRecordKindHosted || dns[0].AppID != ""), "incorrect DNS projection: %+v %+v", dns, excluded)
	if len(result.Issues) != 3 {
		t.Fatalf("deleted tombstone confused with orphan: %+v", result.Issues)
	}
	for _, issue := range result.Issues {
		testkit.Require(t, issue.Hostname != "deleted.example", "deleted zone blocks migration")
	}
	for _, row := range excluded {
		testkit.Require(t, !(row.RecordID == "deleted-row" && row.Reason != "dns_zone_deleted"), "deleted zone reason lost")
	}
}

func TestBusinessDNSProjectionPreservesDesiredBindingsAndStaticInputs(t *testing.T) {
	zones := []model.HostedZone{{ID: "zone", ZoneName: "example", TenantID: "tenant", Status: model.HostedZoneStatusActive}}
	apps := map[string]model.App{"app-id": {ID: "app-id", TenantID: "tenant", Name: "app"}}
	records := []model.DNSRecord{
		{ID: "app", ZoneID: "zone", TenantID: "tenant", FQDN: "app.example", Type: model.DNSRecordTypeFUGUEAPP, Values: []string{"app-id"}, TTL: 60, SourceRefID: "app.example"},
		{ID: "flatten", ZoneID: "zone", TenantID: "tenant", FQDN: "alias.example", Type: model.DNSRecordTypeCNAME, Values: []string{"external.example"}, TTL: 60, FlattenMode: "always", FlattenTarget: "external.example", FlattenedA: []string{"192.0.2.1"}},
	}
	static := []model.EdgeDNSRecord{{Name: "example", Type: "NS", TTL: 300, Values: []string{"ns.example"}, RecordKind: "protected", Status: "active"}}
	result := platformIntentProjectionResponse{}
	first, excluded := projectBusinessDNSDraft(&result, apps, zones, records, static)
	testkit.Requiref(t, !(len(first) != 3 || len(excluded) != 0), "missing DNS sources: %+v", first)
	testkit.Require(t, first[1].AppID == "app-id", "source_ref hostname used as app identity")
	testkit.Require(t, !(first[1].Application == nil || first[1].Application.IPv4Policy != "auto" || first[1].Application.TTLPolicy != "bounded"), "application DNS behavior was lost")
	testkit.Require(t, !(first[0].Flatten == nil || first[0].Flatten.Target != "external.example"), "flatten intent lost")
	if err := platformconfig.ValidateDNSIntents(first); err == nil {
		t.Fatal("unresolved draft is compilable")
	}
	records[1].FlattenedA = []string{"192.0.2.2"}
	records[1].FlattenStatus = "error"
	records[1].ResolveError = "transient failure"
	second, _ := projectBusinessDNSDraft(&result, apps, zones, records, static)
	testkit.Require(t, reflect.DeepEqual(first, second), "runtime DNS resolution changed desired configuration")
	static[0].Values[0] = "changed"
	testkit.Require(t, first[2].Values[0] == "ns.example", "static values alias input")
}

func TestBusinessDNSProjectionResolvesNamesToStableOwnedApplicationIDs(t *testing.T) {
	zones := []model.HostedZone{{ID: "zone", ZoneName: "example.test", TenantID: "tenant", Status: model.HostedZoneStatusActive}}
	apps := map[string]model.App{"id-a": {ID: "id-a", TenantID: "tenant", Name: "display-name"}}
	records := []model.DNSRecord{{ID: "dns", ZoneID: "zone", TenantID: "tenant", FQDN: "app.example.test", Type: "FUGUE_APP", Values: []string{"display-name"}, TTL: 60, FlattenIPv4Policy: "ipv4_only", FlattenTTLPolicy: "min", FlattenFallbackPolicy: "stale_if_error"}}
	result := platformIntentProjectionResponse{}
	projected, _ := projectBusinessDNSDraft(&result, apps, zones, records, nil)
	testkit.Requiref(t, !(len(projected) != 1 || projected[0].AppID != "id-a" || !reflect.DeepEqual(projected[0].Values, []string{"id-a"}) || projected[0].Application.IPv4Policy != "ipv4_only" || projected[0].Application.TTLPolicy != "min" || projected[0].Application.FallbackPolicy != "stale_if_error"), "application desired configuration lost: %+v", projected)
	apps["id-b"] = model.App{ID: "id-b", TenantID: "tenant", Name: "display-name"}
	ambiguous, _ := projectBusinessDNSDraft(&result, apps, zones, records, nil)
	testkit.Require(t, ambiguous[0].AppID == "", "ambiguous name silently selected an app")
}

func TestManagedHostedDNSProjectsAllSameProjectPathsWithoutChangingRecord(t *testing.T) {
	host := "customer.test"
	zones := []model.HostedZone{{ID: "zone", ZoneName: host, TenantID: "tenant", Status: model.HostedZoneStatusActive}}
	domain := model.AppDomain{Hostname: host, AppID: "api", TenantID: "tenant", DNSMode: model.AppDomainDNSModeManaged, DNSZoneID: "zone", DNSRecordID: "record", Status: model.AppDomainStatusVerified}
	row := model.DNSRecord{ID: "record", ZoneID: "zone", TenantID: "tenant", FQDN: host, Type: model.DNSRecordTypeFUGUEAPP, Values: []string{"api"}, Source: model.DNSRecordSourceAppDomain, SourceRefType: model.DNSRecordSourceRefTypeAppDomain, SourceRefID: host, TTL: 60, FlattenIPv4Policy: "ipv4_only"}
	for _, scenario := range []string{"split", "single", "user record", "wrong DNS link", "foreign project", "foreign tenant", "missing original owner"} {
		t.Run(scenario, func(t *testing.T) {
			apps := map[string]model.App{"api": {ID: "api", ProjectID: "project", TenantID: "tenant"}, "web": {ID: "web", ProjectID: "project", TenantID: "tenant"}}
			result := platformIntentProjectionResponse{Intent: platformconfig.PlatformIntent{Routes: []platformconfig.RouteIntent{
				{Hostname: host, PathPrefix: "/", AppID: "web", TenantID: "tenant"},
				{Hostname: host, PathPrefix: "/api", AppID: "api", TenantID: "tenant"},
			}}}
			record, claim := row, domain
			switch scenario {
			case "single":
				result.Intent.Routes[0].AppID = "api"
			case "user record":
				record.Source = model.DNSRecordSourceUser
			case "wrong DNS link":
				claim.DNSRecordID = "other"
			case "foreign project":
				apps["web"] = model.App{ID: "web", ProjectID: "other", TenantID: "tenant"}
			case "foreign tenant":
				result.Intent.Routes[0].TenantID = "other"
			case "missing original owner":
				result.Intent.Routes[1].AppID = "web"
			}
			intents, excluded := projectBusinessDNSDraft(&result, apps, zones, []model.DNSRecord{record}, nil, claim)
			testkit.Requiref(t, !(len(intents) != 1 || len(excluded) != 0), "unexpected projection %v %v", intents, excluded)
			got := intents[0]
			if scenario != "split" {
				testkit.Requiref(t, !(got.Type != model.DNSRecordTypeFUGUEAPP || got.Route != nil), "unowned/unnecessary path adaptation: %+v", got)
				return
			}
			testkit.Requiref(t, !(got.Type != "FUGUE_ROUTE" || got.Application != nil || got.Route == nil || got.AppID != domain.AppID || got.TTL != row.TTL || got.Route.IPv4Policy != "ipv4_only" || len(got.Values) != 0), "record policy or owner changed: %+v", got)
			routes := []platformconfig.CompiledRoute{{RouteIntent: result.Intent.Routes[0]}, {RouteIntent: result.Intent.Routes[1]}}
			mustNoErr(t, platformconfig.ValidateDNSRouteOwners(got, routes))
			if err := platformconfig.ValidateDNSRouteOwners(got, routes[:1]); err == nil {
				t.Fatal("a missing API path was accepted")
			}
			testkit.Require(t, row.Values[0] == "api", "source record rewritten")
		})
	}
}
