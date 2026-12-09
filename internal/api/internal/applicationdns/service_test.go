package applicationdns

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

type addressResolver map[string][]net.IPAddr

func (addressResolver) LookupCNAME(context.Context, string) (string, error) {
	return "", &net.DNSError{IsNotFound: true}
}

func (r addressResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	return r[host], nil
}

func TestDomainDNSObservationIPsBelongToMatchedTarget(t *testing.T) {
	service := Service{Resolver: addressResolver{
		"customer.test":       {{IP: net.ParseIP("192.0.2.25")}},
		"first.example.test":  {{IP: net.ParseIP("192.0.2.10")}},
		"second.example.test": {{IP: net.ParseIP("192.0.2.25")}},
	}}
	observation, err := service.InspectExternal(t.Context(), "customer.test", []string{"first.example.test", "second.example.test"})
	testkit.Requiref(t, !(err != nil || !observation.Verified || observation.MatchedTarget != "second.example.test" ||
		!reflect.DeepEqual(observation.TargetIPs, []string{"192.0.2.25"})), "matched target and IP evidence disagree: %+v %v", observation, err)
}

type zoneRecords struct {
	Records
	zones []model.HostedZone
	reads []string
}

func (z *zoneRecords) ListHostedZones(tenantID string, platformAdmin bool) ([]model.HostedZone, error) {
	if platformAdmin {
		return nil, errors.New("domain requested platform-wide zone access")
	}
	z.reads = append(z.reads, tenantID)
	return z.zones, nil
}

func TestExplicitZoneMustContainHostnameWithinAppTenant(t *testing.T) {
	records := &zoneRecords{zones: []model.HostedZone{{ID: "zone-a", ZoneName: "owned.test"}}}
	service := Service{Records: records}
	app := model.App{TenantID: "tenant-a"}
	domain := model.AppDomain{Hostname: "outside.test", DNSZoneID: "zone-a", DNSMode: model.AppDomainDNSModeManaged}
	if _, err := service.EnsureRelationship("actor-a", app, domain, true); !errors.Is(err, contract.ErrInvalidInput) {
		t.Fatalf("foreign hostname admitted: %v", err)
	}
	domain.DNSZoneID = "zone-b"
	if _, err := service.EnsureRelationship("actor-a", app, domain, true); !errors.Is(err, contract.ErrNotFound) {
		t.Fatalf("foreign zone admitted: %v", err)
	}
	testkit.Requiref(t, reflect.DeepEqual(records.reads, []string{"tenant-a", "tenant-a"}), "unexpected zone reads: %v", records.reads)
}

func TestPendingDomainRefreshUsesMostRecentDNSEvidence(t *testing.T) {
	now := time.Now()
	oldCheck := now.Add(-time.Minute)
	recentCheck := now.Add(-time.Second)
	domain := model.AppDomain{Status: model.AppDomainStatusPending, LastCheckedAt: &oldCheck, DNSLastCheckedAt: &recentCheck}
	testkit.Require(t, !ShouldRefreshOnRead(domain, now), "recent DNS evidence should delay another lookup")
	domain.DNSLastCheckedAt = nil
	testkit.Require(t, ShouldRefreshOnRead(domain, now), "stale pending verification should be retried")
	domain.Status = model.AppDomainStatusVerified
	testkit.Require(t, !ShouldRefreshOnRead(domain, now), "reading a verified domain should not trigger a DNS write")
}
