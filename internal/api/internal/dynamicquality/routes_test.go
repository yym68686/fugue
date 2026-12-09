package dynamicquality

import (
	"fmt"
	"testing"

	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestJobsForRoutesIndexesFactsWithoutChangingAddressFamilyStatus(t *testing.T) {
	records := []platformconfig.DNSIntent{
		{Hostname: "dual.test", Application: &platformconfig.DNSApplicationIntent{}},
		{Hostname: "ipv6.test", Application: &platformconfig.DNSApplicationIntent{}},
		{Hostname: "static.test"},
	}
	facts := []platformconfig.DNSSelectionObservation{
		{Hostname: "dual.test", NodeID: "node-z", Type: "AAAA"},
		{Hostname: "dual.test", NodeID: "node-b", Type: "A"},
		{Hostname: "static.test", NodeID: "node-b", Type: "A"},
		{Hostname: "ipv6.test", NodeID: "node-z", Type: "AAAA"},
		{Hostname: "dual.test", NodeID: "node-a", Type: "A"},
		{Hostname: "dual.test", NodeID: "node-y", Type: "AAAA"},
	}
	policy := platformconfig.DNSQueryPolicy{DynamicQuality: &platformconfig.DynamicQualityPolicy{}}
	jobs, states, err := JobsForRoutes(records, facts, platformconfig.PolicySnapshot{}, policy, routeOwner)
	testkit.Requiref(t, !(err != nil || len(jobs) != 2 || jobs[0].Key != "node-a\x00dual.test" || jobs[1].Key != "node-b\x00dual.test"), "unexpected job order: %+v, %v", jobs, err)
	testkit.Requiref(t, !(states["dual.test"] != "learning_queued" || states["ipv6.test"] != "learning_address_family_evidence_required" || states["static.test"] != "static_constraint"), "unexpected address-family status: %+v", states)
}

func BenchmarkJobsForRoutes(b *testing.B) {
	for _, count := range []int{128, 1024, 4096} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			records := make([]platformconfig.DNSIntent, count)
			facts := make([]platformconfig.DNSSelectionObservation, 0, count*2)
			for i := range records {
				host := fmt.Sprintf("request-%04d.test", i)
				records[i] = platformconfig.DNSIntent{Hostname: host, Application: &platformconfig.DNSApplicationIntent{}}
				facts = append(facts, platformconfig.DNSSelectionObservation{Hostname: host, NodeID: "node-a", Type: "A"},
					platformconfig.DNSSelectionObservation{Hostname: host, NodeID: "node-b", Type: "AAAA"})
			}
			policy := platformconfig.DNSQueryPolicy{DynamicQuality: &platformconfig.DynamicQualityPolicy{}}
			b.ReportAllocs()
			for b.Loop() {
				jobs, _, err := JobsForRoutes(records, facts, platformconfig.PolicySnapshot{}, policy, routeOwner)
				if err != nil || len(jobs) != count {
					b.Fatalf("jobs=%d error=%v", len(jobs), err)
				}
			}
		})
	}
}

func routeOwner(record platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, error) {
	return []platformconfig.CompiledRoute{{RouteIntent: platformconfig.RouteIntent{Hostname: record.Hostname, Enabled: true}}}, nil
}
