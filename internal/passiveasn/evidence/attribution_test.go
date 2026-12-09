package evidence

import (
	"net/netip"
	"testing"
	"time"

	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestAttributionAllowsBulkOnlyForExplicitlyEmptyRules(t *testing.T) {
	now := time.Now().UTC()
	bulk := func(netip.Prefix) uint32 { return 64501 }
	prefix := netip.MustParsePrefix("192.0.2.0/24")
	empty := []platformconfig.DNSClientPolicy{{NodeID: "dns-fixture"}}
	signed := []platformconfig.DNSClientPolicy{{NodeID: "dns-fixture", Rules: []platformconfig.DNSClientRule{{CIDR: "192.0.2.0/24", ASN: "AS64500"}}}}
	unknown := []platformconfig.DNSClientPolicy{{NodeID: "dns-fixture", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "AS64500"}}}}
	for _, tt := range []struct {
		name     string
		policies []platformconfig.DNSClientPolicy
		at       time.Time
		wantBulk bool
		wantASN  uint32
	}{
		{"missing policy", nil, now, false, 0},
		{"empty rules", empty, now.Add(-time.Hour), true, 64501},
		{"stale bulk", empty, now.Add(-passiveasn.MaxSourceAge - time.Second), false, 0},
		{"signed classification", signed, now, false, 64500},
		{"signed inventory does not classify prefix", unknown, now, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SelectAttribution(tt.policies, now, bulk, tt.at)
			testkit.NoErr(t, err)
			testkit.Requiref(t, !(got.Mapping == "" || (got.Mapping == RISMapping) != tt.wantBulk ||
				got.BGPSourceAt.IsZero() == tt.wantBulk || got.Lookup(prefix) != tt.wantASN), "wrong attribution basis for %s", tt.name)
		})
	}
}
