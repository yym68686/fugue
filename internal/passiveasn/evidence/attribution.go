package evidence

import (
	"net/netip"
	"time"

	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
)

const RISMapping = "ripe-ris-v1"

// Attribution selects the same mapping authority for each reader. A signed,
// nonempty rule inventory never silently falls back to the bulk table, even
// when its rules do not classify a given prefix.
type Attribution struct {
	Lookup       func(netip.Prefix) uint32
	Mapping      string
	PolicyDigest string
	Rules        int
	BGPSourceAt  time.Time
}

func SelectAttribution(policies []platformconfig.DNSClientPolicy, now time.Time, bulk func(netip.Prefix) uint32, sourceAt time.Time) (Attribution, error) {
	resolve, rules, err := BuildResolver(policies)
	if err != nil {
		return Attribution{}, err
	}
	mapping, err := platformconfig.Digest(policies)
	if err != nil {
		return Attribution{}, err
	}
	result := Attribution{Lookup: resolve, Rules: rules, Mapping: mapping, PolicyDigest: mapping}
	useRIS := len(policies) > 0
	for _, policy := range policies {
		useRIS = useRIS && len(policy.Rules) == 0
	}
	if useRIS && bulk != nil && now.Sub(sourceAt) <= passiveasn.MaxSourceAge {
		result.Lookup, result.Mapping, result.BGPSourceAt = bulk, RISMapping, sourceAt
	}
	return result, nil
}

func BuildResolver(policies []platformconfig.DNSClientPolicy) (func(netip.Prefix) uint32, int, error) {
	matchers := make([]platformconfig.DNSClientMatcher, 0, len(policies))
	rules := 0
	for _, policy := range policies {
		m, err := platformconfig.NewDNSClientMatcher(policy.Rules)
		if err != nil {
			return nil, 0, err
		}
		matchers = append(matchers, m)
		for _, rule := range policy.Rules {
			if platformconfig.ClientASN(rule.ASN) != 0 {
				rules++
			}
		}
	}
	return func(prefix netip.Prefix) uint32 {
		asn := uint32(0)
		for i, matcher := range matchers {
			got := matcher.LookupPrefixASN(prefix)
			if got == 0 || i > 0 && got != asn {
				return 0
			}
			asn = got
		}
		return asn
	}, rules, nil
}
