package platformconfig

import (
	"encoding/json"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestTLSReadinessPolicyIsBoundedVersionedAndImmutable(t *testing.T) {
	req := dnsQueryFixture()
	req.Policy.TLSReadiness = &ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}
	rebindPlacement(&req)
	before, _ := json.Marshal(req)
	compiled, err := Compile(req)
	mustNoErr(t, err)
	replay, err := Compile(req)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(compiled.TLSArtifact.Content, replay.TLSArtifact.Content)), "TLS policy replay changed", err)
	after, _ := json.Marshal(req)
	testkit.Require(t, string(before) == string(after), "compiler mutated TLS policy")
	normalized := NormalizePolicySnapshot(req.Policy)
	normalized.TLSReadiness.MaxConcurrency = 4
	testkit.Require(t, req.Policy.TLSReadiness.MaxConcurrency == 8, "normalized TLS policy aliases caller")
	req.Policy.TLSReadiness.FactFreshnessSeconds = 90
	rebindPlacement(&req)
	changed, err := Compile(req)
	mustNoErr(t, err)
	testkit.Require(t, !(changed.Lineage.PolicyDigest == compiled.Lineage.PolicyDigest || changed.TLSArtifact.Generation == compiled.TLSArtifact.Generation || changed.Lineage.IntentDigest != compiled.Lineage.IntentDigest), "TLS observation policy is not independently versioned")
	for name, mutate := range map[string]func(*ReadinessProbePolicy){
		"zero concurrency":      func(p *ReadinessProbePolicy) { p.MaxConcurrency = 0 },
		"unbounded concurrency": func(p *ReadinessProbePolicy) { p.MaxConcurrency = 17 },
		"timeout":               func(p *ReadinessProbePolicy) { p.ProbeTimeoutSeconds = 11 },
		"short freshness":       func(p *ReadinessProbePolicy) { p.FactFreshnessSeconds = 30 },
		"long freshness":        func(p *ReadinessProbePolicy) { p.FactFreshnessSeconds = 601 },
		"zero probes":           func(p *ReadinessProbePolicy) { p.MaxProbes = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			p := *req.Policy.TLSReadiness
			mutate(&p)
			invalid := req
			invalid.Policy.TLSReadiness = &p
			rebindPlacement(&invalid)
			if _, err := Compile(invalid); err == nil {
				t.Fatal("unbounded TLS policy accepted")
			}
		})
	}
}
