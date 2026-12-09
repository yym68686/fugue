package platformconfig

import (
	"encoding/json"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

func consumerPlacementFixture() CompileRequest {
	r := dnsQueryFixture()
	r.Policy.DNSPlacementMode = DNSPlacementConsumerReadiness
	r.Policy.DNSQueryPolicy = &DNSQueryPolicy{RankingMode: "disabled", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120}
	r.Policy.TLSReadiness = r.Policy.DNSReadiness
	r.Policy.DNSAuthorities = []DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}}
	r.Policy.DNSClientPolicies = []DNSClientPolicy{{NodeID: "dns-a"}}
	r.Policy.TrafficRolloutCohorts = []TrafficRolloutCohort{{ID: "first", EdgeGroupIDs: []string{"edge-group-a"}}}
	r.RuntimeSnapshot.DNSPlacements = nil
	return r
}

func TestDNSConsumerPlacementCompilesNewRouteWithoutServingAndReplays(t *testing.T) {
	r := consumerPlacementFixture()
	r.Intent.Routes[0].UpstreamURL = "http://new-origin:8080"
	first, err := Compile(r)
	mustNoErr(t, err)
	before, _ := json.Marshal(r)
	testkit.Require(t, !(len(flattenedRecords(t, first)) != 1 || len(compiledQueryViews(t, first)) != 1), "candidate not complete")
	for _, record := range compiledQueryViews(t, first)[0].Records {
		for _, c := range record.Candidates {
			testkit.Require(t, !(c.Healthy || c.RouteReady || c.TLSReady || c.ServingGeneration != ""), "planning fabricated readiness")
		}
	}
	testkit.Require(t, DNSArtifactRequiresTrafficRelease(first.DNSArtifact), "unleased plan escaped traffic-only admission")
	r.CreatedAt = time.Now().Add(time.Hour)
	second, err := Compile(r)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(first.DNSArtifact.Content, second.DNSArtifact.Content)), "replay depended on live state", err)
	r.CreatedAt = time.Time{}
	after, _ := json.Marshal(r)
	testkit.Require(t, string(before) == string(after), "planning mutated input")
}

func TestDNSConsumerPlacementRequiresCompleteExecutionBindings(t *testing.T) {
	for name, mutate := range map[string]func(*CompileRequest){
		"unknown mode":   func(r *CompileRequest) { r.Policy.DNSPlacementMode = "bypass" },
		"query strategy": func(r *CompileRequest) { r.Policy.DNSQueryPolicy = nil },
		"DNS readiness":  func(r *CompileRequest) { r.Policy.DNSReadiness = nil },
		"TLS readiness":  func(r *CompileRequest) { r.Policy.TLSReadiness = nil },
		"authorities":    func(r *CompileRequest) { r.Policy.DNSAuthorities = nil },
		"clients":        func(r *CompileRequest) { r.Policy.DNSClientPolicies = nil },
		"cohorts":        func(r *CompileRequest) { r.Policy.TrafficRolloutCohorts = nil },
		"consumers":      func(r *CompileRequest) { r.Intent.DNSConsumers = nil },
		"mixed lease facts": func(r *CompileRequest) {
			r.RuntimeSnapshot.DNSPlacements = placementFixture().RuntimeSnapshot.DNSPlacements
		},
		"missing rule":          func(r *CompileRequest) { r.Policy.DNSAnswerRules = nil },
		"wrong candidate owner": func(r *CompileRequest) { r.RuntimeSnapshot.DNSSelections[0].Candidates[0].EdgeID = "foreign" },
		"duplicate address": func(r *CompileRequest) {
			r.RuntimeSnapshot.DNSEdgeEndpoints[1].A = r.RuntimeSnapshot.DNSEdgeEndpoints[0].A
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := consumerPlacementFixture()
			mutate(&r)
			if _, err := Compile(r); err == nil {
				t.Fatal("unbound candidate compiled")
			}
		})
	}
}
