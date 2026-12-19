package platformconfig

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestHostedPhysicalOrderSurvivesWithdrawal(t *testing.T) {
	testHostedPathTransition(t, true, func(src HostedAddressSource, p HostedScopeProposal) {
		var dns DNSArtifactPayload
		raw, err := json.Marshal(src.Prior)
		if err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(raw, &dns); err != nil {
			t.Fatal(err)
		}
		epoch := time.Unix(1000, 0).UTC()
		for i := range dns.Policy.DNSAnswerRules {
			rule := &dns.Policy.DNSAnswerRules[i]
			*rule = DNSAnswerRule{NodeID: rule.NodeID, Hostname: rule.Hostname, Type: rule.Type,
				TTLSeconds: rule.TTLSeconds, SelectionMode: model.DNSAnswerPolicyKindPhysicalOrder,
				PhysicalOrder: &model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-b", "edge-a"}, PrimarySince: &epoch, QualityObservedAt: &epoch}}
		}
		for i := range dns.QueryViews {
			for j := range dns.QueryViews[i].Records {
				r := &dns.QueryViews[i].Records[j]
				if len(r.Candidates) == 0 {
					continue
				}
				r.ScopedCandidates = nil
				r.AnswerPolicy = model.DNSAnswerPolicy{PolicyKind: model.DNSAnswerPolicyKindPhysicalOrder, AllowedEdgeGroups: []string{"edge-group-a", "edge-group-b"},
					TTLSeconds: r.AnswerPolicy.TTLSeconds, HealthRequired: true, RouteReadyRequired: true,
					PhysicalOrder: model.CloneDNSPhysicalOrder(dns.Policy.DNSAnswerRules[0].PhysicalOrder)}
			}
		}
		if err := ValidateDNSQueryViews(dns.QueryViews, dns.Records, dns.ConsumerViews, dns.ReadinessPlan, dns.Policy); err != nil {
			t.Fatal("invalid predecessor", err)
		}
		prior, _ := Digest(dns)
		var prepared HostedDNSContent
		live := dns
		for _, phase := range []string{"prepare", "forward", "withdraw"} {
			out, err := ComposeHostedDNSPhase(live, p, phase)
			if err != nil {
				t.Fatalf("order contraction at %s: %v", phase, err)
			}
			if phase == "prepare" {
				prepared = out
			}
			if len(out.Rules) != 2 {
				t.Fatal("both the hosted name and its alias need a rule")
			}
			for _, r := range out.Rules {
				order := r.PhysicalOrder
				if !slices.Equal(order.OrderedEdgeIDs, []string{"edge-a"}) || order.PrimarySince != nil || order.QualityObservedAt == nil || !order.QualityObservedAt.Equal(epoch) {
					t.Fatalf("%s retained a withdrawn primary or changed observation age: %+v", phase, order)
				}
			}
			if phase == "withdraw" && !reflect.DeepEqual(out, prepared) {
				t.Fatal("path withdrawal readmitted the held Edge")
			}
			live.Policy.DNSAnswerRules = out.Rules
			live.ReadinessPlan, live.QueryViews = &out.Plan, out.Views
		}
		if after, _ := Digest(dns); after != prior {
			t.Fatal("phase composition modified the selected predecessor")
		}
		dns.Policy.DNSAnswerRules[0].PhysicalOrder.OrderedEdgeIDs = []string{"edge-a"}
		if _, err := ComposeHostedDNSPhase(dns, p, "prepare"); err == nil {
			t.Fatal("contraction concealed a rule/view mismatch")
		}
	})
}
