package platformconfig

import (
	"testing"

	"fugue/internal/model"
)

func TestDNSRouteDispatchRequiresSafeOverlap(t *testing.T) {
	const group = "edge-group-test"
	route := func(version string) model.EdgeRouteIntentSnapshot {
		return model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{{
			Hostname: "app.example.test", TenantID: "owner", AppID: "app", OriginStatus: "active", RoutePolicy: "edge_enabled",
			Upstreams: []model.EdgeRouteUpstream{{ReleaseID: version, Role: "stable", Status: "active", Weight: 100, UpstreamURL: "https://" + version + ".example.test"}},
		}}}
	}
	plan := func(version string) DNSArtifactPayload {
		pool := &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"left", "right"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}
		record := model.EdgeDNSRecord{Name: "app.example.test", Type: "A", AnswerPolicy: model.DNSAnswerPolicy{Availability: pool, PhysicalSelection: &model.DNSPhysicalSelection{OrderedEdgeIDs: []string{"left"}}}}
		rule := DNSReadinessRecord{Hostname: record.Name, MinimumHealthyEdges: 1}
		for i, id := range pool.OrderedEdgeIDs {
			ip := []string{"192.0.2.1", "192.0.2.2"}[i]
			record.Candidates = append(record.Candidates, model.EdgeDNSAnswerCandidate{EdgeGroupID: group, EdgeID: id, IP: ip})
			rule.Targets = append(rule.Targets, DNSReadinessTarget{EdgeID: id, EdgeGroupID: group, Address: ip, Family: "A", ProbeIDs: []string{version + id}})
		}
		return DNSArtifactPayload{ReadinessPlan: &DNSReadinessPlan{Records: []DNSReadinessRecord{rule}}, QueryViews: []DNSQueryView{{Records: []model.EdgeDNSRecord{record}}}, Policy: PolicySnapshot{DNSQueryPolicy: &DNSQueryPolicy{AvailabilityRoutes: []DNSAvailabilityRoute{{Hostname: record.Name, Policy: *pool}}}}}
	}
	for _, tc := range []string{"handoff", "unchanged", "no new quorum", "old dual stack", "other group", "removed target", "policy change", "weight", "owner", "disable", "exclude", "unrelated sole selector", "conflicting readers"} {
		t.Run(tc, func(t *testing.T) {
			a, b := route("previous"), route("next")
			old, next := plan("previous"), plan("next")
			row := next.QueryViews[0].Records[0]
			owner, want := group, ""
			switch tc {
			case "handoff":
				want = "left"
			case "unchanged":
				b = a
			case "no new quorum":
				next.ReadinessPlan.Records[0].MinimumHealthyEdges = 2
			case "old dual stack":
				old.ReadinessPlan.Records[0].RequireDualStack = true
			case "other group":
				owner = "edge-group-peer"
			case "removed target":
				next.ReadinessPlan.Records[0].Targets = next.ReadinessPlan.Records[0].Targets[1:]
			case "policy change":
				next.Policy.DNSQueryPolicy.AvailabilityRoutes[0].Policy.RecoverySuccesses++
			case "weight":
				b.Routes[0].Upstreams[0].Weight = 90
			case "owner":
				b.Routes[0].TenantID = "different"
			case "disable":
				b.Routes[0].OriginStatus = "disabled"
			case "exclude":
				b.Routes[0].ExcludedEdgeIDs = []string{"left"}
			case "unrelated sole selector":
				row.Name = "single.example.test"
				row.AnswerPolicy.Availability = nil
				next.QueryViews[0].Records = append(next.QueryViews[0].Records, row)
			case "conflicting readers":
				row.AnswerPolicy.Availability = model.CloneDNSAvailabilityPolicy(row.AnswerPolicy.Availability)
				row.AnswerPolicy.Availability.OrderedEdgeIDs = []string{"right", "left"}
				next.QueryViews = append(next.QueryViews, DNSQueryView{Records: []model.EdgeDNSRecord{row}})
			}
			change := EvaluateTransition(a, b)
			decision := change.WithDNS(owner, "full", old, next)
			got := decision.HeldEdgeID
			wire, err := decision.Directive()
			if err != nil {
				t.Fatal(err)
			}
			if want == "" && wire != "direct" {
				t.Fatalf("policy change or infeasible overlap retained a reader: %+v", decision)
			}
			if want != "" {
				if _, err := change.Directive(); err == nil {
					t.Fatal("unexamined DNS allowed traffic")
				}
				if wire != "wait left full" || decision.Reason != DNSAdoptionPending || decision.ObserveDNS(false) != decision {
					t.Fatalf("missing hold: %+v", decision)
				}
				adopted := decision.ObserveDNS(true)
				if wire, err := adopted.Directive(); err != nil || wire != "direct" || adopted.Reason != DNSAdoptionVerified {
					t.Fatalf("stalled after verified DNS: %+v", adopted)
				}
			}
			if got != want {
				t.Fatalf("held %q, want %q", got, want)
			}
		})
	}
}
