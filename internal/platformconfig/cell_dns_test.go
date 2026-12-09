package platformconfig_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeartifact"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func TestCellDNSReferencesIndependentProjectionsAndPreservesQuorum(t *testing.T) {
	r := celldns.Request(t)
	before, _ := json.Marshal(r)
	c := celldns.Compile(t, r)
	testkit.Require(t, !(c.RouteArtifact.Content != nil || c.TLSArtifact.Content != nil || !reflect.DeepEqual(c.ReleaseSet.ArtifactKinds, []string{model.PlatformArtifactKindDNSAnswerBundle}) || len(c.ReleaseSet.ConsumerTopology.EdgeNodeIDs) != 0 || !reflect.DeepEqual(c.ReleaseSet.ConsumerTopology.DNSNodeIDs, []string{"dns-a"})), "DNS publication acquired routing authority")
	testkit.NoErr(t, platformconfig.ValidateDNSCellPlan(c.DNSArtifact))
	var plan platformconfig.DNSReadinessPlan
	raw, _ := json.Marshal(c.DNSArtifact.Content["readiness_plan"])
	json.Unmarshal(raw, &plan)
	testkit.Requiref(t, !(len(plan.Probes) != 2 || len(plan.Records) != 1 || plan.Records[0].MinimumHealthyEdges != 2 || plan.Records[0].MinDistinctCells != 2 || plan.Records[0].MinDistinctDomains["provider"] != 2), "lost route quorum: %+v", plan)
	testkit.Require(t, !platformconfig.DNSReadinessQuorum(plan.Records[0], func(target platformconfig.DNSReadinessTarget) bool { return target.EdgeID == "edge-a" }), "one physical Edge satisfied quorum")
	testkit.Require(t, platformconfig.DNSReadinessQuorum(plan.Records[0], func(platformconfig.DNSReadinessTarget) bool { return true }), "complete quorum rejected")
	testkit.Require(t, plan.Probes[0].RouteDigest != plan.Probes[1].RouteDigest, "independent upstream projections were merged")
	for _, p := range r.CellRoutePublications {
		binding, err := platformconfig.CellRoutePublicationBinding(p)
		testkit.NoErr(t, err)
		a := model.PlatformConsumerAssignment{ReleaseSetID: p.Parent.ID, ArtifactID: p.Route.ID, ArtifactKind: p.Route.ArtifactKind, ScopeKey: p.Parent.ScopeKey, ContentHash: p.Route.ContentHash, ExpectedGeneration: p.Route.Generation, GenerationSequence: p.Route.GenerationSequence, ExpectedConsumerSetID: "set", Revision: 1, ArtifactReleaseID: celldns.Publication(p).ID, FencingToken: celldns.Publication(p).FencingToken, ReleaseChannel: celldns.Publication(p).ReleaseChannel}
		projected, err := routeartifact.ProjectRelease(p.Parent, p.Route, a, celldns.Publication(p), celldns.Keys())
		testkit.Require(t, !(err != nil || !reflect.DeepEqual(binding, projected.TrafficRelease)), "DNS reference and actual Worker binding differ", err)
	}
	after, _ := json.Marshal(r)
	testkit.Require(t, string(before) == string(after), "compiler changed caller inputs")
	slices.Reverse(r.Intent.CellRoutePublications)
	slices.Reverse(r.CellRoutePublications)
	slices.Reverse(r.RuntimeSnapshot.DNSEdgeEndpoints)
	r.CreatedAt = r.CreatedAt.Add(24 * time.Hour)
	replay := celldns.Compile(t, r)
	testkit.Require(t, reflect.DeepEqual(c.DNSArtifact.Content, replay.DNSArtifact.Content), "replay depends on enumeration or wall clock")
}

func TestCellDNSRejectsUnboundOrInsufficientInputs(t *testing.T) {
	for name, mutate := range map[string]func(*platformconfig.CompileRequest){
		"shadow reference": func(r *platformconfig.CompileRequest) { r.Intent.CellRoutePublications[0].ReleaseChannel = "shadow" },
		"wrong fence": func(r *platformconfig.CompileRequest) {
			r.CellRoutePublications[0].Reference.FencingToken++
		},
		"wrong parent": func(r *platformconfig.CompileRequest) {
			r.CellRoutePublications[0].Parent.ID = "different"
		},
		"tampered route": func(r *platformconfig.CompileRequest) {
			r.CellRoutePublications[0].Route.Content["routes"] = []any{}
		},
		"foreign member": func(r *platformconfig.CompileRequest) { r.Intent.EdgeTopology.Edges[0].ID = "foreign" },
		"mixed endpoint": func(r *platformconfig.CompileRequest) { r.RuntimeSnapshot.DNSEdgeEndpoints[0].EdgeGroupID = "cell-b" },
		"extra reference": func(r *platformconfig.CompileRequest) {
			r.CellRoutePublications = append(r.CellRoutePublications, r.CellRoutePublications[0])
		},
		"one edge": func(r *platformconfig.CompileRequest) {
			r.RuntimeSnapshot.DNSEdgeEndpoints = r.RuntimeSnapshot.DNSEdgeEndpoints[:1]
		},
		"same provider": func(r *platformconfig.CompileRequest) {
			r.Intent.EdgeTopology.Edges[1].FailureDomains["provider"] = "provider-a"
		},
		"wrong capability": func(r *platformconfig.CompileRequest) { r.Intent.EdgeTopology.Edges[1].Capabilities = []string{"http"} },
		"wrong pool": func(r *platformconfig.CompileRequest) {
			r.Policy.EdgeSelectionConstraints[0].AllowedPoolIDs = []string{"pool-other"}
		},
		"foreign constraint owner": func(r *platformconfig.CompileRequest) { r.Policy.EdgeSelectionConstraints[0].TenantID = "tenant-other" },
		"own routes": func(r *platformconfig.CompileRequest) {
			r.Intent.Routes = []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin:8080"}}
		},
		"route policy override": func(r *platformconfig.CompileRequest) { r.Policy.TLSReadiness = r.Policy.DNSReadiness },
		"mutable origins": func(r *platformconfig.CompileRequest) {
			r.RuntimeSnapshot.Origins = []platformconfig.OriginObservation{{Ref: "origin"}}
		},
		"legacy alias": func(r *platformconfig.CompileRequest) { r.Intent.EdgeTopology.Cells[0].LegacyGroupID = "edge-group-a" },
		"foreign DNS":  func(r *platformconfig.CompileRequest) { r.Intent.DNSConsumers[0].EdgeGroupID = "cell-a" },
	} {
		t.Run(name, func(t *testing.T) {
			r := celldns.Request(t)
			mutate(&r)
			if _, err := platformconfig.Compile(r); err == nil {
				t.Fatal("invalid independent DNS compiled")
			}
		})
	}
}

func TestCellDNSReplayRejectsEditedRequirements(t *testing.T) {
	for _, field := range []string{"minimum_healthy_edges", "targets", "cell_publication_digest", "route_digest"} {
		t.Run(field, func(t *testing.T) {
			c := celldns.Compile(t, celldns.Request(t))
			plan := c.DNSArtifact.Content["readiness_plan"].(map[string]any)
			switch field {
			case "minimum_healthy_edges":
				plan["records"].([]any)[0].(map[string]any)[field] = float64(1)
			case "targets":
				plan["records"].([]any)[0].(map[string]any)[field] = []any{}
			default:
				plan["probes"].([]any)[0].(map[string]any)[field] = "changed"
			}
			testkit.Require(t, platformconfig.ValidateDNSCellPlan(c.DNSArtifact) != nil, "edited proof requirements accepted")
		})
	}
}

func TestCellDNSRetainsCellPolicyFloorWithoutDNSSelectionOverride(t *testing.T) {
	r := celldns.Request(t)
	r.Policy.EdgeSelectionConstraints = nil
	c := celldns.Compile(t, r)
	testkit.NoErr(t, platformconfig.ValidateDNSCellPlan(c.DNSArtifact))
	var plan platformconfig.DNSReadinessPlan
	raw, _ := json.Marshal(c.DNSArtifact.Content["readiness_plan"])
	json.Unmarshal(raw, &plan)
	testkit.Require(t, plan.Records[0].MinimumHealthyEdges == 2, "DNS lowered referenced Cell policy floor")
	r.RuntimeSnapshot.DNSEdgeEndpoints = r.RuntimeSnapshot.DNSEdgeEndpoints[:1]
	if _, err := platformconfig.Compile(r); err == nil {
		t.Fatal("one physical Edge bypassed Cell floor")
	}
}

func TestCellDNSCannotDropPinnedRouteOrExcludedPhysicalEdge(t *testing.T) {
	for _, field := range []string{"excluded_edge_ids", "excluded_edge_group_ids", "dns_placement_edge_group_id", "min_healthy_edge_nodes"} {
		t.Run(field, func(t *testing.T) {
			r := celldns.Request(t)
			r.Policy.EdgeSelectionConstraints = nil
			p := &r.CellRoutePublications[0]
			route := p.Route.Content["routes"].([]any)[0].(map[string]any)
			switch field {
			case "excluded_edge_ids":
				route[field] = []any{"edge-a"}
			case "excluded_edge_group_ids":
				route[field] = []any{"cell-a"}
			case "dns_placement_edge_group_id":
				route[field] = "cell-other"
			case "min_healthy_edge_nodes":
				route[field] = float64(3)
			}
			p.Route = celldns.Sign(t, p.Route, p.Route.ID, 1)
			p.Reference.RouteArtifactDigest = p.Route.ContentHash
			r.Intent.CellRoutePublications[0] = p.Reference
			if _, err := platformconfig.Compile(r); err == nil {
				t.Fatalf("DNS ignored referenced route %s", field)
			}
		})
	}
}

func TestCellDNSPerRouteMinimumCannotLowerCellPolicyFloor(t *testing.T) {
	r := celldns.Request(t)
	r.Policy.EdgeSelectionConstraints = nil
	for i := range r.CellRoutePublications {
		p := &r.CellRoutePublications[i]
		p.Route.Content["routes"].([]any)[0].(map[string]any)["min_healthy_edge_nodes"] = float64(1)
		p.Route = celldns.Sign(t, p.Route, p.Route.ID, 1)
		p.Reference.RouteArtifactDigest = p.Route.ContentHash
		r.Intent.CellRoutePublications[i] = p.Reference
	}
	c := celldns.Compile(t, r)
	var plan platformconfig.DNSReadinessPlan
	raw, _ := json.Marshal(c.DNSArtifact.Content["readiness_plan"])
	json.Unmarshal(raw, &plan)
	testkit.Require(t, plan.Records[0].MinimumHealthyEdges == 2, "route override lowered Cell minimum")
}

func TestCellDNSInactiveDependenciesRespectOmitAndErrorPagePolicy(t *testing.T) {
	for _, scenario := range []string{"omit unavailable", "omit disabled", "error page", "mixed active", "missing dependency", "foreign owner", "route policy denied", "orphan query rule"} {
		t.Run(scenario, func(t *testing.T) {
			r := celldns.Request(t)
			r.Intent.DNS[0].RecordKind = model.EdgeDNSRecordKindPlatform
			r.Intent.DNS = append(r.Intent.DNS, platformconfig.DNSIntent{Hostname: "static.example.test", Type: "TXT", Values: []string{"retained"}, TTL: 60})
			if scenario == "omit unavailable" || scenario == "omit disabled" || scenario == "route policy denied" {
				r.Policy.DNSAnswerRules, r.RuntimeSnapshot.DNSSelections = nil, nil
			}
			if scenario == "error page" || scenario == "route policy denied" {
				r.Policy.DNSRouteStateConstraints = []platformconfig.DNSRouteStateConstraint{{RecordKind: model.EdgeDNSRecordKindPlatform, InactiveBehavior: "serve_error_page"}}
			}
			for i := range r.CellRoutePublications {
				p := &r.CellRoutePublications[i]
				route := p.Route.Content["routes"].([]any)[0].(map[string]any)
				if scenario != "mixed active" || i == 0 {
					route["enabled"], route["status"] = false, "unavailable"
					if scenario == "omit disabled" {
						route["status"] = "disabled"
					}
				}
				if scenario == "missing dependency" {
					route["hostname"] = "different.example.test"
				}
				if scenario == "foreign owner" {
					route["tenant_id"] = "foreign-tenant"
				}
				if scenario == "route policy denied" {
					route["route_policy"] = model.EdgeRoutePolicyRouteAOnly
				}
				p.Route = celldns.Sign(t, p.Route, p.Route.ID, 1)
				p.Reference.RouteArtifactDigest = p.Route.ContentHash
				r.Intent.CellRoutePublications[i] = p.Reference
			}
			compiled, err := platformconfig.Compile(r)
			if scenario == "mixed active" || scenario == "missing dependency" || scenario == "foreign owner" || scenario == "orphan query rule" {
				testkit.Require(t, err != nil, "missing, unauthorized or insufficient active dependencies accepted")
				return
			}
			testkit.Require(t, err == nil, "known inactive dependencies blocked compilation", err)
			if err := platformconfig.ValidateDNSCellPlan(compiled.DNSArtifact); err != nil {
				t.Fatal("offline replay rejected", err)
			}
			var payload struct {
				Plan    platformconfig.DNSReadinessPlan `json:"readiness_plan"`
				Records []platformconfig.DNSIntent      `json:"records"`
				Queries []platformconfig.DNSQueryView   `json:"query_views"`
			}
			raw, _ := json.Marshal(compiled.DNSArtifact.Content)
			testkit.NoErr(t, json.Unmarshal(raw, &payload))
			testkit.Require(t, slices.ContainsFunc(payload.Records, func(r platformconfig.DNSIntent) bool {
				return r.Hostname == "static.example.test" && r.Type == "TXT" && reflect.DeepEqual(r.Values, []string{"retained"})
			}), "inactive route removed unrelated DNS data")
			if scenario == "error page" {
				testkit.Require(t, !(len(payload.Plan.Records) != 1 || len(payload.Plan.Probes) != 2 || payload.Plan.Records[0].MinimumHealthyEdges != 2), "error page lost exact quorum")
				for _, p := range payload.Plan.Probes {
					testkit.Require(t, p.State == "unavailable", "error page lost loaded-state proof")
				}
			} else {
				testkit.Require(t, !(len(payload.Plan.Records) != 0 || len(payload.Plan.Probes) != 0), "omitted route obtained proof authority")
				for _, record := range payload.Records {
					testkit.Require(t, record.Hostname != "app.example.test", "omitted route regained an answer")
				}
				for _, view := range payload.Queries {
					for _, record := range view.Records {
						testkit.Require(t, record.Name != "app.example.test", "omitted route regained query candidates")
					}
				}
			}
		})
	}
}
