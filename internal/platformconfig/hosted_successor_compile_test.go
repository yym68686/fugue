package platformconfig

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func testHostSuccessorInterleaving(t *testing.T, old, edit CompileRequest, src HostedAddressSource, stable func(*testing.T, HostedAddressSource, HostedScopeProposal), fixtures ...func(HostedAddressSource, HostedScopeProposal)) {
	b := DNSIntent{Hostname: "independent.example.test", Type: "A", Values: []string{"192.0.2.10"}, TTL: 90}
	old.Intent.DNS = append(slices.Clone(old.Intent.DNS), b)
	// A separate route under B changes deployment while A is in flight.
	// Its origin fact is freshly captured and its DNS address stays put.
	foreign := old.Intent.Routes[0]
	// B is a different host, not a different app: one of A's four paths
	// addresses this same application. App ID alone is not a DNS boundary.
	foreign.Hostname, foreign.DeploymentGeneration = b.Hostname, "deployment-old"
	foreign.RecordOriginForTest(t, "/", "independent-runtime")
	observation := old.RuntimeSnapshot.Origins[0]
	observation.Ref, observation.RuntimeID = foreign.OriginRef, foreign.RuntimeID
	old.Intent.Routes = append(slices.Clone(old.Intent.Routes), foreign)
	old.RuntimeSnapshot.Origins = append(slices.Clone(old.RuntimeSnapshot.Origins), observation)
	edit.Intent.DNS = slices.Clone(edit.Intent.DNS)
	edit.Intent.Routes = slices.Clone(edit.Intent.Routes)
	for _, path := range []string{"/rpc", "/health"} {
		r := edit.Intent.Routes[1]
		r.RecordOriginForTest(t, path, r.RuntimeID)
		edit.Intent.Routes = append(edit.Intent.Routes, r)
		f := edit.RuntimeSnapshot.Origins[1]
		f.Ref = r.OriginRef
		edit.RuntimeSnapshot.Origins = append(slices.Clone(edit.RuntimeSnapshot.Origins), f)
		for i, d := range edit.Intent.DNS {
			ptr := *d.Route
			ptr.Bindings = append(slices.Clone(ptr.Bindings), DNSRouteBinding{Hostname: r.Hostname, PathPrefix: path, AppID: r.AppID})
			edit.Intent.DNS[i].Route = &ptr
		}
	}
	pending := b
	pending.TTL = 300
	edit.Intent.DNS = append(edit.Intent.DNS, pending)
	newForeign := foreign
	newForeign.DeploymentGeneration = "deployment-new"
	edit.Intent.Routes = append(edit.Intent.Routes, newForeign)
	edit.RuntimeSnapshot.Origins = append(slices.Clone(edit.RuntimeSnapshot.Origins), observation)
	bTLS := TLSIntent{Hostname: b.Hostname, AppID: foreign.AppID, TenantID: foreign.TenantID, DomainRef: "domain-independent", Policy: "automatic"}
	edit.Intent.TLS = append(slices.Clone(edit.Intent.TLS), bTLS)
	bFact := TLSDomainObservation{Hostname: b.Hostname, AppID: bTLS.AppID, TenantID: bTLS.TenantID, Ref: bTLS.DomainRef, Status: "verified", VerifiedAt: edit.RuntimeSnapshot.CapturedAt}
	edit.RuntimeSnapshot.TLSDomains = append(slices.Clone(edit.RuntimeSnapshot.TLSDomains), bFact)
	if len(fixtures) > 0 {
		shared := old.Intent.Routes[0]
		rule := TrafficPolicyConstraint{ID: "shared-rule", TenantID: shared.TenantID, AppID: shared.AppID, Mode: model.AppTrafficModeSingle, StableReleaseID: "host-stable-v1", StableWeight: 100}
		for _, req := range []*CompileRequest{&old, &edit} {
			req.Policy.TrafficConstraints = []TrafficPolicyConstraint{rule}
			req.RuntimeSnapshot.Releases = []ReleaseObservation{{ID: rule.StableReleaseID, AppID: shared.AppID, TenantID: shared.TenantID, RuntimeID: shared.RuntimeID, Status: "active", UpstreamURL: "http://host-release-v1.example.test", ObservedAt: *req.RuntimeSnapshot.CapturedAt}}
		}
	}
	setBase := func(c CompileResult, token int64) {
		src.Publication.FencingToken = token
		src.Publication.ReleaseID = "selected-" + c.ReleaseArtifact.Generation
		src.Publication.ReleaseSetID = c.ReleaseArtifact.Generation
		src.Publication.RouteArtifactID, src.Publication.TLSArtifactID, src.Publication.DNSArtifactID = c.RouteArtifact.Generation, c.TLSArtifact.Generation, c.DNSArtifact.Generation
		src.Publication.ReleaseSetDigest, _ = Digest(c.ReleaseArtifact.Content)
		src.Publication.RouteArtifactDigest, _ = Digest(c.RouteArtifact.Content)
		src.Publication.TLSArtifactDigest, _ = Digest(c.TLSArtifact.Content)
		src.Publication.DNSArtifactDigest, _ = Digest(c.DNSArtifact.Content)
		route, tls := c.RouteArtifact, c.TLSArtifact
		route.ScopeKey, tls.ScopeKey = GlobalScopeKey, GlobalScopeKey
		route.ID, route.ContentHash = src.Publication.RouteArtifactID, src.Publication.RouteArtifactDigest
		tls.ID, tls.ContentHash = src.Publication.TLSArtifactID, src.Publication.TLSArtifactDigest
		src.PriorRoute, src.PriorTLS = &route, &tls
		read := func(v any, dest any) {
			raw, e := json.Marshal(v)
			testkit.Require(t, e == nil, e)
			if e = json.Unmarshal(raw, dest); e != nil {
				t.Fatal(e)
			}
		}
		src.PriorIntent = PlatformIntent{}
		read(c.IntentArtifact.Content, &src.PriorIntent)
		src.Prior = DNSArtifactPayload{}
		read(c.DNSArtifact.Content, &src.Prior)
		src.Inherited = c.InputSnapshot.HostedAddressReservations
		src.PriorDNSSelections = c.InputSnapshot.DNSSelections
	}
	base, e := Compile(old)
	testkit.Require(t, e == nil, e)
	setBase(base, 1)
	stage, cap, e := CompileHostedPathWithCapture(edit, src)
	testkit.Require(t, e == nil, e)
	ps, e := BuildHostedScopeProposals(src, stage, cap)
	testkit.Require(t, !(e != nil || len(ps) != 1), "offer", e)
	p := ps[0]
	if len(fixtures) > 0 {
		for _, c := range fixtures {
			c(src, p)
		}
		return
	}
	t.Run("foreign measured selector needs a fresh baseline", func(t *testing.T) {
		saved := src
		defer func() { src = saved }()
		peer := "measured.example.test"
		measured := physicalQueryFixture()
		addPeer := func(req CompileRequest, narrow bool) CompileRequest {
			route := old.Intent.Routes[0]
			route.Hostname = peer
			route.RecordOriginForTest(t, "/", route.RuntimeID)
			origin := old.RuntimeSnapshot.Origins[0]
			origin.Ref = route.OriginRef
			req.Intent.Routes = append(slices.Clone(req.Intent.Routes), route)
			req.RuntimeSnapshot.Origins = append(slices.Clone(req.RuntimeSnapshot.Origins), origin)
			dns := req.Intent.DNS[0]
			dns.Hostname, dns.AppID, dns.RecordKind = peer, route.AppID, "custom-domain-target"
			dns.Type, dns.Route = "FUGUE_ROUTE", &DNSRouteIntent{
				Hostnames: []string{peer}, DNSApplicationIntent: *measured.Intent.DNS[0].Application,
			}
			dns.Application, dns.Values = nil, []string{}
			req.Intent.DNS = append(slices.Clone(req.Intent.DNS), dns)
			rule, fact := measured.Policy.DNSAnswerRules[0], measured.RuntimeSnapshot.DNSSelections[0]
			rule.Hostname, fact.Hostname = peer, peer
			fact.ObservedAt = *req.RuntimeSnapshot.CapturedAt
			fact.PhysicalSelection = model.CloneDNSPhysicalSelection(fact.PhysicalSelection)
			fact.PhysicalSelection.CapturedAt = fact.ObservedAt
			if narrow {
				fact.Candidates = fact.Candidates[:1]
				fact.PhysicalSelection.PrimaryEdgeID = fact.Candidates[0].EdgeID
				fact.PhysicalSelection.OrderedEdgeIDs = []string{fact.Candidates[0].EdgeID}
			}
			req.Policy.DNSAnswerRules = append(slices.Clone(req.Policy.DNSAnswerRules), rule)
			req.RuntimeSnapshot.DNSSelections = append(slices.Clone(req.RuntimeSnapshot.DNSSelections), fact)
			return req
		}
		withPeer := addPeer(old, false)
		before, err := Compile(withPeer)
		mustNoErr(t, err)
		setBase(before, 1)
		next := addPeer(edit, true)
		stage, capture, err := CompileHostedPathWithCapture(next, src)
		mustNoErr(t, err)
		proposals, err := BuildHostedScopeProposals(src, stage, capture)
		testkit.Require(t, !(err != nil || len(proposals) != 1), "build host offer:", err)
		_, err = CompileHostedSuccessor(next, src, proposals[0], "prepare")
		testkit.Requiref(t, !(!errors.Is(err, ErrHostedSuccessorNeedsBaseline) || !strings.Contains(err.Error(), peer)), "expected foreign selector to defer the scoped successor, got %v", err)
		seen := false
		for _, view := range compiledQueryViews(t, stage) {
			for _, record := range view.Records {
				if record.Name == peer {
					seen = true
					testkit.Require(t, !(!slices.Equal(record.AnswerPolicy.PhysicalSelection.OrderedEdgeIDs, []string{"edge-a"}) ||
						len(record.Candidates) != 1 || record.Candidates[0].EdgeID != "edge-a"), "fresh baseline did not use exactly the authorized endpoint")
				}
			}
		}
		testkit.Require(t, seen, "baseline omitted the independently compiled peer")
		testkit.Require(t, ValidateHostedPublicationIsolation(before.DNSArtifact, stage.DNSArtifact) != nil, "a host preparation must still reject the sibling wire change")
		refresh, err := CompileHostedBaselineRefresh(stage, src, capture)
		testkit.Require(t, !(err != nil || len(refresh.InputSnapshot.HostedAddressReservations) != 0), "ordinary DNS refresh issued new reservation or failed", err)
		routes, err := ProjectRouteArtifact(refresh.RouteArtifact)
		testkit.Require(t, !(err != nil || !slices.ContainsFunc(routes.Routes, func(r model.EdgeRouteIntent) bool {
			return r.Hostname == p.Host && r.PathPrefix == "/" && r.AppID == p.Before.Owner.AppID
		}) || slices.ContainsFunc(routes.Routes, func(r model.EdgeRouteIntent) bool {
			return r.Hostname == p.Host && r.PathPrefix != "/"
		})), "ordinary DNS refresh changed the active path bindings", err)
		setBase(refresh, 2)
		for _, r := range src.Prior.ReadinessPlan.Records {
			for _, target := range r.Targets {
				testkit.Require(t, !((r.Hostname == p.Host || r.Hostname == peer) && target.EdgeID == "edge-b"), "ordinary DNS refresh reoffered the withdrawn endpoint")
			}
		}
		got, pending, err := CompileHostedPathWithCapture(next, src)
		testkit.Require(t, !(err != nil || pending == nil || len(pending.Hosts) != 0 || !slices.Equal(pending.StableHosts, []string{p.Host}) || len(got.InputSnapshot.HostedAddressReservations) != 0), "recapture on the refreshed baseline still coupled DNS and paths", err)
		offers, err := BuildHostedScopeProposals(src, got, pending)
		testkit.Require(t, !(err != nil || len(offers) != 1), "path-only edit unavailable after global baseline replacement", err)
		q := offers[0]
		testkit.Require(t, !(q.Base != src.Publication || q.Base == p.Base || len(q.After.Routes) != 4 || !slices.Equal(q.Eligible, q.Physical) || !reflect.DeepEqual(q.Before, q.Prepared)), "stale parent, topology or routes")
		if stable != nil {
			stable(t, src, q)
		}
		// Reuse the compiled image, not an old complete parent. Every
		// phase must keep the refreshed wire and the independent peer.
		view := src.Prior
		for _, phase := range []string{"prepare", "forward", "withdraw"} {
			res, e := ComposeHostedDNSPhase(view, q, phase)
			testkit.Require(t, !(e != nil || !reflect.DeepEqual(res.Views, src.Prior.QueryViews) || !reflect.DeepEqual(res.Rules, src.Prior.Policy.DNSAnswerRules)), "ordinary path DNS drift", phase, e)
			view.ReadinessPlan = &res.Plan
		}
		testkit.Require(t, reflect.DeepEqual(view.ReadinessPlan, src.Prior.ReadinessPlan), "ordinary withdrawal changed readiness outside the new paths")
		stable, err := IndependentManagedBaselineRequest(src, next, pending)
		mustNoErr(t, err)
		ordinary, err := CompileIndependentManagedBaseline(src, stable)
		mustNoErr(t, err)
		retained, err := ProjectRouteArtifact(ordinary.RouteArtifact)
		testkit.Require(t, !(err != nil || slices.ContainsFunc(retained.Routes, func(r model.EdgeRouteIntent) bool {
			return r.Hostname == q.Host && (r.PathPrefix != "/" || r.AppID != q.Before.Owner.AppID)
		}) || !slices.ContainsFunc(retained.Routes, func(r model.EdgeRouteIntent) bool {
			return r.Hostname == foreign.Hostname && r.DeploymentGeneration == newForeign.DeploymentGeneration
		})), "ordinary baseline consumed A or lost B", err)
		missing := next
		missing.RuntimeSnapshot.Origins = nil
		if _, e := IndependentManagedBaselineRequest(src, missing, pending); e == nil {
			t.Fatal("retained route without real current origin")
		}
		dnsArtifact, err := globalProposalArtifact(got.DNSArtifact, model.PlatformArtifactKindDNSAnswerBundle)
		mustNoErr(t, err)
		nextDNS, err := DecodeDNSArtifact(dnsArtifact)
		testkit.Require(t, !(err != nil || ValidateHostedPublicationIsolation(refresh.DNSArtifact, got.DNSArtifact) != nil ||
			!slices.ContainsFunc(nextDNS.ReadinessPlan.Probes, func(pr DNSReadinessProbe) bool {
				return pr.Hostname == p.Host && pr.Path == "/api"
			})), "verified DNS refresh did not leave an independent path change", err)
	})
	t.Run("unselected dynamic hostname must not enter the scoped DNS compiler", func(t *testing.T) {
		// A newly enrolled sibling is valid in the complete business capture
		// but absent in the selected full. Its rule and observation used to
		// reach CompileDNSQueryViews after its declaration had been excluded.
		other := "new-sibling.example.test"
		next := edit
		route := old.Intent.Routes[0]
		route.Hostname = other
		route.RecordOriginForTest(t, "/", route.RuntimeID)
		origin := old.RuntimeSnapshot.Origins[0]
		origin.Ref = route.OriginRef
		next.Intent.Routes = append(slices.Clone(next.Intent.Routes), route)
		next.RuntimeSnapshot.Origins = append(slices.Clone(next.RuntimeSnapshot.Origins), origin)
		record := old.Intent.DNS[0]
		record.Hostname = other
		next.Intent.DNS = append(slices.Clone(next.Intent.DNS), record)
		rule, fact := edit.Policy.DNSAnswerRules[0], edit.RuntimeSnapshot.DNSSelections[0]
		rule.Hostname, fact.Hostname = other, other
		next.Policy.DNSAnswerRules = append(slices.Clone(next.Policy.DNSAnswerRules), rule)
		next.RuntimeSnapshot.DNSSelections = append(slices.Clone(next.RuntimeSnapshot.DNSSelections), fact)
		if _, err := Compile(next); err != nil {
			t.Fatal("invalid complete business fixture", err)
		}
		scoped, err := CompileHostedSuccessor(next, src, p, "prepare")
		mustNoErr(t, err)
		for _, v := range scoped.InputSnapshot.DNSSelections {
			testkit.Require(t, v.Hostname != other, "foreign DNS observation entered A's input")
		}
		payload, err := globalProposalArtifact(scoped.DNSArtifact, model.PlatformArtifactKindDNSAnswerBundle)
		mustNoErr(t, err)
		dns, err := DecodeDNSArtifact(payload)
		testkit.Require(t, !(err != nil || !reflect.DeepEqual(src.Prior.Records, dns.Records)), "selected wire records not preserved", err)
	})
	check := func(c CompileResult, count, ttl int) {
		t.Helper()
		q, e := ProjectRouteArtifact(c.RouteArtifact)
		wantTLS := 1
		if ttl == 300 {
			wantTLS = 2
			testkit.Require(t, slices.ContainsFunc(q.TLSAllowlist, func(v model.EdgeTLSAllowlistEntry) bool {
				return v.Hostname == b.Hostname && v.AppID == bTLS.AppID && v.TenantID == bTLS.TenantID && v.Status == bFact.Status
			}), "A altered B's separately published certificate ownership")
		}
		testkit.Require(t, !(e != nil || len(q.Routes) != count+1 || len(q.TLSAllowlist) != wantTLS || !slices.Contains(q.TLSAllowlist, p.Before.Owner)), "dispatch/TLS", e)
		expect := foreign.DeploymentGeneration
		if ttl == 300 {
			expect = newForeign.DeploymentGeneration
		}
		testkit.Require(t, slices.ContainsFunc(q.Routes, func(r model.EdgeRouteIntent) bool {
			return r.Hostname == b.Hostname && r.DeploymentGeneration == expect
		}), "B's independent route was overwritten")
		a, e := globalProposalArtifact(c.DNSArtifact, c.DNSArtifact.ArtifactKind)
		testkit.Require(t, e == nil, e)
		d, e := DecodeDNSArtifact(a)
		testkit.Require(t, e == nil, e)
		expected := slices.Clone(src.Prior.Records)
		found := false
		for i := range expected {
			if expected[i].Hostname == b.Hostname {
				expected[i].TTL = ttl
				found = true
			}
		}
		testkit.Require(t, !(!found || !reflect.DeepEqual(expected, d.Records)), "foreign address/TTL or hosted wire identity changed", d.Records)
	}
	mid, e := CompileHostedSuccessor(edit, src, p, "prepare")
	testkit.Require(t, e == nil, "prepare", e)
	check(mid, 1, 90)
	setBase(mid, 2)
	src.PriorHolds = src.EffectiveHolds
	active, e := CompileHostedSuccessor(edit, src, p, "forward")
	testkit.Require(t, e == nil, "forward", e)
	check(active, 4, 90)
	setBase(active, 3)
	// B's separate ordinary publication changes its real selected TTL.
	newB, staged, e := CompileHostedPathTransition(edit, src)
	testkit.Require(t, !(e != nil || staged), "independent update", e)
	check(newB, 4, 300)
	setBase(newB, 4)
	// A stale view of B in the inverse request must never replace the newer full.
	inverse := edit
	inverse.Intent = PlatformIntent{}
	raw, _ := json.Marshal(mid.IntentArtifact.Content)
	if e = json.Unmarshal(raw, &inverse.Intent); e != nil {
		t.Fatal(e)
	}
	inverse.RuntimeSnapshot = mid.InputSnapshot
	inverse.RuntimeSnapshot.TLSDomains = newB.InputSnapshot.TLSDomains
	inverse.RuntimeSnapshot.HostedAddressReservations = nil
	back, e := CompileHostedSuccessor(inverse, src, p, "withdraw")
	testkit.Require(t, e == nil, "withdraw", e)
	check(back, 1, 300)
	inverse.RuntimeSnapshot.TLSDomains = mid.InputSnapshot.TLSDomains
	if _, e := CompileHostedSuccessor(inverse, src, p, "withdraw"); e == nil {
		t.Fatal("withdrawal fabricated current evidence for B's retained certificate")
	}
	if _, e := CompileHostedSuccessor(inverse, src, p, "prepare"); e == nil {
		t.Fatal("stale prepare accepted")
	}
}
