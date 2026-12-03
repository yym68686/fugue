package routeartifact

import (
	"bytes"
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
)

func appVersionPlanFixture(t *testing.T) (AppVersionBase, AppVersionPlan, bundleauth.Keyring, time.Time) {
	t.Helper()
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	const host, alias, group = "app.example.test", "alias.example.test", "edge-group-a"
	const app, tenant, cluster = "app", "tenant", "cluster"
	options := pc.DNSApplicationIntent{IPv4Policy: "dual_stack_required", IPv6Policy: "dual_stack_required", TTLPolicy: "record", FallbackPolicy: "fail_closed"}
	stable := pc.TrafficPolicyConstraint{ID: "traffic", TenantID: tenant, AppID: app, Mode: model.AppTrafficModeSingle, StableReleaseID: "old", StableWeight: 100}
	routeIntent := pc.RouteIntent{
		Hostname: host, AppID: app, TenantID: tenant, RuntimeID: cluster, Enabled: true, Status: model.EdgeRouteStatusActive,
		UpstreamURL: "http://canonical:8080", UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService,
		UpstreamScope: model.EdgeRouteUpstreamScopeCluster, ServicePort: 8080, DeploymentGeneration: "old-image",
	}
	policy := pc.PolicySnapshot{
		Generation: "policy", DNSPlacementMode: pc.DNSPlacementConsumerReadiness, TrafficConstraints: []pc.TrafficPolicyConstraint{stable},
		DNSReadiness:          &pc.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 2, MaxProbes: 16},
		DNSQueryPolicy:        &pc.DNSQueryPolicy{RankingMode: "disabled", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120},
		DNSAuthorities:        []pc.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}},
		DNSClientPolicies:     []pc.DNSClientPolicy{{NodeID: "dns-a"}},
		TrafficRolloutCohorts: []pc.TrafficRolloutCohort{{ID: "first", EdgeGroupIDs: []string{group}}},
	}
	policy.TLSReadiness = policy.DNSReadiness
	req := pc.CompileRequest{
		Intent: pc.PlatformIntent{Generation: "intent", Routes: []pc.RouteIntent{routeIntent},
			DNS: []pc.DNSIntent{
				{Hostname: host, AppID: app, TenantID: tenant, Type: "FUGUE_APP", Values: []string{app}, TTL: 60, Application: &options},
				{Hostname: alias, AppID: app, TenantID: tenant, Type: "FUGUE_ROUTE", TTL: 60, Route: &pc.DNSRouteIntent{
					DNSApplicationIntent: options, Hostnames: []string{host}, Bindings: []pc.DNSRouteBinding{{Hostname: host, PathPrefix: "/", AppID: app}},
				}},
			},
			DNSConsumers: []pc.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: group, Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}},
		},
		Policy: policy, CreatedAt: now,
		RuntimeSnapshot: pc.RuntimeSnapshot{
			CapturedAt: &now, IntentGeneration: "intent", PolicyGeneration: "policy",
			DNSConsumers:     []pc.DNSConsumerObservation{{NodeID: "dns-a", EdgeGroupID: group, ObservedAt: now, A: []string{"8.8.8.8"}}},
			DNSEdgeEndpoints: []pc.DNSEdgeEndpoint{{EdgeID: "edge-a", EdgeGroupID: group, ObservedAt: now, A: []string{"93.184.216.34"}, AAAA: []string{"2606:4700:4700::1111"}}},
			Releases: []pc.ReleaseObservation{
				{ID: "old", TenantID: tenant, AppID: app, RuntimeID: cluster, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://old:8080", DeploymentGeneration: "old-image", ObservedAt: now},
				{ID: "new", TenantID: tenant, AppID: app, RuntimeID: cluster, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://new:8080", DeploymentGeneration: "new-image", ObservedAt: now},
			},
		},
	}
	for _, name := range []string{host, alias} {
		for _, family := range []struct{ name, ip string }{{"A", "93.184.216.34"}, {"AAAA", "2606:4700:4700::1111"}} {
			req.Policy.DNSAnswerRules = append(req.Policy.DNSAnswerRules, pc.DNSAnswerRule{NodeID: "dns-a", Hostname: name, Type: family.name, SelectionMode: "global", TTLSeconds: 60})
			req.RuntimeSnapshot.DNSSelections = append(req.RuntimeSnapshot.DNSSelections, pc.DNSSelectionObservation{
				NodeID: "dns-a", Hostname: name, Type: family.name, SourceGeneration: "signed", SourceDigest: "sha256:" + strings.Repeat("a", 64),
				ObservedAt: now, SelectedEdgeGroupID: group,
				Candidates: []pc.DNSSelectionCandidate{{IP: family.ip, EdgeID: "edge-a", EdgeGroupID: group, Weight: 100}},
			})
		}
	}
	old, err := pc.Compile(req)
	if err != nil {
		t.Fatal(err)
	}
	keys := bundleauth.NewKeyring("synthetic-app-version-signing-key", "test", "", "", nil)
	sign := func(a model.PlatformArtifact, id string) model.PlatformArtifact {
		t.Helper()
		a.ID, a.Status, a.GenerationSequence = id, model.PlatformArtifactStatusValidated, 1
		a.ScopeKey = a.Scope.Key
		a.ContentHash, err = pc.Digest(a.Content)
		if err != nil {
			t.Fatal(err)
		}
		a, err = platformsafety.SignPlatformArtifact(a, keys)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	parent := sign(pc.BuildReleaseSetArtifact(old.ReleaseSet, []string{"route", "dns", "tls"}, now), "parent")
	base := AppVersionBase{Parent: parent, Route: sign(old.RouteArtifact, "route"), DNS: sign(old.DNSArtifact, "dns"), Intent: pc.NormalizePlatformIntent(req.Intent),
		Release: model.PlatformArtifactRelease{ID: "full", ArtifactID: parent.ID, ArtifactKind: parent.ArtifactKind, ScopeKey: parent.ScopeKey,
			Generation: parent.Generation, VerifiedLKGGeneration: parent.Generation, Status: model.PlatformArtifactReleaseStatusActive,
			VerificationState: model.PlatformArtifactVerificationStateVerified, ReleaseChannel: model.PlatformArtifactReleaseChannelFull, FencingToken: 8},
	}
	lkg, err := platformsafety.SignPlatformLKGSnapshot(model.PlatformLKGSnapshot{
		ID: "positive", ArtifactID: parent.ID, ArtifactKind: parent.ArtifactKind, Scope: parent.Scope, ScopeKey: parent.ScopeKey,
		SchemaVersion: parent.SchemaVersion, Generation: parent.Generation, GenerationSequence: parent.GenerationSequence,
		ContentHash: parent.ContentHash, ArtifactProvenance: parent.Provenance, VerifiedByReleaseID: base.Release.ID,
		VerificationEvidenceHash: "sha256:" + strings.Repeat("b", 64), ExpiresAt: now.Add(2 * time.Minute), CreatedAt: now, UpdatedAt: now,
	}, keys)
	if err != nil {
		t.Fatal(err)
	}
	base.LKG = lkg
	dns, err := pc.DecodeDNSArtifact(base.DNS)
	if err != nil {
		t.Fatal(err)
	}
	desired := stable
	desired.Mode, desired.CandidateReleaseID, desired.StableWeight, desired.CandidateWeight = model.AppTrafficModeCanary, "new", 80, 20
	req.Policy.TrafficConstraints = []pc.TrafficPolicyConstraint{desired}
	req.Intent.Routes[0].DeploymentGeneration = "new-image"
	next, err := pc.Compile(req)
	if err != nil {
		t.Fatal(err)
	}
	routes := func(a model.PlatformArtifact) []pc.CompiledRoute {
		t.Helper()
		var rows []pc.CompiledRoute
		raw, err := json.Marshal(a.Content["routes"])
		if err != nil || json.Unmarshal(raw, &rows) != nil || len(rows) != 1 {
			t.Fatal("missing compiled route", err)
		}
		return rows
	}
	after := routes(next.RouteArtifact)
	proof, err := pc.PlanAppVersionProofs(base.Intent, base.Route, dns, desired, cluster, "new-image", routes(base.Route), after)
	if err != nil || proof.DNSDelta == nil {
		t.Fatal("missing app delta", err)
	}
	edgeDigest, err := pc.AppVersionEdgeSelectionDigest(proof.Edge, after)
	if err != nil {
		t.Fatal(err)
	}
	return base, AppVersionPlan{
		Parent: appVersionParent(base), LKGID: lkg.ID, LKGEvidence: lkg.VerificationEvidenceHash, RouteDigest: base.Route.ContentHash, DNSDigest: base.DNS.ContentHash,
		Revision: 1<<53 + 1, Runtime: cluster, Epoch: "new-image", Policy: desired, Routes: after, DNS: *proof.DNSDelta, EdgeDigest: edgeDigest,
		ObservedAt: now, ExpiresAt: now.Add(time.Minute),
	}, keys, now
}

func TestAppVersionSelectionBindsConsumerAndFence(t *testing.T) {
	base, plan, keys, at := appVersionPlanFixture(t)
	a, err := SignAppVersionPlan(plan, base, keys, at)
	if err != nil {
		t.Fatal(err)
	}
	const group = "edge-group-a"
	for _, row := range []struct {
		component string
		child     model.PlatformArtifact
	}{
		{model.PlatformConsumerComponentEdgeWorker, base.Route},
		{model.PlatformConsumerComponentDNSServer, base.DNS},
	} {
		t.Run(row.component, func(t *testing.T) {
			who := platformcontrol.PlatformComponentIdentityClaims{
				Component: row.component, NodeID: "node-a", ScopeKey: pc.GlobalScopeKey, ArtifactKinds: []string{row.child.ArtifactKind},
			}
			if row.component == model.PlatformConsumerComponentEdgeWorker {
				who.WorkerEnrollmentID = strings.Repeat("a", 32)
			}
			assignment := model.PlatformConsumerAssignment{
				ScopeKey: pc.GlobalScopeKey, ReleaseSetID: base.Parent.ID, ArtifactReleaseID: base.Release.ID, ReleaseChannel: "full", FencingToken: base.Release.FencingToken,
				ArtifactKind: row.child.ArtifactKind, ArtifactID: row.child.ID, ContentHash: row.child.ContentHash,
				GenerationSequence: row.child.GenerationSequence, ExpectedGeneration: row.child.Generation, ExpectedConsumerSetID: "live-set", Revision: 9,
			}
			var empty AppVersionSelectionCursor
			sign := func(cursor AppVersionSelectionCursor, expires time.Time) (model.PlatformArtifact, error) {
				return SignAppVersionSelection(a, base, who, assignment, group, plan.Policy.TenantID, plan.Policy.AppID, plan.Revision, cursor, at, expires, at, keys)
			}
			head, err := sign(empty, plan.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			cursor := AppVersionSelectionCursor{Fence: 1, Decision: head.ContentHash}
			verify := func(packet model.PlatformArtifact, id platformcontrol.PlatformComponentIdentityClaims, sel model.PlatformConsumerAssignment, g string, c AppVersionSelectionCursor, now time.Time) error {
				_, _, err := VerifyAppVersionSelection(packet, a, base, id, sel, g, plan.Policy.TenantID, plan.Policy.AppID, plan.Revision, c, keys, now)
				return err
			}
			for _, c := range []AppVersionSelectionCursor{empty, cursor} {
				if err := verify(head, who, assignment, group, c, at); err != nil {
					t.Fatal(err)
				}
			}
			next, err := sign(cursor, plan.ExpiresAt)
			if err != nil || verify(next, who, assignment, group, cursor, at) != nil {
				t.Fatal("exact successor failed", err)
			}
			if verify(next, who, assignment, group, empty, at) == nil ||
				verify(head, who, assignment, group, AppVersionSelectionCursor{Fence: 2, Decision: next.ContentHash}, at) == nil ||
				verify(next, who, assignment, group, AppVersionSelectionCursor{Fence: 1, Decision: next.ContentHash}, at) == nil {
				t.Fatal("accepted a skipped, replayed, or mismatched predecessor")
			}
			if _, err := sign(cursor, plan.ExpiresAt.Add(time.Second)); err == nil ||
				verify(head, who, assignment, group, cursor, plan.ExpiresAt) == nil {
				t.Fatal("selection extended the immutable plan lease")
			}
			other := who
			other.NodeID = "node-b"
			if verify(head, other, assignment, group, empty, at) == nil ||
				verify(head, who, assignment, "edge-group-b", empty, at) == nil {
				t.Fatal("selection borrowed a different physical recipient")
			}
			if row.component == model.PlatformConsumerComponentEdgeWorker {
				other = who
				other.WorkerEnrollmentID = strings.Repeat("b", 32)
				if verify(head, other, assignment, group, empty, at) == nil {
					t.Fatal("selection borrowed a different worker enrollment")
				}
			}
			for _, edit := range []func(*model.PlatformConsumerAssignment){
				func(v *model.PlatformConsumerAssignment) { v.ContentHash = base.Parent.ContentHash },
				func(v *model.PlatformConsumerAssignment) { v.Revision++ },
				func(v *model.PlatformConsumerAssignment) { v.FencingToken++ },
				func(v *model.PlatformConsumerAssignment) { v.ReleaseChannel = "gray" },
			} {
				changed := assignment
				edit(&changed)
				if verify(head, who, changed, group, empty, at) == nil {
					t.Fatal("selection borrowed a different assignment")
				}
			}
		})
	}
}

func TestAppVersionPlanSignatureReplaysAliasAndDualStack(t *testing.T) {
	base, plan, keys, now := appVersionPlanFixture(t)
	signed, err := SignAppVersionPlan(plan, base, keys, now)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	// Use the same integer-preserving encoding as the private artifact reader.
	var wire model.PlatformArtifact
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&wire); err != nil {
		t.Fatal(err)
	}
	got, proof, err := VerifyAppVersionPlan(wire, base, plan.Policy.TenantID, plan.Policy.AppID, plan.Revision, keys, now)
	if err != nil || !reflect.DeepEqual(got, plan) || len(proof.DNS.Records) != 2 || len(proof.DNS.Probes) != 2 {
		t.Fatalf("exact signed plan did not round trip: %+v %v", got, err)
	}
	for _, r := range proof.DNS.Records {
		if !r.RequireDualStack || len(r.Targets) != 2 {
			t.Fatal("incomplete alias or host target set:", r)
		}
	}
	for _, test := range []struct {
		name string
		edit func(*model.PlatformArtifact, *AppVersionBase, *string, *int64, *time.Time)
	}{
		{"expired", func(_ *model.PlatformArtifact, _ *AppVersionBase, _ *string, _ *int64, at *time.Time) {
			*at = plan.ExpiresAt
		}},
		{"wrong revision", func(_ *model.PlatformArtifact, _ *AppVersionBase, _ *string, n *int64, _ *time.Time) { *n++ }},
		{"wrong tenant", func(_ *model.PlatformArtifact, _ *AppVersionBase, tenant *string, _ *int64, _ *time.Time) {
			*tenant = "foreign"
		}},
		{"wrong fence", func(_ *model.PlatformArtifact, v *AppVersionBase, _ *string, _ *int64, _ *time.Time) {
			v.Release.FencingToken++
		}},
		{"different LKG", func(_ *model.PlatformArtifact, v *AppVersionBase, _ *string, _ *int64, _ *time.Time) {
			v.LKG.ID = "other"
		}},
		{"tampered policy revision", func(a *model.PlatformArtifact, _ *AppVersionBase, _ *string, _ *int64, _ *time.Time) {
			a.Content["policy_revision"] = json.Number("7")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, v, tenant, revision, at := wire, base, plan.Policy.TenantID, plan.Revision, now
			a.Content = maps.Clone(wire.Content)
			test.edit(&a, &v, &tenant, &revision, &at)
			if _, _, err := VerifyAppVersionPlan(a, v, tenant, plan.Policy.AppID, revision, keys, at); err == nil {
				t.Fatal("accepted unbound plan")
			}
		})
	}
	plan.ExpiresAt = base.LKG.ExpiresAt.Add(time.Second)
	if _, err := SignAppVersionPlan(plan, base, keys, now); err == nil {
		t.Fatal("signing renewed the LKG")
	}
}
