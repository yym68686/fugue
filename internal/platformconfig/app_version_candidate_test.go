package platformconfig

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestAppVersionCandidateRejoinsSplitInput(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	in := RuntimeSnapshot{IntentGeneration: "intent", PolicyGeneration: "policy", CapturedAt: &at,
		DNSSelections: []DNSSelectionObservation{
			{NodeID: "dns", Hostname: "one.example", Type: "A", ObservedAt: at, PhysicalEvidence: json.RawMessage(`{"sample":1}`)},
			{NodeID: "dns", Hostname: "one.example", Type: "AAAA", ObservedAt: at, RetainedPhysicalEvidence: json.RawMessage(`{"sample":2}`)},
			{NodeID: "dns", Hostname: "two.example", Type: "AAAA", ObservedAt: at},
		}}
	compact, quality := ConfigurationRuntimeInput(in), QualityEvidenceInput(in)
	cd, _ := RuntimeSnapshotDigest(compact)
	qd, _ := RuntimeSnapshotDigest(quality)
	a := model.PlatformArtifact{Metadata: map[string]string{"compiler_version": CompactOnlyInputCompilerVersion,
		"runtime_input_digest": cd, QualityEvidenceDigestMetadata: qd}}
	got, err := RestoreAppVersionQualityInput(compact, quality.DNSSelections, a)
	if err != nil || !reflect.DeepEqual(got, in) || !reflect.DeepEqual(compact, ConfigurationRuntimeInput(in)) {
		t.Fatalf("could not rejoin exact input: %v", err)
	}
	changed := quality.DNSSelections[0]
	changed.ObservedAt = changed.ObservedAt.Add(time.Second)
	for _, invalid := range [][]DNSSelectionObservation{nil, {changed, quality.DNSSelections[1]},
		{quality.DNSSelections[0], quality.DNSSelections[0]}} {
		if _, err := RestoreAppVersionQualityInput(compact, invalid, a); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
			t.Fatalf("accepted duplicate, missing or altered quality evidence: %v", err)
		}
	}
}

func TestAppVersionEvidenceDeadlineKeepsOldestRetainedObservation(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	change := TrafficPolicyConstraint{AppID: "app", TenantID: "tenant"}
	input := RuntimeSnapshot{CapturedAt: &at, Releases: []ReleaseObservation{
		{AppID: "app", TenantID: "tenant", ObservedAt: at.Add(-55 * time.Second)},
		{AppID: "other", TenantID: "tenant", ObservedAt: at.Add(-10 * time.Second)},
	}, DNSSelections: []DNSSelectionObservation{{ObservedAt: at.Add(-20 * time.Second)}}}
	policy := PolicySnapshot{MaxStaleSeconds: 60}
	if got := AppVersionEvidenceDeadline(input, policy, change, at.Add(time.Minute)); !got.Equal(at.Add(40 * time.Second)) {
		t.Fatalf("inherited DNS observation was renewed: %v", got)
	}
	if got := AppVersionEvidenceDeadline(input, policy, change, at.Add(30*time.Second)); !got.Equal(at.Add(30 * time.Second)) {
		t.Fatalf("inherited LKG was renewed: %v", got)
	}
	input.DNSPlacements = []DNSPlacementObservation{{CheckedAt: at, Candidates: []DNSPlacementCandidate{{ObservedAt: at.Add(-time.Second), ValidUntil: at.Add(5 * time.Second)}}}}
	if got := AppVersionEvidenceDeadline(input, policy, change, at.Add(time.Minute)); !got.Equal(at.Add(5 * time.Second)) {
		t.Fatalf("inherited placement proof was renewed: %v", got)
	}
	input.DNSSelections[0].ObservedAt = time.Time{}
	if got := AppVersionEvidenceDeadline(input, policy, change, at.Add(time.Minute)); !got.IsZero() {
		t.Fatalf("missing inherited evidence timestamp granted a lease: %v", got)
	}
}

func TestAppVersionCandidatePreservesHostedCustody(t *testing.T) {
	req := consumerPlacementFixture()
	req.Intent.Scope, req.Policy.Scope = GlobalScopeKey, GlobalScopeKey
	req.OmitOriginalInput = true
	req.Intent.DNS[0].RecordKind = "hosted"
	route := &req.Intent.Routes[0]
	route.RuntimeID, route.ServicePort = "local", 8080
	route.Status, route.UpstreamKind, route.UpstreamScope = model.EdgeRouteStatusActive, model.EdgeRouteUpstreamKindKubernetesService, model.EdgeRouteUpstreamScopeCluster
	route.DeploymentGeneration = "old-image"
	stable := TrafficPolicyConstraint{ID: "traffic", AppID: route.AppID, TenantID: route.TenantID, Mode: model.AppTrafficModeSingle, StableReleaseID: "old", StableWeight: 100}
	newPolicy := stable
	newPolicy.StableReleaseID = "new"
	req.Policy.TrafficConstraints = []TrafficPolicyConstraint{stable}
	at := *req.RuntimeSnapshot.CapturedAt
	old := ReleaseObservation{ID: "old", TenantID: route.TenantID, AppID: route.AppID, RuntimeID: route.RuntimeID, Status: model.EdgeRouteStatusActive,
		UpstreamURL: "http://old:8080", DeploymentGeneration: "old-image", ObservedAt: at}
	next := old
	next.ID, next.UpstreamURL, next.DeploymentGeneration = "new", "http://new:8080", "new-image"
	req.RuntimeSnapshot.Releases = []ReleaseObservation{old}
	first, err := Compile(req)
	if err != nil {
		t.Fatal(err)
	}
	bind := func(c *CompileResult, id string, fence int64) (DNSArtifactPayload, PreviousTrafficPublicationReference) {
		t.Helper()
		for _, a := range []*model.PlatformArtifact{&c.RouteArtifact, &c.DNSArtifact, &c.TLSArtifact} {
			a.ScopeKey, a.ID = GlobalScopeKey, id+"-"+a.ArtifactKind
			var err error
			a.ContentHash, err = Digest(a.Content)
			if err != nil {
				t.Fatal(err)
			}
		}
		payload, err := DecodeDNSArtifact(c.DNSArtifact)
		if err != nil {
			t.Fatal(err)
		}
		return payload, PreviousTrafficPublicationReference{
			ReleaseSetID: id, ReleaseSetDigest: "sha256:" + strings.Repeat("b", 64), ReleaseID: "full-" + id, FencingToken: fence,
			RouteArtifactID: c.RouteArtifact.ID, RouteArtifactDigest: c.RouteArtifact.ContentHash,
			DNSArtifactID: c.DNSArtifact.ID, DNSArtifactDigest: c.DNSArtifact.ContentHash,
			TLSArtifactID: c.TLSArtifact.ID, TLSArtifactDigest: c.TLSArtifact.ContentHash,
		}
	}
	base, pin := bind(&first, "first", 1)
	hold := []HostedAddressHold{{"edge-b", "edge-group-b", "93.184.216.35"}}
	source := HostedAddressSource{Publication: pin, PriorIntent: NormalizePlatformIntent(req.Intent), Prior: base, EffectiveHolds: hold}
	req.RuntimeSnapshot.DNSEdgeEndpoints = req.RuntimeSnapshot.DNSEdgeEndpoints[:1]
	selection := &req.RuntimeSnapshot.DNSSelections[0]
	selection.Candidates = selection.Candidates[:1]
	selection.SelectedEdgeGroupID = selection.Candidates[0].EdgeGroupID
	selection.ScopedCandidates[0].Candidates = selection.ScopedCandidates[0].Candidates[:1]
	withHold, err := CompileWithHostedAddressSource(req, source)
	if err != nil || len(withHold.InputSnapshot.HostedAddressReservations) != 1 {
		t.Fatalf("fixture has no preserved address: %v", err)
	}
	base, pin = bind(&withHold, "held", 2)
	intent := NormalizePlatformIntent(req.Intent)
	source = HostedAddressSource{Publication: pin, Prior: base, PriorIntent: intent, PriorHolds: hold, EffectiveHolds: hold,
		Inherited: withHold.InputSnapshot.HostedAddressReservations, Authority: HostedProposalAuthority{ExpiresAt: at.Add(time.Minute)}}
	req.Intent.Routes[0].DeploymentGeneration = "new-image"
	req.Policy.TrafficConstraints = []TrafficPolicyConstraint{newPolicy}
	req.RuntimeSnapshot.Releases = []ReleaseObservation{next}
	newCompilation, err := compileWithInheritedCustody(req, source)
	if err != nil {
		t.Fatal(err)
	}
	rows := func(c CompileResult) []CompiledRoute {
		t.Helper()
		raw, err := json.Marshal(c.RouteArtifact.Content["routes"])
		var out []CompiledRoute
		if err != nil || json.Unmarshal(raw, &out) != nil || len(out) != 1 {
			t.Fatalf("unexpected routes: %v", err)
		}
		return out
	}
	now := at.Add(time.Second)
	next.ObservedAt = now
	prior := CompileRequest{Intent: intent, RuntimeSnapshot: *withHold.RuntimeInput, OmitOriginalInput: true}
	candidate, err := CompileAppVersionCandidateWithCustody(prior, withHold.RouteArtifact, withHold.DNSArtifact, withHold.TLSArtifact,
		newPolicy, route.RuntimeID, "new-image", rows(withHold), rows(newCompilation), []ReleaseObservation{next}, now, source)
	if err != nil {
		t.Fatal(err)
	}
	if !sameHostedFleetCustody(source.Inherited, candidate.InputSnapshot.HostedAddressReservations, pin) ||
		!reflect.DeepEqual(candidate.DNSArtifact.Content["records"], withHold.DNSArtifact.Content["records"]) ||
		!reflect.DeepEqual(candidate.DNSArtifact.Content["query_views"], withHold.DNSArtifact.Content["query_views"]) {
		t.Fatal("application version edit changed hosted addresses or their selectors")
	}
	source.EffectiveHolds = nil
	if _, err := CompileAppVersionCandidateWithCustody(prior, withHold.RouteArtifact, withHold.DNSArtifact, withHold.TLSArtifact,
		newPolicy, route.RuntimeID, "new-image", rows(withHold), rows(newCompilation), []ReleaseObservation{next}, now, source); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
		t.Fatalf("changed address holds were accepted: %v", err)
	}
}
