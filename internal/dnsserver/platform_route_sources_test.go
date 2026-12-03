package dnsserver

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/dnsroutesource"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/routeprobe"
	"fugue/internal/testfixture/celldns"
	"github.com/miekg/dns"
)

func TestDynamicDNSRouteSourcesObserveRecheckAndRecover(t *testing.T) {
	for _, scenario := range []string{"success", "selection-race", "post-evaluation-selection-race", "negative-probe", "wrong-binding", "mixed-publications", "old-fence", "forged-checkpoint", "transient-refresh", "expired-refresh", "negative-refresh"} {
		t.Run(scenario, func(t *testing.T) {
			req, policies, activations := celldns.SourceAuthorizedRequest(t, true)
			compiled := celldns.Compile(t, req)
			keys := celldns.Keys()
			now := time.Now().UTC()
			snapshot := celldns.SourceSnapshot(t, req, compiled.DNSArtifact, policies, activations, now)
			// Advance all producers while the immutable DNS artifact stays unchanged.
			for i := range snapshot.Scopes {
				scope := &snapshot.Scopes[i]
				pub := &scope.Publications[0]
				pub.Release.ID += "-next"
				pub.Release.FencingToken++
				scope.Lanes[0].ActiveReleaseID = pub.Release.ID
				scope.Lanes[0].FencingToken = pub.Release.FencingToken
				scope.Lanes[0].Version++
			}
			snapshot.SelectionDigest, _ = dnsroutesource.SelectionDigest(snapshot)
			s := NewService(config.DNSConfig{DNSNodeID: "dns-a", EdgeGroupID: "cell-dns", PlatformScopeKey: platformconfig.AuthorityCellScope("cell-dns"), Zone: "example.test", CachePath: filepath.Join(t.TempDir(), "dns"), BundleSigningKey: keys.PrimaryKey, BundleSigningKeyID: keys.PrimaryKeyID}, nil)
			release := model.PlatformArtifactRelease{ID: "dns-full", ArtifactID: compiled.ReleaseArtifact.ID, ArtifactKind: compiled.ReleaseArtifact.ArtifactKind, ScopeKey: compiled.ReleaseArtifact.ScopeKey, Generation: compiled.ReleaseArtifact.Generation, ReleaseChannel: "full", FencingToken: 1, Status: model.PlatformArtifactReleaseStatusActive, ReleasedAt: now}
			assignment := model.PlatformConsumerAssignment{ArtifactID: compiled.DNSArtifact.ID, ArtifactKind: compiled.DNSArtifact.ArtifactKind, ArtifactReleaseID: release.ID, ReleaseSetID: compiled.ReleaseArtifact.ID, ExpectedConsumerSetID: "dns-expected", Revision: 1, ScopeKey: compiled.DNSArtifact.ScopeKey, ExpectedGeneration: compiled.DNSArtifact.Generation, GenerationSequence: compiled.DNSArtifact.GenerationSequence, ContentHash: compiled.DNSArtifact.ContentHash, FencingToken: 1, ReleaseChannel: "full"}
			candidate := dnsPlatformCandidate{Artifact: compiled.DNSArtifact, Assignment: assignment, Release: release}
			payload, routeID, err := s.verifyDNSServingRelease(compiled.ReleaseArtifact, candidate)
			if err != nil {
				t.Fatal(err)
			}
			plans, err := dnsroutesource.Build(compiled.DNSArtifact, snapshot, keys, now)
			if err != nil {
				t.Fatal(err)
			}
			var beforeRace map[string]dnsProbeHistory
			if scenario == "selection-race" {
				recoveryKeys, err := dnsRouteRecoveryKeys(compiled.DNSArtifact, plans)
				if err != nil || len(recoveryKeys) == 0 {
					t.Fatal("missing recovery test bindings", err)
				}
				history := s.probeHistoryStore()
				history.values = map[string]dnsProbeHistory{}
				at := now.Add(-time.Second)
				for _, key := range recoveryKeys {
					history.values[key] = dnsProbeHistory{observedAt: at, successes: []time.Time{at}}
				}
				beforeRace = maps.Clone(history.values)
			}
			var reads atomic.Int32
			var evaluated atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				read := reads.Add(1)
				next := snapshot
				if scenario == "selection-race" && read == 2 {
					next.SelectionDigest = "changed-before-history"
				}
				if scenario == "post-evaluation-selection-race" && read == 3 {
					if !evaluated.Load() {
						t.Error("final source read preceded local query evaluation")
					}
					next.SelectionDigest = "changed"
				}
				json.NewEncoder(w).Encode(model.PlatformConsumerDNSRouteSourcesResponse{Assignment: assignment, Release: release, Snapshot: next})
			}))
			defer server.Close()
			client := platformconsumer.Client{BaseURL: server.URL}
			probe := func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				if scenario == "negative-probe" {
					return routeprobe.Proof{}, routeprobe.ErrUnavailable
				}
				for _, p := range plans.Probes {
					if p.Hostname != host || p.Path != path || p.Address != address {
						continue
					}
					legacy := p.PreviousAuthority != nil
					// Mix entire physical targets across sources, never paths on one target.
					wantLegacy := p.EdgeID == "edge-a"
					if scenario == "mixed-publications" && p.Path != "/" {
						wantLegacy = !wantLegacy
					}
					if legacy != wantLegacy {
						continue
					}
					group := p.EdgeGroupID
					if legacy {
						group = p.PreviousAuthority.EdgeGroupID
					}
					b := *plans.Bindings[p.CellPublicationDigest]
					if scenario == "wrong-binding" || scenario == "selection-race" {
						b.FencingToken++
					}
					return routeprobe.Proof{EdgeID: p.EdgeID, GroupID: group, Digest: p.RouteDigest, Version: "observed", State: state, TrafficRelease: &b, CheckedAt: time.Now(), ValidUntil: time.Now().Add(20 * time.Second)}, nil
				}
				return routeprobe.Proof{}, errors.New("missing physical probe")
			}
			if scenario == "old-fence" {
				var newer model.PlatformDNSRouteSourceSnapshot
				raw, _ := json.Marshal(snapshot)
				json.Unmarshal(raw, &newer)
				newer.Scopes[0].Lanes[0].Version++
				newer.Scopes[0].Lanes[0].FencingToken++
				if err := s.advanceDNSRouteCursor(newer); err != nil {
					t.Fatal(err)
				}
			}
			effective, facts, err := s.observeDNSRouteSources(context.Background(), client, platformconsumer.Identity{Token: "test"}, candidate, payload, nil, probe, func(p dnsServingPayload, f []dnsReadinessFact) error {
				if reads.Load() != 2 || p.routeSources == nil || len(f) == 0 {
					t.Fatal("local query evaluation did not receive the selected observation before its final recheck")
				}
				evaluated.Store(true)
				return nil
			})
			if scenario == "selection-race" {
				if !errors.Is(err, platformconsumer.ErrAssignmentChanged) || reads.Load() != 2 || evaluated.Load() ||
					!reflect.DeepEqual(beforeRace, s.probeHistoryStore().values) || len(s.platformDNSRouteFacts) != 0 {
					t.Fatal("an obsolete sweep affected recovery, cache or query evaluation", err)
				}
				return
			}
			if scenario == "post-evaluation-selection-race" {
				if !errors.Is(err, platformconsumer.ErrAssignmentChanged) || reads.Load() != 3 || !evaluated.Load() {
					t.Fatal("selection drift after local evaluation accepted", err)
				}
				return
			}
			if scenario == "old-fence" {
				if err == nil || !strings.Contains(err.Error(), "replay") {
					t.Fatal("durable source fence regressed", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "success" {
				for _, fact := range facts {
					if fact.Ready && len(fact.ProbeHistory) != 1 {
						t.Fatal("source projection lost original successful observation", fact.ProbeID, fact.ProbeHistory)
					}
				}
				next, repeated, err := s.observeDNSRouteSources(context.Background(), client, platformconsumer.Identity{Token: "test"}, candidate, payload, effective.routeSources, probe)
				if err != nil {
					t.Fatal(err)
				}
				for _, fact := range repeated {
					if fact.Ready && len(fact.ProbeHistory) != 2 {
						t.Fatal("source projection did not retain distinct probe continuity", fact.ProbeID, fact.ProbeHistory)
					}
				}
				effective, facts = next, repeated
			}
			if strings.HasSuffix(scenario, "-refresh") {
				original := map[string]dnsReadinessFact{}
				for _, f := range facts {
					original[f.ProbeID] = f
				}
				if scenario == "expired-refresh" {
					for i := range s.platformDNSRouteFacts {
						s.platformDNSRouteFacts[i].Proof.ValidUntil = time.Now().Add(-time.Second)
					}
				}
				refreshError := routeprobe.ErrUnavailable
				if scenario == "negative-refresh" {
					refreshError = errors.New("authenticated negative response")
				}
				_, refreshed, err := s.observeDNSRouteSources(context.Background(), client, platformconsumer.Identity{Token: "test"}, candidate, payload, nil,
					func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
						return routeprobe.Proof{}, refreshError
					})
				if err != nil {
					t.Fatal(err)
				}
				for _, f := range refreshed {
					if len(f.ProbeHistory) != 0 {
						t.Fatal("failed source refresh retained recovery progress", f.ProbeID)
					}
					if scenario == "transient-refresh" {
						old := original[f.ProbeID]
						if f.Ready != old.Ready || !f.Proof.CheckedAt.Equal(old.Proof.CheckedAt) || !f.Proof.ValidUntil.Equal(old.Proof.ValidUntil) {
							t.Fatal("transient refresh renewed or lost actual proof", f)
						}
					} else if f.Ready {
						t.Fatal("expired or negative proof retained", f)
					}
				}
				if scenario != "transient-refresh" && len(s.platformDNSRouteFacts) != 0 {
					t.Fatal("invalid proof remained cached")
				}
				return
			}
			record := dnsServingCheckpoint{Schema: "fugue.dns.positive-checkpoint/v1", NodeID: "dns-a", GroupID: "cell-dns", Parent: compiled.ReleaseArtifact, Candidate: candidate, AppliedAt: now, Positive: true, RouteSources: effective.routeSources}
			if err := s.signDNSCheckpoint(&record); err != nil {
				t.Fatal(err)
			}
			st, err := buildDNSServingState(record, effective, routeID, "dns-a", "cell-dns", facts, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			question := new(dns.Msg)
			question.SetQuestion("app.example.test.", dns.TypeA)
			answer := st.answer(question, "", time.Now())
			if scenario == "negative-probe" || scenario == "wrong-binding" || scenario == "mixed-publications" {
				if answer.Rcode != dns.RcodeServerFailure {
					t.Fatal("invalid proof granted an answer", answer)
				}
				return
			}
			if answer.Rcode != dns.RcodeSuccess || len(answer.Answer) == 0 {
				t.Fatal("authorized successor did not converge", answer)
			}
			if scenario == "forged-checkpoint" {
				record.RouteSources.Selections = map[string]string{"foreign": "foreign"}
			}
			raw, _ := json.Marshal(record)
			decoded, err := s.decodeDNSCheckpoint(raw)
			if scenario == "forged-checkpoint" {
				if err == nil {
					t.Fatal("context tampering escaped checkpoint MAC")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			restored, _, err := s.verifiedDNSCheckpointPayload(decoded)
			if err != nil {
				t.Fatal(err)
			}
			restarted, err := buildDNSServingState(decoded, restored, "", "dns-a", "cell-dns", nil, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if restarted.answer(question, "", time.Now()).Rcode != dns.RcodeServerFailure {
				t.Fatal("restart fabricated positive proofs")
			}
			deadline := record.AppliedAt.Add(time.Duration(payload.Policy.MaxStaleSeconds) * time.Second)
			if dnsServingReady(st, deadline.Add(time.Second)) {
				t.Fatal("source context renewed checkpoint deadline")
			}
			if err := s.checkDNSRouteSources(context.Background(), client, platformconsumer.Identity{Token: "test"}, candidate, effective.routeSources); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRuntimeSourceFactCannotBorrowAnotherRecordsBinding(t *testing.T) {
	bindingA := &model.TrafficReleaseBinding{ReleaseID: "publication-a", FencingToken: 1}
	bindingB := &model.TrafficReleaseBinding{ReleaseID: "publication-b", FencingToken: 2}
	requirement := platformconfig.DNSReadinessProbe{ID: "a", EdgeID: "edge-a", EdgeGroupID: "cell-a", RouteDigest: "digest", CellPublicationDigest: "reference-a"}
	other := requirement
	other.ID = "b"
	other.CellPublicationDigest = "reference-b"
	payload := dnsServingPayload{routeSources: &dnsroutesource.Context{}, Plan: &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{requirement, other}}, sourceBindings: map[string]*model.TrafficReleaseBinding{"reference-a": bindingA, "reference-b": bindingB}}
	payload.indexSourceRequirements()
	fact := dnsReadinessFact{ProbeID: "a", Proof: routeprobe.Proof{EdgeID: "edge-a", GroupID: "cell-a", Digest: "digest", TrafficRelease: bindingB}}
	if dnsFactMatchesRelease(fact, model.PlatformArtifact{}, dnsPlatformCandidate{}, "", payload) {
		t.Fatal("same behavior from another record's publication accepted")
	}
	fact.Proof.TrafficRelease = bindingA
	if !dnsFactMatchesRelease(fact, model.PlatformArtifact{}, dnsPlatformCandidate{}, "", payload) {
		t.Fatal("exact requirement rejected")
	}
}

func TestDNSRouteSourceVariantsDoNotOccupyNetworkWorkers(t *testing.T) {
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 1, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 30, MaxConcurrency: 2, MaxProbes: 4}
	plan := &platformconfig.DNSReadinessPlan{}
	for _, host := range []string{"one.example.test", "two.example.test"} {
		for _, variant := range []string{"old", "current", "future"} {
			plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{ID: host + variant, Hostname: host, Path: "/", Address: "192.0.2.9", State: "ready", RouteDigest: variant, EdgeID: "edge-a", EdgeGroupID: "cell-a"})
		}
	}
	started := make(chan string, 2)
	release := make(chan struct{})
	finished := make(chan []dnsReadinessFact, 1)
	checked := time.Now().Add(-time.Second)
	go func() {
		finished <- collectDNSRouteSourceFacts(context.Background(), plan, policy, func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
			started <- host
			select {
			case <-release:
			case <-ctx.Done():
				return routeprobe.Proof{}, ctx.Err()
			}
			return routeprobe.Proof{EdgeID: "edge-a", GroupID: "cell-a", Digest: "current", State: state, Version: "v1", CheckedAt: checked, ValidUntil: checked.Add(10 * time.Second)}, nil
		}, func(p platformconfig.DNSReadinessProbe, proof routeprobe.Proof) bool {
			return p.RouteDigest == proof.Digest
		}, nil, nil, nil)
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(500 * time.Millisecond):
			close(release)
			t.Fatal("duplicate variants starved a distinct physical target")
		}
	}
	close(release)
	facts := <-finished
	if len(facts) != 6 {
		t.Fatal("lost source variants", len(facts))
	}
	for _, f := range facts {
		if f.Ready != strings.HasSuffix(f.ProbeID, "current") || !f.Proof.CheckedAt.Equal(checked) {
			t.Fatal("proof identity, original time, or digest evaluation changed", f)
		}
	}
	select {
	case <-started:
		t.Fatal("physical probe duplicated")
	default:
	}
}

func TestDNSRouteSourceSchedulerRenewsMatchedNonRepresentativeProof(t *testing.T) {
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 2, FactFreshnessSeconds: 120, MaxConcurrency: 1}
	background := platformconfig.DNSReadinessProbe{ID: "background", Hostname: "background.example.test", Address: "192.0.2.10", Path: "/", State: "ready", RouteDigest: "background", EdgeID: "edge-a", EdgeGroupID: "cell-a"}
	representative := background
	representative.ID, representative.Hostname, representative.RouteDigest = "representative", "route.example.test", "old-digest"
	matched := representative
	matched.ID, matched.RouteDigest = "current", "current-digest"
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{background, representative, matched}}
	binding := &model.TrafficReleaseBinding{ReleaseID: "current-release"}
	check := time.Now().UTC().Add(-time.Second)
	sourceEnd := check.Add(32 * time.Second)
	probe := func(_ context.Context, host, _, _, state string, _ time.Duration) (routeprobe.Proof, error) {
		digest := background.RouteDigest
		if host == matched.Hostname {
			digest = matched.RouteDigest
		}
		return routeprobe.Proof{Version: "v1", State: state, Digest: digest, EdgeID: matched.EdgeID, GroupID: matched.EdgeGroupID, TrafficRelease: binding, CheckedAt: check, ValidUntil: check.Add(2 * time.Minute)}, nil
	}
	match := func(p platformconfig.DNSReadinessProbe, proof routeprobe.Proof) bool {
		return p.ID == matched.ID && proof.TrafficRelease == binding
	}
	deadline := func(*model.TrafficReleaseBinding) time.Time { return sourceEnd }
	scheduler := &dnsReadinessScheduler{}
	facts := collectDNSRouteSourceFacts(t.Context(), plan, policy, probe, match, deadline, scheduler, nil)
	if facts[1].Ready || !facts[2].Ready || facts[2].ProbeID != matched.ID || !facts[2].Proof.ValidUntil.After(sourceEnd) {
		t.Fatal("scheduling projection replaced the original proof or its variant", facts)
	}
	if !scheduler.expires[representative.ID].Equal(sourceEnd) || !scheduler.expires[background.ID].IsZero() {
		t.Fatal("scheduler lost the verified alternate expiry or credited an unmatched binding", scheduler.expires)
	}
	// Make the ordinary route overdue so that it would beat a variant whose
	// expiry was lost. Stop after one probe: a saturated sweep models that gap.
	scheduler.attempts[background.ID] = check.Add(-2 * time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := ""
	collectDNSRouteSourceFacts(ctx, plan, policy, func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		first = host
		cancel()
		return probe(ctx, host, path, address, state, timeout)
	}, match, deadline, scheduler, nil)
	if first != matched.Hostname {
		t.Fatal("the verified route lost its renewal slot before expiry", first)
	}
}

func TestDNSRouteSourceSchedulerPrioritizesAliasAcrossPublicationVariants(t *testing.T) {
	const host, alias, background = "owner.example.test", "alias.example.test", "background.example.test"
	now := time.Now().UTC()
	assignment := model.PlatformConsumerAssignment{ExpectedConsumerSetID: "set", Revision: 1}
	policy := &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 30, MaxConcurrency: 1, MaxProbes: 8}
	plan := &platformconfig.DNSReadinessPlan{}
	deps := map[string][]string{alias: {}}
	for i, address := range []string{"8.8.8.8", "2001:4860:4860::8888"} {
		suffix := []string{"v4", "v6"}[i]
		plan.Probes = append(plan.Probes,
			platformconfig.DNSReadinessProbe{ID: "background-" + suffix, Hostname: background, Path: "/", Address: address},
			platformconfig.DNSReadinessProbe{ID: "preceding-" + suffix, Hostname: host, Path: "/", Address: address, RouteDigest: "old"},
			platformconfig.DNSReadinessProbe{ID: "current-" + suffix, Hostname: host, Path: "/", Address: address, RouteDigest: "new"})
		// Only the current variant participates in the alias answer here.
		// The physical scheduler still has to prioritize its representative.
		deps[alias] = append(deps[alias], "current-"+suffix)
	}
	for _, tc := range []struct {
		name, first string
		hint        model.PlatformConsumerAssignment
		at          time.Time
	}{
		{"current", host, assignment, now},
		{"old assignment", background, model.PlatformConsumerAssignment{ExpectedConsumerSetID: "set", Revision: 2}, now},
		{"expired", background, assignment, now.Add(-time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheduler := (&dnsReadinessScheduler{}).bind(assignment, nil)
			scheduler.noteQueryBlocker(tc.hint, alias+".", tc.at)
			calls := map[string][]string{}
			collectDNSRouteSourceFacts(t.Context(), plan, policy, func(_ context.Context, name, _, address, _ string, _ time.Duration) (routeprobe.Proof, error) {
				calls[address] = append(calls[address], name)
				return routeprobe.Proof{}, errors.New("synthetic negative proof")
			}, func(platformconfig.DNSReadinessProbe, routeprobe.Proof) bool { return false }, nil, scheduler, deps)
			if len(calls) != 2 {
				t.Fatalf("did not probe both address families: %v", calls)
			}
			for address, hosts := range calls {
				if len(hosts) != 2 || hosts[0] != tc.first {
					t.Fatalf("%s: expected %s before the other host and one request per physical probe; got %v", address, tc.first, hosts)
				}
			}
		})
	}
}
