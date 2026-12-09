package dnsserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func TestRejectedDNSCandidateRefreshesRetainedReleaseWithoutRenewingAuthority(t *testing.T) {
	for _, scenario := range []string{"parent-download", "parent-signature", "policy-decode", "replay", "candidate-readiness", "listener", "equivalent-successor", "persistence", "foreign-old-proof", "expired-checkpoint", "cancelled"} {
		t.Run(scenario, func(t *testing.T) {
			parent, baseline := dnsServingFixture(t, true)
			candidate := baseline
			candidate.Release.ID = "next"
			candidate.Release.FencingToken++
			candidate.Assignment.ArtifactReleaseID = "next"
			candidate.Assignment.FencingToken++
			if scenario == "equivalent-successor" {
				candidate.Release.ReleasedAt = time.Now().UTC()
			}
			if scenario == "replay" {
				candidate.Release.FencingToken = 1
				candidate.Assignment.FencingToken = 1
			}
			if scenario == "policy-decode" {
				// A trusted publisher can send a policy this reader cannot decode.
				// Reject it without changing the independent positive checkpoint.
				candidate.Artifact = model.PlatformArtifact{}
				mustNoErr(t, json.Unmarshal(mustDNSJSON(t, baseline.Artifact), &candidate.Artifact))
				candidate.Artifact.Content["policy"].(map[string]any)["dns_query_policy"] = map[string]any{"ranking_mode": "active"}
				var err error
				candidate.Artifact.ContentHash, err = platformconfig.Digest(candidate.Artifact.Content)
				mustNoErr(t, err)
				candidate.Artifact, err = platformsafety.SignPlatformArtifact(candidate.Artifact, bundleauth.NewKeyring("synthetic-dns-serving-secret", "key", "", "", nil))
				mustNoErr(t, err)
				candidate.Assignment.ContentHash = candidate.Artifact.ContentHash
			}
			var reports atomic.Int32
			remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/platform-state/consumers/identity":
					json.NewEncoder(w).Encode(map[string]any{"token": "token", "expires_at": time.Now().Add(time.Minute), "component": "dns-server", "node_id": "dns-a", "scope_key": "global", "artifact_kinds": []string{candidate.Artifact.ArtifactKind}})
				case "/v1/platform-state/consumers/assignment":
					json.NewEncoder(w).Encode(model.PlatformConsumerAssignmentResponse{Assignments: []model.PlatformConsumerAssignment{candidate.Assignment}})
				case "/v1/platform-state/consumers/artifacts/dns":
					json.NewEncoder(w).Encode(candidate)
				case "/v1/platform-state/consumers/artifacts/parent":
					if scenario == "parent-download" {
						w.WriteHeader(503)
						return
					}
					p := parent
					if scenario == "parent-signature" || scenario == "foreign-old-proof" || scenario == "expired-checkpoint" {
						p.Provenance.Signature = "invalid"
					}
					json.NewEncoder(w).Encode(map[string]any{"artifact": p, "assignment": candidate.Assignment, "release": candidate.Release})
				case "/v1/platform-state/consumers/trusted-heartbeat":
					var h platformcontrol.PlatformConsumerHeartbeatEnvelope
					json.NewDecoder(r.Body).Decode(&h)
					if h.ApplyStatus == "applied" && h.ProbeStatus == "passed" {
						reports.Add(1)
					} else if h.ApplyStatus != "failed" || h.ProbeStatus != "failed" || !h.ServingLKG {
						t.Error("invalid rejected-candidate observation", h)
					}
					w.WriteHeader(500)
				default:
					t.Error("unexpected endpoint", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer remote.Close()
			dir := t.TempDir()
			cfg := config.DNSConfig{APIURL: remote.URL, DNSNodeID: "dns-a", EdgeGroupID: "edge-group-a", Zone: "example.test", CachePath: filepath.Join(dir, "cache"), BundleSigningKey: "synthetic-dns-serving-secret", BundleSigningKeyID: "key"}
			s := NewService(cfg, nil)
			s.PlatformTokenFile = filepath.Join(dir, "token")
			mustNoErr(t, os.WriteFile(s.PlatformTokenFile, []byte("pod-token"), 0600))
			p, routeID, err := s.verifyDNSServingRelease(parent, baseline)
			mustNoErr(t, err)
			applied := time.Now().Add(-time.Minute)
			if scenario == "expired-checkpoint" {
				applied = time.Now().Add(-2 * time.Hour)
			}
			checkpoint := dnsServingCheckpoint{Schema: "fugue.dns.positive-checkpoint/v1", NodeID: cfg.DNSNodeID, GroupID: cfg.EdgeGroupID, Parent: parent, Candidate: baseline, AppliedAt: applied, Positive: true}
			testkit.NoErr(t, s.signDNSCheckpoint(&checkpoint))
			saved := mustDNSJSON(t, checkpoint)
			cache := cfg.CachePath + ".platform-serving.json"
			testkit.NoErr(t, os.WriteFile(cache, saved, 0600))
			old, err := buildDNSServingState(checkpoint, p, routeID, cfg.DNSNodeID, cfg.EdgeGroupID, nil, time.Now().Add(-time.Hour))
			mustNoErr(t, err)
			s.platformServing.Store(old)
			s.platformServingBound.Store(true)
			if scenario == "persistence" {
				s.Config.CachePath = filepath.Join(dir, "blocked", "cache")
				testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "blocked"), []byte("not-directory"), 0600))
			}
			var probes atomic.Int32
			probe := func(_ context.Context, host, path, address, state string, _ time.Duration) (routeprobe.Proof, error) {
				n := probes.Add(1)
				selected := baseline
				if scenario == "equivalent-successor" || (scenario == "listener" || scenario == "persistence") && n <= int32(len(p.Plan.Probes)) {
					selected = candidate
				}
				for _, req := range p.Plan.Probes {
					if req.Hostname == host && req.Path == path && req.Address == address {
						now := time.Now().UTC()
						proof := routeprobe.Proof{Digest: req.RouteDigest, Version: "serving", EdgeID: req.EdgeID, GroupID: req.EdgeGroupID, CheckedAt: now, ValidUntil: now.Add(time.Minute), TrafficRelease: &model.TrafficReleaseBinding{ReleaseSetID: parent.ID, ReleaseSetDigest: parent.ContentHash, RouteArtifactID: routeID, PolicyDigest: p.Lineage.PolicyDigest, IntentDigest: p.Lineage.IntentDigest, InputSnapshotDigest: p.Lineage.InputSnapshotDigest, ReleaseID: selected.Release.ID, ReleaseChannel: selected.Release.ReleaseChannel, FencingToken: selected.Release.FencingToken, ScopeKey: "global"}}
						if scenario == "foreign-old-proof" {
							proof.TrafficRelease.FencingToken++
						}
						return proof, nil
					}
				}
				return routeprobe.Proof{}, errors.New("unexpected probe")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if scenario == "cancelled" {
				cancel()
			}
			err = s.syncPlatformDNSServingOnce(ctx, probe, func(*dnsServingState) error {
				if scenario == "listener" || scenario == "equivalent-successor" {
					return errors.New("candidate listener failed")
				}
				return nil
			})
			testkit.Require(t, err != nil, "candidate failure hidden")
			testkit.Requiref(t, !(scenario == "policy-decode" && (!strings.Contains(err.Error(), "DNS artifact policy cannot be decoded") || !strings.Contains(err.Error(), "DNS query strategy requires complete explicit fields"))), "policy failure lost its actual cause: %v", err)
			actual := s.platformServing.Load()
			testkit.Require(t, reflect.DeepEqual(actual.record, checkpoint), "fallback changed artifact/release/applied time/signature")
			after, e := os.ReadFile(cache)
			testkit.Require(t, !(e != nil || string(after) != string(saved)), "fallback changed persisted checkpoint", e)
			testkit.Require(t, reports.Load() == 0, "candidate emitted apply-success evidence")
			if scenario == "cancelled" {
				testkit.Require(t, !(probes.Load() != 0 || actual != old), "cancelled sync refreshed")
				return
			}
			testkit.Require(t, actual.fallback == "candidate_rejected", "candidate rejection reason was lost", actual.fallback)
			if scenario == "expired-checkpoint" {
				testkit.Require(t, !(probes.Load() != 0 || !actual.checkedAt.Equal(old.checkedAt)), "expired fallback consumed probe budget or invented a fresh observation")
			} else if probes.Load() == 0 || !actual.checkedAt.After(old.checkedAt) {
				t.Fatal("rejected candidate starved retained readiness", actual.fallback, probes.Load())
			}
			q := new(dns.Msg)
			q.SetQuestion("app.example.test.", dns.TypeA)
			answer := actual.answer(q, "", time.Now())
			switch scenario {
			case "foreign-old-proof":
				if len(answer.Answer) != 0 || dnsServingReady(actual, time.Now()) {
					t.Fatal("foreign release proof granted readiness")
				}
			case "expired-checkpoint":
				if answer.Rcode != dns.RcodeServerFailure || dnsServingReady(actual, time.Now()) {
					t.Fatal("refresh renewed stale artifact authority")
				}
			default:
				if answer.Rcode != dns.RcodeSuccess || len(answer.Answer) != 1 || !dnsServingReady(actual, time.Now()) {
					t.Fatal("valid old release stopped serving", answer)
				}
			}
		})
	}
}

func TestRetainedDNSRefreshReusesOnlyBoundObservations(t *testing.T) {
	parent, candidate := dnsServingFixture(t, true)
	s := NewService(config.DNSConfig{DNSNodeID: "dns-a", EdgeGroupID: "edge-group-a", Zone: "example.test", BundleSigningKey: "synthetic-dns-serving-secret", BundleSigningKeyID: "key"}, nil)
	payload, routeID, err := s.verifyDNSServingRelease(parent, candidate)
	mustNoErr(t, err)
	now := time.Now().UTC()
	facts := make([]dnsReadinessFact, 0, len(payload.Plan.Probes))
	for _, requirement := range payload.Plan.Probes {
		facts = append(facts, dnsReadinessFact{ProbeID: requirement.ID, Ready: true, Proof: routeprobe.Proof{
			Digest: requirement.RouteDigest, EdgeID: requirement.EdgeID, GroupID: requirement.EdgeGroupID, State: requirement.State,
			Version: "observed", CheckedAt: now, ValidUntil: now.Add(time.Minute),
			TrafficRelease: &model.TrafficReleaseBinding{ReleaseSetID: parent.ID, ReleaseSetDigest: parent.ContentHash, RouteArtifactID: routeID,
				PolicyDigest: payload.Lineage.PolicyDigest, IntentDigest: payload.Lineage.IntentDigest, InputSnapshotDigest: payload.Lineage.InputSnapshotDigest,
				ReleaseID: candidate.Release.ID, ReleaseChannel: candidate.Release.ReleaseChannel, FencingToken: candidate.Release.FencingToken, ScopeKey: "global"},
		}})
	}
	old := &dnsServingState{record: dnsServingCheckpoint{Parent: parent, Candidate: candidate}, payload: payload, routeID: routeID}
	for _, scenario := range []string{"unchanged", "equal decoded authority", "changed decoded authority", "missing", "not observed", "changed requirement", "duplicate", "foreign release", "negative", "stricter freshness"} {
		t.Run(scenario, func(t *testing.T) {
			old := *old
			observed := append([]dnsReadinessFact(nil), facts...)
			binding := *observed[0].Proof.TrafficRelease
			observed[0].Proof.TrafficRelease = &binding
			bridge := &dnsReleaseBridge{parent: parent, candidate: candidate, payload: payload, routeID: routeID}
			wantCalls := 0
			switch scenario {
			case "equal decoded authority", "changed decoded authority":
				left, right := *payload.Plan, *payload.Plan
				left.Probes = append([]platformconfig.DNSReadinessProbe(nil), payload.Plan.Probes...)
				right.Probes = append([]platformconfig.DNSReadinessProbe(nil), payload.Plan.Probes...)
				authority := platformconfig.DNSPreviousAuthority{EdgeGroupID: "previous", RouteDigest: "previous-digest"}
				other := authority
				if scenario == "changed decoded authority" {
					other.RouteDigest += "-changed"
					wantCalls = 1
				}
				left.Probes[0].PreviousAuthority, right.Probes[0].PreviousAuthority = &authority, &other
				old.payload.Plan = &left
				bridge.payload.Plan = &right
			case "missing":
				observed = observed[1:]
				wantCalls = 1
			case "not observed":
				observed[0] = dnsReadinessFact{ProbeID: observed[0].ProbeID, Reason: "not_observed"}
				wantCalls = 1
			case "changed requirement":
				plan := *payload.Plan
				plan.Probes = append([]platformconfig.DNSReadinessProbe(nil), payload.Plan.Probes...)
				plan.Probes[0].Address = "9.9.9.9"
				bridge.payload.Plan = &plan
				wantCalls = 1
			case "duplicate":
				observed = append(observed, observed[0])
				wantCalls = 1
			case "foreign release":
				binding.ReleaseID = "foreign"
				wantCalls = 1
			case "negative":
				observed[0].Ready = false
				observed[0].Reason = "route_state_mismatch"
			case "stricter freshness":
				observed[0].Proof.ValidUntil = now.Add(time.Hour)
			}
			before := mustDNSJSON(t, observed)
			var calls atomic.Int32
			got := collectRetainedDNSReadinessFacts(context.Background(), &old, bridge, observed, func(_ context.Context, host, path, address, _ string, _ time.Duration) (routeprobe.Proof, error) {
				calls.Add(1)
				for i, requirement := range payload.Plan.Probes {
					if requirement.Hostname == host && requirement.Path == path && requirement.Address == address {
						proof := facts[i].Proof
						proof.Version = "reprobed"
						return proof, nil
					}
				}
				return routeprobe.Proof{}, errors.New("unexpected target")
			})
			if len(got) != len(facts) || int(calls.Load()) != wantCalls {
				t.Fatal("retained refresh repeated or skipped required probes", len(got), calls.Load(), wantCalls)
			}
			for i, fact := range got {
				testkit.Require(t, !(fact.ProbeID != facts[i].ProbeID || !fact.Proof.ValidUntil.Equal(facts[i].Proof.ValidUntil)), "retained refresh changed identity or extended proof expiry")
			}
			testkit.Require(t, !(wantCalls > 0 && got[0].Proof.Version != "reprobed"), "ambiguous or foreign observation replaced an independent probe")
			testkit.Require(t, !(scenario == "negative" && (got[0].Ready || got[0].Reason != "route_state_mismatch")), "reuse hid negative route evidence")
			testkit.Require(t, string(before) == string(mustDNSJSON(t, observed)), "retained scan mutated the candidate observations")
		})
	}
}
