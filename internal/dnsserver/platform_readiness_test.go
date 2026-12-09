package dnsserver

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/config"
	"fugue/internal/model"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
)

func readinessTestPlan() (platformconfig.DNSReadinessPlan, platformconfig.DNSReadinessPolicy) {
	policy := platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 60, MaxConcurrency: 2, MaxProbes: 10}
	plan := platformconfig.DNSReadinessPlan{Records: []platformconfig.DNSReadinessRecord{{Hostname: "target.example.test", MinimumHealthyEdges: 2}}}
	for _, edge := range []string{"a", "b"} {
		target := platformconfig.DNSReadinessTarget{EdgeID: "edge-" + edge, EdgeGroupID: "edge-group-" + edge, Address: "8.8.8.8", Family: "A"}
		if edge == "b" {
			target.Address = "9.9.9.9"
		}
		for _, path := range []string{"/", "/api"} {
			p := platformconfig.DNSReadinessProbe{EdgeID: target.EdgeID, EdgeGroupID: target.EdgeGroupID, Address: target.Address, Hostname: "app.example.test", Path: path, RouteDigest: "sha256:" + strings.Repeat(edge, 64)}
			p.ID, _ = platformconfig.DNSReadinessProbeID(p)
			plan.Probes = append(plan.Probes, p)
			target.ProbeIDs = append(target.ProbeIDs, p.ID)
		}
		plan.Records[0].Targets = append(plan.Records[0].Targets, target)
	}
	return plan, policy
}

func TestDNSReadinessUsesPolicyWindowAndEarlierCallerDeadline(t *testing.T) {
	for _, callerBound := range []bool{false, true} {
		plan, policy := readinessTestPlan()
		ctx := context.Background()
		window := 30 * time.Second
		if callerBound {
			window = 5 * time.Second
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, window)
			defer cancel()
		}
		collectDNSReadinessFacts(ctx, &plan, &policy, func(ctx context.Context, _, _, _, _ string, timeout time.Duration) (routeprobe.Proof, error) {
			deadline, ok := ctx.Deadline()
			remaining := time.Until(deadline)
			testkit.Checkf(t, !(!ok || remaining < window-time.Second || remaining > window || timeout != time.Second), "window=%s remaining=%s timeout=%s", window, remaining, timeout)
			return routeprobe.Proof{}, routeprobe.ErrUnavailable
		})
	}
}

func TestDNSReadinessFreshFactsExpireAndRequireEveryPathAndQuorum(t *testing.T) {
	plan, policy := readinessTestPlan()
	now := time.Now().UTC()
	originalExpiry := now.Add(30 * time.Second)
	probe := func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		for _, p := range plan.Probes {
			if p.Address == address && p.Path == path {
				return routeprobe.Proof{Digest: p.RouteDigest, Version: "actual-bundle", EdgeID: p.EdgeID, GroupID: p.EdgeGroupID, CheckedAt: now, ValidUntil: originalExpiry}, nil
			}
		}
		return routeprobe.Proof{}, errors.New("unexpected target")
	}
	facts := collectDNSReadinessFacts(context.Background(), &plan, &policy, probe)
	status := summarizeDNSReadiness(&plan, &policy, facts, "digest", now, now)
	testkit.Requiref(t, !(status.ReadyProbes != 4 || status.ReadyRecords != 1 || status.Serving || !status.FreshUntil.Equal(originalExpiry)), "invalid readiness: %+v", status)
	expired := summarizeDNSReadiness(&plan, &policy, facts, "digest", now, originalExpiry.Add(time.Second))
	testkit.Require(t, !(expired.ReadyProbes != 0 || expired.ReadyRecords != 0), "cached facts renewed")
	facts[0].Ready = false
	partial := summarizeDNSReadiness(&plan, &policy, facts, "digest", now, now)
	testkit.Require(t, partial.ReadyRecords == 0, "one path or one edge satisfied all dependencies")
	facts[0].Ready = true
	facts[0].Proof.Digest = "wrong"
	if status := summarizeDNSReadiness(&plan, &policy, facts, "digest", now, now); status.ReadyRecords != 0 {
		t.Fatal("cached proof binding ignored")
	}
}

func TestDNSReadinessRejectsWrongIdentityFutureStateAndBoundsFreshness(t *testing.T) {
	plan, policy := readinessTestPlan()
	for name, mutate := range map[string]func(*routeprobe.Proof){
		"identity": func(p *routeprobe.Proof) { p.EdgeID = "other" },
		"digest":   func(p *routeprobe.Proof) { p.Digest = "other" },
		"state":    func(p *routeprobe.Proof) { p.State = "disabled" },
		"excluded": func(p *routeprobe.Proof) { p.State = "excluded" },
		"future":   func(p *routeprobe.Proof) { p.CheckedAt = time.Now().Add(time.Hour) },
		"expired":  func(p *routeprobe.Proof) { p.ValidUntil = time.Now().Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			facts := collectDNSReadinessFacts(context.Background(), &plan, &policy, func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				for _, requirement := range plan.Probes {
					if requirement.Address == address && requirement.Path == path {
						now := time.Now().UTC()
						p := routeprobe.Proof{Digest: requirement.RouteDigest, Version: "bundle", EdgeID: requirement.EdgeID, GroupID: requirement.EdgeGroupID, CheckedAt: now, ValidUntil: now.Add(time.Hour)}
						mutate(&p)
						return p, nil
					}
				}
				return routeprobe.Proof{}, errors.New("unexpected target")
			})
			for _, fact := range facts {
				testkit.Require(t, !fact.Ready, "bad proof became ready")
			}
		})
	}
	facts := collectDNSReadinessFacts(context.Background(), &plan, &policy, func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		for _, r := range plan.Probes {
			if r.Address == address && r.Path == path {
				now := time.Now().UTC()
				return routeprobe.Proof{Digest: r.RouteDigest, Version: "bundle", EdgeID: r.EdgeID, GroupID: r.EdgeGroupID, CheckedAt: now, ValidUntil: now.Add(time.Hour)}, nil
			}
		}
		return routeprobe.Proof{}, errors.New("unexpected target")
	})
	for _, f := range facts {
		testkit.Require(t, !(!f.Ready || f.Proof.ValidUntil.Sub(f.Proof.CheckedAt) != 60*time.Second), "policy freshness not enforced")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	facts = collectDNSReadinessFacts(ctx, &plan, &policy, func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		t.Error("canceled scan probed")
		return routeprobe.Proof{}, nil
	})
	if s := summarizeDNSReadiness(&plan, &policy, facts, "digest", time.Now(), time.Now()); s.ReadyProbes != 0 || s.ReadyRecords != 0 {
		t.Fatal("unobserved probes fabricated readiness")
	}
}

func TestDNSReadinessCacheRechecksProofsWithoutRenewingLease(t *testing.T) {
	plan, policy := readinessTestPlan()
	now := time.Now().UTC()
	expiry := now.Add(15 * time.Second)
	digest, _ := platformconfig.Digest(plan)
	candidate := dnsPlatformCandidate{Artifact: model.PlatformArtifact{ID: "dns-artifact", ContentHash: "digest", Content: map[string]any{"readiness_plan": plan, "policy": platformconfig.PolicySnapshot{DNSReadiness: &policy}}}}
	assignment := model.PlatformConsumerAssignment{ReleaseSetID: "release-set", ExpectedConsumerSetID: "expected", FencingToken: 4}
	cached := dnsReadinessReceipt{ArtifactID: candidate.Artifact.ID, ArtifactDigest: candidate.Artifact.ContentHash, ReleaseSetID: assignment.ReleaseSetID, ExpectedConsumerSetID: assignment.ExpectedConsumerSetID, FencingToken: assignment.FencingToken, NodeID: "dns-a", Status: DNSReadinessStatus{PlanDigest: digest, CheckedAt: now, ReadyRecords: 999, ReadyProbes: 999}}
	for _, p := range plan.Probes {
		cached.Facts = append(cached.Facts, dnsReadinessFact{ProbeID: p.ID, Ready: true, Proof: routeprobe.Proof{Digest: p.RouteDigest, Version: "bundle", EdgeID: p.EdgeID, GroupID: p.EdgeGroupID, CheckedAt: now, ValidUntil: expiry}})
	}
	service := &Service{Config: config.DNSConfig{DNSNodeID: "dns-a", CachePath: filepath.Join(t.TempDir(), "dns-cache")}}
	path := service.Config.CachePath + ".platform-dns-readiness.json"
	write := func() {
		raw, _ := json.Marshal(cached)
		mustNoErr(t, os.WriteFile(path, raw, 0600))
	}
	write()
	result, err := service.observePlatformDNSReadiness(context.Background(), candidate, assignment)
	testkit.Requiref(t, !(err != nil || result.Status.ReadyRecords != 1 || result.Status.ReadyProbes != 4 || !result.Status.FreshUntil.Equal(expiry) || !result.Status.CheckedAt.Equal(now) || result.Status.Serving), "cached summary was trusted or renewed: %+v %v", result, err)
	cached.Facts[0].Proof.EdgeID = "wrong"
	write()
	result, err = service.observePlatformDNSReadiness(context.Background(), candidate, assignment)
	testkit.Require(t, !(err != nil || result.Status.ReadyRecords != 0), "cached wrong identity accepted", err)
	for i := range cached.Facts {
		cached.Facts[i].Proof.ValidUntil = now.Add(-time.Second)
	}
	write()
	result, err = service.observePlatformDNSReadiness(context.Background(), candidate, assignment)
	testkit.Require(t, !(err != nil || result.Status.ReadyProbes != 0 || result.Status.ReadyRecords != 0), "expired cache acquired readiness", err)
	// A changed release must collect its own facts even before the old interval
	// elapses. A canceled collection leaves every requirement unobserved.
	assignment.FencingToken++
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err = service.observePlatformDNSReadiness(ctx, candidate, assignment)
	testkit.Require(t, !(err != nil || result.FencingToken != assignment.FencingToken || result.Status.ReadyProbes != 0), "new release reused old facts", err)
	mustNoErr(t, os.WriteFile(path, []byte("corrupt"), 0600))
	if _, err := service.observePlatformDNSReadiness(context.Background(), candidate, assignment); err == nil {
		t.Fatal("corrupt readiness cache silently reset")
	}
}

func TestRetainValidDNSReadinessFactsAcrossTransientRefresh(t *testing.T) {
	plan, policy := readinessTestPlan()
	now := time.Now().UTC()
	previous := make([]dnsReadinessFact, 0, len(plan.Probes))
	current := make([]dnsReadinessFact, 0, len(plan.Probes))
	for _, requirement := range plan.Probes {
		checked := now.Add(-5 * time.Second)
		previous = append(previous, dnsReadinessFact{
			ProbeID: requirement.ID,
			Ready:   true,
			Proof: routeprobe.Proof{
				Digest: requirement.RouteDigest, Version: "serving", EdgeID: requirement.EdgeID, GroupID: requirement.EdgeGroupID,
				CheckedAt: checked, ValidUntil: now.Add(20 * time.Second), State: requirement.State,
			},
		})
		current = append(current, dnsReadinessFact{ProbeID: requirement.ID, Reason: "probe_unavailable"})
	}
	retained := retainValidDNSReadinessFacts(&plan, &policy, previous, current, now)
	status := summarizeDNSReadiness(&plan, &policy, retained, "digest", now, now)
	testkit.Requiref(t, !(status.ReadyProbes != len(plan.Probes) || status.ReadyRecords != len(plan.Records)), "valid serving proofs were not retained: %+v", status)
	for _, fact := range retained {
		testkit.Requiref(t, !(fact.Reason != "retained_valid_proof" || !fact.Proof.ValidUntil.Equal(now.Add(20*time.Second))), "retained proof was renewed or mislabeled: %+v", fact)
	}
	expired := retainValidDNSReadinessFacts(&plan, &policy, previous, current, now.Add(25*time.Second))
	if got := summarizeDNSReadiness(&plan, &policy, expired, "digest", now, now.Add(25*time.Second)); got.ReadyProbes != 0 || got.ReadyRecords != 0 {
		t.Fatalf("expired serving proofs retained readiness: %+v", got)
	}
	for _, reason := range []string{"probe_failed", "route_digest_mismatch", "endpoint_identity_mismatch", "route_state_mismatch", "proof_not_fresh", "traffic_release_mismatch"} {
		negative := append([]dnsReadinessFact(nil), current...)
		negative[0].Reason = reason
		got := retainValidDNSReadinessFacts(&plan, &policy, previous, negative, now)
		testkit.Requiref(t, !(got[0].Ready || got[0].Reason != reason), "explicit negative evidence masked by cached proof: %s", reason)
	}
	testkit.Require(t, !(current[0].Ready || previous[0].Reason != ""), "retention mutated its inputs")
}

func TestDNSReadinessFailureSummaryContainsOnlyBoundedCodes(t *testing.T) {
	plan, policy := readinessTestPlan()
	facts := []dnsReadinessFact{
		{ProbeID: plan.Probes[0].ID, Reason: "not_observed"},
		{ProbeID: plan.Probes[1].ID, Reason: "probe_unavailable"},
		{ProbeID: plan.Probes[2].ID, Reason: "traffic_release_mismatch"},
		{ProbeID: plan.Probes[3].ID, Reason: "raw private upstream failure"},
	}
	got := dnsReadinessFailureSummary(&plan, &policy, facts, time.Now())
	want := "invalid_or_expired=1,not_observed=1,probe_unavailable=1,record_quorum_unavailable=1,traffic_release_mismatch=1"
	testkit.Requiref(t, got == want, "diagnostic codes are not bounded and deterministic: %q", got)
}

func TestDNSReadinessFailureSummaryExplainsRecordFailuresWithValidProbes(t *testing.T) {
	now := time.Now().UTC()
	for _, scenario := range []string{"missing-facts", "empty-targets", "distinct-edges", "mixed-publications", "ready"} {
		t.Run(scenario, func(t *testing.T) {
			plan, policy := readinessTestPlan()
			var facts []dnsReadinessFact
			for _, p := range plan.Probes {
				facts = append(facts, dnsReadinessFact{ProbeID: p.ID, Ready: true,
					Proof: routeprobe.Proof{Digest: p.RouteDigest, Version: "serving", EdgeID: p.EdgeID, GroupID: p.EdgeGroupID,
						CheckedAt: now.Add(-time.Second), ValidUntil: now.Add(20 * time.Second), State: p.State}})
			}
			want := "record_quorum_unavailable=1"
			switch scenario {
			case "missing-facts":
				facts = facts[:1]
				want = "missing_fact=3,record_quorum_unavailable=1"
			case "empty-targets":
				plan.Records[0].Targets = nil
			case "distinct-edges":
				plan.Records[0].Targets[1].EdgeID = plan.Records[0].Targets[0].EdgeID
			case "mixed-publications":
				plan.Records[0].Targets[0].RequireSinglePublication = true
				facts[0].Proof.TrafficRelease = &model.TrafficReleaseBinding{ReleaseID: "publication-a"}
				facts[1].Proof.TrafficRelease = &model.TrafficReleaseBinding{ReleaseID: "publication-b"}
				want += ",target_publication_incoherent=1"
			case "ready":
				want = ""
			}
			before, _ := json.Marshal(facts)
			got := dnsReadinessFailureSummary(&plan, &policy, facts, now)
			testkit.Requiref(t, got == want, "readiness failure not explained: got %q want %q", got, want)
			after, _ := json.Marshal(facts)
			testkit.Require(t, string(before) == string(after), "diagnostic summary mutated evidence")
		})
	}
}

func TestDNSServingReadinessFailureSummaryExplainsExpiredCheckpoint(t *testing.T) {
	plan, policy := readinessTestPlan()
	plan.Probes, plan.Records = nil, nil
	now := time.Now().UTC()
	st := &dnsServingState{record: dnsServingCheckpoint{AppliedAt: now.Add(-2 * time.Minute)},
		payload: dnsServingPayload{Plan: &plan, Policy: platformconfig.PolicySnapshot{DNSReadiness: &policy, MaxStaleSeconds: 60}}}
	if got := dnsServingReadinessFailureSummary(st, now); got != "checkpoint_expired=1" {
		t.Fatalf("expired checkpoint was not distinguished: %q", got)
	}
	if got := dnsServingReadinessFailureSummary(st, st.record.AppliedAt.Add(time.Minute)); got != "" {
		t.Fatalf("diagnostics changed the exact expiry boundary: %q", got)
	}
}

func TestAppVersionDNSDeadlineDoesNotRenewOnReapply(t *testing.T) {
	plan, policy := readinessTestPlan()
	plan.Probes, plan.Records = nil, nil
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(8 * time.Minute)
	st := &dnsServingState{record: dnsServingCheckpoint{AppliedAt: now, Positive: true},
		payload: dnsServingPayload{Plan: &plan, Policy: platformconfig.PolicySnapshot{DNSReadiness: &policy, MaxStaleSeconds: 3600}, appVersionValidUntil: deadline}}
	for _, appliedAt := range []time.Time{now, deadline.Add(-time.Second)} {
		st.record.AppliedAt = appliedAt
		if got := st.payload.checkpointValidUntil(appliedAt); !got.Equal(deadline) {
			t.Fatalf("applying again changed the deadline to %v", got)
		}
		testkit.Require(t, !(!dnsServingReady(st, deadline.Add(-time.Second)) || dnsServingReady(st, deadline)), "DNS readiness violated the absolute expiry boundary")
	}
}

func TestRetainedProofCannotRestoreRecoveryAfterUnavailableProbe(t *testing.T) {
	plan, policy := readinessTestPlan()
	now := time.Now().UTC()
	requirement := plan.Probes[0]
	previous := dnsReadinessFact{ProbeID: requirement.ID, Ready: true,
		Proof: routeprobe.Proof{Digest: requirement.RouteDigest, Version: "serving", EdgeID: requirement.EdgeID, GroupID: requirement.EdgeGroupID,
			CheckedAt: now.Add(-time.Second), ValidUntil: now.Add(20 * time.Second), State: requirement.State},
		ProbeHistory:       []time.Time{now.Add(-12 * time.Second), now.Add(-6 * time.Second), now.Add(-time.Second)},
		HistoryObservation: &dnsProbeHistoryObservation{ResetReason: "history_started"},
	}
	for _, reason := range []string{"probe_unavailable", "not_observed"} {
		t.Run(reason, func(t *testing.T) {
			observation := &dnsProbeHistoryObservation{ResetReason: "negative_observation", ResetAt: now, ObservationReason: reason}
			current := dnsReadinessFact{ProbeID: requirement.ID, Reason: reason, HistoryObservation: observation}
			got := retainValidDNSReadinessFacts(&plan, &policy, []dnsReadinessFact{previous}, []dnsReadinessFact{current}, now)[0]
			testkit.Require(t, !(!got.Ready || got.Reason != "retained_valid_proof" || got.Proof != previous.Proof), "retention lost or renewed the original valid proof", got)
			if reason == "probe_unavailable" {
				if len(got.ProbeHistory) != 0 || got.HistoryObservation == nil || *got.HistoryObservation != *observation {
					t.Fatal("failed refresh restored pre-failure recovery history", got.ProbeHistory, got.HistoryObservation)
				}
				got.HistoryObservation.ResetReason = "caller-mutation"
				testkit.Require(t, observation.ResetReason == "negative_observation", "retained diagnostics alias the current observation")
			} else if len(got.ProbeHistory) != len(previous.ProbeHistory) {
				t.Fatal("an unattempted probe erased recovery history", got.ProbeHistory)
			}
			testkit.Require(t, !(len(previous.ProbeHistory) != 3 || previous.HistoryObservation.ResetReason != "history_started" || current.Ready), "retention mutated its input")
		})
	}
}
