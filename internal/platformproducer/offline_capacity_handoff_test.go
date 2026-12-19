package platformproducer

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestOfflineCapacityHandoffChangesOnlyOneQuotaContract(t *testing.T) {
	for _, c := range []struct {
		name string
		edit func([]OfflineEdge) []OfflineEdge
		want bool
	}{
		{"quota policy only", nil, true},
		{"migrate to passive recovery", func(h []OfflineEdge) []OfflineEdge {
			h[0].Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: time.Unix(100, 0).UTC(), SuccessThreshold: 1, FailureThreshold: 1}
			return h
		}, true},
		{"not a quota hold", func(h []OfflineEdge) []OfflineEdge { h[0].Reason = "maintenance"; return h }, false},
		{"probe path", func(h []OfflineEdge) []OfflineEdge { h[0].Recovery.Path = "/other"; return h }, false},
		{"address", func(h []OfflineEdge) []OfflineEdge { h[0].PublicIPv4 = "1.1.1.1"; return h }, false},
		{"no capacity proof", func(h []OfflineEdge) []OfflineEdge { h[0].Recovery.Capacity = nil; return h }, false},
		{"add or change another hold", func(h []OfflineEdge) []OfflineEdge { h[1].PublicIPv4 = "1.1.1.1"; return h }, false},
		{"remove a hold", func(h []OfflineEdge) []OfflineEdge { return h[:1] }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			old, next := capacityHold(), capacityHold()
			old.Recovery.Capacity.Version, old.Recovery.Capacity.MinimumStableSeconds = CapacitySingleVersion, 0
			old.Recovery.SuccessThreshold = 1
			other := OfflineEdge{EdgeID: "edge-c", EdgeGroupID: "edge-group-a", PublicIPv4: "9.9.9.9", Reason: "maintenance"}
			before, after := []OfflineEdge{old, other}, []OfflineEdge{next, other}
			if c.edit != nil {
				after = c.edit(after)
			}
			id, err := hostedOfflineChange(before, after, time.Time{})
			testkit.Requiref(t, !((err == nil) != c.want || c.want && id != old.EdgeID), "unexpected handoff validation: %q, %v", id, err)
		})
	}
}

func TestOfflineCapacityHandoffRequiresTheSameSignedExclusions(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 10, 0, 0, time.UTC)
	old, next := capacityHold(), capacityHold()
	old.Recovery.Capacity.MinimumBytesPerSecond /= 2
	other := recoveryHold()
	other.EdgeID, other.PublicIPv4 = "edge-c", "9.9.9.9"
	before, after := []OfflineEdge{old, other}, []OfflineEdge{next, other}
	for _, c := range []struct {
		name      string
		prior     []OfflineRecoveryObservation
		successor []OfflineRecoveryObservation
		want      bool
	}{
		{"held in predecessor and successor", nil, nil, true},
		{"expired admission is withdrawn under a new contract", []OfflineRecoveryObservation{handoffRecoveredHold(old, at)}, nil, true},
		{"unrelated historical recovery is carried", []OfflineRecoveryObservation{handoffRecoveredHold(other, at)}, []OfflineRecoveryObservation{handoffRecoveredHold(other, at)}, true},
		{"changed quota endpoint is already serving", []OfflineRecoveryObservation{handoffRecoveredHold(old, at)}, []OfflineRecoveryObservation{handoffRecoveredHold(next, at)}, false},
		{"newly recovered endpoint must publish separately", nil, []OfflineRecoveryObservation{handoffRecoveredHold(next, at)}, false},
		{"old positive evidence cannot be attached to new policy", nil, []OfflineRecoveryObservation{handoffRecoveredHold(old, at)}, false},
		{"unrelated withdrawal must publish separately", []OfflineRecoveryObservation{handoffRecoveredHold(other, at)}, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			artifact := func(observations []OfflineRecoveryObservation) model.PlatformArtifact {
				a := model.PlatformArtifact{Provenance: model.PlatformArtifactProvenance{SignedAt: at}}
				if len(observations) == 0 {
					return a
				}
				raw := testkit.Must(json.Marshal(map[string]any{"captured_at": at, "observations": observations}))(t)
				a.Metadata = map[string]string{OfflineRecoveryMetadata: string(raw)}
				return a
			}
			parent, candidate := artifact(c.prior), artifact(c.successor)
			testkit.NoErr(t, testkit.Err(PublicationOfflineHolds(parent, before)), "invalid predecessor fixture")
			previous, err := validateHostedOfflineMembership(parent, nil, before, after)
			testkit.NoErr(t, err)
			testkit.Require(t, len(previous) == len(before)-len(c.prior), "incorrect predecessor exclusion count")
			held, err := validateHostedOfflineMembership(parent, &candidate, before, after)
			if (err == nil) != c.want {
				t.Fatalf("unexpected membership result: %v", err)
			}
			if c.want {
				testkit.Require(t, len(held) == len(after)-len(c.successor) && held[0].EdgeID == next.EdgeID, "missing successor exclusion")
			}
		})
	}
}

func handoffRecoveredHold(h OfflineEdge, at time.Time) OfflineRecoveryObservation {
	o := OfflineRecoveryObservation{EdgeID: h.EdgeID, DeclarationDigest: OfflineRecoveryDigest(h), LastAttempt: at, LastSuccess: at, ProofValidUntil: at.Add(time.Hour), FirstSuccess: at.Add(-10 * time.Minute), Successes: h.Recovery.SuccessThreshold, Admitted: true}
	if h.Recovery.Capacity != nil {
		e := capacityEvidence(at)
		o.Capacity, o.LastResult = &e, "capacity_verified"
	}
	return o
}

func TestPassiveQuotaHandoffSeparatesResetFromTrial(t *testing.T) {
	old, proof, start := singleRecoveryFixture(t)
	old.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1}
	other := OfflineEdge{EdgeID: "edge-z", EdgeGroupID: old.EdgeGroupID, PublicIPv4: "9.9.9.9", Reason: "maintenance"}
	reset := start.Add(time.Hour).UTC().Truncate(time.Second)
	next := old
	p := *old.Recovery
	p.QuotaReset = &QuotaReset{Mode: "scheduled_reset", ResetAt: reset}
	next.Recovery = &p
	before, after := []OfflineEdge{old, other}, []OfflineEdge{next, other}
	parent := model.PlatformArtifact{Provenance: model.PlatformArtifactProvenance{SignedAt: start}}
	held, err := validateHostedOfflineMembership(parent, &model.PlatformArtifact{}, before, after)
	testkit.NoErr(t, err)
	testkit.Require(t, len(held) == 2, "handoff must retain both exclusions")
	o := (OfflineRecoveryObservation{}).RecordPassive(next, proof.Capacity.Code, time.Time{}, time.Time{}, reset.Add(-time.Minute))
	trial := o.ForPublication(next, reset)
	testkit.Require(t, !o.ForPublication(next, reset.Add(-time.Second)).Ready(next, reset.Add(-time.Second)) && trial.Ready(next, reset), "trial must respect reset boundary")
	raw := testkit.Must(json.Marshal(map[string]any{"captured_at": reset, "observations": []OfflineRecoveryObservation{trial}}))(t)
	candidate := model.PlatformArtifact{Provenance: model.PlatformArtifactProvenance{SignedAt: reset}, Metadata: map[string]string{OfflineRecoveryMetadata: string(raw)}}
	testkit.WantErr(t, testkit.Err(validateHostedOfflineMembership(parent, &candidate, before, after)), "trial cannot ride along with policy change")
	later := testkit.Must(PublicationOfflineHolds(candidate, after))(t)
	testkit.Require(t, len(later) == 1 && later[0].EdgeID == other.EdgeID, "independent publication should release only authorized member")
	for _, tc := range []struct {
		name   string
		change func(*OfflineEdge)
	}{
		{"threshold", func(h *OfflineEdge) { h.Recovery.SuccessThreshold++ }},
		{"passive epoch", func(h *OfflineEdge) { h.Recovery.PassiveSince = start.Add(time.Second) }},
		{"endpoint", func(h *OfflineEdge) { h.PublicIPv4 = "8.8.4.4" }},
		{"maintenance", func(h *OfflineEdge) { h.Reason = "maintenance" }},
		{"hosted routes", func(h *OfflineEdge) { h.KeepHostedRouteTLS = true }},
		{"invalid reset", func(h *OfflineEdge) { h.Recovery.QuotaReset = &QuotaReset{Mode: "scheduled_reset", ResetAt: start} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, policy := next, p
			h.Recovery = &policy
			tc.change(&h)
			testkit.WantErr(t, testkit.Err(hostedOfflineChange(before, []OfflineEdge{h, other}, start)), "unrelated change accepted")
		})
	}
}

func TestElapsedOneTimeQuotaHandoffToPassiveNetworkRecovery(t *testing.T) {
	old, proof, start := singleRecoveryFixture(t)
	reset := start.Add(time.Hour).UTC().Truncate(time.Second)
	old.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1, QuotaReset: &QuotaReset{Mode: "scheduled_reset", ResetAt: reset}}
	next := old
	next.Reason = "network_unavailable"
	policy := *old.Recovery
	policy.QuotaReset = nil
	next.Recovery = &policy
	parent := model.PlatformArtifact{Provenance: model.PlatformArtifactProvenance{SignedAt: reset}}
	before, after := []OfflineEdge{old}, []OfflineEdge{next}
	_, required, err := OfflineHandoffHolds(parent, before, after)
	testkit.NoErr(t, err)
	testkit.Require(t, len(required) == 1 && required[0].Reason == next.Reason, "the handoff itself must remain isolated")
	for _, tc := range []struct {
		name  string
		reset *QuotaReset
	}{
		{"no authorization", nil},
		{"not due at signing", &QuotaReset{Mode: "scheduled_reset", ResetAt: reset.Add(time.Second)}},
		{"recurring", &QuotaReset{Mode: "scheduled_reset", MonthlyDay: 1, TimeZone: "UTC"}},
		{"provider pending", &QuotaReset{Mode: "provider_reported"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev, recovery := old, *old.Recovery
			recovery.QuotaReset = tc.reset
			prev.Recovery = &recovery
			_, _, err := OfflineHandoffHolds(parent, []OfflineEdge{prev}, after)
			testkit.WantErr(t, err, "removed a live quota constraint")
		})
	}
	code := proof.Capacity.Code
	var empty time.Time
	state := (OfflineRecoveryObservation{}).RecordPassive(next, code, empty, empty, reset)
	for _, gap := range []time.Duration{time.Hour, 11 * 24 * time.Hour, 37 * time.Minute} {
		at := state.LastAttempt.Add(gap)
		trial := state.ForPublication(next, at)
		testkit.Require(t, trial.Trial && !trial.Admitted && trial.Ready(next, at), "idle eligible node must enter trial only")
		success := at.Add(time.Second)
		state = state.RecordPassive(next, code, empty, success, success)
		testkit.Require(t, state.ForPublication(next, success).Admitted, "fresh forwarding did not confirm recovery")
		failed := success.Add(time.Second)
		state = state.RecordPassive(next, code, failed, success, failed)
		testkit.Require(t, !state.ForPublication(next, failed).Ready(next, failed), "failure did not immediately isolate a recovered node")
	}
}

func TestHostedMaintenanceSeparatesWithdrawalAndReadmission(t *testing.T) {
	h, proof, start := singleRecoveryFixture(t)
	h.Reason = "network_unavailable"
	h.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1}
	temporary := h
	temporary.Reason, temporary.Recovery = "maintenance", nil
	at := start.Add(time.Hour)
	code := proof.Capacity.Code
	state := (OfflineRecoveryObservation{}).RecordPassive(h, code, time.Time{}, time.Time{}, start)
	state = state.RecordPassive(h, code, time.Time{}, at, at)
	other := OfflineEdge{EdgeID: "edge-z", EdgeGroupID: h.EdgeGroupID, PublicIPv4: "9.9.9.9", Reason: "quota_exhausted"}
	before, held, after := []OfflineEdge{h, other}, []OfflineEdge{temporary, other}, []OfflineEdge{other}
	raw := testkit.Must(json.Marshal(map[string]any{"captured_at": at, "observations": []OfflineRecoveryObservation{state}}))(t)
	prior := model.PlatformArtifact{Provenance: model.PlatformArtifactProvenance{SignedAt: at}, Metadata: map[string]string{OfflineRecoveryMetadata: string(raw)}}
	suspended := model.PlatformArtifact{Provenance: prior.Provenance}
	previous, required, err := OfflineHandoffHolds(prior, before, held)
	testkit.NoErr(t, err)
	if len(previous) != 1 || previous[0].EdgeID != other.EdgeID || len(required) != 2 || !sameOfflineEdge(required[0], temporary) {
		t.Fatalf("expected admitted edge to become held alongside the old quota hold: %v -> %v", previous, required)
	}
	actual, err := validateHostedOfflineMembership(prior, &suspended, before, held)
	testkit.NoErr(t, err)
	testkit.Require(t, len(actual) == 2, "replay did not require both exclusions")
	testkit.WantErr(t, testkit.Err(validateHostedOfflineMembership(prior, &prior, before, held)), "stale positive evidence reopened maintenance")
	restored, err := validateHostedOfflineMembership(suspended, &suspended, held, after)
	testkit.NoErr(t, err)
	testkit.Require(t, len(restored) == 1 && sameOfflineEdge(restored[0], other), "release only the named maintenance hold")
	testkit.NoErr(t, testkit.Err(validateHostedOfflineMembership(suspended, &suspended, after, held)), "subsequent maintenance must work without a recovery policy")
	testkit.NoErr(t, testkit.Err(validateHostedOfflineMembership(suspended, &suspended, held[:1], []OfflineEdge{})), "empty and omitted exclusion lists have the same membership")
	otherChanged := other
	otherChanged.PublicIPv4 = "1.1.1.1"
	moved := temporary
	moved.PublicIPv4 = "1.0.0.1"
	renamed := temporary
	renamed.EdgeID = "edge-x"
	auto := temporary
	auto.Recovery = h.Recovery
	for _, c := range []struct {
		name          string
		before, after []OfflineEdge
	}{
		{"address changed", before, []OfflineEdge{moved, other}},
		{"renamed", before, []OfflineEdge{renamed, other}},
		{"unrelated change", before, []OfflineEdge{temporary, otherChanged}},
		{"quota removal", held, held[:1]},
		{"quota conversion", []OfflineEdge{{EdgeID: h.EdgeID, EdgeGroupID: h.EdgeGroupID, PublicIPv4: h.PublicIPv4, Reason: "quota_exhausted"}}, held[:1]},
		{"automatic maintenance", before, []OfflineEdge{auto, other}},
		{"passive recovery dropped directly", before, after},
		{"no change", held, held},
	} {
		t.Run(c.name, func(t *testing.T) {
			testkit.WantErr(t, testkit.Err(hostedOfflineChange(c.before, c.after, at)), "unrelated change accepted")
		})
	}
}
