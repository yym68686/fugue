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
			id, err := offlineCapacityOnlyChangedEdge(before, after)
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
			previous, err := validateOfflineCapacityHandoffMembership(parent, nil, before, after)
			testkit.NoErr(t, err)
			testkit.Require(t, len(previous) == len(before)-len(c.prior), "incorrect predecessor exclusion count")
			held, err := validateOfflineCapacityHandoffMembership(parent, &candidate, before, after)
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
