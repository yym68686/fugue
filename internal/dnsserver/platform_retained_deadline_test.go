package dnsserver

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func TestRetainedScanPublishesBeforeServingProofExpires(t *testing.T) {
	for _, mode := range []string{"retained", "transition", "expired", "negative", "offline"} {
		t.Run(mode, func(t *testing.T) {
			s, old, now := runtimeFactsFixture(t)
			policy := old.payload.Policy.DNSReadiness
			policy.ProbeIntervalSeconds, policy.ProbeTimeoutSeconds, policy.FactFreshnessSeconds = 30, 5, 120
			bridge := &dnsReleaseBridge{candidate: old.record.Candidate, payload: old.payload, parent: old.record.Parent, routeID: old.routeID}
			bridge.candidate.Release.ID = "successor"
			bridge.candidate.Assignment.ArtifactReleaseID = "successor"
			bridge.candidate.Release.ReleasedAt = now
			remaining := 27 * time.Second
			due := now.Add(remaining)
			proof := old.facts[0].Proof
			old.facts[0].Proof.ValidUntil = now.Add(2 * time.Minute)
			pending := *old
			pending.facts = append([]dnsReadinessFact(nil), old.facts...)
			pending.facts[0].Proof.ValidUntil = due
			observations := []dnsReadinessFact{{ProbeID: old.facts[0].ProbeID, Reason: "not_observed"}}
			limited := false
			switch mode {
			case "retained":
				old.facts[0].Proof.ValidUntil = due
				limited = true
			case "transition":
				old.transition = &dnsRecordTransition{state: &pending}
				limited = true
			case "expired":
				old.facts[0].Proof.ValidUntil = now.Add(-time.Second)
			case "negative":
				old.facts[0].Proof.ValidUntil = due
				old.facts[0].Ready = false
			case "offline":
				old.facts[0].Proof.ValidUntil = due
				bridge, observations = nil, nil
			}
			probe := func(ctx context.Context, host, path, addr, state string, timeout time.Duration) (routeprobe.Proof, error) {
				deadline, ok := ctx.Deadline()
				if !ok || timeout != 5*time.Second || limited && !deadline.Equal(due.Add(-timeout)) || !limited && deadline.Before(now.Add(30*time.Second)) {
					t.Errorf("unexpected supplementary probe deadline %s (proof expires %s, limited %t)", deadline, due, limited)
				}
				proof.CheckedAt, proof.ValidUntil = now, now.Add(2*time.Minute)
				return proof, nil
			}
			refreshed, err := s.refreshedDNSServingFacts(context.Background(), old, probe, "candidate_rejected", bridge, observations)
			mustNoErr(t, err)
			q := new(dns.Msg)
			q.SetQuestion("app.example.test.", dns.TypeA)
			got := refreshed.answer(q, "", due)
			testkit.Require(t, len(got.Answer) > 0 && refreshed.record.AppliedAt == old.record.AppliedAt && refreshed.facts[0].Proof.CheckedAt == now, "fresh proof failed to cover previous deadline or renewed the checkpoint", got)
		})
	}
}

func TestRetainedScanDeadlineInterruptsWithoutInventingSuccess(t *testing.T) {
	s, old, now := runtimeFactsFixture(t)
	policy := old.payload.Policy.DNSReadiness
	policy.ProbeIntervalSeconds, policy.ProbeTimeoutSeconds, policy.FactFreshnessSeconds = 30, 1, 120
	bridge := &dnsReleaseBridge{candidate: old.record.Candidate, payload: old.payload}
	bridge.candidate.Release.ID = "new"
	bridge.candidate.Release.ReleasedAt = now
	observations := []dnsReadinessFact{{ProbeID: old.facts[0].ProbeID, Reason: "not_observed"}}
	old.facts[0].Proof.ValidUntil = now.Add(1200 * time.Millisecond)
	old.facts[0].ProbeHistory = []time.Time{now}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	probe := func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
		<-ctx.Done()
		return routeprobe.Proof{}, ctx.Err()
	}
	refreshed, err := s.refreshedDNSServingFacts(ctx, old, probe, "candidate_rejected", bridge, observations)
	mustNoErr(t, err)
	f := refreshed.facts[0]
	if ctx.Err() != nil || !f.Ready || !f.Proof.ValidUntil.Equal(old.facts[0].Proof.ValidUntil) || len(f.ProbeHistory) != 1 || !f.ProbeHistory[0].Equal(now) {
		t.Fatal("supplementary work consumed the caller deadline or changed retained evidence", ctx.Err(), f.Reason)
	}
	probe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
		return routeprobe.Proof{}, errors.New("explicit failure")
	}
	failed, err := s.refreshedDNSServingFacts(ctx, old, probe, "candidate_rejected", bridge, observations)
	mustNoErr(t, err)
	if failed.facts[0].Ready {
		t.Fatal("negative was hidden by the retained proof")
	}
}
