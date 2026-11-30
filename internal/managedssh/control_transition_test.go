package managedssh

import (
	"testing"
	"time"
)

func TestControlTransitionRequiresFreshExactServingEvidence(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	config, _, _ := testConfiguration(t)
	config.ValidUntil = now.Add(5 * time.Minute)
	artifact := Artifact{Digest: "candidate-digest", Configuration: config}
	evidence := CandidateEvidence{
		ArtifactDigest: artifact.Digest, IdentityID: config.Identity.ID, Fingerprint: config.Identity.Fingerprint,
		ServerPodUID: "serving-pod", TargetPodUID: config.Target.PodUID, TargetContainerID: config.Target.ContainerID,
		KeyExchangeVerified: true, RuntimeVerified: true, ObservedAt: now, ExpiresAt: now.Add(time.Minute),
	}
	candidate := ServingSlot{ID: "candidate", Artifact: artifact, Evidence: &evidence, CreatedAt: now}
	previous := ControlState{TenantID: "tenant", AppID: "app", IdentityID: config.Identity.ID, Revision: 4, RouteGeneration: 2, Candidate: &candidate}
	next := previous
	next.Candidate, next.Active = nil, &candidate
	next.Revision++
	next.RouteGeneration++
	if !AllowsControlTransition(4, previous, true, next, now) {
		t.Fatal("fresh, exact serving evidence must allow activation")
	}
	if AllowsControlTransition(3, previous, true, next, now) {
		t.Fatal("stale revision allowed activation")
	}
	if AllowsControlTransition(4, previous, true, next, evidence.ExpiresAt) {
		t.Fatal("expired evidence allowed activation")
	}
	next.RouteGeneration++
	if AllowsControlTransition(4, previous, true, next, now) {
		t.Fatal("nonconsecutive route generation allowed activation")
	}
}
