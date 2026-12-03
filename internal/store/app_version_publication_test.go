package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func TestAppVersionPublicationRejectsChangedPredecessorAndExpiredProof(t *testing.T) {
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	digest := "sha256:" + strings.Repeat("a", 64)
	parent := model.PlatformArtifact{ID: "app-successor", ArtifactKind: model.PlatformArtifactKindReleaseSet, ScopeKey: platformconfig.GlobalScopeKey}
	base := model.PlatformPublicationPrecondition{ArtifactID: "old-set", ContentHash: digest, ReleaseID: "old-full", FencingToken: 42}
	binding := platformconfig.AppVersionPublication{TenantID: "tenant", AppID: "app", Revision: 2, BusinessDigest: digest, Predecessor: base, LKGID: "positive-old", LKGEvidence: digest, ValidUntil: now.Add(12 * time.Minute)}
	key := platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, "full")
	prior := model.PlatformArtifactRelease{ID: base.ReleaseID, ArtifactID: base.ArtifactID, ReleaseChannel: "full", ScopeKey: parent.ScopeKey, LaneKey: key, Status: "active", FencingToken: 42, VerificationState: model.PlatformArtifactVerificationStateVerified, VerifiedLKGGeneration: "old-generation"}
	lkg := model.PlatformLKGSnapshot{ID: binding.LKGID, ArtifactID: base.ArtifactID, ArtifactKind: parent.ArtifactKind, ScopeKey: parent.ScopeKey, ContentHash: base.ContentHash, VerifiedByReleaseID: prior.ID, Generation: prior.VerifiedLKGGeneration, VerificationEvidenceHash: digest, ExpiresAt: now.Add(20 * time.Minute)}
	state := storeProjection{PlatformArtifactReleases: []model.PlatformArtifactRelease{prior}, PlatformLKGSnapshots: []model.PlatformLKGSnapshot{lkg}, PlatformReleaseLanes: []model.PlatformReleaseLane{{LaneKey: key, ActiveReleaseID: prior.ID, FencingToken: prior.FencingToken}}}
	policy := platformproducer.Policy{TargetScope: parent.ScopeKey, Mode: "serving", IntervalSeconds: 60, InputSource: "business-static-intent", Serving: &platformproducer.ServingPolicy{GrayMinSeconds: 120, FullMinSeconds: 120}}
	guard := &platformProducerReleaseGuard{Phase: "gray"}
	check := func(v platformconfig.AppVersionPublication) error {
		return validateAppVersionPublicationBaseline(&state, parent, guard, policy, v, now)
	}
	if err := check(binding); err != nil {
		t.Fatalf("exact baseline: %v", err)
	}
	for name, mutate := range map[string]func(*platformconfig.AppVersionPublication){
		"different LKG":         func(v *platformconfig.AppVersionPublication) { v.LKGID = "replacement" },
		"different fence":       func(v *platformconfig.AppVersionPublication) { v.Predecessor.FencingToken-- },
		"not enough watch time": func(v *platformconfig.AppVersionPublication) { v.ValidUntil = now.Add(6 * time.Minute) },
		"extends LKG":           func(v *platformconfig.AppVersionPublication) { v.ValidUntil = now.Add(21 * time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := binding
			mutate(&invalid)
			if err := check(invalid); !errors.Is(err, ErrConflict) {
				t.Fatalf("accepted altered publication: %v", err)
			}
		})
	}
	state.PlatformReleaseLanes[0].ActiveReleaseID = "other-full"
	if err := check(binding); !errors.Is(err, ErrConflict) {
		t.Fatalf("accepted superseded full: %v", err)
	}
}

func TestAppTrafficPublicationInputDigestIncludesRuntimeAndTarget(t *testing.T) {
	app := model.App{ID: "app", TenantID: "tenant", Spec: model.AppSpec{RuntimeID: "runtime", Image: "image-at-a"}}
	rt := model.Runtime{ID: "runtime", Status: model.RuntimeStatusActive}
	policy := model.AppTrafficPolicy{StableReleaseID: "stable", CandidateReleaseID: "candidate", StableWeight: 80, CandidateWeight: 20}
	a := model.AppRelease{ID: "stable", ServiceName: "stable-service"}
	b := model.AppRelease{ID: "candidate", ServiceName: "candidate-service"}
	digest := func(rt model.Runtime, releases ...model.AppRelease) string {
		d, err := AppTrafficPublicationInputDigest(app, rt, policy, releases)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	want := digest(rt, a, b)
	if got := digest(rt, b, a); got != want {
		t.Fatal("query order changed the input identity")
	}
	changed := rt
	changed.Endpoint = "a-different-endpoint"
	if got := digest(changed, a, b); got == want {
		t.Fatal("runtime reassignment did not invalidate the input identity")
	}
	b.ServiceName = "changed-candidate-target"
	if got := digest(rt, a, b); got == want {
		t.Fatal("release rebind did not invalidate the input identity")
	}
}
