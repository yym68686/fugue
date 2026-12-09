package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func testDNSPositiveRecoveryAfterSourceRevocation(t *testing.T, s *Store, parent model.PlatformArtifact) {
	t.Helper()
	now := time.Now().UTC()
	lkg, err := s.GetPlatformLKG(parent.ArtifactKind, parent.ScopeKey)
	testkit.Require(t, !(err != nil || lkg == nil || lkg.ArtifactID != parent.ID), "positive recovery baseline missing", err)
	guard := &platformProducerReleaseGuard{Phase: "rollback", BaselineArtifactID: parent.ID}
	var state *storeProjection

	if _, err := s.db.Exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE scope_key=$1`, platformconfig.GlobalScopeKey); err != nil {
		t.Fatal(err)
	}
	tx, err := s.db.BeginTx(context.Background(), nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	if _, err := s.pgFullReleaseSetSnapshot(context.Background(), tx, parent); !errors.Is(err, ErrConflict) {
		t.Fatal("ordinary DNS snapshot accepted revoked source", err)
	}
	state, err = s.pgRollbackReleaseSetSnapshot(context.Background(), tx, parent, "full", now, lkg, guard)
	mustNoErr(t, err)
	if _, err := s.pgRollbackReleaseSetSnapshot(context.Background(), tx, parent, "full", now, lkg, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("unguarded rollback bypassed current source", err)
	}

	check := func(checkpoint *model.PlatformLKGSnapshot, authority *platformProducerReleaseGuard) error {
		return validateVerifiedTrafficRecoveryAdmissionObserved(t.Context(), state, parent, "full", "", celldns.Keys(), now, checkpoint, authority)
	}
	mustNoErr(t, check(lkg, guard))
	for _, scenario := range []string{"no authority", "wrong baseline", "expired", "tampered signature", "wrong phase"} {
		bad, authority := *lkg, *guard
		var candidate = &authority
		switch scenario {
		case "no authority":
			candidate = nil
		case "wrong baseline":
			authority.BaselineArtifactID = "foreign-baseline"
		case "expired":
			bad.ExpiresAt = now.Add(-time.Second)
		case "tampered signature":
			bad.ContentHash = "sha256:tampered"
		case "wrong phase":
			authority.Phase = "verify"
		}
		if err := check(&bad, candidate); !errors.Is(err, ErrConflict) {
			t.Fatal("unverified recovery bypassed source admission", scenario, err)
		}
	}
	// Recovery still authenticates immutable members and signed membership.
	ids := parent.Content["artifact_ids"].([]any)
	index := platformArtifactIndex(state.PlatformArtifacts, ids[0].(string))
	state.PlatformArtifacts[index].ContentHash = "sha256:tampered"
	if err := check(lkg, guard); !errors.Is(err, ErrConflict) {
		t.Fatal("recovery accepted corrupt member", err)
	}
	current, err := s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, parent.ScopeKey)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(current, lkg)), "recovery admission altered positive LKG", err)
	testkit.Require(t, parent.Content["publication_role"] == platformconfig.PublicationRoleCellDNS, "fixture did not exercise DNS-only recovery")
}
