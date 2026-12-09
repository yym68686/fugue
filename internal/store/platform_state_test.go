package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
)

func configureTestPlatformArtifactSigning(s *Store) {
	s.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring(
		"platform-artifact-test-signing-key",
		"platform-artifact-test",
		"",
		"",
		nil,
	))
}

func TestPlatformArtifactStoreRejectsRouteIntentIdentityCapability(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if normalized := NormalizePlatformArtifactKind(model.PlatformArtifactKindEdgeRouteIntent); normalized != "" {
		t.Fatalf("route intent identity capability normalized as legacy platform artifact %q", normalized)
	}
	if _, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteIntent,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Content:      map[string]any{"routes": []any{}},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("route intent entered legacy platform artifact store: %v", err)
	}
}

func TestPlatformArtifactReleaseRollbackConsumerAndLKG(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	scope := model.PlatformArtifactScope{ScopeType: "global"}
	first, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRankingPolicy,
		Scope:        scope,
		Generation:   "rank_gen_1",
		Content:      map[string]any{"weights": map[string]any{"ttfb": 1}},
	})
	mustNoErr(t, err)
	content, err := s.GetPlatformArtifactContent(first.ContentHash)
	mustNoErr(t, err)
	testkit.Requiref(t, !(content.ContentHash != first.ContentHash || content.SizeBytes <= 0 || content.Content["weights"] == nil), "unexpected content-addressed artifact content: %+v", content)
	second, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRankingPolicy,
		Scope:        scope,
		Generation:   "rank_gen_2",
		Content:      map[string]any{"weights": map[string]any{"ttfb": 2}},
	})
	mustNoErr(t, err)
	passResults := []model.PlatformArtifactValidationResult{{Name: "schema", Pass: true, Severity: model.RobustnessSeverityInfo}}
	first, err = s.ValidatePlatformArtifact(first.ID, passResults)
	mustNoErr(t, err)
	second, err = s.ValidatePlatformArtifact(second.ID, passResults)
	mustNoErr(t, err)
	testkit.Requiref(t, !(first.Status != model.PlatformArtifactStatusValidated || second.Status != model.PlatformArtifactStatusValidated), "expected validated artifacts, got first=%s second=%s", first.Status, second.Status)
	seedVerifiedPlatformLKG(t, s, first)
	_, release, message, lkg, err := s.ReleasePlatformArtifact(second.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "release-rank-gen-2",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(release.Generation != second.Generation || message.Generation != second.Generation), "release/message generation mismatch: release=%+v message=%+v", release, message)
	testkit.Requiref(t, !(release.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
		release.PinnedRollbackGeneration != first.Generation), "expected serving-unverified release pinned to first generation, got %+v", release)
	testkit.Requiref(t, !(lkg == nil || lkg.Generation != first.Generation), "full release must retain the previous verified LKG until verification, got %+v", lkg)
	_, verifiedRelease, verifiedMessage, lkg, err := s.VerifyPlatformArtifactReleaseLKG(
		release.ID,
		completePlatformVerificationRequest(release.FencingToken, false),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(verifiedRelease.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		verifiedMessage.MessageType != model.PlatformReleaseMessageTypeVerifiedLKG ||
		lkg == nil ||
		lkg.Generation != second.Generation ||
		!lkg.ExpiresAt.After(time.Now())), "expected verified LKG for second generation, release=%+v message=%+v lkg=%+v", verifiedRelease, verifiedMessage, lkg)
	active, activeRelease, found, err := s.GetActivePlatformArtifact(model.PlatformArtifactKindEdgeRankingPolicy, "global", model.PlatformArtifactReleaseChannelFull)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || active.ID != second.ID || activeRelease.ID != release.ID), "expected second active artifact, found=%t artifact=%+v release=%+v", found, active, activeRelease)
	heartbeatIssuedAt := time.Now().UTC().Add(-time.Second).Truncate(time.Millisecond)
	consumer, err := s.UpsertPlatformConsumerHeartbeat(model.PlatformConsumerHeartbeatRequest{
		ConsumerID:                "edge-worker-1",
		Component:                 "edge-worker",
		ArtifactKind:              model.PlatformArtifactKindEdgeRankingPolicy,
		ScopeKey:                  "global",
		ReleaseSetID:              "release-set-1",
		ExpectedConsumerSetID:     "expected-set-1",
		FencingToken:              7,
		ProtocolVersion:           model.PlatformConsumerProtocolVersionV1,
		SchemaVersion:             model.PlatformConsumerSchemaVersionV1,
		CompatibilityCapabilities: []string{"route-bundle-v1"},
		Sequence:                  11,
		IssuedAt:                  &heartbeatIssuedAt,
		Nonce:                     "nonce-value-0001",
		GenerationSequence:        second.GenerationSequence,
		EvidenceHash:              "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		DesiredGeneration:         second.Generation,
		ActualGeneration:          first.Generation,
		LKGGeneration:             second.Generation,
		ApplyStatus:               "drifted",
		ProbeStatus:               "unknown",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(consumer.DesiredGeneration != second.Generation || consumer.ActualGeneration != first.Generation), "unexpected consumer generation state: %+v", consumer)
	testkit.Requiref(t, !(consumer.ReleaseSetID != "release-set-1" ||
		consumer.ExpectedConsumerSetID != "expected-set-1" ||
		consumer.FencingToken != 7 ||
		consumer.ProtocolVersion != model.PlatformConsumerProtocolVersionV1 ||
		consumer.Sequence != 11 ||
		consumer.IssuedAt == nil || !consumer.IssuedAt.Equal(heartbeatIssuedAt) ||
		consumer.GenerationSequence != second.GenerationSequence ||
		consumer.EvidenceHash == "" ||
		consumer.IdentityVerified), "unexpected shadow heartbeat envelope state: %+v", consumer)
	consumers, err := s.ListPlatformConsumers(model.PlatformArtifactKindEdgeRankingPolicy, "global")
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(consumers) != 1 || consumers[0].ConsumerID != "edge-worker-1"), "expected one consumer, got %+v", consumers)
	target, rollbackRelease, rollbackMessage, rollbackLKG, err := s.RollbackPlatformArtifact(second.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		ToGeneration:   first.Generation,
		Reason:         "test rollback",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(target.ID != first.ID || rollbackRelease.Generation != first.Generation || rollbackRelease.RollbackTargetGeneration != second.Generation || rollbackMessage.MessageType != model.PlatformReleaseMessageTypeRollback), "unexpected rollback state: target=%+v release=%+v message=%+v", target, rollbackRelease, rollbackMessage)
	testkit.Requiref(t, !(rollbackLKG == nil || rollbackLKG.Generation != second.Generation), "rollback release must retain the second verified LKG until rollback verification, got %+v", rollbackLKG)
	_, rollbackRelease, rollbackMessage, rollbackLKG, err = s.VerifyPlatformArtifactReleaseLKG(
		rollbackRelease.ID,
		completePlatformVerificationRequest(rollbackRelease.FencingToken, false),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(rollbackRelease.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		rollbackMessage.MessageType != model.PlatformReleaseMessageTypeVerifiedLKG ||
		rollbackLKG == nil ||
		rollbackLKG.Generation != first.Generation), "expected verified rollback LKG for first generation, release=%+v message=%+v lkg=%+v", rollbackRelease, rollbackMessage, rollbackLKG)
	currentAfterRollback, err := s.GetPlatformLKG(model.PlatformArtifactKindEdgeRankingPolicy, "global")
	mustNoErr(t, err)
	testkit.Requiref(t, !(currentAfterRollback == nil || currentAfterRollback.ID != rollbackLKG.ID || currentAfterRollback.Generation != first.Generation), "verified rollback must become the current LKG: current=%+v rollback=%+v", currentAfterRollback, rollbackLKG)
	historyAfterRollback, err := s.ListPlatformLKGHistory(model.PlatformArtifactKindEdgeRankingPolicy, "global", 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(historyAfterRollback) != 3 ||
		historyAfterRollback[0].ID != rollbackLKG.ID ||
		historyAfterRollback[1].Generation != second.Generation ||
		historyAfterRollback[2].Generation != first.Generation), "rollback must append an immutable verification event without deleting prior history: %+v", historyAfterRollback)
}

func TestPlatformLKGHistoryRetainsCurrentAndPreviousGenerations(t *testing.T) {
	t.Parallel()

	statePath := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, statePath)
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())

	generations := []string{"history_gen_1", "history_gen_2", "history_gen_3"}
	artifacts := make([]model.PlatformArtifact, 0, len(generations))
	for index, generation := range generations {
		artifacts = append(artifacts, createValidatedPlatformArtifact(
			t,
			s,
			model.PlatformArtifactKindEdgeRouteBundle,
			generation,
			map[string]any{"revision": index + 1},
		))
	}
	seedVerifiedPlatformLKG(t, s, artifacts[0])
	for index := 1; index < len(artifacts); index++ {
		_, release, _, _, err := s.ReleasePlatformArtifact(artifacts[index].ID, model.PlatformArtifactReleaseRequest{
			ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
			IdempotencyKey: "retain-" + artifacts[index].Generation,
		}, testPlatformPrincipal())
		mustNoErr(t, err)
		if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(
			release.ID,
			completePlatformVerificationRequest(release.FencingToken, false),
			testPlatformPrincipal(),
		); err != nil {
			t.Fatalf("verify %s: %v", artifacts[index].Generation, err)
		}
	}

	assertHistory := func(store *Store) {
		t.Helper()
		history, err := store.ListPlatformLKGHistory(model.PlatformArtifactKindEdgeRouteBundle, "global", 10)
		mustNoErr(t, err)
		if len(history) != len(generations) {
			t.Fatalf("expected %d retained generations, got %+v", len(generations), history)
		}
		for index, snapshot := range history {
			want := generations[len(generations)-1-index]
			testkit.Requiref(t, snapshot.Generation == want, "history[%d] generation=%s, want %s", index, snapshot.Generation, want)
		}
		current, err := store.GetPlatformLKG(model.PlatformArtifactKindEdgeRouteBundle, "global")
		mustNoErr(t, err)
		testkit.Requiref(t, !(current == nil || current.ID != history[0].ID || current.Generation != generations[len(generations)-1]), "current LKG must remain the newest retained generation: current=%+v history=%+v", current, history)
	}
	assertHistory(s)

	reloaded := newStoreTestDatabase(t, statePath)
	configureTestPlatformArtifactSigning(reloaded)
	mustNoErr(t, reloaded.Init())
	assertHistory(reloaded)
}

func TestPlatformLKGHistorySnapshotEquivalentRequiresSignedIdentity(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC().Truncate(time.Microsecond)
	existing := model.PlatformLKGSnapshot{
		ID:                 "lkg-history-1",
		ArtifactID:         "artifact-1",
		ArtifactKind:       model.PlatformArtifactKindEdgeRouteBundle,
		Scope:              model.PlatformArtifactScope{ScopeType: "global"},
		ScopeKey:           "global",
		SchemaVersion:      "v1",
		Generation:         "generation-1",
		GenerationSequence: 1,
		ContentHash:        "content-hash-1",
		ArtifactProvenance: model.PlatformArtifactProvenance{
			Issuer: "artifact-issuer", KeyID: "artifact-key", Algorithm: "hmac-sha256", Signature: "artifact-signature", SignedAt: now,
		},
		VerifiedByReleaseID:      "release-1",
		VerificationEvidenceHash: "evidence-hash-1",
		SnapshotProvenance: model.PlatformArtifactProvenance{
			Issuer: "snapshot-issuer", KeyID: "snapshot-key", Algorithm: "hmac-sha256", Signature: "snapshot-signature", SignedAt: now,
		},
		ExpiresAt: now.Add(time.Hour),
		CreatedAt: now,
		UpdatedAt: now,
	}
	testkit.Require(t, platformLKGHistorySnapshotEquivalent(existing, existing), "identical signed snapshots must be idempotent")

	mismatchedContent := existing
	mismatchedContent.ContentHash = "content-hash-2"
	testkit.Require(t, !platformLKGHistorySnapshotEquivalent(existing, mismatchedContent), "same generation with different content must fail closed")
	mismatchedSignature := existing
	mismatchedSignature.SnapshotProvenance.Signature = "snapshot-signature-2"
	testkit.Require(t, !platformLKGHistorySnapshotEquivalent(existing, mismatchedSignature), "same generation with different snapshot signature must fail closed")
}

func TestPlatformServingUnverifiedCrashRecovery(t *testing.T) {
	t.Parallel()

	statePath := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, statePath)
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	stable := createValidatedPlatformArtifact(
		t,
		s,
		model.PlatformArtifactKindNodeDesiredState,
		"crash_stable",
		map[string]any{"revision": 1},
	)
	candidate := createValidatedPlatformArtifact(
		t,
		s,
		model.PlatformArtifactKindNodeDesiredState,
		"crash_candidate",
		map[string]any{"revision": 2},
	)
	stableLKG := seedVerifiedPlatformLKG(t, s, stable)
	_, candidateRelease, _, retainedLKG, err := s.ReleasePlatformArtifact(candidate.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "crash-before-verification",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(retainedLKG == nil || retainedLKG.ID != stableLKG.ID), "candidate release did not retain stable LKG: %+v", retainedLKG)

	restarted := newStoreTestDatabase(t, statePath)
	configureTestPlatformArtifactSigning(restarted)
	mustNoErr(t, restarted.Init())
	activeArtifact, activeRelease, found, err := restarted.GetActivePlatformArtifact(
		model.PlatformArtifactKindNodeDesiredState,
		"global",
		model.PlatformArtifactReleaseChannelFull,
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || activeArtifact.ID != candidate.ID || activeRelease.ID != candidateRelease.ID ||
		activeRelease.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
		activeRelease.PinnedRollbackGeneration != stable.Generation), "serving-unverified state did not survive restart: artifact=%+v release=%+v", activeArtifact, activeRelease)
	currentLKG, err := restarted.GetPlatformLKG(model.PlatformArtifactKindNodeDesiredState, "global")
	mustNoErr(t, err)
	testkit.Requiref(t, !(currentLKG == nil || currentLKG.ID != stableLKG.ID), "restart lost the stable LKG: %+v", currentLKG)

	_, rollbackRelease, _, rollbackLKG, err := restarted.RollbackPlatformArtifact(candidate.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		ToGeneration:   stable.Generation,
		Reason:         "recover after coordinator crash",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(rollbackLKG == nil || rollbackLKG.ID != stableLKG.ID), "rollback replaced stable LKG before verification: %+v", rollbackLKG)

	restartedAgain := newStoreTestDatabase(t, statePath)
	configureTestPlatformArtifactSigning(restartedAgain)
	mustNoErr(t, restartedAgain.Init())
	_, recoveredRelease, found, err := restartedAgain.GetActivePlatformArtifact(
		model.PlatformArtifactKindNodeDesiredState,
		"global",
		model.PlatformArtifactReleaseChannelFull,
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || recoveredRelease.ID != rollbackRelease.ID ||
		recoveredRelease.VerificationState != model.PlatformArtifactVerificationStateServingUnverified), "rollback state did not survive second restart: %+v", recoveredRelease)
	_, _, _, verifiedRollbackLKG, err := restartedAgain.VerifyPlatformArtifactReleaseLKG(
		recoveredRelease.ID,
		completePlatformVerificationRequest(recoveredRelease.FencingToken, false),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(verifiedRollbackLKG == nil || verifiedRollbackLKG.Generation != stable.Generation), "rollback verification did not restore stable generation: %+v", verifiedRollbackLKG)
	history, err := restartedAgain.ListPlatformLKGHistory(model.PlatformArtifactKindNodeDesiredState, "global", 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(history) != 2 || history[0].ID != verifiedRollbackLKG.ID || history[1].ID != stableLKG.ID), "crash recovery history lost an immutable verification event: %+v", history)
}

func TestPlatformGrayReleaseAbortDoesNotOverwriteFullLKG(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	scope := model.PlatformArtifactScope{ScopeType: "global"}
	stable, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        scope,
		Generation:   "route_gen_stable",
		Content:      map[string]any{"routes": []any{map[string]any{"hostname": "api.fugue.pro"}}},
	})
	mustNoErr(t, err)
	canary, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        scope,
		Generation:   "route_gen_canary",
		Content:      map[string]any{"routes": []any{map[string]any{"hostname": "api.fugue.pro"}}},
	})
	mustNoErr(t, err)
	passResults := []model.PlatformArtifactValidationResult{{Name: "schema", Pass: true, Severity: model.RobustnessSeverityInfo}}
	stable, err = s.ValidatePlatformArtifact(stable.ID, passResults)
	mustNoErr(t, err)
	canary, err = s.ValidatePlatformArtifact(canary.ID, passResults)
	mustNoErr(t, err)
	seedVerifiedPlatformLKG(t, s, stable)
	if _, release, _, lkg, err := s.ReleasePlatformArtifact(stable.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: model.PlatformArtifactReleaseChannelFull}, testPlatformPrincipal()); err != nil {
		t.Fatalf("release stable full artifact: %v", err)
	} else if lkg == nil || lkg.Generation != stable.Generation {
		t.Fatalf("expected seeded stable LKG during full release, got %+v", lkg)
	} else if _, _, _, verifiedLKG, err := s.VerifyPlatformArtifactReleaseLKG(release.ID, completePlatformVerificationRequest(release.FencingToken, false), testPlatformPrincipal()); err != nil {
		t.Fatalf("verify stable full artifact: %v", err)
	} else if verifiedLKG == nil || verifiedLKG.Generation != stable.Generation {
		t.Fatalf("expected verified stable full LKG, got %+v", verifiedLKG)
	}
	if _, _, _, lkg, err := s.ReleasePlatformArtifact(canary.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: model.PlatformArtifactReleaseChannelGray, CanaryRuleRef: "edge=bwg"}, testPlatformPrincipal()); err != nil {
		t.Fatalf("release canary gray artifact: %v", err)
	} else if lkg == nil || lkg.Generation != stable.Generation {
		t.Fatalf("gray release must retain the stable full LKG, got %+v", lkg)
	}
	if _, rollbackRelease, _, lkg, err := s.RollbackPlatformArtifact(canary.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelGray,
		ToGeneration:   stable.Generation,
		Reason:         "abort gray release",
	}, testPlatformPrincipal()); err != nil {
		t.Fatalf("rollback gray artifact: %v", err)
	} else if lkg == nil || lkg.Generation != stable.Generation {
		t.Fatalf("gray rollback must retain the stable full LKG, got %+v", lkg)
	} else if rollbackRelease.CanaryRuleRef != "edge=bwg" {
		t.Fatalf("gray rollback must inherit the active canary scope, got %+v", rollbackRelease)
	}
	activeFull, _, found, err := s.GetActivePlatformArtifact(model.PlatformArtifactKindEdgeRouteBundle, "global", model.PlatformArtifactReleaseChannelFull)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || activeFull.Generation != stable.Generation), "expected full channel to remain on stable generation, found=%t active=%+v", found, activeFull)
	fullLKG, err := s.GetPlatformLKG(model.PlatformArtifactKindEdgeRouteBundle, "global")
	mustNoErr(t, err)
	testkit.Requiref(t, !(fullLKG == nil || fullLKG.Generation != stable.Generation), "expected full LKG to remain stable after gray abort, got %+v", fullLKG)
}

func TestPlatformBadFullReleaseDoesNotOverwriteVerifiedLKG(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	stable := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindEdgeRouteBundle, "stable", testPlatformRouteBundle("stable"))
	candidate := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindEdgeRouteBundle, "candidate", testPlatformRouteBundle("candidate"))
	seedVerifiedPlatformLKG(t, s, stable)

	_, release, _, lkg, err := s.ReleasePlatformArtifact(candidate.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(lkg == nil || lkg.Generation != stable.Generation), "candidate release overwrote stable LKG before verification: %+v", lkg)
	incomplete := completePlatformVerificationRequest(release.FencingToken, false)
	incomplete.Evidence.PlatformEvidence = false
	if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(release.ID, incomplete, testPlatformPrincipal()); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected incomplete evidence conflict, got %v", err)
	}
	lkg, err = s.GetPlatformLKG(candidate.ArtifactKind, candidate.ScopeKey)
	mustNoErr(t, err)
	testkit.Requiref(t, !(lkg == nil || lkg.Generation != stable.Generation), "bad candidate must not overwrite verified LKG, got %+v", lkg)
}

func TestPlatformReleaseFencingAndIdempotency(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	stable := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindDNSAnswerBundle, "stable", map[string]any{"records": []any{"stable"}})
	first := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindDNSAnswerBundle, "first", map[string]any{"records": []any{"first"}})
	second := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindDNSAnswerBundle, "second", map[string]any{"records": []any{"second"}})
	seedVerifiedPlatformLKG(t, s, stable)

	req := model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "dns-first-release",
	}
	_, firstRelease, _, _, err := s.ReleasePlatformArtifact(first.ID, req, testPlatformPrincipal())
	mustNoErr(t, err)
	_, idempotentRelease, _, _, err := s.ReleasePlatformArtifact(first.ID, req, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(idempotentRelease.ID != firstRelease.ID || idempotentRelease.FencingToken != firstRelease.FencingToken), "idempotent release created a second ledger entry: first=%+v repeated=%+v", firstRelease, idempotentRelease)
	_, secondRelease, _, _, err := s.ReleasePlatformArtifact(second.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "dns-second-release",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, secondRelease.FencingToken > firstRelease.FencingToken, "fencing token must increase monotonically: first=%d second=%d", firstRelease.FencingToken, secondRelease.FencingToken)
	if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(firstRelease.ID, completePlatformVerificationRequest(firstRelease.FencingToken, false), testPlatformPrincipal()); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale release verification must fail, got %v", err)
	}
	if _, _, _, lkg, err := s.VerifyPlatformArtifactReleaseLKG(secondRelease.ID, completePlatformVerificationRequest(secondRelease.FencingToken, false), testPlatformPrincipal()); err != nil {
		t.Fatalf("verify current release: %v", err)
	} else if lkg == nil || lkg.Generation != second.Generation {
		t.Fatalf("expected current fenced release to become LKG, got %+v", lkg)
	}
}

func TestPlatformInitialLKGRequiresExplicitShadowSeed(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	artifact := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindGatePolicyRegistry, "initial", map[string]any{"version": "v1", "policies": []any{}})
	if _, _, _, _, err := s.ReleasePlatformArtifact(artifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: model.PlatformArtifactReleaseChannelFull}, testPlatformPrincipal()); !errors.Is(err, ErrConflict) {
		t.Fatalf("initial full release without verified rollback must fail, got %v", err)
	}
	_, shadowRelease, _, _, err := s.ReleasePlatformArtifact(artifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: model.PlatformArtifactReleaseChannelShadow}, testPlatformPrincipal())
	mustNoErr(t, err)
	if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(shadowRelease.ID, completePlatformVerificationRequest(shadowRelease.FencingToken, false), testPlatformPrincipal()); !errors.Is(err, ErrConflict) {
		t.Fatalf("initial shadow verification without explicit approval must fail, got %v", err)
	}
	if _, _, _, lkg, err := s.VerifyPlatformArtifactReleaseLKG(shadowRelease.ID, completePlatformVerificationRequest(shadowRelease.FencingToken, true), testPlatformPrincipal()); err != nil {
		t.Fatalf("verify explicit initial shadow seed: %v", err)
	} else if lkg == nil || lkg.Generation != artifact.Generation {
		t.Fatalf("expected explicit initial shadow LKG, got %+v", lkg)
	}
}

func TestPlatformArtifactContentHashSurvivesJSONRoundTrip(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	artifact := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindGatePolicyRegistry, "canonical", map[string]any{
		"version":    "v1",
		"updated_at": time.Date(2026, 7, 10, 7, 0, 0, 0, time.UTC),
		"policies": []any{map[string]any{
			"id":    "test.gate",
			"mode":  "shadow",
			"scope": "cluster",
		}},
	})
	reloaded, err := s.GetPlatformArtifact(artifact.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, reloaded.ContentHash == artifact.ContentHash, "content hash changed across persistence: created=%s reloaded=%s", artifact.ContentHash, reloaded.ContentHash)
	testkit.Requiref(t, !(reloaded.SchemaVersion != model.PlatformArtifactSchemaVersionV1 ||
		reloaded.GenerationSequence != 1 ||
		reloaded.Provenance.Signature == ""), "artifact provenance did not survive persistence: %+v", reloaded)
	if _, _, _, _, err := s.ReleasePlatformArtifact(reloaded.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
	}, testPlatformPrincipal()); err != nil {
		t.Fatalf("canonical artifact should pass release integrity check: %v", err)
	}
}

func TestPlatformArtifactGenerationSequenceIsMonotonicAndRollbackOnlyExemption(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	first := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindTrafficSafetyPolicy, "sequence-first", map[string]any{"min_healthy_edges": 1})
	second := createValidatedPlatformArtifact(t, s, model.PlatformArtifactKindTrafficSafetyPolicy, "sequence-second", map[string]any{"min_healthy_edges": 2})
	testkit.Requiref(t, !(first.GenerationSequence != 1 || second.GenerationSequence != 2), "expected monotonic artifact sequences 1 and 2, got first=%d second=%d", first.GenerationSequence, second.GenerationSequence)
	request := model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		IdempotencyKey: "sequence-second-release",
	}
	_, secondRelease, _, _, err := s.ReleasePlatformArtifact(second.ID, request, testPlatformPrincipal())
	mustNoErr(t, err)
	_, repeatedRelease, _, _, err := s.ReleasePlatformArtifact(second.ID, request, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, repeatedRelease.ID == secondRelease.ID, "idempotent retry created a different release: first=%+v repeated=%+v", secondRelease, repeatedRelease)
	if _, _, _, _, err := s.ReleasePlatformArtifact(first.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
	}, testPlatformPrincipal()); !errors.Is(err, ErrConflict) {
		t.Fatalf("ordinary release of an older sequence must fail, got %v", err)
	}
	if _, rollbackRelease, _, _, err := s.RollbackPlatformArtifact(second.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		ToGeneration:   first.Generation,
		Reason:         "test explicit rollback sequence exemption",
	}, testPlatformPrincipal()); err != nil {
		t.Fatalf("explicit rollback of an older signed generation must pass: %v", err)
	} else if rollbackRelease.Generation != first.Generation {
		t.Fatalf("rollback did not target the requested older generation: %+v", rollbackRelease)
	}
}

func TestPlatformArtifactCreationFailsClosedWithoutSigningKey(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	if _, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindReleaseGuardPolicy,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "unsigned",
		Content:      map[string]any{"version": "v1"},
	}); !errors.Is(err, platformsafety.ErrPlatformSigningKeyUnavailable) {
		t.Fatalf("artifact creation without a signing key must fail closed, got %v", err)
	}
}

func testPlatformPrincipal() model.Principal {
	return model.Principal{ActorType: model.ActorTypeSystem, ActorID: "test"}
}

func completePlatformVerificationRequest(fencingToken int64, allowInitial bool) model.PlatformArtifactVerifyLKGRequest {
	return model.PlatformArtifactVerifyLKGRequest{
		FencingToken:    fencingToken,
		Reason:          "test verification completed",
		AllowInitialLKG: allowInitial,
		Evidence: model.PlatformArtifactVerificationEvidence{
			ConsumerConvergence:        true,
			LocalProbe:                 true,
			PlatformEvidence:           true,
			WatchWindow:                true,
			BaselineMonotonic:          true,
			DatabaseRollbackCompatible: true,
			EvidenceRefs:               []string{"test:evidence"},
		},
	}
}

func testPlatformRouteBundle(origin string) map[string]any {
	return map[string]any{"routes": []platformconfig.CompiledRoute{{RouteIntent: platformconfig.RouteIntent{
		TenantID: "test-tenant", AppID: "test-app", Hostname: "route.example.test",
		Enabled: true, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://" + origin + ".example.test",
	}}}}
}

func createValidatedPlatformArtifact(t *testing.T, s *Store, kind, generation string, content map[string]any) model.PlatformArtifact {
	t.Helper()
	artifact, err := s.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: kind,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   generation,
		Content:      content,
	})
	mustNoErr(t, err)
	artifact, err = s.ValidatePlatformArtifact(artifact.ID, []model.PlatformArtifactValidationResult{{
		Name:     "schema",
		Pass:     true,
		Severity: model.RobustnessSeverityInfo,
	}})
	mustNoErr(t, err)
	return artifact
}

func seedVerifiedPlatformLKG(t *testing.T, s *Store, artifact model.PlatformArtifact) *model.PlatformLKGSnapshot {
	t.Helper()
	_, release, _, existing, err := s.ReleasePlatformArtifact(artifact.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		IdempotencyKey: "seed-" + artifact.Generation,
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, existing == nil, "expected no LKG before initial seed, got %+v", existing)
	_, _, _, lkg, err := s.VerifyPlatformArtifactReleaseLKG(
		release.ID,
		completePlatformVerificationRequest(release.FencingToken, true),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	return lkg
}
