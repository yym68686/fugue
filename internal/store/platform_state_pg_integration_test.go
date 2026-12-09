package store

import (
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func platformStatePostgresFixture(t *testing.T) *Store {
	t.Helper()
	db, address, _ := hotInventoryTestDatabase(t)
	// Init verifies the independent schema-owned receipt; install the real
	// migration in this disposable schema, never fake its marker or skip it.
	mustNoErr(t, schemamigrate.MigrateEdgeInstanceFencing(t.Context(), address))
	s := &Store{db: db, databaseURL: address}
	configureTestPlatformArtifactSigning(s)
	mustNoErr(t, s.Init())
	return s
}

func TestPlatformReleaseStateMachinePostgres(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("FUGUE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL to run platform release Postgres integration test")
	}
	testkit.Requiref(t, !(!strings.Contains(databaseURL, "fugue-pgtest") && !strings.Contains(databaseURL, "fugue_test")), "refusing to run platform release integration test against non-test database URL %q", databaseURL)

	s := platformStatePostgresFixture(t)

	scopeKey := "pg-release-" + model.NewID("scope")
	scope := model.PlatformArtifactScope{ScopeType: "test", Key: scopeKey}
	createValidated := func(generation string) model.PlatformArtifact {
		t.Helper()
		artifact, err := s.CreatePlatformArtifact(model.PlatformArtifact{
			ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle,
			Scope:        scope,
			Generation:   generation,
			Content: map[string]any{
				"records": []any{map[string]any{"name": generation + ".example.test"}},
			},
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

	stable := createValidated("stable-" + model.NewID("gen"))
	first := createValidated("first-" + model.NewID("gen"))
	second := createValidated("second-" + model.NewID("gen"))
	seedVerifiedPlatformLKG(t, s, stable)

	type releaseResult struct {
		artifact model.PlatformArtifact
		release  model.PlatformArtifactRelease
		err      error
	}
	start := make(chan struct{})
	results := make(chan releaseResult, 2)
	var wg sync.WaitGroup
	for _, artifact := range []model.PlatformArtifact{first, second} {
		artifact := artifact
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			releasedArtifact, release, _, _, err := s.ReleasePlatformArtifact(artifact.ID, model.PlatformArtifactReleaseRequest{
				ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
				IdempotencyKey: "concurrent-" + artifact.Generation,
			}, testPlatformPrincipal())
			results <- releaseResult{artifact: releasedArtifact, release: release, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	releases := []releaseResult{}
	conflicts := 0
	for result := range results {
		if result.err != nil {
			if errors.Is(result.err, ErrConflict) {
				conflicts++
				continue
			}
			t.Fatalf("concurrent release failed with unexpected error: %v", result.err)
		}
		releases = append(releases, result)
	}
	if len(releases) < 1 || len(releases) > 2 || len(releases)+conflicts != 2 {
		t.Fatalf("expected monotonic serialization to accept one or two releases, releases=%d conflicts=%d", len(releases), conflicts)
	}
	testkit.Requiref(t, !(len(releases) == 2 && releases[0].release.FencingToken == releases[1].release.FencingToken), "concurrent releases reused fencing token: %+v", releases)

	activeArtifact, activeRelease, found, err := s.GetActivePlatformArtifact(
		model.PlatformArtifactKindDNSAnswerBundle,
		scopeKey,
		model.PlatformArtifactReleaseChannelFull,
	)
	mustNoErr(t, err)
	testkit.Require(t, found, "expected one active release")
	testkit.Requiref(t, activeArtifact.ID == second.ID, "monotonic release lane must end on the highest sequence, active=%+v second=%+v", activeArtifact, second)
	var activeCount int
	if err := s.db.QueryRow(`
SELECT COUNT(*)
FROM fugue_platform_artifact_releases
WHERE artifact_kind = $1 AND scope_key = $2 AND release_channel = $3 AND status = $4`,
		model.PlatformArtifactKindDNSAnswerBundle,
		scopeKey,
		model.PlatformArtifactReleaseChannelFull,
		model.PlatformArtifactReleaseStatusActive,
	).Scan(&activeCount); err != nil {
		t.Fatalf("count active releases: %v", err)
	}
	testkit.Requiref(t, activeCount == 1, "unique release lane allowed %d active releases", activeCount)

	if len(releases) == 2 {
		var staleRelease model.PlatformArtifactRelease
		for _, result := range releases {
			if result.release.ID != activeRelease.ID {
				staleRelease = result.release
				break
			}
		}
		testkit.Requiref(t, staleRelease.ID != "", "could not identify stale release: active=%+v releases=%+v", activeRelease, releases)
		if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(
			staleRelease.ID,
			completePlatformVerificationRequest(staleRelease.FencingToken, false),
			testPlatformPrincipal(),
		); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale fenced release verification must fail, got %v", err)
		}
	}

	beforeVerify, err := s.GetPlatformLKG(model.PlatformArtifactKindDNSAnswerBundle, scopeKey)
	mustNoErr(t, err)
	testkit.Requiref(t, !(beforeVerify == nil || beforeVerify.Generation != stable.Generation), "serving-unverified release overwrote stable LKG: %+v", beforeVerify)
	verifyRequest := completePlatformVerificationRequest(activeRelease.FencingToken, false)
	_, verifiedRelease, _, verifiedLKG, err := s.VerifyPlatformArtifactReleaseLKG(activeRelease.ID, verifyRequest, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(verifiedRelease.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		verifiedLKG == nil ||
		verifiedLKG.Generation != activeArtifact.Generation), "unexpected verified release state: release=%+v lkg=%+v", verifiedRelease, verifiedLKG)
	_, repeatedRelease, _, repeatedLKG, err := s.VerifyPlatformArtifactReleaseLKG(activeRelease.ID, verifyRequest, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(repeatedRelease.Version != verifiedRelease.Version ||
		repeatedLKG == nil ||
		repeatedLKG.ID != verifiedLKG.ID), "repeat verification mutated state: first=%+v/%+v repeated=%+v/%+v", verifiedRelease, verifiedLKG, repeatedRelease, repeatedLKG)

	if _, err := s.db.Exec(`
DELETE FROM fugue_platform_lkg_snapshot_history
WHERE artifact_kind = $1 AND scope_key = $2 AND generation = $3`,
		verifiedLKG.ArtifactKind, verifiedLKG.ScopeKey, verifiedLKG.Generation); err != nil {
		t.Fatalf("simulate mixed-version current-only LKG write: %v", err)
	}
	mixedVersionCandidate := createValidated("mixed-version-" + model.NewID("gen"))
	_, mixedVersionRelease, _, _, err := s.ReleasePlatformArtifact(mixedVersionCandidate.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "mixed-version-history-recovery",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	if _, _, _, _, err := s.VerifyPlatformArtifactReleaseLKG(
		mixedVersionRelease.ID,
		completePlatformVerificationRequest(mixedVersionRelease.FencingToken, false),
		testPlatformPrincipal(),
	); err != nil {
		t.Fatalf("verify mixed-version history recovery candidate: %v", err)
	}
	var recoveredPrevious int
	if err := s.db.QueryRow(`
SELECT COUNT(*)
FROM fugue_platform_lkg_snapshot_history
WHERE artifact_kind = $1 AND scope_key = $2 AND generation = $3`,
		verifiedLKG.ArtifactKind, verifiedLKG.ScopeKey, verifiedLKG.Generation).Scan(&recoveredPrevious); err != nil {
		t.Fatalf("count recovered previous LKG history: %v", err)
	}
	testkit.Requiref(t, recoveredPrevious == 1, "mixed-version current LKG was not archived before overwrite: count=%d", recoveredPrevious)
	_, rollbackRelease, _, rollbackLKG, err := s.RollbackPlatformArtifact(mixedVersionCandidate.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		ToGeneration:   verifiedLKG.Generation,
		Reason:         "postgres rollback re-verification",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(rollbackLKG == nil || rollbackLKG.Generation != mixedVersionCandidate.Generation), "rollback must preserve current LKG until re-verification: %+v", rollbackLKG)
	_, rollbackRelease, _, rollbackLKG, err = s.VerifyPlatformArtifactReleaseLKG(
		rollbackRelease.ID,
		completePlatformVerificationRequest(rollbackRelease.FencingToken, false),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(rollbackLKG == nil || rollbackLKG.Generation != verifiedLKG.Generation), "rollback generation did not become current after re-verification: %+v", rollbackLKG)
	currentAfterRollback, err := s.GetPlatformLKG(model.PlatformArtifactKindDNSAnswerBundle, scopeKey)
	mustNoErr(t, err)
	testkit.Requiref(t, !(currentAfterRollback == nil || currentAfterRollback.ID != rollbackLKG.ID), "PostgreSQL current LKG must point at re-verified rollback: current=%+v rollback=%+v", currentAfterRollback, rollbackLKG)
	rollbackHistory, err := s.ListPlatformLKGHistory(model.PlatformArtifactKindDNSAnswerBundle, scopeKey, 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(rollbackHistory) < 3 || rollbackHistory[0].ID != rollbackLKG.ID), "rollback verification event must lead retained history: %+v", rollbackHistory)

	retryArtifact := createValidated("retry-" + model.NewID("gen"))
	retryRequest := model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "retry-same-release",
	}
	_, firstRetry, _, _, err := s.ReleasePlatformArtifact(retryArtifact.ID, retryRequest, testPlatformPrincipal())
	mustNoErr(t, err)
	_, secondRetry, _, _, err := s.ReleasePlatformArtifact(retryArtifact.ID, retryRequest, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(firstRetry.ID != secondRetry.ID || firstRetry.FencingToken != secondRetry.FencingToken), "idempotent retry created a new release: first=%+v second=%+v", firstRetry, secondRetry)

	for iteration := 0; iteration < 5; iteration++ {
		verifyCandidate := createValidated("verify-race-" + model.NewID("gen"))
		_, releaseToVerify, _, _, err := s.ReleasePlatformArtifact(verifyCandidate.ID, model.PlatformArtifactReleaseRequest{
			ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
			IdempotencyKey: "verify-race-release-" + verifyCandidate.Generation,
		}, testPlatformPrincipal())
		mustNoErr(t, err)
		nextCandidate := createValidated("next-race-" + model.NewID("gen"))

		startRace := make(chan struct{})
		verifyResult := make(chan error, 1)
		nextReleaseResult := make(chan releaseResult, 1)
		go func() {
			<-startRace
			_, _, _, _, verifyErr := s.VerifyPlatformArtifactReleaseLKG(
				releaseToVerify.ID,
				completePlatformVerificationRequest(releaseToVerify.FencingToken, false),
				testPlatformPrincipal(),
			)
			verifyResult <- verifyErr
		}()
		go func() {
			<-startRace
			releasedArtifact, nextRelease, _, _, releaseErr := s.ReleasePlatformArtifact(nextCandidate.ID, model.PlatformArtifactReleaseRequest{
				ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
				IdempotencyKey: "next-race-release-" + nextCandidate.Generation,
			}, testPlatformPrincipal())
			nextReleaseResult <- releaseResult{artifact: releasedArtifact, release: nextRelease, err: releaseErr}
		}()
		close(startRace)

		verifyErr := <-verifyResult
		nextResult := <-nextReleaseResult
		testkit.Requiref(t, !(verifyErr != nil && !errors.Is(verifyErr, ErrConflict)), "iteration %d concurrent verification returned non-conflict error: %v", iteration, verifyErr)
		if nextResult.err != nil {
			if !errors.Is(nextResult.err, ErrConflict) || verifyErr != nil {
				t.Fatalf("iteration %d concurrent next release failed without an advancing verifier: %v", iteration, nextResult.err)
			}
			// The verifier replaced the exact LKG selected by the concurrent
			// publication. Refusing that stale proof is required; a fresh,
			// explicit attempt may use the new independently prepared baseline.
			_, nextResult.release, _, _, nextResult.err = s.ReleasePlatformArtifact(nextCandidate.ID, model.PlatformArtifactReleaseRequest{
				ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
				IdempotencyKey: "next-race-release-" + nextCandidate.Generation,
			}, testPlatformPrincipal())
			if nextResult.err != nil {
				t.Fatalf("iteration %d fresh baseline publication failed: %v", iteration, nextResult.err)
			}
		}
		_, _, _, _, err = s.VerifyPlatformArtifactReleaseLKG(
			nextResult.release.ID,
			completePlatformVerificationRequest(nextResult.release.FencingToken, false),
			testPlatformPrincipal(),
		)
		mustNoErr(t, err)
	}

	currentLKG, err := s.GetPlatformLKG(model.PlatformArtifactKindDNSAnswerBundle, scopeKey)
	mustNoErr(t, err)
	history, err := s.ListPlatformLKGHistory(model.PlatformArtifactKindDNSAnswerBundle, scopeKey, 100)
	mustNoErr(t, err)
	testkit.Requiref(t, len(history) >= platformLKGHistoryDefaultLimit, "expected at least %d retained PostgreSQL LKG generations, got %+v", platformLKGHistoryDefaultLimit, history)
	testkit.Requiref(t, !(currentLKG == nil || history[0].ID != currentLKG.ID), "current PostgreSQL LKG must be the newest retained generation: current=%+v history=%+v", currentLKG, history)
}

func TestPlatformServingUnverifiedCrashRecoveryPostgres(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("FUGUE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL to run platform crash recovery Postgres integration test")
	}
	testkit.Requiref(t, !(!strings.Contains(databaseURL, "fugue-pgtest") && !strings.Contains(databaseURL, "fugue_test")), "refusing to run platform crash recovery integration test against non-test database URL %q", databaseURL)

	s := platformStatePostgresFixture(t)
	databaseURL = s.databaseURL
	scopeKey := "pg-crash-" + model.NewID("scope")
	scope := model.PlatformArtifactScope{ScopeType: "test", Key: scopeKey}
	createValidated := func(generation string, revision int) model.PlatformArtifact {
		t.Helper()
		artifact, err := s.CreatePlatformArtifact(model.PlatformArtifact{
			ArtifactKind: model.PlatformArtifactKindNodeDesiredState,
			Scope:        scope,
			Generation:   generation,
			Content:      map[string]any{"revision": revision},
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
	stable := createValidated("pg-crash-stable-"+model.NewID("gen"), 1)
	candidate := createValidated("pg-crash-candidate-"+model.NewID("gen"), 2)
	stableLKG := seedVerifiedPlatformLKG(t, s, stable)
	_, candidateRelease, _, retainedLKG, err := s.ReleasePlatformArtifact(candidate.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		IdempotencyKey: "pg-crash-before-verification",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(retainedLKG == nil || retainedLKG.ID != stableLKG.ID), "PostgreSQL candidate release did not retain stable LKG: %+v", retainedLKG)

	restarted := New(databaseURL)
	t.Cleanup(func() { _ = restarted.db.Close() })
	configureTestPlatformArtifactSigning(restarted)
	mustNoErr(t, restarted.Init())
	activeArtifact, activeRelease, found, err := restarted.GetActivePlatformArtifact(
		model.PlatformArtifactKindNodeDesiredState,
		scopeKey,
		model.PlatformArtifactReleaseChannelFull,
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || activeArtifact.ID != candidate.ID || activeRelease.ID != candidateRelease.ID ||
		activeRelease.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
		activeRelease.PinnedRollbackGeneration != stable.Generation), "PostgreSQL serving-unverified state did not survive restart: artifact=%+v release=%+v", activeArtifact, activeRelease)
	currentLKG, err := restarted.GetPlatformLKG(model.PlatformArtifactKindNodeDesiredState, scopeKey)
	mustNoErr(t, err)
	testkit.Requiref(t, !(currentLKG == nil || currentLKG.ID != stableLKG.ID), "PostgreSQL restart lost stable LKG: %+v", currentLKG)

	_, rollbackRelease, _, rollbackLKG, err := restarted.RollbackPlatformArtifact(candidate.ID, model.PlatformArtifactRollbackRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		ToGeneration:   stable.Generation,
		Reason:         "recover PostgreSQL release after coordinator crash",
	}, testPlatformPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(rollbackLKG == nil || rollbackLKG.ID != stableLKG.ID), "PostgreSQL rollback replaced stable LKG before verification: %+v", rollbackLKG)

	restartedAgain := New(databaseURL)
	t.Cleanup(func() { _ = restartedAgain.db.Close() })
	configureTestPlatformArtifactSigning(restartedAgain)
	mustNoErr(t, restartedAgain.Init())
	_, recoveredRelease, found, err := restartedAgain.GetActivePlatformArtifact(
		model.PlatformArtifactKindNodeDesiredState,
		scopeKey,
		model.PlatformArtifactReleaseChannelFull,
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || recoveredRelease.ID != rollbackRelease.ID ||
		recoveredRelease.VerificationState != model.PlatformArtifactVerificationStateServingUnverified), "PostgreSQL rollback state did not survive second restart: %+v", recoveredRelease)
	_, _, _, verifiedRollbackLKG, err := restartedAgain.VerifyPlatformArtifactReleaseLKG(
		recoveredRelease.ID,
		completePlatformVerificationRequest(recoveredRelease.FencingToken, false),
		testPlatformPrincipal(),
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(verifiedRollbackLKG == nil || verifiedRollbackLKG.Generation != stable.Generation), "PostgreSQL rollback verification did not restore stable generation: %+v", verifiedRollbackLKG)
	history, err := restartedAgain.ListPlatformLKGHistory(model.PlatformArtifactKindNodeDesiredState, scopeKey, 10)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(history) != 2 || history[0].ID != verifiedRollbackLKG.ID || history[1].ID != stableLKG.ID), "PostgreSQL crash recovery history lost an immutable verification event: %+v", history)
}

func TestPlatformOverrideAuditPostgres(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("FUGUE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL to run platform override Postgres integration test")
	}
	testkit.Requiref(t, !(!strings.Contains(databaseURL, "fugue-pgtest") && !strings.Contains(databaseURL, "fugue_test")), "refusing to run platform override integration test against non-test database URL %q", databaseURL)

	s := platformStatePostgresFixture(t)
	scopeKey := "pg-override-" + model.NewID("scope")
	scope := model.PlatformArtifactScope{ScopeType: "test", Key: scopeKey}
	createDraft := func(generation string) model.PlatformArtifact {
		t.Helper()
		artifact, err := s.CreatePlatformArtifact(model.PlatformArtifact{
			ArtifactKind: model.PlatformArtifactKindTrafficSafetyPolicy,
			Scope:        scope,
			Generation:   generation,
			Content:      map[string]any{"min_healthy_edges": 1},
		})
		mustNoErr(t, err)
		return artifact
	}

	softArtifact := createDraft("soft-" + model.NewID("generation"))
	_, softRelease, _, _, err := s.ReleasePlatformArtifact(softArtifact.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelShadow,
		SoftOverride:   true,
		Reason:         "postgres soft override transaction",
	}, testPlatformSoftOverridePrincipal())
	mustNoErr(t, err)

	kernelArtifact := createDraft("kernel-" + model.NewID("generation"))
	expiresAt := time.Now().UTC().Add(5 * time.Minute)
	_, kernelRelease, _, _, err := s.ReleasePlatformArtifact(kernelArtifact.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull,
		KernelBreakGlass: &model.PlatformKernelBreakGlassRequest{
			ExpiresAt:          expiresAt,
			Confirmation:       platformsafety.KernelBreakGlassConfirmation,
			TargetConfirmation: kernelArtifact.ID,
		},
		Reason: "postgres kernel break-glass transaction",
	}, testPlatformKernelBreakGlassPrincipal())
	mustNoErr(t, err)
	testkit.Requiref(t, !(kernelRelease.OverrideExpiresAt == nil ||
		!kernelRelease.OverrideExpiresAt.Equal(expiresAt) ||
		!stringSliceContains(kernelRelease.BypassedInvariants, platformsafety.InvariantFullPinnedRollback)), "unexpected persisted kernel release: %+v", kernelRelease)

	events, err := s.ListAuditEvents("", true, 0)
	mustNoErr(t, err)
	foundTargets := map[string]bool{}
	for _, event := range events {
		if event.ChainID == platformsafety.PlatformSafetyAuditChainID {
			foundTargets[event.TargetID] = true
		}
	}
	testkit.Requiref(t, !(!foundTargets[softRelease.ID] || !foundTargets[kernelRelease.ID]), "override release audit events missing: soft=%s kernel=%s events=%+v", softRelease.ID, kernelRelease.ID, events)
	if err := platformsafety.VerifyTamperEvidentAuditChain(
		events,
		platformsafety.PlatformSafetyAuditChainID,
		s.platformArtifactSigningKeyring(),
	); err != nil {
		t.Fatalf("postgres platform safety audit chain did not verify: %v", err)
	}

	failedArtifact := createDraft("audit-failure-" + model.NewID("generation"))
	s.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring(
		"",
		"",
		"platform-artifact-test-signing-key",
		"platform-artifact-test",
		nil,
	))
	if _, _, _, _, err := s.ReleasePlatformArtifact(failedArtifact.ID, model.PlatformArtifactReleaseRequest{
		ReleaseChannel: model.PlatformArtifactReleaseChannelGray,
		CanaryRuleRef:  "edge=test",
		SoftOverride:   true,
		Reason:         "postgres audit signing failure",
	}, testPlatformSoftOverridePrincipal()); !errors.Is(err, platformsafety.ErrPlatformSigningKeyUnavailable) {
		t.Fatalf("expected postgres audit signing failure, got %v", err)
	}
	if _, _, found, err := s.GetActivePlatformArtifact(
		failedArtifact.ArtifactKind,
		failedArtifact.ScopeKey,
		model.PlatformArtifactReleaseChannelGray,
	); err != nil {
		t.Fatalf("get postgres active artifact after failed release: %v", err)
	} else if found {
		t.Fatal("postgres release committed despite audit signing failure")
	}
}
