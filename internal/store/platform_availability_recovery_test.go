package store

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
	"time"
)

func availabilityRecoveryFixture(t *testing.T, database, scenario string) reconfigurationFixture {
	t.Helper()
	f := physicalDNSReconfigurationFixture(t, database)
	previous, err := platformproducer.Decode(f.old)
	mustNoErr(t, err)
	source, err := f.s.GetPlatformArtifact(previous.DNSPolicyArtifactID)
	mustNoErr(t, err)
	source.Content["generation"] = "recovery-source"
	if scenario == "retained_hold" {
		source.Content["offline_edges"] = []platformproducer.OfflineEdge{{EdgeID: "edge-b", EdgeGroupID: "edge-group-b", PublicIPv4: "8.8.4.4", Reason: "quota_exhausted"}}
	}
	source.Content["dns_query_policy"].(map[string]any)["availability_routes"] = []platformconfig.DNSAvailabilityRoute{{Hostname: "app.example.test", Policy: model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"edge-a", "edge-b"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}}}
	source = savePhysicalDNSTestArtifact(t, f.s, source.ArtifactKind, source.ScopeKey, "recovery-source", source.Content)
	next := previous
	next.Generation, next.DNSPolicyArtifactID, next.DNSPolicyDigest = "recovery-producer", source.ID, source.ContentHash
	f.next = savePhysicalDNSTestArtifact(t, f.s, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, next.Generation, next)
	f.request.ProducerReconfiguration.Operation = "dns_availability_recovery"
	parent, original, found, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
	testkit.Require(t, !(err != nil || !found), "baseline missing", err)
	at := time.Now().UTC().Truncate(time.Microsecond)
	lane := model.PlatformReleaseLane{LaneKey: original.LaneKey, ArtifactKind: parent.ArtifactKind, ScopeKey: parent.ScopeKey, ReleaseChannel: "full", FencingToken: original.FencingToken + 1}
	principal := model.Principal{ActorType: model.ActorTypeBootstrap, ActorID: platformproducer.Actor}
	entry := buildPlatformArtifactReleaseLedgerEntry(parent, "full", parent.Generation, "", "verified rollback fixture", "", model.PlatformReleaseMessageTypeRollback, "", nil, nil, principal, lane, at)
	current, message := entry.Release, entry.Message
	switch scenario {
	case "ordinary_unverified":
		current.PinnedRollbackGeneration, current.RollbackTargetGeneration = "", ""
	case "no_message":
		message.ReleaseID = "other-release"
	case "wrong_message":
		message.ArtifactID = f.next.ID
	case "wrong_message_time":
		message.CreatedAt = message.CreatedAt.Add(-time.Second)
	case "unverified_original":
		original.VerificationState = model.PlatformArtifactVerificationStateServingUnverified
	case "wrong_original_artifact":
		original.ArtifactID = "other-artifact"
	case "original_nonproducer":
		original.ReleasedByID = "unrelated-actor"
	case "override":
		current.OverrideMode = "soft"
	case "bypassed":
		current.BypassedInvariants = []string{"synthetic-invariant"}
	case "wrong_rollback_target":
		current.RollbackTargetGeneration = "other-generation"
	case "nonproducer":
		current.ReleasedByID = "unrelated-actor"
	case "future_rollback":
		current.ReleasedAt = at.Add(time.Hour)
		message.CreatedAt = current.ReleasedAt
	case "expired_lkg", "tampered_lkg":
		if scenario == "expired_lkg" {
			f.lkg.ExpiresAt = at.Add(-time.Second)
			f.lkg = testkit.Must(platformsafety.SignPlatformLKGSnapshot(f.lkg, f.s.platformArtifactSigningKeyring()))(t)
		} else {
			f.lkg.VerificationEvidenceHash = "sha256:" + strings.Repeat("b", 64)
		}
	}
	lane.ActiveReleaseID = current.ID
	{
		ctx := context.Background()
		tx, e := f.s.db.BeginTx(ctx, nil)
		testkit.Require(t, e == nil, e)
		defer tx.Rollback()
		if e = pgSupersedePlatformReleases(ctx, tx, parent.ArtifactKind, parent.ScopeKey, "full", at); e != nil {
			t.Fatal(e)
		}
		if _, e = pgNextPlatformReleaseLane(ctx, tx, parent.ArtifactKind, parent.ScopeKey, "full", at); e != nil {
			t.Fatal(e)
		}
		if _, e = pgInsertPlatformArtifactRelease(ctx, tx, current); e != nil {
			t.Fatal(e)
		}
		if e = pgSetPlatformReleaseLaneActive(ctx, tx, lane.LaneKey, current.ID, current.FencingToken, at); e != nil {
			t.Fatal(e)
		}
		if scenario != "no_message" {
			if _, e = pgInsertPlatformReleaseMessage(ctx, tx, message); e != nil {
				t.Fatal(e)
			}
		}
		if e = tx.Commit(); e != nil {
			t.Fatal(e)
		}
	}
	f.request.ProducerReconfiguration.ServingFull = model.PlatformPublicationPrecondition{ArtifactID: parent.ID, ContentHash: parent.ContentHash, ReleaseID: current.ID, FencingToken: current.FencingToken}
	switch scenario {
	case "normal_operation":
		f.request.ProducerReconfiguration.Operation = "dns_availability"
	case "stale_full":
		f.request.ProducerReconfiguration.ServingFull.FencingToken++
	case "stale_policy":
		f.request.ProducerReconfiguration.PreviousPolicy.FencingToken++
	case "wrong_evidence":
		f.request.ProducerReconfiguration.VerificationEvidenceHash = "sha256:" + strings.Repeat("c", 64)
	}
	f.bindKey(t)
	return f
}

func testAvailabilityRecoveryTransaction(t *testing.T, database, scenario string) {
	t.Helper()
	f := availabilityRecoveryFixture(t, database, scenario)
	_, fullBefore, _, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
	mustNoErr(t, err)
	lkgBefore, err := f.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	mustNoErr(t, err)
	released, err := f.release()
	testkit.Requiref(t, (scenario == "success" || scenario == "retained_hold") == (err == nil), "%s: unexpected result %v", scenario, err)
	if scenario == "success" || scenario == "retained_hold" {
		again, err := f.release()
		testkit.Require(t, !(err != nil || again.ID != released.ID), "non-idempotent recovery", err)
	}
	authority, _, found, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
	wanted := f.old.ID
	if scenario == "success" || scenario == "retained_hold" {
		wanted = f.next.ID
	}
	testkit.Require(t, !(err != nil || !found || authority.ID != wanted), "producer authority differs", err)
	_, fullAfter, _, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(fullBefore, fullAfter)), "configuration changed/verified serving release", err)
	lkgAfter, err := f.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(lkgBefore, lkgAfter)), "configuration overwrote positive LKG", err)
}

func TestAvailabilityRecoveryPostgres(t *testing.T) {
	for _, scenario := range []string{"success", "retained_hold", "no_message", "wrong_message", "normal_operation", "stale_full", "stale_policy", "wrong_evidence"} {
		t.Run(scenario, func(t *testing.T) { testAvailabilityRecoveryTransaction(t, disposablePhysicalDNSDatabase(t), scenario) })
	}
}

func TestOfflineRollbackBindsCurrentFenceAndOriginalLKG(t *testing.T) {
	for _, scenario := range []string{"success", "ordinary_unverified", "no_message", "wrong_message", "wrong_message_time", "stale_full", "stale_policy", "wrong_rollback_target", "nonproducer", "override", "bypassed", "future_rollback"} {
		t.Run(scenario, func(t *testing.T) {
			f := availabilityRecoveryFixture(t, "", scenario)
			pre := f.request.ProducerReconfiguration
			ctx := context.Background()
			testkit.WantErr(t, f.s.ValidateDNSProducerSelection(ctx, pre.PreviousPolicy, pre.ServingFull), "ordinary publication accepted an unverified rollback")
			proof, err := f.s.ReadOfflineRollback(ctx, pre.PreviousPolicy, pre.ServingFull)
			if scenario != "success" {
				testkit.WantErr(t, err, "invalid rollback source")
				return
			}
			testkit.NoErr(t, err)
			_, current, found, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			testkit.NoErr(t, err)
			testkit.Require(t, found && proof.Matches(current, f.lkg), "current rollback or original LKG not bound")
			base := proof.Baseline()
			testkit.Require(t, base.ID == f.lkg.VerifiedByReleaseID && base.FencingToken < current.FencingToken, "live fence substituted for verified baseline")
			current.FencingToken++
			testkit.Require(t, !proof.Matches(current, f.lkg), "replacement lease reused old proof")
			current.FencingToken--
			f.lkg.VerificationEvidenceHash = "sha256:" + strings.Repeat("f", 64)
			testkit.Require(t, !proof.Matches(current, f.lkg), "different LKG borrowed verification")
		})
	}
}
