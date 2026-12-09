package edgecontrol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPersistentGroupStoreRejectsLegacyCandidateSequenceAfterMigrationWindow(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 8, 13, 1, 0, 0, 0, time.UTC)
	groupID := "edge-group-country-de"
	store, _, _, _ := groupPromotionFixture(t, groupID, now)
	path := store.groupStatePath(groupID)
	state, err := store.readGroupState(path, groupID)
	mustNoErr(t, err)
	state.Candidate.AuthorityLedgerSequence = 0
	raw, err := json.Marshal(state)
	mustNoErr(t, err)
	mustNoErr(t, os.WriteFile(path, raw, 0o600))
	if _, _, err := store.ReadGroupCandidate(ctx, groupID); err == nil {
		t.Fatal("legacy candidate witness was accepted after migration window")
	}
}

func TestPersistentGroupStoreCompactsCandidateBundlesWithoutLosingSequence(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-country-de"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	state := persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: groupID, Revision: 1}
	for index := 0; index < retainedGroupCandidateBundles+4; index++ {
		generation := fmt.Sprintf("generation-%02d", index+1)
		bundle := model.EdgeRouteBundle{EdgeGroupID: groupID, Generation: generation, Issuer: groupShadowIssuer}
		entry := GroupShadowLedgerEntry{
			Schema: GroupShadowLedgerSchemaV1, GroupID: groupID, Status: GroupShadowStatusCompiled,
			RouteIntentGeneration: generation, InputDigest: "sha256:" + strings.Repeat(fmt.Sprintf("%x", index%16), 64),
			BundleGeneration: generation, LastSuccessfulBundleGeneration: generation, Authority: "none",
			RecordedAt: time.Date(2026, 8, 7, 0, index, 0, 0, time.UTC), Bundle: &bundle,
		}
		appended, appendErr := prepareGroupShadowLedgerAppend(groupID, uint64(index), state.Ledger, entry)
		testkit.Requiref(t, appendErr == nil, "append candidate %d: %v", index+1, appendErr)
		state.Ledger = append(state.Ledger, appended)
	}
	compactPersistentGroupState(&state)
	retained := 0
	for index, entry := range state.Ledger {
		if entry.Bundle != nil {
			retained++
			testkit.Requiref(t, index >= 4, "old candidate %d retained its full bundle", index+1)
		} else if !entry.BundleArchived {
			t.Fatalf("candidate %d lost its bundle without an archive marker", index+1)
		}
	}
	testkit.Requiref(t, retained == retainedGroupCandidateBundles, "retained bundles=%d want=%d", retained, retainedGroupCandidateBundles)
	state.Revision++
	mustNoErr(t, store.writeGroupState(store.groupStatePath(groupID), state))
	head, exists, err := store.Head(context.Background(), groupID)
	testkit.Requiref(t, !(err != nil || !exists || head.Sequence != uint64(len(state.Ledger)) || head.Bundle == nil || head.BundleArchived), "compacted head=%+v exists=%v err=%v", head, exists, err)
	history, err := store.History(context.Background(), groupID)
	if err != nil || len(history) != len(state.Ledger) || !history[0].BundleArchived || history[0].Bundle != nil {
		t.Fatalf("compacted history did not preserve archived identity: len=%d err=%v first=%+v", len(history), err, history[0])
	}
}

func TestOpenPersistentGroupStoreRemovesStaleStateTemporaries(t *testing.T) {
	root := privateStateDir(t)
	stale := filepath.Join(root, ".group-state-crash.tmp")
	mustNoErr(t, os.WriteFile(stale, []byte("stale"), 0o600))
	if _, err := OpenPersistentGroupStore(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale state temporary still exists: %v", err)
	}
}

func TestPersistentGroupStoreRehydratesArchivedPublishedRecoveryTarget(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 8, 16, 1, 0, 0, 0, time.UTC)
	groupID := "edge-group-country-de"
	store, signer, candidate, published := groupPromotionFixture(t, groupID, now)
	path := store.groupStatePath(groupID)
	state, err := store.readGroupState(path, groupID)
	mustNoErr(t, err)
	if state.Published == nil || state.Published.Bundle.Generation != candidate.Bundle.Generation {
		t.Fatalf("fixture is not a published candidate: candidate=%+v published=%+v", candidate, state.Published)
	}
	sequence := state.Published.CandidateLedgerSequence
	if sequence == 0 {
		t.Fatalf("published fixture has no candidate sequence: published=%+v", state.Published)
	}
	archived := state.Ledger[sequence-1]
	archived.Bundle = nil
	archived.BundleArchived = true
	state.Ledger[sequence-1] = archived
	state.Candidate = nil
	state.CandidateHistory = nil
	state.Revision++
	mustNoErr(t, store.writeGroupState(path, state))

	restarted, err := OpenPersistentGroupStore(store.root)
	mustNoErr(t, err)
	authority, recovered, _, err := restarted.ReadGroupRecoveryTarget(ctx, groupID, published.Published.Bundle.Generation)
	mustNoErr(t, err)
	exactVersion := groupPublicationVersion(published.Published.Bundle.Generation, published.Published.PublicationSequence, published.Published.RecoveryEpoch)
	_, exactRecovered, _, err := restarted.ReadGroupRecoveryTarget(ctx, groupID, exactVersion)
	testkit.Requiref(t, !(err != nil || exactRecovered.Sequence != recovered.Sequence), "exact archived publication recovery target rejected: candidate=%+v err=%v", exactRecovered, err)
	testkit.Requiref(t, !(recovered.Bundle == nil || recovered.Bundle.Generation != published.Published.Bundle.Generation ||
		!recovered.BundleArchived || authority.Published.Bundle.Generation != recovered.Bundle.Generation), "archived published recovery target was not rehydrated exactly: authority=%+v candidate=%+v", authority, recovered)
	refreshedAt := published.Published.Bundle.ValidUntil.Add(time.Second)
	bundle := cloneEdgeRouteBundle(*recovered.Bundle)
	bundle.Issuer = groupAuthorityIssuer
	bundle.GeneratedAt = refreshedAt
	bundle.ValidUntil = time.Time{}
	bundle.KeyID = ""
	bundle.Signature = ""
	bundle.Signatures = nil
	bundle.PreviousGeneration = ""
	bundle.Version = groupPublicationVersion(bundle.Generation, authority.LedgerHead.Sequence+1, 1)
	signed, err := signer.SignGroupBundle(ctx, groupID, bundle)
	mustNoErr(t, err)
	entry := GroupAuthorityLedgerEntry{Schema: GroupAuthorityLedgerSchemaV1, GroupID: groupID, Status: GroupAuthorityStatusPublished,
		CandidateLedgerSequence: recovered.Sequence, RouteIntentGeneration: recovered.RouteIntentGeneration,
		InventoryGeneration: recovered.InventoryGeneration, BundleGeneration: signed.Generation,
		LastPublishedBundleGeneration: signed.Generation, PublishedBundleDigest: signedGroupBundleDigest(signed),
		SigningKeyID: signed.KeyID, RecoveryEpoch: 1, RecoveryReason: "test archived published refresh",
		Authority: "edge-control", PublicationEnabled: true, RecordedAt: refreshedAt}
	if _, err := restarted.RecoverGroupAuthorityCAS(ctx, groupID, authority.Published.PublicationSequence, 0, entry, signed); err != nil {
		t.Fatalf("direct archived recovery CAS: %v", err)
	}
	// Repeat from the newly recovered publication to exercise the public
	// maintenance path as production does.
	refreshedAt = signed.ValidUntil.Add(time.Second)
	publisher := GroupAuthorityPublisher{Store: restarted, Signer: signer, Now: func() time.Time { return refreshedAt }}
	result, err := publisher.RefreshPublishedLKG(ctx, groupID, refreshedAt)
	testkit.Requiref(t, !(err != nil || result.Status != GroupAuthorityStatusPublished), "refresh archived published recovery target: result=%+v err=%v", result, err)
	after, err := restarted.ReadGroupAuthority(ctx, groupID)
	testkit.Requiref(t, !(err != nil || after.Published.Bundle.Generation != published.Published.Bundle.Generation ||
		after.Published.RecoveryEpoch != published.Published.RecoveryEpoch+2 || !after.Published.Bundle.ValidUntil.After(refreshedAt)), "archived published recovery target did not advance exactly: after=%+v err=%v", after, err)
}

func TestPersistentGroupStoreCompactsLargeRecoveryWindowBelowDurableLimit(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-country-us"
	state := persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: groupID, Revision: 1}
	for index := 0; index < retainedGroupCandidateBundles+2; index++ {
		generation := fmt.Sprintf("generation-%02d", index+1)
		bundle := model.EdgeRouteBundle{
			EdgeGroupID: groupID,
			Generation:  generation,
			Issuer:      groupShadowIssuer,
			Routes: []model.EdgeRouteBinding{{
				Hostname:     "api.example.com",
				StatusReason: strings.Repeat(fmt.Sprintf("%x", index%16), 7<<20),
			}},
		}
		entry := GroupShadowLedgerEntry{
			Schema: GroupShadowLedgerSchemaV1, GroupID: groupID, Status: GroupShadowStatusCompiled,
			RouteIntentGeneration: generation, InputDigest: "sha256:" + strings.Repeat(fmt.Sprintf("%x", index%16), 64),
			BundleGeneration: generation, LastSuccessfulBundleGeneration: generation, Authority: "none",
			RecordedAt: time.Date(2026, 8, 16, 0, index, 0, 0, time.UTC), Bundle: &bundle,
		}
		appended, err := prepareGroupShadowLedgerAppend(groupID, uint64(index), state.Ledger, entry)
		mustNoErr(t, err)
		state.Ledger = append(state.Ledger, appended)
	}
	compactPersistentGroupState(&state)
	mustNoErr(t, compactPersistentGroupStateForSize(&state))
	encoded, err := json.Marshal(state)
	mustNoErr(t, err)
	if len(encoded) > targetPersistentGroupStateBytes {
		t.Fatalf("compacted state bytes=%d target=%d", len(encoded), targetPersistentGroupStateBytes)
	}
	retained := 0
	for _, entry := range state.Ledger {
		if entry.Bundle != nil {
			retained++
		}
	}
	testkit.Requiref(t, retained < retainedGroupCandidateBundles, "large recovery window retained %d full bundles", retained)
	testkit.Require(t, state.Ledger[len(state.Ledger)-1].Bundle != nil, "newest candidate bundle was archived")
}

func TestPersistentGroupStoreCachesOnlyValidatedCurrentSummary(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-de"
	root := privateStateDir(t)
	store, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	first := GroupInventorySnapshot{Schema: GroupInventorySchemaV1, GroupID: groupID, Sequence: 1,
		Generation: "inventory-1", ObservedAt: time.Date(2026, 8, 14, 0, 0, 0, 0, time.UTC)}
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, first))
	status, err := store.ReadGroupAuthorityStatus(ctx, groupID)
	testkit.Requiref(t, !(err != nil || !status.InventoryExists || status.Inventory.Sequence != 1), "initial summary=%+v err=%v", status, err)
	store.summaryMu.RLock()
	summary := store.summaries[groupID]
	store.summaryMu.RUnlock()
	testkit.Requiref(t, !(summary.stage.Inventory.Sequence != 1 || summary.status.Inventory.Sequence != 1), "validated current projection was not cached: %+v", summary)

	second := cloneGroupInventorySnapshot(first)
	second.Sequence, second.Generation = 2, "inventory-2"
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 1, second))
	status, err = store.ReadGroupAuthorityStatus(ctx, groupID)
	testkit.Requiref(t, !(err != nil || status.Inventory.Sequence != 2 || status.Inventory.Generation != second.Generation), "write-refreshed summary=%+v err=%v", status, err)

	// Serving reads must use the validated projection. Re-reading and
	// re-validating a large append-only ledger under the file lock makes the
	// candidate importer time out while inventory writes are active.
	statePath := store.groupStatePath(groupID)
	mustNoErr(t, os.Rename(statePath, statePath+".offline"))
	authority, err := store.ReadGroupServingAuthority(ctx, groupID)
	testkit.Requiref(t, !(err != nil || authority.LedgerExists || authority.PublishedExists), "cached authority=%+v err=%v", authority, err)
	candidate, exists, err := store.ReadGroupServingCandidate(ctx, groupID)
	testkit.Requiref(t, !(err != nil || exists || candidate.GroupID != ""), "cached candidate=%+v exists=%v err=%v", candidate, exists, err)
}

func TestPersistentGroupStoreAcceptsFirstProducerInventoryAfterMissingInventoryLedger(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 8, 7, 7, 0, 0, 0, time.UTC)
	groupID := "edge-group-country-de"
	nodeID := "vps-84c8f0a9"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	compiler := GroupShadowCompiler{Inventory: store, Ledger: store, Now: func() time.Time { return now }}
	failed, err := compiler.Reconcile(ctx, routeIntentFixture(), []string{groupID})
	testkit.Requiref(t, !(err != nil || failed.Failed != 1 || failed.Results[0].FailureCode != GroupShadowFailureInventoryRead), "missing-inventory reconcile = %+v, %v", failed, err)
	published, err := (GroupAuthorityPublisher{
		Store: store, Signer: &fixtureGroupSigner{keys: map[string][]byte{groupID: []byte("0123456789abcdef0123456789abcdef")}},
		Now: func() time.Time { return now },
	}).Publish(ctx, failed)
	testkit.Requiref(t, !(err != nil || published.Failed != 1 || published.Results[0].FailureCode != GroupShadowFailureInventoryRead), "missing-inventory authority publication = %+v, %v", published, err)
	for _, path := range []string{store.groupStatePath(groupID), store.groupStatePath(groupID) + ".lock"} {
		mustNoErr(t, os.Chmod(path, 0o660))
	}
	store, err = OpenPersistentGroupStore(store.root)
	mustNoErr(t, err)
	heartbeat := authorityInventoryHeartbeatFixture(groupID, nodeID, 0, 1, now, "heartbeat-de-bootstrap-000001")
	heartbeat.Inventory.ActiveEpoch.ReleaseEpoch = strings.Repeat("5", 40)
	heartbeat.Inventory.Instances[0].ReleaseEpoch = heartbeat.Inventory.ActiveEpoch.ReleaseEpoch
	identity := GroupInventoryProducerIdentity{CredentialID: "edge-inventory-producer", TokenID: "token-de-1", NodeID: nodeID, GroupID: groupID}
	stored, err := store.StoreGroupInventoryProducerHeartbeat(ctx, identity, heartbeat, now)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stored.Sequence != 1 || stored.Generation == "" || len(stored.Instances) != 1), "stored first producer inventory = %+v", stored)
}

func TestPersistentGroupStoreSurvivesRestartAndPreservesLKG(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-us"
	root := privateStateDir(t)
	store, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	inventory := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-us-b", "inventory-us-1", true)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
	persisted, err := os.ReadFile(store.groupStatePath(groupID))
	mustNoErr(t, err)
	for _, forbidden := range []string{"token_hash", "token_prefix", "public_ipv4", "last_error", "caddy_"} {
		testkit.Requiref(t, !strings.Contains(string(persisted), forbidden), "persistent Edge Control inventory leaked Core field %q", forbidden)
	}
	first, err := reconcileRouteIntents(ctx, staticRouteIntentSource{snapshot: routeIntentFixture()}, GroupShadowCompiler{Inventory: store, Ledger: store}, []string{groupID})
	testkit.Requiref(t, !(err != nil || first.Succeeded != 1 || first.Results[0].BundleGeneration == ""), "initial RunOnce() = %+v, %v", first, err)
	lastSuccess := first.Results[0].BundleGeneration

	restarted, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	restoredInventory, err := restarted.ReadGroupInventory(ctx, groupID)
	testkit.Requiref(t, !(err != nil || restoredInventory.Sequence != 1 || restoredInventory.Generation != inventory.Generation), "restored inventory = %+v, %v", restoredInventory, err)
	restoredHead, exists, err := restarted.Head(ctx, groupID)
	testkit.Requiref(t, !(err != nil || !exists || restoredHead.Sequence != 1 || restoredHead.Bundle == nil || restoredHead.BundleGeneration != lastSuccess), "restored ledger head = %+v, exists=%v, err=%v", restoredHead, exists, err)

	badInventory := inventory
	badInventory.Sequence = 2
	badInventory.Generation = "inventory-us-2"
	badInventory.ActiveEpoch = GroupActiveEpoch{}
	badInventory.Instances = nil
	mustNoErr(t, restarted.StoreGroupInventoryCAS(ctx, groupID, 1, badInventory))
	second, err := reconcileRouteIntents(ctx, staticRouteIntentSource{snapshot: routeIntentFixture()}, GroupShadowCompiler{Inventory: restarted, Ledger: restarted}, []string{groupID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(second.Failed != 1 || second.Results[0].FailureCode != GroupShadowFailureInventoryInvalid || second.Results[0].LastSuccessfulBundleGeneration != lastSuccess), "failed group lost persisted LKG: %+v", second)

	secondRestart, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	finalHead, exists, err := secondRestart.Head(ctx, groupID)
	testkit.Requiref(t, !(err != nil || !exists || finalHead.Sequence != 2 || finalHead.Status != GroupShadowStatusFailed || finalHead.LastSuccessfulBundleGeneration != lastSuccess), "second restart ledger head = %+v, exists=%v, err=%v", finalHead, exists, err)
	history, err := secondRestart.History(ctx, groupID)
	testkit.Requiref(t, !(err != nil || len(history) != 2 || history[0].Bundle == nil || history[1].Bundle != nil), "persistent history = %+v, %v", history, err)
}

func TestPersistentGroupStoreCorruptionIsGroupScoped(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := privateStateDir(t)
	store, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	groups := []string{"edge-group-country-us", "edge-group-country-de"}
	for _, groupID := range groups {
		inventory := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-"+groupID+"-b", "inventory-"+groupID+"-1", false)
		mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
	}
	first, err := reconcileRouteIntents(ctx, staticRouteIntentSource{snapshot: routeIntentFixture()}, GroupShadowCompiler{Inventory: store, Ledger: store}, groups)
	testkit.Requiref(t, !(err != nil || first.Succeeded != 2), "initial RunOnce() = %+v, %v", first, err)
	mustNoErr(t, os.WriteFile(store.groupStatePath("edge-group-country-de"), []byte("{corrupt"), 0o600))

	second, err := reconcileRouteIntents(ctx, staticRouteIntentSource{snapshot: routeIntentFixture()}, GroupShadowCompiler{Inventory: store, Ledger: store}, groups)
	mustNoErr(t, err)
	byGroup := shadowResultsByGroup(second.Results)
	testkit.Requiref(t, !(byGroup["edge-group-country-us"].Status != GroupShadowStatusCompiled || byGroup["edge-group-country-us"].LedgerSequence != 1), "US was contaminated by DE state corruption: %+v", byGroup)
	if byGroup["edge-group-country-de"].FailureCode != GroupShadowFailureLedgerRead {
		t.Fatalf("DE corruption classification = %+v", byGroup["edge-group-country-de"])
	}
	if history, err := store.History(ctx, "edge-group-country-us"); err != nil || len(history) != 1 {
		t.Fatalf("US history after DE corruption = %+v, %v", history, err)
	}
}

func TestPersistentGroupStoreKeysAndRevisionsAreGroupScoped(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	groups := []string{"edge-group-country-de", "edge-group-country-us", "edge-group-region-test"}
	paths := make(map[string]string, len(groups))
	for _, groupID := range groups {
		inventory := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-"+groupID+"-b", "inventory-"+groupID+"-1", false)
		mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
		path := store.groupStatePath(groupID)
		for existingGroup, existingPath := range paths {
			testkit.Requiref(t, path != existingPath, "groups %s and %s share state key %s", groupID, existingGroup, path)
		}
		paths[groupID] = path
	}

	usGroup := "edge-group-country-us"
	usInventory, err := store.ReadGroupInventory(ctx, usGroup)
	mustNoErr(t, err)
	usInventory.Sequence++
	usInventory.Generation = "inventory-us-2"
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, usGroup, usInventory.Sequence-1, usInventory))

	for _, groupID := range groups {
		state, err := store.readGroupState(paths[groupID], groupID)
		mustNoErr(t, err)
		wantRevision := uint64(1)
		if groupID == usGroup {
			wantRevision = 2
		}
		testkit.Requiref(t, state.Revision == wantRevision, "%s revision = %d, want %d", groupID, state.Revision, wantRevision)
	}
}

func TestPersistentGroupStoreAuthorityStatusSnapshotIsDefensive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-region-test"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	inventory := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-test-b", "inventory-test-1", false)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))

	first, err := store.ReadGroupAuthorityStatus(ctx, groupID)
	testkit.Requiref(t, !(err != nil || !first.InventoryExists || first.Inventory.Generation != inventory.Generation || first.ProducerExists || first.Authority.LedgerExists || first.Authority.PublishedExists), "first authority status snapshot = %+v, %v", first, err)
	first.Inventory.Generation = "forged"
	first.Inventory.Instances[0].EdgeID = "forged"
	second, err := store.ReadGroupAuthorityStatus(ctx, groupID)
	testkit.Requiref(t, !(err != nil || second.Inventory.Generation != inventory.Generation || second.Inventory.Instances[0].EdgeID != inventory.Instances[0].EdgeID), "authority status snapshot exposed mutable state: %+v, %v", second, err)
}

func TestPersistentGroupStoreRejectsInventoryCASRollback(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-us"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	inventory := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-us-b", "inventory-us-1", false)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
	if err := store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory); !errors.Is(err, ErrGroupInventoryCASConflict) {
		t.Fatalf("stale inventory CAS error = %v, want %v", err, ErrGroupInventoryCASConflict)
	}
	skipped := inventory
	skipped.Sequence = 3
	skipped.Generation = "inventory-us-3"
	if err := store.StoreGroupInventoryCAS(ctx, groupID, 1, skipped); !errors.Is(err, ErrGroupInventorySequence) {
		t.Fatalf("skipped inventory sequence error = %v, want %v", err, ErrGroupInventorySequence)
	}
}

func TestPersistentGroupStoreAcceptsFSGroupPrivateVolumeAndRejectsWorldAccess(t *testing.T) {
	t.Parallel()

	groupPrivate := t.TempDir()
	mustNoErr(t, os.Chmod(groupPrivate, 0o770))
	if _, err := OpenPersistentGroupStore(groupPrivate); err != nil {
		t.Fatalf("fsGroup-private state directory rejected: %v", err)
	}
	worldAccessible := t.TempDir()
	mustNoErr(t, os.Chmod(worldAccessible, 0o777))
	if _, err := OpenPersistentGroupStore(worldAccessible); err == nil {
		t.Fatal("world-accessible state directory unexpectedly accepted")
	}
}

func TestPersistentGroupStoreRejectsWorldAccessibleStateAndLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-de"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	inventory := groupInventoryFixture(groupID, model.EdgeSlotA, "epoch-de-a", "inventory-de-1", false)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
	statePath := store.groupStatePath(groupID)
	lockPath := statePath + ".lock"
	mustNoErr(t, os.Chmod(statePath, 0o666))
	if _, err := store.ReadGroupInventory(ctx, groupID); err == nil || !strings.Contains(err.Error(), "private regular file") {
		t.Fatalf("world-accessible state file was accepted: %v", err)
	}
	mustNoErr(t, os.Chmod(statePath, 0o600))
	mustNoErr(t, os.Chmod(lockPath, 0o666))
	if _, err := store.ReadGroupInventory(ctx, groupID); err == nil || !strings.Contains(err.Error(), "private regular file") {
		t.Fatalf("world-accessible lock file was accepted: %v", err)
	}
}

func TestPersistentGroupStoreRevalidatesChangedStateBytesAfterWarmRead(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-de"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	inventory := groupInventoryFixture(groupID, model.EdgeSlotA, "epoch-de-a", "inventory-de-1", false)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, inventory))
	if _, err := store.ReadGroupInventory(ctx, groupID); err != nil {
		t.Fatal(err)
	}
	path := store.groupStatePath(groupID)
	raw, err := os.ReadFile(path)
	mustNoErr(t, err)
	info, err := os.Stat(path)
	mustNoErr(t, err)
	tampered := bytes.Replace(raw, []byte("inventory-de-1"), []byte("inventory-de-2"), 1)
	testkit.Require(t, !(bytes.Equal(tampered, raw) || len(tampered) != len(raw)), "fixture must alter content without changing file size")
	mustNoErr(t, os.WriteFile(path, tampered, 0o600))
	mustNoErr(t, os.Chtimes(path, info.ModTime(), info.ModTime()))
	if _, err := store.ReadGroupInventory(ctx, groupID); err == nil {
		t.Fatalf("changed durable bytes bypassed validation: %v", err)
	}
}

func TestPersistentGroupStoreCacheObservesOtherWriterAndDoesNotLeakFailedMutations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	group := "edge-group-cache-test"
	store, _, _, _ := groupPromotionFixture(t, group, time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC))
	path := store.groupStatePath(group)
	before, err := store.readGroupState(path, group)
	mustNoErr(t, err)
	expected, _ := json.Marshal(before)
	failure := errors.New("failed before commit")
	err = store.withGroupState(ctx, group, true, func(state *persistentGroupState) error {
		state.Inventory.Generation = "uncommitted"
		state.Ledger[0].Bundle.Routes[0].Hostname = "mutated.example.test"
		state.Published.Bundle.Routes[0].Hostname = "mutated.example.test"
		state.Candidate.Bundle.Routes[0].Hostname = "mutated.example.test"
		return failure
	})
	testkit.Require(t, errors.Is(err, failure), err)
	after, err := store.readGroupState(path, group)
	actual, _ := json.Marshal(after)
	testkit.Requiref(t, !(err != nil || !bytes.Equal(expected, actual)), "failed transaction mutated cached state: %v", err)
	other, err := OpenPersistentGroupStore(store.root)
	mustNoErr(t, err)
	next := cloneGroupInventorySnapshot(*before.Inventory)
	next.Sequence++
	next.Generation = "other-writer"
	mustNoErr(t, other.StoreGroupInventoryCAS(ctx, group, before.Inventory.Sequence, next))
	observed, err := store.ReadGroupInventory(ctx, group)
	if err != nil || observed.Generation != next.Generation || observed.Sequence != next.Sequence {
		t.Fatalf("cached read missed other writer: generation=%s sequence=%d err=%v", observed.Generation, observed.Sequence, err)
	}
	// Returned slices must also be isolated from the validated cache.
	observed.Instances[0].InstanceUID = "caller-mutation"
	again, err := store.ReadGroupInventory(ctx, group)
	testkit.Requiref(t, !(err != nil || again.Instances[0].InstanceUID == "caller-mutation"), "caller mutated cached inventory: %v", err)
}

func TestPersistentGroupStoreRejectsCandidateFromStaleInventory(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	groupID := "edge-group-country-us"
	store, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	first := groupInventoryFixture(groupID, model.EdgeSlotB, "epoch-us-b", "inventory-us-1", false)
	mustNoErr(t, store.StoreGroupInventoryCAS(ctx, groupID, 0, first))
	second := first
	second.Sequence = 2
	second.Generation = "inventory-us-2"
	reader := advancingInventoryReader{store: store, next: second}
	compiler := GroupShadowCompiler{Inventory: reader, Ledger: store}
	batch, err := compiler.Reconcile(ctx, routeIntentFixture(), []string{groupID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(batch.Failed != 1 || batch.Results[0].FailureCode != GroupShadowFailureLedgerCAS), "stale inventory candidate result = %+v", batch)
	if history, err := store.History(ctx, groupID); err != nil || len(history) != 0 {
		t.Fatalf("stale inventory candidate entered ledger: %+v, %v", history, err)
	}
	current, err := store.ReadGroupInventory(ctx, groupID)
	testkit.Requiref(t, !(err != nil || current.Sequence != 2 || current.Generation != second.Generation), "advanced inventory = %+v, %v", current, err)
}

type staticRouteIntentSource struct {
	snapshot model.EdgeRouteIntentSnapshot
	err      error
}

type advancingInventoryReader struct {
	store *PersistentGroupStore
	next  GroupInventorySnapshot
}

func (reader advancingInventoryReader) ReadGroupInventory(ctx context.Context, groupID string) (GroupInventorySnapshot, error) {
	current, err := reader.store.ReadGroupInventory(ctx, groupID)
	if err != nil {
		return GroupInventorySnapshot{}, err
	}
	if err := reader.store.StoreGroupInventoryCAS(ctx, groupID, current.Sequence, reader.next); err != nil {
		return GroupInventorySnapshot{}, err
	}
	return current, nil
}

func privateStateDir(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	mustNoErr(t, os.Chmod(root, 0o700))
	return root
}

func (source staticRouteIntentSource) FetchRouteIntents(context.Context) (model.EdgeRouteIntentSnapshot, error) {
	return source.snapshot, source.err
}

func TestPersistentGroupCacheFingerprintReadsSameSizeMutation(t *testing.T) {
	ctx := context.Background()
	group := "edge-group-fingerprint"
	store, _, _, _ := groupPromotionFixture(t, group, time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC))
	path := store.groupStatePath(group)
	if _, err := store.readGroupStateSnapshot(path, group, false); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	mustNoErr(t, err)
	raw, err := os.ReadFile(path)
	mustNoErr(t, err)
	// Preserve size and mtime: metadata-only cache validation would miss this.
	needle := []byte(`"revision":`)
	index := bytes.Index(raw, needle) + len(needle)
	testkit.Require(t, !(index < len(needle) || raw[index] < '0' || raw[index] > '9'), "revision not found")
	if raw[index] == '9' {
		raw[index] = '8'
	} else {
		raw[index]++
	}
	testkit.NoErr(t, os.WriteFile(path, raw, 0600))
	testkit.NoErr(t, os.Chtimes(path, before.ModTime(), before.ModTime()))
	if err = store.withGroupState(ctx, group, false, func(*persistentGroupState) error { return nil }); err == nil {
		t.Fatal("same-size durable corruption bypassed validation")
	}
}

func BenchmarkPersistentGroupReadFingerprint(b *testing.B) {
	// Exercise bounded bytes hashing directly, independently of route count.
	root := b.TempDir()
	testkit.NoErr(b, os.Chmod(root, 0700))
	path := filepath.Join(root, "state")
	raw := bytes.Repeat([]byte(" "), 8<<20)
	raw[0] = '{'
	raw[len(raw)-1] = '}'
	testkit.NoErr(b, os.WriteFile(path, raw, 0600))
	store, err := OpenPersistentGroupStore(root)
	testkit.NoErr(b, err)
	store.cacheValidatedGroupState("group", sha256.Sum256(raw), persistentGroupState{GroupID: "group"})
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.readGroupStateSnapshot(path, "group", false); err != nil {
			b.Fatal(err)
		}
	}
}
