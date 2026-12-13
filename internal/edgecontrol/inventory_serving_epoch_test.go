package edgecontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestInventoryServingEpochRejectsUnboundOrMutatedObservations(t *testing.T) {
	now, group := time.Now().UTC().Truncate(time.Second), "cell-provenance-test"
	store := testkit.Must(OpenPersistentGroupStore(privateStateDir(t)))(t)
	storeInventoryEpoch(t, store, group, "node-a", strings.Repeat("a", 40), 7, 2, now)
	snapshot := storeInventoryEpoch(t, store, group, "node-b", strings.Repeat("b", 40), 7, 2, now)
	for name, change := range map[string]func(*GroupInventorySnapshot){
		"missing original epoch": func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ServingEpoch = nil },
		"old fence":              func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ServingEpoch.FenceSequence-- },
		"future fence":           func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ServingEpoch.FenceSequence++ },
		"foreign slot":           func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ServingEpoch.Slot = "a" },
		"minimum":                func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ServingEpoch.MinHealthyInstances-- },
		"foreign cell": func(s *GroupInventorySnapshot) {
			s.verifiedProducer.Observations[0].ServingEpoch.GroupID = "cell-other"
		},
		"code audit": func(s *GroupInventorySnapshot) {
			s.verifiedProducer.Observations[0].ServingEpoch.ReleaseEpoch = "other-code"
		},
		"domain": func(s *GroupInventorySnapshot) {
			s.verifiedProducer.Observations[0].ServingEpoch.FaultDomainID = "other-host"
		},
		"pool": func(s *GroupInventorySnapshot) {
			s.verifiedProducer.Observations[0].ServingEpoch.EdgePoolID = "other-pool"
		},
		"instance":   func(s *GroupInventorySnapshot) { s.Instances[0].InstanceUID = "foreign" },
		"generation": func(s *GroupInventorySnapshot) { s.Generation = "unbound" },
		"expired observation": func(s *GroupInventorySnapshot) {
			s.verifiedProducer.Observations[0].ObservedAt = now.Add(-maxInventoryHeartbeatTTL)
		},
		"future observation": func(s *GroupInventorySnapshot) { s.verifiedProducer.Observations[0].ObservedAt = now.Add(time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			copy := cloneGroupInventorySnapshot(snapshot)
			change(&copy)
			testkit.WantErr(t, testkit.Err(validateGroupInventory(group, copy, false, now)), "mutated evidence supplied quorum")
		})
	}
	if view, err := validateGroupInventory(group, snapshot, false, now); err != nil || len(view.servingEdgeIDs) != 2 {
		t.Fatal("mutating a read corrupted retained original epochs", view, err)
	}
}

func TestInventoryMissingPersistedEpochWaitsForFreshProducersAndPreservesLKG(t *testing.T) {
	ctx, now, group := context.Background(), time.Now().UTC().Truncate(time.Second), "cell-upgrade-test"
	root := privateStateDir(t)
	store, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	codeA, codeB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	storeInventoryEpoch(t, store, group, "node-a", codeA, 7, 2, now)
	storeInventoryEpoch(t, store, group, "node-b", codeB, 7, 2, now)
	signer := &fixtureGroupSigner{keys: map[string][]byte{group: bytes.Repeat([]byte{0x45}, 32)}, validFor: time.Hour}
	compiler := GroupShadowCompiler{Inventory: store, Ledger: store, Now: func() time.Time { return now }, InventoryMaxAge: GroupInventoryHeartbeatMaxAge}
	publisher := GroupAuthorityPublisher{Store: store, Signer: signer, Now: func() time.Time { return now }}
	intent := routeIntentFixture()
	intent.Routes = intent.Routes[:1]
	intent.TLSAllowlist = intent.TLSAllowlist[1:]
	compiled, err := compiler.Reconcile(ctx, intent, []string{group})
	testkit.Require(t, !(err != nil || compiled.Succeeded != 1), "initial compilation failed", compiled, err)
	if result, err := publisher.Publish(ctx, compiled); err != nil || result.Published != 1 {
		t.Fatal("initial publication failed", result, err)
	}
	before, err := store.ReadGroupAuthority(ctx, group)
	testkit.Require(t, !(err != nil || !before.PublishedExists), err)
	// This is the old on-disk schema: the optional original epoch is absent.
	testkit.NoErr(t, store.withGroupState(ctx, group, true, func(state *persistentGroupState) error {
		for i := range state.InventoryProducer.Observations {
			state.InventoryProducer.Observations[i].ServingEpoch = nil
		}
		return nil
	}))
	store, err = OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	compiler.Inventory, compiler.Ledger, publisher.Store = store, store, store
	for reports := 0; reports < 2; reports++ {
		if reports == 1 {
			storeInventoryEpoch(t, store, group, "node-a", codeA, 7, 2, now)
		}
		compiled, err = compiler.Reconcile(ctx, intent, []string{group})
		testkit.Require(t, !(err != nil || compiled.Failed != 1), "missing original epoch inferred from latest writer", compiled, err)
		if result, err := publisher.Publish(ctx, compiled); err != nil || result.Published != 0 || result.Failed != 1 {
			t.Fatal("incomplete inventory published", result, err)
		}
		after, err := store.ReadGroupAuthority(ctx, group)
		testkit.Require(t, !(err != nil || !reflect.DeepEqual(after.Published, before.Published)), "waiting for fresh producers changed positive LKG", err)
	}
	storeInventoryEpoch(t, store, group, "node-b", codeB, 7, 2, now)
	compiled, err = compiler.Reconcile(ctx, intent, []string{group})
	testkit.Require(t, !(err != nil || compiled.Succeeded != 1), "fresh evidence failed recovery", compiled, err)
	if result, err := publisher.Publish(ctx, compiled); err != nil || result.Failed != 0 {
		t.Fatal("fresh publication did not recover", result, err)
	}
}

func storeInventoryEpoch(t *testing.T, store *PersistentGroupStore, group, node, code string, fence uint64, minimum int, now time.Time) GroupInventorySnapshot {
	t.Helper()
	ctx := context.Background()
	sequence, generation := uint64(0), uint64(0)
	if previous, err := store.ReadGroupInventory(ctx, group); err == nil {
		sequence = previous.Sequence
	}
	if producer, found, err := store.ReadGroupInventoryProducerState(ctx, group); err != nil {
		t.Fatal(err)
	} else if found {
		generation = producer.Generation
	}
	h := authorityInventoryHeartbeatFixture(group, node, sequence, generation+1, now, fmt.Sprintf("original-serving-epoch-%s-%d", node, generation+1))
	h.FaultDomainID, h.EdgePoolID = "host-"+node, "pool-"+node
	h.Inventory.FaultDomainID, h.Inventory.EdgePoolID = h.FaultDomainID, h.EdgePoolID
	h.Inventory.ActiveEpoch.FaultDomainID, h.Inventory.ActiveEpoch.EdgePoolID = h.FaultDomainID, h.EdgePoolID
	h.Inventory.ActiveEpoch.ReleaseEpoch, h.Inventory.ActiveEpoch.FenceSequence, h.Inventory.ActiveEpoch.MinHealthyInstances = code, fence, minimum
	h.Inventory.Instances[0].ReleaseEpoch = code
	h.Inventory.Instances[0].FaultDomainID, h.Inventory.Instances[0].EdgePoolID = h.FaultDomainID, h.EdgePoolID
	id := GroupInventoryProducerIdentity{CredentialID: "credential-" + node, TokenID: "token-" + node, NodeID: node, GroupID: group}
	stored := testkit.Must(store.StoreGroupInventoryProducerHeartbeat(ctx, id, h, now))(t)
	snapshot := testkit.Must(store.ReadGroupInventory(ctx, group))(t)
	testkit.Require(t, groupInventorySemanticDigest(stored) == groupInventorySemanticDigest(snapshot), "heartbeat receipt and compiler disagree about authenticated inventory")
	return snapshot
}

func TestInventoryServingEpochCountsMixedCodeWithoutHeartbeatOrderChurn(t *testing.T) {
	ctx, now, group := context.Background(), time.Now().UTC().Truncate(time.Second), "cell-epoch-test"
	root := privateStateDir(t)
	store, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	codeA, codeB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	storeInventoryEpoch(t, store, group, "node-a", codeA, 7, 2, now)
	snapshot := storeInventoryEpoch(t, store, group, "node-b", codeB, 7, 2, now)
	view, err := validateGroupInventory(group, snapshot, false, now)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(view.servingEdgeIDs, []string{"node-a", "node-b"})), "mixed code lost physical quorum", view, err)
	digest := groupInventorySemanticDigest(snapshot)
	compiler := GroupShadowCompiler{Inventory: store, Ledger: store, Now: func() time.Time { return now.Add(time.Second) }}
	intent := routeIntentFixture()
	intent.Routes = intent.Routes[:1]
	intent.TLSAllowlist = intent.TLSAllowlist[1:]
	initial, err := compiler.Reconcile(ctx, intent, []string{group})
	testkit.Require(t, !(err != nil || initial.Succeeded != 1), "initial mixed-code compilation failed", initial, err)
	for _, node := range []string{"node-a", "node-b", "node-a"} {
		code := codeA
		if node == "node-b" {
			code = codeB
		}
		snapshot = storeInventoryEpoch(t, store, group, node, code, 7, 2, now.Add(time.Second))
		testkit.Equal(t, groupInventorySemanticDigest(snapshot), digest)
		compiled, err := compiler.Reconcile(ctx, intent, []string{group})
		testkit.Require(t, !(err != nil || compiled.Succeeded != 1 || compiled.Results[0].BundleGeneration != initial.Results[0].BundleGeneration || compiled.Results[0].LedgerSequence != initial.Results[0].LedgerSequence), "heartbeat order changed immutable route candidate", compiled, err)
	}
	restarted, err := OpenPersistentGroupStore(root)
	mustNoErr(t, err)
	snapshot, err = restarted.ReadGroupInventory(ctx, group)
	mustNoErr(t, err)
	if view, err := validateGroupInventory(group, snapshot, false, now.Add(2*time.Second)); err != nil || len(view.servingEdgeIDs) != 2 || groupInventorySemanticDigest(snapshot) != digest {
		t.Fatal("restart lost authenticated original epochs", view, err)
	}
	status, err := restarted.ReadGroupAuthorityStatus(ctx, group)
	testkit.Require(t, !(err != nil || groupInventorySemanticDigest(status.Inventory) != digest), "cached status lost original producer provenance", err)
	stage, err := restarted.ReadGroupCandidateStage(ctx, group)
	testkit.Require(t, !(err != nil || groupInventorySemanticDigest(stage.Inventory) != digest), "candidate stage lost original producer provenance", err)
	raw, _ := json.Marshal(snapshot)
	var network GroupInventorySnapshot
	mustNoErr(t, json.Unmarshal(raw, &network))
	testkit.WantErr(t, testkit.Err(validateGroupInventory(group, network, false, now.Add(2*time.Second))), "network copy supplied mixed-code quorum without local provenance")
	testkit.WantErr(t, testkit.Err(validateGroupInventory(group, snapshot, false, now.Add(maxInventoryHeartbeatTTL+2*time.Second))), "reading retained snapshot renewed producer evidence")
	// A genuine per-node code update remains an observable inventory change.
	snapshot = storeInventoryEpoch(t, store, group, "node-a", strings.Repeat("c", 40), 7, 2, now.Add(3*time.Second))
	if _, err := validateGroupInventory(group, snapshot, false, now.Add(3*time.Second)); err != nil || groupInventorySemanticDigest(snapshot) == digest {
		t.Fatal("new node revision was hidden or lost quorum", err)
	}
}

func TestInventoryServingEpochRejectsOtherMembersOriginalFence(t *testing.T) {
	now, group := time.Now().UTC().Truncate(time.Second), "cell-fence-test"
	store := testkit.Must(OpenPersistentGroupStore(privateStateDir(t)))(t)
	code := strings.Repeat("a", 40)
	storeInventoryEpoch(t, store, group, "node-a", code, 7, 2, now)
	snapshot := storeInventoryEpoch(t, store, group, "node-b", code, 8, 2, now.Add(time.Second))
	testkit.WantErr(t, testkit.Err(validateGroupInventory(group, snapshot, false, now.Add(time.Second))), "fence7 evidence counted toward fence8 quorum")
	snapshot = storeInventoryEpoch(t, store, group, "node-a", code, 8, 2, now.Add(2*time.Second))
	if view, err := validateGroupInventory(group, snapshot, false, now.Add(2*time.Second)); err != nil || len(view.servingEdgeIDs) != 2 {
		t.Fatal("fresh original-fence observations did not restore quorum", view, err)
	}
}

func TestIndependentMemberObservationNeverRenewsGroupAuthority(t *testing.T) {
	ctx, now, group := context.Background(), time.Now().UTC().Truncate(time.Second), "edge-group-independent"
	root := privateStateDir(t)
	codeA, codeB := strings.Repeat("a", 40), strings.Repeat("b", 40)
	store := testkit.Must(OpenPersistentGroupStoreWithOptions(root, PersistentGroupStoreOptions{NodeWorkerGroup: group}))(t)
	storeInventoryEpoch(t, store, group, "member", codeA, 7, 1, now)
	active := storeInventoryEpoch(t, store, group, "leader", codeB, 12, 1, now)
	seen := storeInventoryEpoch(t, store, group, "member", codeA, 8, 1, now.Add(time.Second))
	if seen.ActiveEpoch != active.ActiveEpoch || groupInventorySemanticDigest(active) != groupInventorySemanticDigest(seen) || seen.Sequence != active.Sequence+1 {
		t.Fatal("member heartbeat changed group authority or was not stored")
	}
	// An old binary must still load the aggregate with its existing rules.
	reader := testkit.Must(OpenPersistentGroupStore(root))(t)
	snapshot := testkit.Must(reader.ReadGroupInventory(ctx, group))(t)
	view, err := validateGroupInventory(group, snapshot, false, now.Add(time.Second))
	if err != nil || !reflect.DeepEqual(view.servingEdgeIDs, []string{"leader"}) {
		t.Fatal("an independent original fence changed voting members", view, err)
	}
	var original GroupActiveEpoch
	for _, o := range snapshot.verifiedProducer.Observations {
		if o.NodeID == "member" {
			original = *o.ServingEpoch
		}
	}
	if original.FenceSequence != 8 || !snapshot.verifiedProducer.acceptsMemberObservation("member", original) {
		t.Fatal("latest member observation did not survive restart")
	}
	if snapshot.verifiedProducer.acceptsMemberObservation("foreign", original) {
		t.Fatal("lagging envelope enrolled an unknown member")
	}
	for _, change := range []func(*GroupActiveEpoch){
		func(e *GroupActiveEpoch) { e.FenceSequence-- },
		func(e *GroupActiveEpoch) { e.Slot = "other" },
		func(e *GroupActiveEpoch) { e.ReleaseEpoch = codeB },
		func(e *GroupActiveEpoch) { e.MinHealthyInstances++ },
		func(e *GroupActiveEpoch) { e.FaultDomainID = "other" },
	} {
		next := original
		change(&next)
		if snapshot.verifiedProducer.acceptsMemberObservation("member", next) {
			t.Fatal("accepted local regression, equivocation or scope change", next)
		}
	}
	stale := storeInventoryEpoch(t, store, group, "member", codeA, 8, 1, now.Add(maxInventoryHeartbeatTTL+time.Second))
	if _, err = validateGroupInventory(group, stale, false, now.Add(maxInventoryHeartbeatTTL+time.Second)); err == nil {
		t.Fatal("member renewed an expired group vote")
	}
}
