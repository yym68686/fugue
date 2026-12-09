package edgegroupfront

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/testkit"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

const (
	testActivationGroup  = "edge-group-country-us"
	testActivationCommit = "0123456789abcdef0123456789abcdef01234567"
	testActivationDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func TestActivationCASInitializesPromotesAndRollsBackOneGroup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	initial, err := ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "bundle-a", 0), now)
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(initial.PreviousExists || initial.Current.Generation != 1 || initial.Current.ActiveSlot != "a" || initial.Current.GroupID != testActivationGroup), "unexpected initial activation: %+v", initial)
	promoted, err := ApplyActivationCAS(path, activationRequest(ActivationOperationPromote, 1, "a", "b", "bundle-b", 0), now.Add(time.Minute))
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(!promoted.PreviousExists || promoted.Previous == nil || promoted.Previous.Generation != 1 || promoted.Current.Generation != 2 || promoted.Current.ActiveSlot != "b"), "unexpected promotion receipt: %+v", promoted)
	rolledBack, err := ApplyActivationCAS(path, activationRequest(ActivationOperationRollback, 2, "b", "a", "bundle-a", 2), now.Add(2*time.Minute))
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(rolledBack.Current.Generation != 3 || rolledBack.Current.ActiveSlot != "a" || rolledBack.Current.RollbackOfGeneration != 2), "unexpected rollback receipt: %+v", rolledBack)
	state, exists, err := ReadActivationState(path)
	testkit.Requiref(t, !(err != nil || !exists || state != rolledBack.Current), "persisted state=%+v exists=%t err=%v, want %+v", state, exists, err, rolledBack.Current)
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("activation state mode=%v err=%v", info.Mode().Perm(), err)
	}
}

func TestActivationCASJoinsExistingFenceOnlyOnAnAbsentFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Now().UTC()
	request := activationRequest(ActivationOperationInit, 0, "a", "a", "verified-member-bundle", 0)
	request.GroupID, request.InitialGeneration = "cell-member-test", 7
	receipt, err := ApplyActivationCAS(path, request, now)
	testkit.Require(t, !(err != nil || receipt.PreviousExists || receipt.Current.Generation != 7 || receipt.Current.PreviousSlot != ""), "fresh member did not join exact established fence", receipt, err)
	for _, generation := range []uint64{1, 7, 8} {
		request.InitialGeneration = generation
		if _, err := ApplyActivationCAS(path, request, now); !errors.Is(err, ErrActivationCASConflict) {
			t.Fatal("initialization rebased existing activation", generation, err)
		}
	}
	promote := activationRequest(ActivationOperationPromote, 7, "a", "b", "next-bundle", 0)
	promote.GroupID = request.GroupID
	promote.InitialGeneration = 9
	testkit.WantErr(t, testkit.Err(ApplyActivationCAS(path, promote, now)), "promotion accepted an initialization fence")
	promote.InitialGeneration = 0
	receipt, err = ApplyActivationCAS(path, promote, now)
	testkit.Require(t, !(err != nil || receipt.Current.Generation != 8), "joined member lost normal monotonic CAS", receipt, err)
	request.InitialGeneration = ^uint64(0)
	testkit.WantErr(t, testkit.Err(ApplyActivationCAS(filepath.Join(t.TempDir(), "activation.json"), request, now)), "initialization exhausted the fencing counter")
}

func TestActivationCASAllowsExactlyOneConcurrentGroupTransition(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "bundle-a", 0), now)))
	request := activationRequest(ActivationOperationPromote, 1, "a", "b", "bundle-b", 0)
	var wait sync.WaitGroup
	results := make(chan error, 2)
	for index := 0; index < 2; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := ApplyActivationCAS(path, request, now.Add(time.Minute))
			results <- err
		}()
	}
	wait.Wait()
	close(results)
	succeeded, conflicted := 0, 0
	for err := range results {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, ErrActivationCASConflict):
			conflicted++
		default:
			t.Fatalf("unexpected concurrent CAS error: %v", err)
		}
	}
	testkit.Requiref(t, !(succeeded != 1 || conflicted != 1), "concurrent CAS succeeded=%d conflicted=%d", succeeded, conflicted)
}

func TestNeutralCellActivationPreservesExactCASAndRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Now().UTC()
	request := activationRequest(ActivationOperationInit, 0, "a", "a", "bundle-a", 0)
	request.GroupID = "cell-public-a"
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, request, now)))
	request = activationRequest(ActivationOperationPromote, 1, "a", "b", "bundle-b", 0)
	request.GroupID = "cell-public-b"
	if _, err := ApplyActivationCAS(path, request, now.Add(time.Second)); !errors.Is(err, ErrActivationCASConflict) {
		t.Fatal("another neutral cell bypassed the exact authority CAS", err)
	}
	request.GroupID = "cell-public-a"
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, request, now.Add(time.Second))))
	request = activationRequest(ActivationOperationRollback, 2, "b", "a", "bundle-a", 2)
	request.GroupID = "cell-public-a"
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, request, now.Add(2*time.Second))))
	if slot, state, err := readActiveSlot(path, "cell-public-a"); err != nil || slot != "a" || state.Generation != 3 {
		t.Fatal("neutral cell did not retain verified rollback state", slot, state, err)
	}
}

func TestReadActiveSlotRejectsAnotherGroupAndPreservesLastGoodActivation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "b", "b", "bundle-b", 0), now)))
	if slot, state, err := readActiveSlot(path, testActivationGroup); err != nil || slot != "b" || state == nil || state.Generation != 1 {
		t.Fatalf("read activation slot=%q state=%+v err=%v", slot, state, err)
	}
	testkit.WantErr(t, testkit.Err2(readActiveSlot(path, "edge-group-country-de")), "front accepted another group's activation state")
	service := NewService(Config{}, nil)
	cfg := Config{EdgeGroupID: testActivationGroup, ActiveSlotFile: path, DefaultSlot: "a", RequireActivationState: true,
		Slots: map[string]SlotTargets{"a": {}, "b": {}}}
	testkit.Equal(t, service.activeSlot(cfg), "b", "front did not load activation state, slot")
	testkit.NoErr(t, os.WriteFile(path, []byte("a\n"), 0o600))
	testkit.Equal(t, service.activeSlot(cfg), "b", "plain slot file bypassed required activation CAS, slot")
}

func TestActivationHealthBindsFrontToExactWorkerAndBundle(t *testing.T) {
	service := NewService(Config{}, nil)
	service.lastActivation = &ActivationState{
		Schema: ActivationStateSchemaV1, GroupID: testActivationGroup, Generation: 7, ActiveSlot: "b", PreviousSlot: "a",
		BundleGeneration: "bundle-b", WorkerSourceCommit: testActivationCommit, WorkerImageDigest: testActivationDigest,
		Authority: ActivationAuthority, Operation: ActivationOperationPromote, Reason: "promote tested group slot", UpdatedAt: time.Now().UTC(),
	}
	recorder := httptest.NewRecorder()
	service.writeActivationHealth(recorder, "b", "127.0.0.1:28443")
	var payload map[string]any
	testkit.NoErr(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
	testkit.Requiref(t, !(payload["active_slot"] != "b" || payload["activation_generation"] != float64(7) || payload["bundle_generation"] != "bundle-b" ||
		payload["worker_source_commit"] != testActivationCommit || payload["worker_image_digest"] != testActivationDigest || payload["route_authority"] != ActivationAuthority), "front health is not bound to activation state: %v", payload)
}

func TestActiveSlotWithActivationRefreshesMetadataAfterCASSwitch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, activationRequest(ActivationOperationInit, 0, "a", "a", "bundle-a", 0), now)))
	service := NewService(Config{}, nil)
	service.lastActivation = &ActivationState{ActiveSlot: "a", Generation: 1, GroupID: testActivationGroup}
	cfg := Config{EdgeGroupID: testActivationGroup, ActiveSlotFile: path, DefaultSlot: "a", RequireActivationState: true,
		Slots: map[string]SlotTargets{"a": {}, "b": {}}}
	testkit.NoErr(t, testkit.Err(ApplyActivationCAS(path, activationRequest(ActivationOperationPromote, 1, "a", "b", "bundle-b", 0), now.Add(time.Minute))))
	slot, activation := service.activeSlotWithActivation(cfg)
	testkit.Requiref(t, !(slot != "b" || activation == nil || activation.ActiveSlot != "b" || activation.Generation != 2 || activation.BundleGeneration != "bundle-b"), "active slot evidence was not refreshed atomically: slot=%q activation=%+v", slot, activation)
}

func TestFrontFailsClosedBeforeBindingPortsWithoutRequiredActivationState(t *testing.T) {
	service := NewService(Config{
		HTTPListenAddr: "127.0.0.1:0", HTTPMode: HTTPModeRedirect,
		EdgeGroupID: testActivationGroup, ActiveSlotFile: filepath.Join(t.TempDir(), "missing.json"), DefaultSlot: "a",
		RequireActivationState: true,
		Slots:                  map[string]SlotTargets{"a": {}, "b": {}},
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := service.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("front unexpectedly started without its required group activation state")
	}
}

func activationRequest(operation string, expectedGeneration uint64, expectedSlot, targetSlot, bundle string, rollbackOf uint64) ActivationCASRequest {
	return ActivationCASRequest{
		GroupID: testActivationGroup, ExpectedGeneration: expectedGeneration, ExpectedSlot: expectedSlot, TargetSlot: targetSlot,
		BundleGeneration: bundle, WorkerSourceCommit: testActivationCommit, WorkerImageDigest: testActivationDigest,
		Operation: operation, RollbackOfGeneration: rollbackOf, Reason: "edge group activation test",
	}
}
