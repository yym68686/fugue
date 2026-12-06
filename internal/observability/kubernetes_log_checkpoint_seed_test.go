//go:build linux || darwin

package observability

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLogCheckpointCohortSeedPreservesUndiscoveredAndCompactedPositions(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	lease, owner, state, binding := cohortSeedFixture(t, now)
	seed, err := owner.makeCohortSeed(t.Context(), binding)
	if err != nil {
		t.Fatal(err)
	}
	if lease.lease.ResourceVersion != binding.ResourceVersion {
		t.Fatal("inert seed mutated the predecessor")
	}
	loaded, err := decodeCohortSeed(seed, binding)
	if err != nil || !reflect.DeepEqual(loaded, state) {
		t.Fatalf("seed lost exact or compacted state: %v", err)
	}
	c := kubernetesLogCollector{restored: loaded.Sources, replayFloor: loaded.ReplayFloor, replayFilter: loaded.ReplayFilter}
	if actual := c.restoreCursor("undiscovered-container", now.Add(time.Hour)); actual.Time.UnixNano() != state.Sources[logCheckpointKey("undiscovered-container")].Time ||
		len(actual.RecoveryBoundary) != 1 || !actual.RecoveringRotation {
		t.Fatal("handoff lost an undiscovered exact frontier or its boundary witness")
	}
	if actual := c.restoreCursor("compacted-container", now.Add(time.Hour)); actual.Time.UnixNano() != state.ReplayFloor || !actual.RecoveryUnproven {
		t.Fatal("handoff lost compacted membership or reset to the new lookback")
	}
	for label, change := range map[string]func(*logCheckpointSeedBinding){
		"lease incarnation": func(b *logCheckpointSeedBinding) { b.LeaseUID += "-new" },
		"lease revision":    func(b *logCheckpointSeedBinding) { b.ResourceVersion += "1" },
		"node name":         func(b *logCheckpointSeedBinding) { b.NodeName += "-new" },
		"node incarnation":  func(b *logCheckpointSeedBinding) { b.NodeUID += "-new" },
	} {
		t.Run(label, func(t *testing.T) {
			other := binding
			change(&other)
			if _, err := decodeCohortSeed(seed, other); err == nil {
				t.Fatal("seed accepted with another predecessor or cohort")
			}
		})
	}
	if _, err := decodeCohortSeed(append(bytes.Clone(seed), '\n'), binding); err == nil {
		t.Fatal("noncanonical seed accepted")
	}
	if _, err := decodeCohortSeed(bytes.Replace(seed, []byte(`"t":`), []byte(`"t":1`), 1), binding); err == nil {
		t.Fatal("altered progress accepted")
	}
}

func TestLogCheckpointCohortSeedRejectsLiveExpiredAndRacingPredecessor(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	lease, owner, _, binding := cohortSeedFixture(t, now)
	before := lease.lease.DeepCopy()
	for _, renewed := range []time.Time{now, now.Add(-2 * time.Minute)} {
		active, at := "previous-collector", metav1.NewMicroTime(renewed)
		lease.lease.Spec.HolderIdentity, lease.lease.Spec.RenewTime = &active, &at
		if _, err := owner.makeCohortSeed(t.Context(), binding); err == nil {
			t.Fatal("an active or merely expired owner must not authorize staging")
		}
	}
	lease.lease = before
	owner.client = advancingSeedLease{checkpointLeaseAPI: lease, gets: new(int)}
	if _, err := owner.makeCohortSeed(t.Context(), binding); err == nil {
		t.Fatal("staged a seed after the predecessor changed")
	}
	owner.client = lease
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := owner.makeCohortSeed(ctx, binding); err == nil {
		t.Fatal("staged a seed after cancellation")
	}
	unlock, err := owner.lockCheckpointDirectory()
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if _, err := owner.makeCohortSeed(t.Context(), binding); err == nil {
		t.Fatal("staged a seed while the predecessor held the checkpoint lock")
	}
}

func TestLogCheckpointCohortSeedPublishesOnePrivateSlot(t *testing.T) {
	lease, owner, state, binding := cohortSeedFixture(t, time.Now().UTC())
	path := filepath.Join(owner.directory, logCheckpointSeedFile)
	owner.client = advancingSeedLease{checkpointLeaseAPI: lease, gets: new(int), after: 2}
	if err := owner.stageCohortSeed(t.Context(), binding); err == nil {
		t.Fatal("published after the release changed during disk staging")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed staging has a visible seed: %v", err)
	}
	owner.client = lease
	for range 2 {
		if err := owner.stageCohortSeed(t.Context(), binding); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("seed not private: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeCohortSeed(raw, binding)
	if err != nil || !reflect.DeepEqual(state, got) {
		t.Fatalf("seed changed checkpoint: %v", err)
	}
	other := binding
	other.NodeUID = "different-node-uid"
	if err := owner.stageCohortSeed(t.Context(), other); err == nil {
		t.Fatal("overwrote the available seed slot with another cohort")
	}
	existing, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, existing) {
		t.Fatalf("previously staged seed was changed: %v", err)
	}
}

func cohortSeedFixture(t *testing.T, now time.Time) (*checkpointLeaseAPI, *logCheckpoint, logCheckpointState, logCheckpointSeedBinding) {
	t.Helper()
	lease := &checkpointLeaseAPI{}
	legacy := checkpointStore(t, lease)
	state, acquired, err := legacy.acquire(t.Context(), now)
	if err != nil || !acquired {
		t.Fatal(acquired, err)
	}
	lease.lease.UID = "lease-identity"
	legacy.lease.UID = lease.lease.UID
	if err := legacy.save(t.Context(), state, now, true); err != nil {
		t.Fatal(err)
	}
	owner := checkpointStore(t, lease)
	owner.directory = t.TempDir()
	if _, acquired, err = owner.acquire(t.Context(), now); err != nil || !acquired {
		t.Fatal(acquired, err)
	}
	state.Sources[logCheckpointKey("undiscovered-container")] = logCheckpointPosition{
		Time: now.Add(-10 * time.Minute).UnixNano(), Visited: now.Unix(),
		Boundary: map[string]int{logCheckpointKey("old-log-record"): 2},
	}
	state.ReplayFloor = now.Add(-15 * time.Minute).UnixNano()
	state.ReplayFilter = make([]byte, logCheckpointFilterBytes)
	logCheckpointMembership(state.ReplayFilter, logCheckpointKey("compacted-container"), true)
	if err := owner.save(t.Context(), state, now, true); err != nil {
		t.Fatal(err)
	}
	binding := logCheckpointSeedBinding{
		LeaseUID: lease.lease.UID, ResourceVersion: lease.lease.ResourceVersion,
		Pointer: lease.lease.Annotations[logCheckpointPointerAnnotation], NodeName: "cohort-a", NodeUID: "node-identity",
	}
	return lease, owner, state, binding
}

type advancingSeedLease struct {
	*checkpointLeaseAPI
	gets  *int
	after int
}

func (a advancingSeedLease) Get(ctx context.Context, name string, opts metav1.GetOptions) (*coordinationv1.Lease, error) {
	(*a.gets)++
	lease, err := a.checkpointLeaseAPI.Get(ctx, name, opts)
	if err != nil || lease == nil {
		return nil, errors.New("fixture could not read checkpoint")
	}
	if *a.gets > max(1, a.after) {
		lease.ResourceVersion += "1"
	}
	return lease, nil
}
