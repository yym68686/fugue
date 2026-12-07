//go:build linux || darwin

package observability

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
	path := filepath.Join(owner.directory, cohortSeedFilename(binding))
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
	if err := owner.stageCohortSeed(t.Context(), other); err != nil {
		t.Fatalf("could not stage another exact binding: %v", err)
	}
	existing, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, existing) {
		t.Fatalf("previously staged seed was changed: %v", err)
	}
	newRaw, err := owner.readStagedCohortSeed(other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeCohortSeed(newRaw, binding); err == nil {
		t.Fatal("read another node incarnation's progress as the original binding")
	}
}

func TestLogCheckpointSeedRequiresDrainedRetainedJournal(t *testing.T) {
	ctx := t.Context()
	lease, owner, _, binding := cohortSeedFixture(t, time.Now().UTC())
	journal := filepath.Join(owner.directory, "journal")
	const budget = 8 << 20
	seed := filepath.Join(owner.directory, cohortSeedFilename(binding))
	assertNoSeed := func(dir string, want string) {
		t.Helper()
		err := owner.stageDrainedCohortSeed(ctx, binding, dir, budget)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("staging should fail with %q: %v", want, err)
		}
		if _, err := os.Stat(seed); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rejected staging left a visible seed: %v", err)
		}
	}
	assertNoSeed(owner.directory, "original retained journal")
	assertNoSeed(journal, "verify predecessor journal drain")
	if _, err := os.Stat(journal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging fabricated an empty journal: %v", err)
	}
	if err := os.Mkdir(journal, 0700); err != nil {
		t.Fatal(err)
	}
	spool, err := openLogSpool(journal, budget)
	if err != nil {
		t.Fatal(err)
	}
	assertNoSeed(journal, "verify predecessor journal drain")
	if err := errors.Join(spool.append([]byte("[]")), spool.close()); err != nil {
		t.Fatal(err)
	}
	assertNoSeed(journal, "unconfirmed predecessor journal batches")
	spool, err = openLogSpool(journal, budget)
	if err != nil {
		t.Fatal(err)
	}
	receipt, _, err := spool.head()
	if err != nil || receipt == "" {
		_ = spool.close()
		t.Fatalf("missing pending batch: %v", err)
	}
	if err := errors.Join(spool.ack(receipt), spool.close()); err != nil {
		t.Fatal(err)
	}
	holder := "replacement"
	lease.lease.Spec.HolderIdentity = &holder
	assertNoSeed(journal, "released")
	holder = ""
	for range 2 {
		if err := owner.stageDrainedCohortSeed(ctx, binding, journal, budget); err != nil {
			t.Fatal(err)
		}
	}
	if lease.lease.ResourceVersion != binding.ResourceVersion {
		t.Fatal("staging rewrote the predecessor Lease")
	}
}

func TestLogCheckpointStagesOtherNodesWithAnExplicitStorageBound(t *testing.T) {
	_, owner, _, binding := cohortSeedFixture(t, time.Now().UTC())
	ctx := t.Context()
	first := binding
	if err := owner.stageCohortSeed(ctx, first); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < logCheckpointMaxCohorts; i++ {
		binding.NodeName = fmt.Sprintf("cohort-%d", i)
		binding.NodeUID = types.UID(fmt.Sprintf("node-uid-%d", i))
		if err := owner.stageCohortSeed(ctx, binding); err != nil {
			t.Fatalf("node %d could not stage independently: %v", i, err)
		}
		raw, err := owner.readStagedCohortSeed(binding)
		if _, decodeErr := decodeCohortSeed(raw, binding); err != nil || decodeErr != nil {
			t.Fatalf("independent slot was not bound to node %d: read=%v decode=%v", i, err, decodeErr)
		}
	}
	binding.NodeName = "over-capacity"
	if err := owner.stageCohortSeed(ctx, binding); err == nil {
		t.Fatal("unbounded seed storage")
	}
	if err := owner.stageCohortSeed(ctx, first); err != nil {
		t.Fatalf("full storage stopped readback of an exact committed seed: %v", err)
	}
}

type seedNodeLookup func() *corev1.Node

func (get seedNodeLookup) Get(context.Context, string, metav1.GetOptions) (*corev1.Node, error) {
	return get(), nil
}

func TestLogCheckpointCohortPreparationIsInertAndCASFenced(t *testing.T) {
	now := time.Now().UTC()
	lease, owner, state, binding := cohortSeedFixture(t, now)
	if err := owner.stageCohortSeed(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	empty := ""
	const receiverUID types.UID = "reserved-receiver"
	reservation := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
		Name: "cohort-cursor", UID: receiverUID, ResourceVersion: "1",
	}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &empty}}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: binding.NodeName, UID: binding.NodeUID}}
	for _, test := range []string{"valid", "wrong reservation", "node replaced", "predecessor changed", "CAS failure", "aliased volume", "already owned", "occupied disk"} {
		t.Run(test, func(t *testing.T) {
			api := &checkpointLeaseAPI{lease: reservation.DeepCopy(), revision: 1}
			receiver, err := newLogCheckpoint(api, "system", reservation.Name)
			if err != nil {
				t.Fatal(err)
			}
			receiver.directory = t.TempDir()
			ownerBackup := *owner
			uid, calls := receiverUID, 0
			switch test {
			case "wrong reservation":
				uid = "replacement"
			case "predecessor changed":
				ownerBackup.client = advancingSeedLease{checkpointLeaseAPI: lease, gets: new(int)}
			case "CAS failure":
				api.updateErr = errors.New("disconnected before commit")
			case "aliased volume":
				receiver.directory = filepath.Join(owner.directory, "alias")
				if err := os.Symlink(owner.directory, receiver.directory); err != nil {
					t.Fatal(err)
				}
			case "already owned":
				holder := "different-collector"
				api.lease.Spec.HolderIdentity = &holder
			case "occupied disk":
				if err := os.WriteFile(filepath.Join(receiver.directory, "positions-a.json"), []byte("different existing progress"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			nodes := seedNodeLookup(func() *corev1.Node {
				calls++
				got := node.DeepCopy()
				if test == "node replaced" && calls > 1 {
					got.UID = "replacement"
				}
				return got
			})
			err = receiver.prepareCohortReceiver(t.Context(), &ownerBackup, nodes, uid, binding)
			if test != "valid" {
				if err == nil || api.lease.ResourceVersion != "1" || api.lease.Annotations[logCheckpointSeedPointerAnnotation] != "" {
					t.Fatalf("failed condition committed receiver state: %v", err)
				}
				if test == "CAS failure" {
					api.updateErr = nil
					if err := receiver.prepareCohortReceiver(t.Context(), &ownerBackup, nodes, uid, binding); err != nil {
						t.Fatalf("same seed cannot resume after failed CAS: %v", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			rv := api.lease.ResourceVersion
			if err := receiver.prepareCohortReceiver(t.Context(), &ownerBackup, nodes, uid, binding); err != nil || api.lease.ResourceVersion != rv {
				t.Fatalf("idempotent preparation changed the reservation: %v", err)
			}
			if _, err := receiver.readCommittedCheckpoint(api.lease); err == nil {
				t.Fatal("old binary's normal checkpoint decoder authorized the prepared pointer")
			}
			raw, err := receiver.readDiskCheckpoint(api.lease.Annotations[logCheckpointSeedPointerAnnotation])
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := decodeLogCheckpoint(string(raw))
			if err != nil || !reflect.DeepEqual(decoded, state) {
				t.Fatalf("wrong receiver positions: %v", err)
			}
			if _, acquired, err := receiver.acquire(t.Context(), now); err != nil || acquired || api.lease.ResourceVersion != rv {
				t.Fatalf("staged progress authorized collection: acquired=%t err=%v", acquired, err)
			}
			if lease.lease.ResourceVersion != binding.ResourceVersion {
				t.Fatal("preparation modified the predecessor")
			}
		})
	}
}

func TestLogCheckpointReceiverImportsExactBytesWithoutPredecessorVolume(t *testing.T) {
	now := time.Now().UTC()
	parentAPI, owner, original, binding := cohortSeedFixture(t, now)
	seed, err := owner.makeCohortSeed(t.Context(), binding)
	if err != nil {
		t.Fatal(err)
	}
	// Model a receiver on another node: only the live predecessor Lease
	// and the transferred bytes are available here, not its volume.
	owner.directory = ""
	empty := ""
	const uid types.UID = "other-node-receiver"
	reservation := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "receiver", UID: uid, ResourceVersion: "1"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &empty},
	}
	api := &checkpointLeaseAPI{lease: reservation, revision: 1}
	receiver, err := newLogCheckpoint(api, "system", reservation.Name)
	if err != nil {
		t.Fatal(err)
	}
	receiver.directory = t.TempDir()
	nodes := seedNodeLookup(func() *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: binding.NodeName, UID: binding.NodeUID}}
	})
	importSeed := func(raw []byte) error {
		return receiver.prepareImportedCohort(t.Context(), owner, nodes, uid, binding, raw)
	}
	if err := importSeed(append(bytes.Clone(seed), ' ')); err == nil || api.revision != 1 {
		t.Fatal("altered import became part of the receiver reservation")
	}
	owner.client = advancingSeedLease{checkpointLeaseAPI: parentAPI, gets: new(int)}
	if err := importSeed(seed); err == nil || api.revision != 1 {
		t.Fatal("racing predecessor authorized an import")
	}
	owner.client = parentAPI
	if err := importSeed(seed); err != nil {
		t.Fatal(err)
	}
	raw, err := receiver.readDiskCheckpoint(api.lease.Annotations[logCheckpointSeedPointerAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeLogCheckpoint(string(raw))
	if err != nil || !reflect.DeepEqual(original, got) {
		t.Fatalf("cross-volume prepare did not preserve the checkpoint: %v", err)
	}
	if _, allowed, err := receiver.acquire(t.Context(), now); err != nil || allowed {
		t.Fatalf("import authorized collection: allowed=%t err=%v", allowed, err)
	}
	rv := api.revision
	if err := importSeed(seed); err != nil || api.revision != rv || parentAPI.lease.ResourceVersion != binding.ResourceVersion {
		t.Fatalf("repeat import was not an exact readback: %v", err)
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
