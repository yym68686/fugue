//go:build linux || darwin

package observability

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestLogCheckpointSkipsOnlyVerifiedUnchangedDiskUpdates(t *testing.T) {
	now := time.Now().UTC()
	ctx := t.Context()
	api := &checkpointLeaseAPI{}
	owner := checkpointStore(t, api)
	state, acquired, err := owner.acquire(ctx, now)
	if err != nil || !acquired {
		t.Fatal(acquired, err)
	}
	owner.directory = t.TempDir()
	owner.preReadBudget = 20 * time.Second
	if err := owner.save(ctx, state, now, false); err != nil {
		t.Fatal(err)
	}
	first := api.revision
	if err := owner.save(ctx, state, now.Add(5*time.Second), false); err != nil ||
		api.revision != first || owner.unchangedDiskSaves != 1 {
		t.Fatalf("identical bytes rewrote a valid Lease: revision=%d err=%v", api.revision, err)
	}
	slot, _, err := logCheckpointSlot(api.lease.Annotations[logCheckpointPointerAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(owner.directory, "positions-"+slot+".json")
	if err := os.WriteFile(filename, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := owner.save(ctx, state, now.Add(7*time.Second), false); err == nil ||
		api.revision != first || owner.unchangedDiskSaves != 1 {
		t.Fatal("a missing or corrupt committed file must not be hidden by skip")
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filename, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := owner.save(ctx, state, now.Add(41*time.Second), false); err != nil || api.revision != first+1 {
		t.Fatalf("due renewal did not perform CAS: revision=%d err=%v", api.revision, err)
	}
	if err := owner.save(ctx, state, now.Add(42*time.Second), true); err != nil || api.revision != first+2 ||
		api.lease.Spec.HolderIdentity == nil || *api.lease.Spec.HolderIdentity != "" {
		t.Fatalf("release did not perform CAS: revision=%d err=%v", api.revision, err)
	}
}

func TestLogCheckpointV2RetainsFullLegacyProgressWithCohortMetadata(t *testing.T) {
	now := time.Now().UTC()
	api, owner, state, binding := cohortSeedFixture(t, now)
	key := logCheckpointKey("full-source")
	position := logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix(), Boundary: map[string]int{}}
	state.Sources[key] = position
	position.Boundary[logCheckpointKey("first")] = 1
	base, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	const encodedEntryBytes = 48 // comma, quoted 43-byte hash, colon and single digit.
	for i := 0; i < (logCheckpointLimit-len(base))/encodedEntryBytes; i++ {
		position.Boundary[logCheckpointKey(strconv.Itoa(i))] = 1
	}
	v1, err := json.Marshal(state)
	if err != nil || len(v1) < logCheckpointLimit-100 || len(v1) > logCheckpointLimit {
		t.Fatalf("invalid legacy-bound fixture: bytes=%d err=%v", len(v1), err)
	}
	c := logCheckpointCohort{
		NodeName: binding.NodeName, NodeUID: binding.NodeUID,
		PredecessorName: owner.name, PredecessorUID: binding.LeaseUID, ReceiverName: "node-receiver",
		ReceiverUID: types.UID("receiver-uid"), Seed: strings.Repeat("a", 64),
	}
	state.Version, state.Cohorts = 2, map[string]logCheckpointCohort{c.NodeName: c}
	proposed, err := owner.stageCheckpointState(api.lease, binding.Pointer, state)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := owner.readDiskCheckpoint(proposed.Annotations[logCheckpointPointerAnnotation])
	if err != nil || len(v2) <= logCheckpointLimit {
		t.Fatalf("fixture did not exceed the legacy limit: bytes=%d err=%v", len(v2), err)
	}
	reloaded, err := decodeLogCheckpoint(string(v2))
	if err != nil || !reflect.DeepEqual(state, reloaded) {
		t.Fatalf("metadata cut into the exact progress: %v", err)
	}
	if _, err := decodeLogCheckpoint(string(v1) + strings.Repeat(" ", 100)); err == nil {
		t.Fatal("legacy annotation limit was widened")
	}
	if _, err := decodeLogCheckpoint(string(v2) + strings.Repeat(" ", 100)); err == nil {
		t.Fatal("v2 progress could grow into the next cohort's metadata budget")
	}
}

func TestLogCheckpointVolumeProbePreservesLiveFiles(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "positions-a.json")
	if err := os.WriteFile(name, []byte("already-committed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyLogCheckpointDirectory(dir); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(name); err != nil || string(raw) != "already-committed" {
		t.Fatalf("probe changed live data: %s %v", raw, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatalf("probe left scratch state: %v %v", files, err)
	}
	if err := VerifyLogCheckpointDirectory(filepath.Join(dir, "unmounted")); err == nil {
		t.Fatal("probe accepted a missing directory")
	}
}

func TestLogCheckpointCompatiblePredecessorRecoversFromActivatedSuccessor(t *testing.T) {
	ctx, now, api := t.Context(), time.Now().UTC(), &checkpointLeaseAPI{}
	legacy := checkpointStore(t, api)
	state, ok, err := legacy.acquire(ctx, now)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := legacy.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	compatible := checkpointStore(t, api)
	compatible.directory, compatible.writeLease = dir, true
	if _, ok, err = compatible.acquire(ctx, now); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := compatible.save(ctx, state, now, true); err != nil || api.lease.Annotations[logCheckpointPointerAnnotation] != "" {
		t.Fatalf("compatibility release changed the checkpoint format: %v", err)
	}
	disk := checkpointStore(t, api)
	disk.directory = dir
	if _, ok, err = disk.acquire(ctx, now); !ok || err != nil {
		t.Fatal(ok, err)
	}
	state.Sources[logCheckpointKey("acknowledged-after-activation")] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := disk.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	rollback := checkpointStore(t, api)
	rollback.directory, rollback.writeLease = dir, true
	got, ok, err := rollback.acquire(ctx, now)
	if !ok || err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("rollback did not adopt committed disk positions: %v %v %v", got, ok, err)
	}
	rollback.client = rejectCheckpointCommit{api, func(*coordinationv1.Lease) bool { return true }}
	pointer := api.lease.Annotations[logCheckpointPointerAnnotation]
	if err := rollback.save(ctx, got, now, false); err == nil || api.lease.Annotations[logCheckpointPointerAnnotation] != pointer {
		t.Fatalf("failed handoff changed durable position: %v", err)
	}
	rollback.client = api
	if err := rollback.save(ctx, got, now, true); err != nil {
		t.Fatal(err)
	}
	got, ok, err = checkpointStore(t, api).acquire(ctx, now)
	if !ok || err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("legacy collector did not receive exact progress: %v %v %v", got, ok, err)
	}
}

type rejectCheckpointCommit struct {
	*checkpointLeaseAPI
	reject func(*coordinationv1.Lease) bool
}

func (a rejectCheckpointCommit) Update(ctx context.Context, l *coordinationv1.Lease, opts metav1.UpdateOptions) (*coordinationv1.Lease, error) {
	if a.reject(l) {
		return nil, errors.New("injected API outage before accepting commit")
	}
	return a.checkpointLeaseAPI.Update(ctx, l, opts)
}

func TestLogCheckpointExternalizesWithoutLosingPriorProgress(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	api := &checkpointLeaseAPI{}
	key := logCheckpointKey("log")
	legacy := checkpointStore(t, api)
	state, ok, err := legacy.acquire(ctx, now)
	if err != nil || !ok {
		t.Fatalf("acquire legacy: %v %v", ok, err)
	}
	state.Sources[key] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := legacy.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	owner := checkpointStore(t, api)
	owner.directory = directory
	restored, ok, err := owner.acquire(ctx, now.Add(time.Second))
	if err != nil || !ok || restored.Sources[key].Time != now.UnixNano() {
		t.Fatalf("read exact predecessor position, got %v %v %v", restored, ok, err)
	}
	if err := owner.save(ctx, restored, now.Add(time.Second), false); err != nil {
		t.Fatal(err)
	}
	committed, _ := api.Get(ctx, owner.name, metav1.GetOptions{})
	if committed.Annotations[logCheckpointAnnotation] != "" || committed.Annotations[logCheckpointPointerAnnotation] == "" {
		t.Fatalf("active Lease must refer to disk without the legacy payload: %v", committed.Annotations)
	}
	withoutDisk := checkpointStore(t, api)
	if _, ok, err := withoutDisk.acquire(ctx, now.Add(70*time.Second)); err == nil || ok {
		t.Fatal("a legacy writer must fail closed on an external pointer")
	}
	restored.Sources[key] = logCheckpointPosition{Time: now.Add(time.Second).UnixNano(), Visited: now.Unix()}
	owner.client = rejectCheckpointCommit{api, func(l *coordinationv1.Lease) bool {
		return l.Annotations[logCheckpointPointerAnnotation] != committed.Annotations[logCheckpointPointerAnnotation]
	}}
	if err := owner.save(ctx, restored, now.Add(2*time.Second), false); err == nil {
		t.Fatal("expected CAS error after inactive-slot write")
	}
	successor := checkpointStore(t, api)
	successor.directory = directory
	got, ok, err := successor.acquire(ctx, now.Add(70*time.Second))
	if err != nil || !ok || got.Sources[key].Time != now.UnixNano() {
		t.Fatalf("restart must see last committed position, got %v %v %v", got, ok, err)
	}
	if err := owner.save(ctx, restored, now.Add(71*time.Second), false); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("stale writer was not fenced before touching disk: %v", err)
	}
	if err := successor.save(ctx, restored, now.Add(71*time.Second), true); err != nil {
		t.Fatal(err)
	}
	latest, _ := api.Get(ctx, successor.name, metav1.GetOptions{})
	slot, _, err := logCheckpointSlot(latest.Annotations[logCheckpointPointerAnnotation])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "positions-"+slot+".json"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	newOwner := checkpointStore(t, api)
	newOwner.directory = directory
	if _, acquired, err := newOwner.acquire(ctx, now.Add(72*time.Second)); acquired || err == nil {
		t.Fatal("corrupted selected checkpoint must not reset or silently fall back")
	}
}

func TestLogCheckpointExternalizedRequiresExistingLeaseAndExactVolume(t *testing.T) {
	api := &checkpointLeaseAPI{}
	ctx := t.Context()
	now := time.Now().UTC()
	newOwner := checkpointStore(t, api)
	newOwner.directory = t.TempDir()
	if _, ok, err := newOwner.acquire(ctx, now); ok || err == nil {
		t.Fatal("misconfigured externalized checkpoint must not initialize blank")
	}
	legacy := checkpointStore(t, api)
	state, ok, err := legacy.acquire(ctx, now)
	if !ok || err != nil {
		t.Fatalf("legacy acquire: %v %v", ok, err)
	}
	if err := legacy.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	state, ok, err = newOwner.acquire(ctx, now)
	if !ok || err != nil {
		t.Fatalf("migration acquire: %v %v", ok, err)
	}
	if err := newOwner.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	wrongVolume := checkpointStore(t, api)
	wrongVolume.directory = t.TempDir()
	if _, ok, err := wrongVolume.acquire(ctx, now); ok || err == nil {
		t.Fatal("different empty volume must not initialize or acquire")
	}
}

func TestLogCheckpointRestoreFencesWriterAndHandsExactProgressToLegacy(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	api := &checkpointLeaseAPI{}
	legacy := checkpointStore(t, api)
	state, ok, err := legacy.acquire(ctx, now)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := legacy.save(ctx, state, now, true); err != nil {
		t.Fatal(err)
	}
	owner := checkpointStore(t, api)
	owner.directory = t.TempDir()
	state, ok, err = owner.acquire(ctx, now)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	key := logCheckpointKey("new-progress")
	state.Sources[key] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := owner.save(ctx, state, now, false); err != nil {
		t.Fatal(err)
	}
	restore := checkpointStore(t, api)
	restore.directory = owner.directory
	if err := restore.restoreToLease(ctx, now.Add(time.Second)); err == nil {
		t.Fatal("rollback while the collector owns the Lease must be refused")
	}
	later := now.Add(70 * time.Second)
	restore.client = rejectCheckpointCommit{api, func(l *coordinationv1.Lease) bool {
		return l.Annotations[logCheckpointPointerAnnotation] == ""
	}}
	if err := restore.restoreToLease(ctx, later); err == nil {
		t.Fatal("a rejected rollback must be reported")
	}
	live, _ := api.Get(ctx, restore.name, metav1.GetOptions{})
	if live.Annotations[logCheckpointPointerAnnotation] == "" {
		t.Fatal("a rejected rollback changed the committed format")
	}
	restore.client = api
	if err := restore.restoreToLease(ctx, later); err != nil {
		t.Fatal(err)
	}
	if err := restore.restoreToLease(ctx, later); err != nil {
		t.Fatalf("already restored rollback did not verify: %v", err)
	}
	if err := owner.save(ctx, state, later, false); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatalf("paused predecessor was not fenced: %v", err)
	}
	got, ok, err := checkpointStore(t, api).acquire(ctx, later)
	if err != nil || !ok || got.Sources[key].Time != now.UnixNano() || got.Sources[key].Visited != now.Unix() {
		t.Fatalf("legacy collector lost committed progress: %v %v %v", got, ok, err)
	}
}
