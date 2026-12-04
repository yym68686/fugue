//go:build linux || darwin

package observability

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
