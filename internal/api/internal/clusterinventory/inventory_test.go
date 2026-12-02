package clusterinventory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStaleReadPublishesOnlyAfterReconciliation(t *testing.T) {
	initial := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := initial
	inventory := New[string](FreshFor, func() time.Time { return now })
	inventory.Set("stale")
	now = initial.Add(FreshFor + time.Second)

	reconciling := make(chan struct{})
	finish := make(chan struct{})
	var release sync.Once
	unblock := func() { release.Do(func() { close(finish) }) }
	t.Cleanup(unblock)
	source := Source[string]{
		Fetch: func(context.Context) (string, error) { return "fetched", nil },
		Reconcile: func(value string) (string, error) {
			close(reconciling)
			<-finish
			return value + " and reconciled", nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if got, err := inventory.Read(ctx, source); err != nil || got != "stale" {
		t.Fatalf("read during refresh = %q, %v", got, err)
	}
	select {
	case <-reconciling:
	case <-ctx.Done():
		t.Fatal("background refresh did not start")
	}
	if snapshot, ok := inventory.cache.Entry(snapshotKey); !ok || snapshot.Value != "stale" {
		t.Fatalf("snapshot published before reconciliation completed: %+v, found=%v", snapshot, ok)
	}
	done := inventory.refreshAsync(ctx, source)
	unblock()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("background refresh did not finish")
	}
	if got, ok := inventory.Get(); !ok || got != "fetched and reconciled" {
		t.Fatalf("published snapshot = %q, found=%v", got, ok)
	}
}

func TestWarmLoopWaitsForFirstRefreshToReportCancellation(t *testing.T) {
	inventory := New[string](FreshFor, nil)
	started := make(chan struct{})
	reported := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := inventory.Start(ctx, Source[string]{
		Fetch: func(ctx context.Context) (string, error) {
			close(started)
			<-ctx.Done()
			return "", ctx.Err()
		},
		Reconcile: func(value string) (string, error) { return value, nil },
		Report:    func(err error) { reported <- err },
	})
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	select {
	case <-started:
	case <-deadline.C:
		t.Fatal("initial warm refresh did not start")
	}
	cancel()
	select {
	case <-done:
	case <-deadline.C:
		t.Fatal("warm loop did not drain")
	}
	select {
	case err := <-reported:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("warm refresh reported %v", err)
		}
	default:
		t.Fatal("warm loop stopped before reporting the refresh error")
	}
	if inventory.HasSnapshot() {
		t.Fatal("canceled refresh published a snapshot")
	}
}
