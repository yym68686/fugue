package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestManagedPostgresAutomaticResizeSharesDurablePrimaryBlock(t *testing.T) {
	f := newManagedPostgresResizeFixture(t)
	ctx := t.Context()
	peer := newStoreTestDatabase(t, f.path)
	cpu := managedPostgresResizeOperation(f, managedPostgresResizeTarget())
	cpu.RequestedByType, cpu.RequestedByID = model.ActorTypeSystem, ManagedPostgresAutoCPURequestActorPrefix+"/test"
	mem := managedPostgresResizeOperation(f, managedPostgresResizeTarget())
	mem.DesiredSpec.Postgres.RuntimeResources.MemoryMebibytes++
	mem.RequestedByType, mem.RequestedByID = model.ActorTypeSystem, ManagedPostgresAutoMemoryRequestActorPrefix+"/test"
	var probes atomic.Int32
	down := func(context.Context, model.AppPostgresSpec) (string, error) {
		probes.Add(1)
		return "primary_database_probe_failed", nil
	}
	submit := func(db *Store, op model.Operation) {
		t.Helper()
		if got, outcome, err := db.CreateAutomaticPostgresResize(op, PostgresResizeProbeDirect, "primary-a", down); err != nil || outcome.Created || got.ID != "" {
			t.Fatalf("unavailable database admitted resize: id=%q outcome=%+v err=%v", got.ID, outcome, err)
		}
	}
	expire := func() {
		t.Helper()
		// Simulate passage beyond the independent six-hour actor cooldowns.
		if _, err := peer.db.ExecContext(ctx, `UPDATE fugue_postgres_resize_preflight SET retry_at=clock_timestamp()-interval '7 hours' WHERE service_id=$1`, f.service.ID); err != nil {
			t.Fatal(err)
		}
	}
	submit(f.store, cpu)
	mustNoErr(t, f.store.Close())
	restarted := newStoreTestDatabase(t, f.path)
	submit(restarted, mem)
	for i := range 2 {
		expire()
		submit(restarted, cpu)
		submit(peer, mem)
		if n := probes.Load(); n != int32(i+2) {
			t.Fatalf("equivalent probes were not rate-limited: %d", n)
		}
	}
	ops, err := peer.ListOperationsByApp(f.tenant.ID, false, f.app.ID)
	testkit.Requiref(t, !(err != nil || len(ops) != 0), "unexpected failed operation history: %d, %v", len(ops), err)
	expire()
	var admissions atomic.Int32
	var wg sync.WaitGroup
	for i, db := range []*Store{restarted, peer} {
		wg.Go(func() {
			_, result, err := db.CreateAutomaticPostgresResize([]model.Operation{cpu, mem}[i], PostgresResizeProbeDirect, "primary-a",
				func(context.Context, model.AppPostgresSpec) (string, error) { probes.Add(1); return "", nil })
			testkit.Check(t, !(err != nil && !errors.Is(err, ErrConflict)), err)
			if result.Created {
				admissions.Add(1)
			}
		})
	}
	wg.Wait()
	ops, err = peer.ListOperationsByApp(f.tenant.ID, false, f.app.ID)
	if err != nil || len(ops) != 1 || admissions.Load() != 1 || probes.Load() != 4 {
		t.Fatalf("recovery must recheck and queue once: ops=%d admissions=%d probes=%d err=%v", len(ops), admissions.Load(), probes.Load(), err)
	}
}
