package runtimeobservation

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDatabaseObserverNeverRetainsPayloadAndKeepsLargeOperations(t *testing.T) {
	r := &DatabaseRecorder{}
	ctx := WithDatabaseOperation(context.Background(), "compiler-input-persist")
	secret := strings.Repeat("private-payload", 100000)
	id := r.Start(ctx, 31, 1, time.Now(), "INSERT INTO examples VALUES ($1)", []any{secret, 42})
	r.Finish(id, false)
	for i := 0; i < 300; i++ {
		id := r.Start(context.Background(), 31, 1, time.Now(), "SELECT 1", nil)
		r.Finish(id, false)
	}
	v, err := r.Snapshot(context.Background())
	testkit.NoErr(t, err)
	raw, _ := json.Marshal(v)
	testkit.Require(t, !(strings.Contains(string(raw), "private-payload") || strings.Contains(string(raw), "INSERT INTO")), "SQL or value escaped observer")
	m := v.(map[string]any)
	large := m["large_queries"].([]DatabaseQueryFact)
	testkit.Requiref(t, !(len(large) != 1 || large[0].InputBytes != int64(len(secret)) || large[0].UnknownInputs != 1 || large[0].Operation.ID == 0 || large[0].BackendPID != 31 || large[0].OutputBytes != nil), "wrong measurements %+v", large)
	testkit.Require(t, !(len(m["queries"].([]DatabaseQueryFact)) != 256 || m["overwritten"] != true), "unbounded or silent overwrites")
}
func TestDatabaseObservationDropsInsteadOfBlocking(t *testing.T) {
	r := &DatabaseRecorder{}
	r.mu.Lock()
	id := r.Start(context.Background(), 1, 1, time.Now(), "SELECT 1", nil)
	r.mu.Unlock()
	testkit.Require(t, !(id != 0 || r.dropped.Load() != 1), "busy observer must drop")
}
func TestDatabaseOperationContextDoesNotCopyCancellation(t *testing.T) {
	src, cancel := context.WithCancel(WithDatabaseOperation(context.Background(), "parent"))
	cancel()
	copied := CopyDatabaseOperation(context.Background(), src)
	testkit.Require(t, copied.Err() == nil, "changed store cancellation semantics")
	a := copied.Value(databaseOperationKey{}).(DatabaseOperation)
	child := WithDatabaseOperation(copied, "child").Value(databaseOperationKey{}).(DatabaseOperation)
	testkit.Require(t, !(child.Parent != a.ID || child.ID == a.ID), "operation lineage lost")
}
func TestDatabaseObserverConcurrentReaders(t *testing.T) {
	r := &DatabaseRecorder{}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				id := r.Start(context.Background(), 1, 1, time.Now(), "SELECT $1", []any{"value"})
				r.Finish(id, false)
				r.Snapshot(context.Background())
			}
		}()
	}
	wg.Wait()
	v, _ := r.Snapshot(context.Background())
	testkit.Require(t, len(v.(map[string]any)["active"].([]DatabaseQueryFact)) <= 128, "active budget exceeded")
}
func BenchmarkDatabaseObservation(b *testing.B) {
	r := &DatabaseRecorder{}
	ctx := context.Background()
	args := []any{make([]byte, 26<<20)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := r.Start(ctx, 31, 1, time.Time{}, "INSERT INTO examples VALUES($1)", args)
		r.Finish(id, false)
	}
}

func TestDatabaseOutputBoundToExactChildOperation(t *testing.T) {
	r := &DatabaseRecorder{}
	ctx := WithDatabaseOperation(context.Background(), "payload-read")
	id := r.Start(ctx, 7, 1, time.Now(), "SELECT payload FROM examples", nil)
	r.Finish(id, false)
	r.RecordOutput(ctx, 2<<20)
	v, _ := r.Snapshot(context.Background())
	facts := v.(map[string]any)["queries"].([]DatabaseQueryFact)
	testkit.Requiref(t, !(len(facts) != 1 || facts[0].OutputBytes == nil || *facts[0].OutputBytes != 2<<20), "result measurement lost: %+v", facts)
	testkit.Require(t, len(v.(map[string]any)["large_queries"].([]DatabaseQueryFact)) == 1, "large output not retained")
}
