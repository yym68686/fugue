package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestAdmissionWriterContentionPreservesBudgetAndDoesNotAbortTransaction(t *testing.T) {
	db, _, _ := hotInventoryTestDatabase(t)
	holder := testkit.Must(db.BeginTx(t.Context(), nil))(t)
	defer holder.Rollback()
	testkit.NoErr(t, testkit.Err(holder.ExecContext(t.Context(), `SELECT pg_advisory_xact_lock(315609238744290)`)))
	tx := testkit.Must(db.BeginTx(t.Context(), nil))(t)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(tx.ExecContext(t.Context(), `SET LOCAL lock_timeout='50ms'`)))
	started := time.Now()
	if err := waitCompilerInputAdmissionWriter(t.Context(), tx); stringSQLState(err) != "55P03" {
		t.Fatal("contention did not retain the existing retry classification", err)
	}
	if elapsed := time.Since(started); elapsed < 40*time.Millisecond || elapsed > time.Second {
		t.Fatal("stricter caller lock budget was ignored", elapsed)
	}
	testkit.NoErr(t, testkit.Err(tx.ExecContext(t.Context(), `SELECT 1`)), "ordinary contention aborted the database transaction")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := waitCompilerInputAdmissionWriter(ctx, tx); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled acquisition continued waiting", err)
	}
}

func TestAdmissionBarrierSeparatesActualAndSyntheticLockTimeouts(t *testing.T) {
	db, _, _ := hotInventoryTestDatabase(t)
	for _, pair := range []struct{ lock, want string }{
		{`SELECT pg_advisory_xact_lock(hashtextextended('fugue.compiler-input-gc.v1',0))`, "admission_gc_shared"},
		{`SELECT pg_advisory_xact_lock(315609238744290)`, "admission_writer_busy"},
	} {
		t.Run(pair.want, func(t *testing.T) {
			holder, err := db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			defer holder.Rollback()
			testkit.NoErr(t, testkit.Err(holder.ExecContext(t.Context(), pair.lock)))
			tx, err := db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			defer tx.Rollback()
			testkit.NoErr(t, testkit.Err(tx.ExecContext(t.Context(), `SET LOCAL lock_timeout='50ms'`)))
			source, cancel := context.WithCancel(t.Context())
			source, observed := WithPlatformInputFailureObservation(source)
			cancel()
			work := copyPlatformInputFailureObservation(t.Context(), source)
			if _, err := lockCompilerInputAdmissionBarrier(work, tx); stringSQLState(err) != "55P03" {
				t.Fatal("original SQLSTATE changed or diagnostic propagation copied caller cancellation", err)
			}
			want := observed()
			testkit.Require(t, !(want.Phase != "admission" || want.Check != pair.want || want.SQLState != "55P03"), "wrong lock provenance", want)
			_, err = tx.ExecContext(t.Context(), `SELECT 1`)
			testkit.Require(t, (err != nil) == (pair.want == "admission_gc_shared"), "transaction abort behavior changed", err)
		})
	}
}

func TestAppendWriterAllowsCommittedReadersButSerializesWritersAndMaintenance(t *testing.T) {
	for _, chunks := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunks=%t", chunks), func(t *testing.T) {
			s := archiveTestStore(t)
			updateStoragePolicy(t, s, func(settings *storagePolicySnapshot) {
				settings.Policy.CompilerInputChunks = chunks
				settings.Separated.Policy = compilerInputCodecPolicy{Version: 1, Enabled: chunks}
			})
			snapshot := platformconfig.RuntimeSnapshot{IntentGeneration: fmt.Sprintf("append-reader-%t-%d", chunks, time.Now().UnixNano()), PolicyGeneration: "policy"}
			digest, _ := platformconfig.RuntimeSnapshotDigest(snapshot)
			mustNoErr(t, s.EnsurePlatformCompilerInputContext(t.Context(), snapshot, digest))
			guard, err := s.db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			defer guard.Rollback()
			table := "fugue_platform_input_manifests"
			testkit.NoErr(t, testkit.Err(guard.Exec("LOCK TABLE "+table+" IN SHARE MODE")))
			next := snapshot
			next.IntentGeneration += "-new"
			nextDigest, _ := platformconfig.RuntimeSnapshotDigest(next)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.EnsurePlatformCompilerInputContext(ctx, next, nextDigest) }()
			for {
				var held bool
				err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks q JOIN pg_locks b USING(pid)
 WHERE q.locktype='advisory' AND q.classid=73483 AND q.objid=2156932323 AND q.granted
 AND b.locktype='advisory' AND b.classid=73483 AND b.objid=2156932322 AND b.mode='ShareLock' AND b.granted)`).Scan(&held)
				mustNoErr(t, err)
				if held {
					break
				}
				select {
				case err := <-done:
					t.Fatal("fixture did not pause the actual append writer", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(5 * time.Millisecond):
				}
			}
			reader, err := s.db.BeginTx(ctx, nil)
			mustNoErr(t, err)
			defer reader.Rollback()
			testkit.NoErr(t, waitCompilerInputAdmissionWriter(ctx, reader), "append blocked committed input admission")
			got, err := s.GetPlatformCompilerInputContext(ctx, digest)
			testkit.Require(t, !(err != nil || got.IntentGeneration != snapshot.IntentGeneration), "committed input became unreadable during append", err)
			var maintenance bool
			if err = guard.QueryRow(`SELECT pg_try_advisory_xact_lock(315609238744290)`).Scan(&maintenance); err != nil || maintenance {
				t.Fatal("maintenance bypassed live writer/readers", maintenance, err)
			}
			queued := next
			queued.IntentGeneration += "-queued"
			queuedDigest, _ := platformconfig.RuntimeSnapshotDigest(queued)
			queueCtx, queueCancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer queueCancel()
			if err = s.EnsurePlatformCompilerInputContext(queueCtx, queued, queuedDigest); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("append writers no longer serialized within caller budget", err)
			}
			failure := compilerInputWriterStats.diagnosticSnapshot()["last_failure"].(compilerInputWriterFailure)
			testkit.Require(t, failure.Phase == "append_queue", "append queue was confused with lifecycle contention", failure)
			testkit.NoErr(t, reader.Rollback())
			testkit.NoErr(t, guard.Commit())
			testkit.NoErr(t, <-done, "append failed after its write was released")
			testkit.NoErr(t, testkit.Err(s.GetPlatformCompilerInputContext(ctx, nextDigest)), "verified append was not committed")
		})
	}
}

func TestAdmissionWriterAcquiresAfterReleaseAndHoldsUntilRollback(t *testing.T) {
	db, _, _ := hotInventoryTestDatabase(t)
	holder, err := db.BeginTx(t.Context(), nil)
	mustNoErr(t, err)
	defer holder.Rollback()
	testkit.NoErr(t, testkit.Err(holder.ExecContext(t.Context(), `SELECT pg_advisory_xact_lock(315609238744290)`)))
	tx, err := db.BeginTx(t.Context(), nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	result := make(chan error, 1)
	go func() { result <- waitCompilerInputAdmissionWriter(t.Context(), tx) }()
	select {
	case err := <-result:
		t.Fatal("admission passed a live exclusive writer", err)
	case <-time.After(50 * time.Millisecond):
	}
	mustNoErr(t, holder.Rollback())
	mustNoErr(t, <-result)
	other := testkit.Must(db.BeginTx(t.Context(), nil))(t)
	defer other.Rollback()
	var acquired bool
	if err := other.QueryRowContext(t.Context(), `SELECT pg_try_advisory_xact_lock(315609238744290)`).Scan(&acquired); err != nil || acquired {
		t.Fatal("admission did not hold its fence until rollback", acquired, err)
	}
	mustNoErr(t, tx.Rollback())
	if err := other.QueryRowContext(t.Context(), `SELECT pg_try_advisory_xact_lock(315609238744290)`).Scan(&acquired); err != nil || !acquired {
		t.Fatal("admission leaked its fence", acquired, err)
	}
}
