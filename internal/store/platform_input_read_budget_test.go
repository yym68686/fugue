package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"regexp"
	"testing"
	"testing/synctest"
	"time"

	"fugue/internal/platformconfig"

	"github.com/DATA-DOG/go-sqlmock"
)

// Exercise a valid complete read beyond the former 30-second boundary. This
// represents slow authenticated storage, not a renewed observation timestamp.
func TestCompilerInputFullReadBeyondInteractiveBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checkCompilerInputReadBudget(t, 45*time.Second, false)
	})
}

func TestCompilerInputFullReadHonorsCallerBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checkCompilerInputReadBudget(t, 5*time.Second, true)
	})
}

func checkCompilerInputReadBudget(t *testing.T, callerBudget time.Duration, wantDeadline bool) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	snapshot := platformconfig.RuntimeSnapshot{IntentGeneration: "slow-input", PolicyGeneration: "policy"}
	raw, _ := platformconfig.EncodeRuntimeSnapshot(snapshot)
	digest, _ := platformconfig.RuntimeSnapshotDigest(snapshot)
	s := &Store{databaseURL: "postgres://test", db: db, dbReady: true}
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT format,size_bytes,chunk_size,chunk_count,created_at,COALESCE(to_jsonb(m)->>'storage_location','legacy') FROM fugue_platform_input_manifests m WHERE content_hash=$1`)).WithArgs(digest).
		WillDelayFor(31 * time.Second).
		WillReturnRows(sqlmock.NewRows([]string{"format", "size", "chunk_size", "count", "created", "location"}).AddRow(inputFormatV1, len(raw), len(raw), 1, time.Now(), "legacy"))
	if !wantDeadline {
		mock.ExpectQuery(regexp.QuoteMeta(`SELECT ordinal,chunk_hash,data FROM fugue_platform_input_chunks WHERE content_hash=$1 ORDER BY ordinal`)).WithArgs(digest).
			WillReturnRows(sqlmock.NewRows([]string{"ordinal", "chunk_hash", "data"}).AddRow(0, sharedHash(sha256.Sum256(raw)), raw))
	}
	mock.ExpectRollback()
	ctx, cancel := context.WithTimeout(t.Context(), callerBudget)
	defer cancel()
	started := time.Now()
	got, err := s.GetPlatformCompilerInputContext(ctx, digest)
	if wantDeadline {
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != callerBudget {
			t.Fatalf("read returned %v after %s, want caller deadline at %s", err, time.Since(started), callerBudget)
		}
	} else {
		if err != nil || time.Since(started) != 31*time.Second {
			t.Fatalf("complete read returned %v after %s, want success after 31s", err, time.Since(started))
		}
		if actual, err := platformconfig.RuntimeSnapshotDigest(got); err != nil || actual != digest {
			t.Fatal("slow complete read changed authenticated input", err)
		}
	}
	// database/sql may finish rollback asynchronously after cancellation.
	synctest.Wait()
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
