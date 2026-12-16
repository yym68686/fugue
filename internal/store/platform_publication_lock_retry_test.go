package store

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"
	"regexp"
	"testing"
	"time"
)

func TestPublicationAdmissionOnlyMarksProducerAdvisoryLockTimeout(t *testing.T) {
	for _, name := range []string{"producer advisory", "operator advisory", "scope lookup"} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			mustNoErr(t, err)
			defer db.Close()
			raw := &pgconn.PgError{Code: "55P03"}
			mock.ExpectBegin()
			lookup := mock.ExpectQuery("SELECT artifact_kind, scope_key FROM fugue_platform_artifacts").WithArgs("candidate")
			if name == "scope lookup" {
				lookup.WillReturnError(raw)
			} else {
				lookup.WillReturnRows(sqlmock.NewRows([]string{"artifact_kind", "scope_key"}).AddRow("release_set", "neutral"))
				mock.ExpectExec(regexp.QuoteMeta("SELECT pg_advisory_xact_lock($1)")).WillReturnError(raw)
			}
			mock.ExpectRollback()
			tx, err := db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			defer tx.Rollback()
			err = pgLockPublicationAdmissionArtifact(t.Context(), tx, "candidate", true, name != "operator advisory")
			var busy *publicationScopeLockBusy
			testkit.Require(t, !(errors.As(err, &busy) != (name == "producer advisory") || !errors.Is(err, raw)), "incorrectly classified lock timeout", err)
			testkit.NoErr(t, tx.Rollback())
			testkit.NoErr(t, mock.ExpectationsWereMet())
		})
	}
}

func TestProducedShadowPublicationRetriesSamePreparedCandidate(t *testing.T) {
	for _, name := range []string{"policy lock", "scope lock", "changed witness", "still held"} {
		t.Run(name, func(t *testing.T) {
			f := newServingFixture(t, true)
			s := f.s
			candidate := f.candidate(t)
			req, guard := producedShadowIntent(candidate.ID, f.authority.ID, "")
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ctx, trace := startPlatformMutationTrace(ctx, "test-produced-shadow")
			proof, pins, err := s.prepareCompilerInputPublication(ctx, candidate.ID, "", guard, req)
			mustNoErr(t, err)
			holder, err := s.db.BeginTx(ctx, nil)
			mustNoErr(t, err)
			defer holder.Rollback()
			var pid int
			mustNoErr(t, holder.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			scope, retryStage := candidate.ScopeKey, "retry-admission-output-scope-lock"
			if name == "policy lock" {
				scope, retryStage = f.authority.ScopeKey, "retry-admission-producer-policy-lock"
			}
			mustNoErr(t, pgLockPromotionScope(ctx, holder, scope, true))
			// Change the witness before the second transaction sees it, while
			// the advisory lock still excludes both publication attempts.
			if name == "changed witness" {
				testkit.NoErr(t, testkit.Err(holder.ExecContext(ctx, "UPDATE fugue_platform_artifacts SET updated_at=updated_at WHERE id=$1", candidate.ID)))
			}
			done := make(chan error, 1)
			go func() {
				a, release, _, _, err := s.pgReleasePreparedPlatformArtifact(ctx, candidate.ID, req, producerTestPrincipal(), guard, proof, pins, trace)
				if err == nil && (a.ID != candidate.ID || release.ArtifactID != candidate.ID) {
					err = errors.New("release did not use the original signed candidate")
				}
				done <- err
			}()
			if name != "still held" {
				waitForPublicationRetry(t, ctx, s.db, pid)
				mustNoErr(t, holder.Commit())
			}
			err = <-done
			if _, retried := trace.durations[retryStage]; !retried {
				t.Fatal("missing retry receipt for", retryStage, err)
			}
			var busy *publicationScopeLockBusy
			switch name {
			case "changed witness":
				testkit.Require(t, errors.Is(err, ErrConflict), "retry did not reject stale preparation", err)
			case "still held":
				testkit.Require(t, !(!errors.As(err, &busy) || !isAdmissionLockTimeout(err)), "retry concealed sustained contention", err)
			default:
				mustNoErr(t, err)
				return
			}
			if _, _, found, err := s.GetActivePlatformArtifact(candidate.ArtifactKind, candidate.ScopeKey, "shadow"); err != nil || found {
				t.Fatal("failed retry advanced the shadow lane", found, err)
			}
		})
	}
}

// pg_stat_activity can transiently stop reporting wait_event even while
// the same transaction is still waiting. Observe two different transactions
// queued for the exact advisory lock. A pooled backend may serve both.
func waitForPublicationRetry(t *testing.T, ctx context.Context, db *sql.DB, holder int) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var first string
	for {
		var xid string
		err := db.QueryRowContext(ctx, `WITH locks AS MATERIALIZED (
   SELECT * FROM pg_locks WHERE locktype='advisory'
  ) SELECT waiter.virtualtransaction FROM locks owner JOIN locks waiter
  USING (database, classid, objid, objsubid)
  WHERE owner.pid=$1 AND owner.granted AND NOT waiter.granted`, holder).Scan(&xid)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			t.Fatal("read publication lock waiters", err)
		case first == "":
			first = xid
		case first != xid:
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("publication retry did not acquire a distinct transaction", first, ctx.Err())
		case <-ticker.C:
		}
	}
}
