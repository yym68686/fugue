package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/writerfence"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"
)

// Test roles must authenticate on both local trust clusters and the SCRAM CI
// service; the administrator's password does not carry over to a new role.
const routeHandoffFixturePassword = "disposable-route-handoff-test-only"

func TestPlatformProducerWriterEpochFencesOldSessionAndRollback(t *testing.T) {
	address := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	apiName, guardianName := model.NewID("producer_api"), model.NewID("producer_guardian")
	for _, name := range []string{apiName, guardianName} {
		role := quotePostgresIntegrationIdentifier(t, name)
		exec(`CREATE ROLE ` + role + ` LOGIN NOSUPERUSER NOCREATEROLE NOINHERIT PASSWORD '` + routeHandoffFixturePassword + "'")
		t.Cleanup(func() {
			if _, err := admin.ExecContext(context.Background(), `DROP OWNED BY `+role+`; DROP ROLE `+role); err != nil {
				t.Error(err)
			}
		})
	}
	if err := schemamigrate.MigratePlatformRecoveryStandby(ctx, address); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO fugue_platform_ownership.writer VALUES ('publication','api',1,$1,$2),('offline-recovery','api',1,$1,$2)`, apiName, guardianName)
	connect := func(name string) *Store {
		t.Helper()
		parsed, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		parsed.User = url.UserPassword(name, routeHandoffFixturePassword)
		db, err := sql.Open("pgx", parsed.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		role := quotePostgresIntegrationIdentifier(t, name)
		exec(`GRANT USAGE ON SCHEMA fugue_platform_ownership TO ` + role)
		exec(`GRANT EXECUTE ON FUNCTION fugue_platform_ownership.admit_v1(text,bigint) TO ` + role)
		exec(`GRANT SELECT, INSERT, UPDATE ON public.fugue_meta TO ` + role)
		s := &Store{db: db, dbReady: true}
		s.ConfigurePlatformProducerWriterFence(true)
		return s
	}
	api, guardian := connect(apiName), connect(guardianName)
	if _, err := api.db.ExecContext(ctx, `UPDATE fugue_platform_ownership.writer SET owner = 'guardian'`); err == nil {
		t.Fatal("API can rewrite its own owner record")
	}
	if _, err := guardian.db.ExecContext(ctx, `SELECT fugue_platform_ownership.transfer_v1('publication',1,'api','guardian',$1)`, "sha256:"+strings.Repeat("f", 64)); err == nil {
		t.Fatal("Guardian can assign itself owner")
	}
	roll := func(lane, from, to, receipt string, epoch int64, want sql.NullInt64) {
		t.Helper()
		var got sql.NullInt64
		err := admin.QueryRowContext(ctx, `SELECT fugue_platform_ownership.transfer_v1($1,$2,$3,$4,$5)`, lane, epoch, from, to, "sha256:"+strings.Repeat(receipt, 64)).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("transfer %s %s → %s got %v, want %v: %v", lane, from, to, got, want, err)
		}
	}
	result := func(epoch int64) sql.NullInt64 { return sql.NullInt64{Int64: epoch, Valid: true} }
	const key = "edge-offline-recovery/fenced-checkpoint"
	write := func(s *Store, ctx context.Context, want, next string) (bool, error) {
		return s.UpdateObservationCheckpoint(ctx, key, func(raw []byte) ([]byte, error) {
			if string(raw) != want {
				return nil, fmt.Errorf("checkpoint = %q, want %q", raw, want)
			}
			return []byte(next), nil
		})
	}
	if held, err := guardian.WithPlatformOfflineRecovery(ctx, func(context.Context, func() error) error {
		t.Error("standby Guardian ran recovery")
		return nil
	}); held || err != nil {
		t.Fatalf("standby admission = %t, %v", held, err)
	}
	if held, err := api.WithPlatformOfflineRecovery(ctx, func(old context.Context, check func() error) error {
		if ok, err := write(api, old, "", "claimed"); !ok || err != nil {
			t.Fatalf("API claim = %t, %v", ok, err)
		}
		tx, err := api.beginProducerPublicationTx(old, true)
		if err != nil {
			return err
		}
		roll("offline-recovery", "api", "guardian", "a", 1, sql.NullInt64{})
		if err := tx.Rollback(); err != nil {
			return err
		}
		roll("offline-recovery", "api", "guardian", "a", 1, result(2))
		if err := check(); !errors.Is(err, writerfence.ErrNotAdmitted) {
			t.Fatalf("old session still elected after transfer: %v", err)
		}
		if ok, err := write(api, context.WithoutCancel(old), "claimed", "stale"); ok || !errors.Is(err, writerfence.ErrNotAdmitted) {
			t.Fatalf("old session wrote after transfer = %t, %v", ok, err)
		}
		roll("offline-recovery", "guardian", "api", "b", 2, result(3))
		if ok, err := write(api, old, "claimed", "stale on reversal"); ok || !errors.Is(err, writerfence.ErrNotAdmitted) {
			t.Fatalf("reversal resurrected old epoch = %t, %v", ok, err)
		}
		roll("offline-recovery", "api", "guardian", "a", 1, sql.NullInt64{})
		roll("offline-recovery", "api", "guardian", "c", 3, result(4))
		return nil
	}); !held || err != nil {
		t.Fatalf("API lease = %t, %v", held, err)
	}
	if held, err := guardian.WithPlatformOfflineRecovery(ctx, func(next context.Context, _ func() error) error {
		if ok, err := write(guardian, next, "claimed", "resumed"); !ok || err != nil {
			t.Fatalf("replacement Guardian did not resume committed work = %t, %v", ok, err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("Guardian lease = %t, %v", held, err)
	}
	if held, err := api.WithPlatformProducerScope(ctx, platformproducer.Scope, func(context.Context, func() error) error { return nil }); !held || err != nil {
		t.Fatalf("recovery handoff also transferred publication = %t, %v", held, err)
	}
	var history int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM fugue_platform_ownership.writer_history`).Scan(&history); err != nil || history != 3 {
		t.Fatalf("transfer history = %d, %v", history, err)
	}
}
