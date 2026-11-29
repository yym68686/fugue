package store

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/testpostgres"
	"fugue/internal/tlsissuance"
)

func TestPostgresTLSIssuanceWriterRequiresDurableDrain(t *testing.T) {
	address := testpostgres.Database(t, "")
	open := func() *Store {
		t.Helper()
		db, err := openPostgresDatabase(address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return &Store{db: db}
	}
	ctx := t.Context()
	api, worker := open(), open()
	const issuer, ca, host = "issuer", "https://ca.example.test/directory", "app.example.test"
	reject := func(*tlsissuance.State) error {
		t.Error("non-owner reached the state callback")
		return nil
	}
	if err := worker.UpdateTLSIssuanceStateForWriter(ctx, TLSIssuanceWorkerWriter, issuer, ca, host, reject); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("standby returned %v", err)
	}
	if err := api.UpdateTLSIssuanceState(ctx, issuer, ca, host, func(s *tlsissuance.State) error {
		s.Owner = "api-instance"
		s.LeaseUntil = time.Now().Add(30 * time.Minute)
		s.LastError = "ca_rate_limited"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if changed, err := worker.TransferTLSIssuanceToWorker(ctx); changed || err != nil {
		t.Fatalf("in-flight takeover changed=%t err=%v", changed, err)
	}
	if err := api.UpdateTLSIssuanceState(ctx, issuer, ca, host, func(s *tlsissuance.State) error {
		s.Owner, s.LeaseUntil = "", time.Time{}
		s.NextAttempt = time.Now().UTC().Add(time.Hour)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if changed, err := worker.TransferTLSIssuanceToWorker(ctx); !changed || err != nil {
			t.Fatalf("handoff %d changed=%t err=%v", i, changed, err)
		}
	}
	previous := open()
	if err := previous.UpdateTLSIssuanceState(ctx, issuer, ca, host, reject); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("API rollback returned %v", err)
	}
	replacement := open()
	err := replacement.UpdateTLSIssuanceStateForWriter(ctx, TLSIssuanceWorkerWriter, issuer, ca, host, func(s *tlsissuance.State) error {
		if s.LastError != "ca_rate_limited" || !s.NextAttempt.After(time.Now()) {
			t.Errorf("the retry deadline or last result was lost during handoff")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
