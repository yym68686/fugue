package passiveasnwriter

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func passiveASNFixtureSample(at time.Time) model.EdgeNetworkSample {
	return model.EdgeNetworkSample{
		ID: "front_passive_" + strings.Repeat("a", 64), EdgeID: "edge-a", EdgeGroupID: "group-a",
		ObservedAt: at, Source: model.EdgeNetworkPassiveFrontSource,
		ClientNetwork: &model.EdgeClientNetworkSample{
			ConnectionID: "connection-a", Slot: "a", Scope: "tcp_peer:198.51.100.0/24", StartedAt: at, ObservedAt: at,
			Backend: &model.EdgeClientNetworkBackend{Namespace: "front", PodName: "pod-a", PodUID: "pod-uid", PodVersion: "1",
				ServiceName: "service-a", ServiceUID: "service-uid", ServiceVersion: "1", EndpointsDigest: "sha256:" + strings.Repeat("a", 64)},
		},
	}
}

func TestPassiveASNWriterValidatesClosedSamples(t *testing.T) {
	passAt := time.Date(2026, 1, 1, 0, 15, 0, 0, time.UTC)
	check := func(at time.Time, edges []string, sample model.EdgeNetworkSample, want bool) {
		t.Helper()
		if got := validPassiveASNObservation(at, edges, []model.EdgeNetworkSample{sample}); got != want {
			t.Fatalf("valid sample = %t, want %t", got, want)
		}
	}
	closed := passiveASNFixtureSample(passAt.Add(-time.Minute))
	check(passAt, []string{"edge-a"}, closed, true)
	check(passAt, []string{"edge-b"}, closed, false)
	check(passAt, []string{"edge-a", "edge-a"}, closed, false)
	check(passAt, []string{"edge-a"}, passiveASNFixtureSample(passAt), false)
	check(passAt, []string{"edge-a"}, passiveASNFixtureSample(passAt.Add(-16*time.Minute)), false)
	closed.Hostname = "tenant.example.test"
	check(passAt, []string{"edge-a"}, closed, false)
}

func TestPassiveASNWriterPostgresAtomicRestartAndFences(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer admin.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	role := fmt.Sprintf("fugue_passive_write_fixture_%d", os.Getpid())
	exec("CREATE ROLE " + role + " NOLOGIN")
	defer func() {
		if _, err := admin.ExecContext(ctx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Error(err)
		}
	}()
	exec(`GRANT USAGE ON SCHEMA fugue_passive_asn TO ` + role + `;
		GRANT EXECUTE ON FUNCTION fugue_passive_asn.progress_v1(), fugue_passive_asn.claim_checkpoint_v1(),
			fugue_passive_asn.record_samples_v1(jsonb), fugue_passive_asn.samples_v1(text[],timestamptz,timestamptz,integer),
			fugue_passive_asn.save_checkpoint_v1(text) TO ` + role)
	open := func(process string) Repository {
		t.Helper()
		db, err := sql.Open("pgx", dsn+"&role="+role+"&application_name="+process)
		testkit.NoErr(t, err)
		return NewRepository(db)
	}
	worker := open("passive-writer")
	defer worker.db.Close()
	contender := open("passive-contender")
	defer contender.db.Close()
	if _, err := worker.db.ExecContext(ctx, `SELECT * FROM public.fugue_meta`); err == nil {
		t.Fatal("worker bypassed its function-only role")
	}
	const ownerKey = "edge-passive-asn-writer/v1"
	const apiOwner, workerOwner = "api", "observation-worker"
	const schedulerKey = "edge-passive-asn-comparison/v1"
	const write = `INSERT INTO public.fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	const tryExclusive = `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`
	const checkpointKey = `fugue_passive_asn.checkpoint_key_v1()`
	encode := func(at time.Time) []byte {
		return []byte(`{"observed_at":"` + at.Format(time.RFC3339Nano) + `","mapping":"fixture"}`)
	}
	bucket := time.Now().UTC().Truncate(edgequality.PassiveASNInterval)
	now, before := bucket.Add(time.Second), bucket.Add(-time.Minute)
	previous := encode(before)
	next := encode(now)
	exec(write, ownerKey, apiOwner)
	exec(`INSERT INTO public.fugue_meta(key,value) VALUES(`+checkpointKey+`,$1) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, string(previous))
	progress := func(w Repository, owner string, at time.Time) {
		t.Helper()
		got, err := w.ReadProgress(ctx)
		testkit.Requiref(t, !(got.Owner != owner || !got.ObservedAt.Equal(at) || err != nil), "read progress = %+v, %v; want %s at %s", got, err, owner, at)
	}
	progress(worker, apiOwner, before)
	sample := passiveASNFixtureSample(now.Truncate(edgequality.PassiveASNInterval).Add(-time.Minute))
	batch := []model.EdgeNetworkSample{sample}
	edges := []string{sample.EdgeID}
	never := func([]byte, evidence.ClosedWindows) ([]byte, error) {
		t.Fatal("inactive, duplicate or stale writer entered the transition")
		return nil, nil
	}
	check := func(w Repository, at time.Time, fn func([]byte, evidence.ClosedWindows) ([]byte, error), want bool, wantErr error) {
		t.Helper()
		ok, err := w.CommitPassiveASNObservation(ctx, at, edges, batch, fn)
		testkit.Requiref(t, !(ok != want || !errors.Is(err, wantErr)), "checkpoint committed=%t err=%v; want %t err=%v", ok, err, want, wantErr)
	}
	read := func(want []byte, count int) {
		t.Helper()
		var raw string
		var got int
		if err := admin.QueryRowContext(ctx, `SELECT value,(SELECT count(*) FROM public.fugue_edge_network_samples WHERE edge_id=$1 AND id=$2)
			FROM public.fugue_meta WHERE key=`+checkpointKey, sample.EdgeID, sample.ID).Scan(&raw, &got); err != nil || raw != string(want) || got != count {
			t.Fatalf("stored checkpoint=%q samples=%d err=%v; want %q and %d", raw, got, err, want, count)
		}
	}
	check(worker, now, never, false, nil)
	exec(write, ownerKey, workerOwner) // Disconnected test fixture only.
	failure := errors.New("simulated interrupted pass")
	check(worker, now, func(raw []byte, windows evidence.ClosedWindows) ([]byte, error) {
		testkit.Requiref(t, !(string(raw) != string(previous) || len(windows.Current) != 1 || windows.Current[0].ID != sample.ID), "worker did not read its own sample and the previous checkpoint: %v", windows)
		for _, lock := range []string{ownerKey, schedulerKey} {
			var acquired bool
			if err := admin.QueryRowContext(ctx, tryExclusive, lock).Scan(&acquired); err != nil || acquired {
				t.Fatalf("second session bypassed %s: acquired=%t err=%v", lock, acquired, err)
			}
		}
		check(contender, now, never, false, nil)
		return nil, failure
	}, false, failure)
	read(previous, 0)
	// Lose the actual PostgreSQL session after INSERT but before the checkpoint
	// update. A Go error alone would only exercise an orderly client rollback.
	committed, err := worker.CommitPassiveASNObservation(ctx, now, edges, batch, func(_ []byte, windows evidence.ClosedWindows) ([]byte, error) {
		testkit.Require(t, !(len(windows.Current) != 1 || windows.Current[0].ID != sample.ID), "session-loss fixture did not reach the sample write")
		var killed bool
		if err := admin.QueryRowContext(ctx, `SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
			WHERE datname=current_database() AND application_name='passive-writer'`).Scan(&killed); err != nil || !killed {
			t.Fatalf("did not terminate the held fixture session: %t %v", killed, err)
		}
		return next, nil
	})
	testkit.Requiref(t, !(committed || err == nil), "a lost session reported a commit: %t %v", committed, err)
	read(previous, 0)
	testkit.NoErr(t, worker.db.Close())
	restarted := open("passive-replacement")
	defer restarted.db.Close()
	progress(restarted, workerOwner, before)
	check(restarted, now, func(raw []byte, windows evidence.ClosedWindows) ([]byte, error) {
		testkit.Require(t, !(string(raw) != string(previous) || len(windows.Current) != 1 || windows.Current[0].ID != sample.ID), "replacement worker did not resume from the committed state")
		return next, nil
	}, true, nil)
	read(next, 1)
	progress(restarted, workerOwner, now)
	check(restarted, now, never, false, nil)
	check(restarted, bucket, never, false, nil)
	check(restarted, now.Add(time.Second), never, false, nil) // another process started in the same bucket
	exec(write, ownerKey, apiOwner)                           // Simulate a rollback before the stale execution arrives.
	rolledBack, err := restarted.CommitPassiveASNObservation(ctx, now.Add(edgequality.PassiveASNInterval), edges, nil, never)
	testkit.Requiref(t, !(rolledBack || err != nil), "rolled-back writer admitted a new bucket: %t, %v", rolledBack, err)
	read(next, 1)
	progress(restarted, apiOwner, now)
}

func TestPassiveASNCheckpointTime(t *testing.T) {
	at := time.Now().UTC()
	raw := []byte(`{"observed_at":"` + at.Format(time.RFC3339Nano) + `","future_field":"ignored by time check"}`)
	if got, err := passiveASNCheckpointTime(raw); err != nil || !got.Equal(at) {
		t.Fatalf("could not read checkpoint time: %v %v", got, err)
	}
	for _, raw := range [][]byte{nil, []byte(`{}`), []byte(`{"observed_at":false}`), make([]byte, passiveASNCheckpointByteLimit+1)} {
		if _, err := passiveASNCheckpointTime(raw); err == nil {
			t.Fatal("invalid checkpoint accepted")
		}
	}
}
