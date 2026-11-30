package productioncontrol

import (
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestTLSIssuerBaselineRetainedEvidence(t *testing.T) {
	dir := t.TempDir()
	var refs []string
	for _, report := range []string{"revocation", "drainage", "worker continuity", "rollback continuity"} {
		raw := []byte(report)
		ref := digest(raw)
		if err := os.WriteFile(filepath.Join(dir, ref[7:]+".json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	source, err := OpenWitnessDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	evidence := TLSIssuerBaselineEvidence{refs[0], refs[1], refs[2], refs[3]}
	if err := evidence.VerifyRetained(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, refs[3][7:]+".json"), []byte("substituted"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := evidence.VerifyRetained(t.Context(), source); err == nil {
		t.Fatal("a modified rollback continuity record retained its original digest")
	}
}

func TestPostgresTLSIssuerObserver(t *testing.T) {
	address := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", address)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	execFile := func(name string) {
		t.Helper()
		raw, err := os.ReadFile("../schemamigrate/" + name)
		if err != nil {
			t.Fatal(err)
		}
		exec(string(raw))
	}
	p := TLSIssuerProvider{Role: fmt.Sprintf("fugue_tls_observer_%d", os.Getpid())}
	var administrator string
	if err := db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database(),current_user
		FROM pg_control_system()`).Scan(&p.SystemID, &p.Database, &administrator); err != nil {
		t.Fatal(err)
	}
	dbName := pgx.Identifier{p.Database}.Sanitize()
	admin := pgx.Identifier{administrator}.Sanitize()
	api := fmt.Sprintf("fugue_tls_api_observer_%d", os.Getpid())
	exec("CREATE ROLE " + api + "; CREATE ROLE " + p.Role + " LOGIN PASSWORD 'tls-observer-fixture'")
	defer func() {
		if _, err := db.Exec("ALTER DATABASE " + dbName + " OWNER TO " + admin + "; DROP OWNED BY " +
			api + "," + p.Role + "; DROP ROLE " + api + "," + p.Role); err != nil {
			t.Error(err)
		}
	}()
	exec("ALTER DATABASE " + dbName + " OWNER TO " + api)
	exec(`REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE SCHEMA fugue_tls_issuer;
		REVOKE ALL ON SCHEMA fugue_tls_issuer FROM PUBLIC;
		CREATE TABLE IF NOT EXISTS public.fugue_meta (key text PRIMARY KEY, value text, updated_at timestamptz);
		CREATE FUNCTION fugue_tls_issuer.writer_v1() RETURNS text
			LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
			SELECT COALESCE((SELECT value FROM public.fugue_meta WHERE key='tls-issuance/v1/writer'),'api')
			$$;
		REVOKE ALL ON FUNCTION fugue_tls_issuer.writer_v1() FROM PUBLIC;
		INSERT INTO public.fugue_meta (key,value,updated_at) VALUES
			('tls-issuance/v1/policy','{"generation":17}', clock_timestamp());`)
	execFile("tls_issuer_observation.sql")
	execFile("tls_issuer_observation.sql")
	exec(`GRANT USAGE ON SCHEMA fugue_tls_issuer TO ` + p.Role + `;
		GRANT SELECT ON fugue_tls_issuer.writer_observation_v1 TO ` + p.Role + `;
		GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO ` + p.Role)
	parsed, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword(p.Role, "tls-observer-fixture")
	reader, err := sql.Open("pgx", parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	state := func(want string) TLSIssuerObservation {
		t.Helper()
		got, err := p.Observe(ctx, reader)
		if err != nil || got.State != want || got.Resource != TLSIssuerResource || got.PolicyGeneration != 17 {
			t.Fatalf("expected %s, got %+v (%v)", want, got, err)
		}
		return got
	}
	reject := func(db *sql.DB) {
		t.Helper()
		if got, err := p.Observe(ctx, db); err == nil {
			t.Fatalf("unexpected TLS issuer observation: %+v", got)
		}
	}
	reject(db)
	before := state(TLSIssuerAPIDrained)
	if before.Owner != "api" || before.Fenced || before.TransferUnix != nil {
		t.Fatalf("unexpected API owner: %+v", before)
	}
	exec(`INSERT INTO public.fugue_meta (key,value,updated_at) VALUES ('tls-issuance/v1/state/fixture',
		json_build_object('lease_until',clock_timestamp()+interval '10 seconds')::text, clock_timestamp());`)
	state(TLSIssuerAPIDraining)
	exec(`DELETE FROM public.fugue_meta WHERE key='tls-issuance/v1/state/fixture'`)
	exec(`GRANT SELECT (value) ON public.fugue_meta TO ` + p.Role)
	reject(reader)
	exec(`REVOKE SELECT (value) ON public.fugue_meta FROM ` + p.Role)
	exec(`GRANT EXECUTE ON FUNCTION fugue_tls_issuer.writer_v1() TO ` + p.Role)
	reject(reader)
	exec(`REVOKE EXECUTE ON FUNCTION fugue_tls_issuer.writer_v1() FROM ` + p.Role)

	execFile("tls_issuer_activate.sql")
	after := state(TLSIssuerWorkerFenced)
	if after.Owner != "worker" || !after.Fenced || after.TransferUnix == nil || *after.TransferUnix <= 0 {
		t.Fatalf("unexpected worker owner: %+v", after)
	}
	exec("GRANT EXECUTE ON FUNCTION fugue_tls_issuer.worker_peer_observation_v1(inet) TO " + p.Role)
	state(TLSIssuerWorkerFenced)
	testTLSIssuerPeer(t, db, reader, p, parsed)
	testTLSIssuerBaseline(t, db, reader, p, before, after)
	exec(`ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_tls_issuer_writer_v1`)
	reject(reader)
	exec(`ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_tls_issuer_writer_v1`)
	exec(`GRANT TRIGGER ON public.fugue_meta TO ` + api)
	reject(reader)
}

func testTLSIssuerPeer(t *testing.T, admin, reader *sql.DB, provider TLSIssuerProvider, endpoint *url.URL) {
	t.Helper()
	ctx := t.Context()
	if _, err := admin.ExecContext(ctx, "CREATE ROLE fugue_tls_issuer_worker LOGIN PASSWORD 'tls-worker-fixture'"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP ROLE fugue_tls_issuer_worker"); err != nil {
			t.Error(err)
		}
	}()
	workerURL := *endpoint
	workerURL.User = url.UserPassword("fugue_tls_issuer_worker", "tls-worker-fixture")
	worker, err := sql.Open("pgx", workerURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	var own string
	if err := worker.QueryRowContext(ctx, "SELECT host(inet_client_addr())").Scan(&own); err != nil {
		t.Fatal(err)
	}
	addr, err := netip.ParseAddr(own)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := provider.ObserveWorker(ctx, reader, addr); err != nil || got.State != TLSIssuerWorkerFenced {
		t.Fatalf("the fenced primary did not confirm the dedicated Worker peer: %+v %v", got, err)
	}
	if _, err := provider.ObserveWorker(ctx, reader, netip.MustParseAddr("192.0.2.31")); err == nil {
		t.Fatal("TLS observer accepted a different Worker peer")
	}
}

func testTLSIssuerBaseline(t *testing.T, db, reader *sql.DB, provider TLSIssuerProvider, before, after TLSIssuerObservation) {
	t.Helper()
	ctx := t.Context()
	if err := ApplySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	ownerIntent, payload, ownerKey, owners, _ := approvalFixture(t)
	j, err := NewJournal(db, owners)
	if err != nil {
		t.Fatal(err)
	}
	pub, observer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Truncate(time.Second).Add(time.Second)
	j.now = func() time.Time { return now }
	scope := Scope{ownerIntent.ClusterID, TLSIssuerResource}
	evidence := TLSIssuerBaselineEvidence{
		digest([]byte("revocation")), digest([]byte("drainage")), digest([]byte("continuity")), digest([]byte("rollback")),
	}
	if _, err := DraftTLSIssuerBaseline(scope, before, evidence, "observer-a", now); err == nil {
		t.Fatal("the old API owner was accepted as the transferred Worker")
	}
	wrongEvidence := evidence
	wrongEvidence.RollbackContinuityDigest = evidence.WorkerContinuityDigest
	if _, err := DraftTLSIssuerBaseline(scope, after, wrongEvidence, "observer-a", now); err == nil {
		t.Fatal("one report substituted for continuity and rollback")
	}
	draft, err := DraftTLSIssuerBaseline(scope, after, evidence, "observer-a", now)
	if err != nil {
		t.Fatal(err)
	}
	draft.ExpiresAt = draft.ObservedAt + 30
	source := memoryWitnesses{}
	baseline := Baseline{scope, draft.version(), fixtureWitness(t, observer, draft, source)}
	importBaseline := func(e TLSIssuerBaselineEvidence, key ed25519.PublicKey) (bool, error) {
		return j.ImportTLSIssuerBaseline(ctx, baseline, provider, reader, e, source, draft.KeyID, key)
	}
	wrongEvidence.RollbackContinuityDigest = digest([]byte("unreviewed rollback"))
	if created, err := importBaseline(wrongEvidence, pub); err == nil || created {
		t.Fatal("the witness permitted a different rollback continuity record")
	}
	if created, err := importBaseline(evidence, owners["owner-a"].PublicKey); err == nil || created {
		t.Fatal("an owner key could authorize its own technical observation")
	}
	now = time.Unix(draft.ExpiresAt, 0)
	if created, err := importBaseline(evidence, pub); err == nil || created {
		t.Fatal("the import accepted an expired witness")
	}
	now = time.Unix(draft.ObservedAt, 0)
	lock, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('tls-issuance/v1/policy',0))`); err != nil {
		t.Fatal(err)
	}
	if created, err := importBaseline(evidence, pub); !errors.Is(err, ErrResourceDrift) || created {
		t.Fatalf("import raced a TLS policy update: %v, %v", created, err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if created, err := importBaseline(evidence, pub); err != nil || !created {
		t.Fatalf("could not import the exact live baseline: %v, %v", created, err)
	}
	if created, err := importBaseline(evidence, pub); err != nil || created {
		t.Fatalf("retry changed the durable baseline: %v, %v", created, err)
	}
	if state, err := j.ReadResource(ctx, scope); err != nil || state.Baseline != baseline || state.Pending != "" {
		t.Fatalf("unexpected journal state: %+v, %v", state, err)
	}
	ownerIntent.ResourceID, ownerIntent.Operation = scope.ResourceID, Maintenance
	ownerIntent.Generation, ownerIntent.CurrentDigest, ownerIntent.RollbackDigest = baseline.Verified.Generation,
		baseline.Verified.Digest, baseline.Verified.Digest
	intent, err := j.RecordIntent(ctx, "operator-a", ownerIntent, payload)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := SignApproval(ownerIntent, "owner-a", ownerKey, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	approval, err := j.RecordApproval(ctx, signed)
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := j.ReserveExecution(ctx, "worker-a", intent.Digest, approval.Digest); err == nil || created {
		t.Fatal("the adopted TLS issuer allowed a generic execution claim")
	}
	var pgError *pgconn.PgError
	if _, err := db.ExecContext(ctx, `INSERT INTO fugue_control.execution_claims
		(cluster_id,resource_id,fence,intent_digest,approval_digest,actor) VALUES ($1,$2,1,$3,$4,'worker-a')`,
		scope.ClusterID, scope.ResourceID, intent.Digest, approval.Digest); !errors.As(err, &pgError) ||
		pgError.ConstraintName != "tls_issuer_writer_no_claim" {
		t.Fatalf("database did not reject a direct TLS issuer claim: %v", err)
	}
}
