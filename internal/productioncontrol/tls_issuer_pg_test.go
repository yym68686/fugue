package productioncontrol

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"

	"fugue/internal/testpostgres"
	"github.com/jackc/pgx/v5"
)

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
	exec(`ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_tls_issuer_writer_v1`)
	reject(reader)
	exec(`ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_tls_issuer_writer_v1`)
	exec(`GRANT TRIGGER ON public.fugue_meta TO ` + api)
	reject(reader)
}
