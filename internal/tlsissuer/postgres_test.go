package tlsissuer

import (
	"database/sql"
	"errors"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/store"
	"fugue/internal/testpostgres"
	"fugue/internal/tlsissuance"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresTLSWorkerResumesFencedIssuance(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	ctx := t.Context()
	api := store.New(dsn)
	t.Cleanup(func() { _ = api.Close() })
	api.ConfigureDataBlobDir(t.TempDir())
	if err := api.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	if err := schemamigrate.MigrateEdgeInstanceFencing(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	if err := api.Init(); err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	run := func(query string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	const password = "fugue-test-tls-issuer"
	var systemID, databaseName string
	if err := admin.QueryRowContext(ctx, `SELECT system_identifier::text, current_database() FROM pg_control_system()`).Scan(&systemID, &databaseName); err != nil {
		t.Fatal(err)
	}
	const runtimeRole = "fugue_test_tls_legacy_api"
	quotedDatabase := pgx.Identifier{databaseName}.Sanitize()
	run(`CREATE ROLE fugue_test_tls_legacy_api LOGIN NOINHERIT;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.fugue_meta TO fugue_test_tls_legacy_api;`)
	run(`ALTER DATABASE ` + quotedDatabase + ` OWNER TO ` + runtimeRole)
	defer func() {
		if _, err := admin.Exec(`ALTER DATABASE ` + quotedDatabase + ` OWNER TO postgres;
DROP OWNED BY fugue_test_tls_legacy_api; DROP ROLE fugue_test_tls_legacy_api;`); err != nil {
			t.Error(err)
		}
	}()
	run(`REVOKE CREATE ON SCHEMA public FROM PUBLIC`)
	render := func(mode string) []byte {
		t.Helper()
		installer := exec.CommandContext(ctx, "python3", "-B", "-c", `
import sys
from scripts.apply_tls_issuer_handoff import activation_sql
from scripts.provision_observation_worker_database import scram_verifier
from scripts.provision_tls_issuer import ROLE, SCHEMA, SECRET, TLSProvision

uid = "a0000000-0000-0000-0000-000000000001"
provision = TLSProvision({"schema": SCHEMA, "namespace": "fugue-test", "cluster": "fugue-test",
    "clusterUID": uid, "systemID": sys.argv[1], "database": sys.argv[2], "role": ROLE, "secret": SECRET})

if sys.argv[4] == "install":
    print(provision.role_sql(uid, scram_verifier(sys.argv[3])))
else:
    print(activation_sql(provision, uid))
`, systemID, databaseName, password, mode)
		installer.Dir = "../.."
		sql, err := installer.CombinedOutput()
		if err != nil {
			t.Fatalf("could not render the release SQL: %v\n%s", err, sql)
		}
		return sql
	}
	schema := render("install")
	install := func() {
		t.Helper()
		psql := exec.CommandContext(ctx, "psql", dsn, "-Xq", "-v", "ON_ERROR_STOP=1")
		psql.Stdin = strings.NewReader(string(schema))
		if output, err := psql.CombinedOutput(); err != nil {
			t.Fatalf("capability installation failed on disposable PostgreSQL: %v\n%s", err, output)
		}
	}
	install()
	defer func() {
		if _, err := admin.Exec(`DROP OWNED BY fugue_tls_issuer_worker; DROP ROLE fugue_tls_issuer_worker`); err != nil {
			t.Error(err)
		}
	}()
	install()
	workerURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	workerURL.User = url.UserPassword(postgresWorkerRole, password)
	open := func() *PostgresWorker {
		t.Helper()
		w, err := OpenPostgresWorker(ctx, workerURL.String())
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	worker := open()
	defer worker.Close()
	if _, err := worker.db.ExecContext(ctx, `SELECT FROM public.fugue_meta`); err == nil {
		t.Fatal("issuer can read general metadata")
	}
	const tenant, project, app = "tls_tenant", "tls_project", "tls_app"
	const zone, host = "example.test", "app.example.test"
	run(`INSERT INTO public.fugue_tenants (id, name, slug, status, created_at, updated_at)
VALUES ('tls_tenant','TLS tenant','tls-tenant','active',clock_timestamp(),clock_timestamp());
INSERT INTO public.fugue_projects (id, tenant_id, name, slug, created_at, updated_at)
VALUES ('tls_project','tls_tenant','TLS project','tls-project',clock_timestamp(),clock_timestamp());
INSERT INTO public.fugue_apps (id, tenant_id, project_id, name, spec_json, status_json, created_at, updated_at)
VALUES ('tls_app','tls_tenant','tls_project','tls-app','{}','{}',clock_timestamp(),clock_timestamp());`)
	if _, err := api.PutHostedZone(model.HostedZone{ZoneName: zone, TenantID: tenant, ProjectID: project,
		Status: "active", DelegationStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	if _, err := api.PutAppDomain(model.AppDomain{Hostname: host, TenantID: tenant, AppID: app,
		Status: model.AppDomainStatusVerified, DNSMode: model.AppDomainDNSModeManual}); err != nil {
		t.Fatal(err)
	}
	domain := tlsissuance.DomainPolicy{Hostname: host, TenantID: tenant, AppID: app, Mode: "dns-01", DNSZone: zone,
		ValidationTargets: []string{"192.0.2.1:53"}}
	policy := tlsissuance.Policy{Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true,
		DirectoryURL: "https://ca.example.test/directory", IssuerID: "test-issuer", RenewBeforeHours: 720,
		RetryBaseSeconds: 3600, Domains: []tlsissuance.DomainPolicy{domain}}
	if err := api.PutTLSIssuancePolicy(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if p, err := worker.ReadTLSIssuancePolicy(ctx); err != nil || p.Generation != policy.Generation {
		t.Fatalf("standby policy: generation %d, error %v", p.Generation, err)
	}
	if _, err := worker.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, "account"); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("standby read private account state: %v", err)
	}
	recordOrder := func(s *tlsissuance.State) error {
		s.Order = &tlsissuance.OrderProgress{URI: "https://ca.example.test/orders/1", AppID: app, TenantID: tenant, Generation: 1}
		return nil
	}
	if err := api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, recordOrder); err != nil {
		t.Fatal(err)
	}
	activation := render("activate")
	apply := func() ([]byte, error) {
		psql := exec.CommandContext(ctx, "psql", dsn, "-Xq", "-v", "ON_ERROR_STOP=1")
		psql.Stdin = strings.NewReader(string(activation))
		return psql.CombinedOutput()
	}
	if err := api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		s.Owner = "api-attempt"
		s.LeaseUntil = time.Now().Add(20 * time.Minute)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if output, err := apply(); err == nil || !strings.Contains(string(output), "lease has not drained") {
		t.Fatalf("transfer did not defer while API owned a live lease: %v\n%s", err, output)
	}
	if err := api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		s.Owner, s.LeaseUntil = "", time.Time{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if output, err := apply(); err != nil {
			t.Fatalf("transfer failed on fixture: %v\n%s", err, output)
		}
	}
	for _, statement := range []string{
		`UPDATE public.fugue_meta SET value='api' WHERE key='tls-issuance/v1/writer'`,
		`DELETE FROM public.fugue_meta WHERE key LIKE 'tls-issuance/v1/state/%'`,
		`ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_tls_issuer_writer_v1`,
	} {
		tx, err := admin.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `SET LOCAL ROLE `+runtimeRole); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		_, err = tx.ExecContext(ctx, statement)
		_ = tx.Rollback()
		var denied *pgconn.PgError
		if !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("old API could alter TLS authority: %v", err)
		}
	}
	now := time.Now().UTC()
	if err := worker.UpdateTLSIssuanceStateForWriter(ctx, store.TLSIssuanceWorkerWriter, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		if s.Order == nil || s.Order.URI == "" {
			return errors.New("API order was lost")
		}
		s.Owner, s.LeaseUntil = "worker-attempt", now.Add(20*time.Minute)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	replacement := open()
	defer replacement.Close()
	if state, err := replacement.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host); err != nil || state.Order == nil || state.Owner != "worker-attempt" {
		t.Fatalf("restart lost order or owner: %v", err)
	}
	if err := api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, recordOrder); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("old API admitted: %v", err)
	}
	if _, err := replacement.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, "other.example.test"); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("unconfigured domain admitted: %v", err)
	}
	if got, err := replacement.ReadTLSIssuanceProject(ctx, domain); err != nil || got != project {
		t.Fatalf("project: %q, %v", got, err)
	}
	effect := store.TLSIssuanceEffect{Writer: store.TLSIssuanceWorkerWriter, Policy: policy, Domain: domain, Attempt: "worker-attempt"}
	challenge := model.DNSACMEChallenge{Zone: zone, Name: "_acme-challenge." + host, Value: strings.Repeat("a", 43),
		TTL: 30, Owner: policy.IssuerID, CreatedBy: "tls-issuer", ExpiresAt: now.Add(10 * time.Minute)}
	proof, err := replacement.PresentIssuerDNSChallenge(ctx, challenge, effect)
	if err != nil || !strings.HasPrefix(proof.ID, "dnsacme_") {
		t.Fatalf("present proof: %q, %v", proof.ID, err)
	}
	newer, err := replacement.PresentIssuerDNSChallenge(ctx, challenge, effect)
	if err != nil || !newer.UpdatedAt.After(proof.UpdatedAt) {
		t.Fatalf("refresh proof: %v", err)
	}
	if _, err := replacement.RemoveIssuerDNSChallenge(ctx, proof, effect); !errors.Is(err, tlsissuance.ErrLeaseLost) {
		t.Fatalf("stale proof removed current proof: %v", err)
	}
	if _, err := replacement.RemoveIssuerDNSChallenge(ctx, newer, effect); err != nil {
		t.Fatal(err)
	}
	end := now.Add(90 * 24 * time.Hour)
	cert := model.EdgeTLSCertificate{Hostname: host, AppID: app, TenantID: tenant, CertificatePEM: "fixture-chain",
		PrivateKeyPEM: "fixture-key", CertificateSHA256: "fixture-sha", NotAfter: &end}
	if _, err := replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "foreign-fingerprint", effect); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("wrong CAS allowed: %v", err)
	}
	if _, err := replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "", effect); err != nil {
		t.Fatal(err)
	}
	if got, err := api.GetEdgeTLSCertificate(host); err != nil || got.CertificateSHA256 != cert.CertificateSHA256 {
		t.Fatalf("serving API read: %v", err)
	}
	if got, err := replacement.ReadTLSIssuanceCertificate(ctx, domain); err != nil || got.PrivateKeyPEM != cert.PrivateKeyPEM {
		t.Fatalf("issuer cannot validate its certificate: %v", err)
	}
	policy.Generation++
	if err := api.PutTLSIssuancePolicy(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.PresentIssuerDNSChallenge(ctx, challenge, effect); !errors.Is(err, tlsissuance.ErrLeaseLost) {
		t.Fatalf("old policy published a proof: %v", err)
	}
}
