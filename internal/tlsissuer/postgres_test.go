package tlsissuer

import (
	"database/sql"
	"errors"
	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
	"fugue/internal/tlsissuance"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestPostgresTLSWorkerResumesFencedIssuance(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	ctx := t.Context()
	api := store.New(dsn)
	t.Cleanup(func() { _ = api.Close() })
	api.ConfigureDataBlobDir(t.TempDir())
	testkit.NoErr(t, api.BootstrapSchema())
	testkit.NoErr(t, schemamigrate.MigrateEdgeInstanceFencing(ctx, dsn))
	testkit.NoErr(t, api.Init())
	admin, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer admin.Close()
	run := func(query string) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(admin.ExecContext(ctx, query)))
	}
	const password = "fugue-test-tls-issuer"
	var systemID, databaseName string
	testkit.NoErr(t, admin.QueryRowContext(ctx, `SELECT system_identifier::text, current_database() FROM pg_control_system()`).Scan(&systemID, &databaseName))
	const runtimeRole = "fugue_test_tls_legacy_api"
	quotedDatabase := pgx.Identifier{databaseName}.Sanitize()
	run(`CREATE ROLE fugue_test_tls_legacy_api LOGIN NOINHERIT;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.fugue_meta TO fugue_test_tls_legacy_api;`)
	run(`ALTER DATABASE ` + quotedDatabase + ` OWNER TO ` + runtimeRole)
	defer func() {
		testkit.CheckNoErr(t, testkit.Err(admin.Exec(`ALTER DATABASE `+quotedDatabase+` OWNER TO postgres;
DROP OWNED BY fugue_test_tls_legacy_api; DROP ROLE fugue_test_tls_legacy_api;`)))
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
		testkit.NoErrf(t, err, "could not render the release SQL: %v\n%s", err, sql)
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
		testkit.CheckNoErr(t, testkit.Err(admin.Exec(`DROP OWNED BY fugue_tls_issuer_worker; DROP ROLE fugue_tls_issuer_worker`)))
	}()
	install()
	workerURL, err := url.Parse(dsn)
	testkit.NoErr(t, err)
	workerURL.User = url.UserPassword(postgresWorkerRole, password)
	open := func() *PostgresWorker {
		t.Helper()
		w := testkit.Must(OpenPostgresWorker(ctx, workerURL.String()))(t)
		return w
	}
	worker := open()
	defer worker.Close()
	testkit.WantErr(t, testkit.Err(worker.db.ExecContext(ctx, `SELECT FROM public.fugue_meta`)), "issuer can read general metadata")
	const tenant, project, app = "tls_tenant", "tls_project", "tls_app"
	const zone, host = "example.test", "app.example.test"
	run(`INSERT INTO public.fugue_tenants (id, name, slug, status, created_at, updated_at)
VALUES ('tls_tenant','TLS tenant','tls-tenant','active',clock_timestamp(),clock_timestamp());
INSERT INTO public.fugue_projects (id, tenant_id, name, slug, created_at, updated_at)
VALUES ('tls_project','tls_tenant','TLS project','tls-project',clock_timestamp(),clock_timestamp());
INSERT INTO public.fugue_apps (id, tenant_id, project_id, name, spec_json, status_json, created_at, updated_at)
VALUES ('tls_app','tls_tenant','tls_project','tls-app','{}','{}',clock_timestamp(),clock_timestamp());`)
	testkit.NoErr(t, testkit.Err(api.PutHostedZone(model.HostedZone{ZoneName: zone, TenantID: tenant, ProjectID: project, Status: "active", DelegationStatus: "ready"})))
	testkit.NoErr(t, testkit.Err(api.PutAppDomain(model.AppDomain{Hostname: host, TenantID: tenant, AppID: app, Status: model.AppDomainStatusVerified, DNSMode: model.AppDomainDNSModeManual})))
	domain := tlsissuance.DomainPolicy{Hostname: host, TenantID: tenant, AppID: app, Mode: "dns-01", DNSZone: zone, ValidationTargets: []string{"192.0.2.1:53"}}
	policy := tlsissuance.Policy{Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true, DirectoryURL: "https://ca.example.test/directory", IssuerID: "test-issuer", RenewBeforeHours: 720, RetryBaseSeconds: 3600, Domains: []tlsissuance.DomainPolicy{domain}}
	testkit.NoErr(t, api.PutTLSIssuancePolicy(ctx, policy))
	if p, err := worker.ReadTLSIssuancePolicy(ctx); err != nil || p.Generation != policy.Generation {
		t.Fatalf("standby policy: generation %d, error %v", p.Generation, err)
	}
	testkit.ErrIs(t, testkit.Err(worker.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, "account")), tlsissuance.ErrDeferred, "standby read private account state")
	recordOrder := func(s *tlsissuance.State) error {
		s.Order = &tlsissuance.OrderProgress{URI: "https://ca.example.test/orders/1", AppID: app, TenantID: tenant, Generation: 1}
		return nil
	}
	testkit.NoErr(t, api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, recordOrder))
	activation := render("activate")
	apply := func() ([]byte, error) {
		psql := exec.CommandContext(ctx, "psql", dsn, "-Xq", "-v", "ON_ERROR_STOP=1")
		psql.Stdin = strings.NewReader(string(activation))
		return psql.CombinedOutput()
	}
	testkit.NoErr(t, api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		s.Owner = "api-attempt"
		s.LeaseUntil = time.Now().Add(20 * time.Minute)
		return nil
	}))
	if output, err := apply(); err == nil || !strings.Contains(string(output), "lease has not drained") {
		t.Fatalf("transfer did not defer while API owned a live lease: %v\n%s", err, output)
	}
	testkit.NoErr(t, api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		s.Owner, s.LeaseUntil = "", time.Time{}
		return nil
	}))
	for range 2 {
		if output, err := apply(); err != nil {
			t.Fatalf("transfer failed on fixture: %v\n%s", err, output)
		}
	}
	for _, statement := range []string{`UPDATE public.fugue_meta SET value='api' WHERE key='tls-issuance/v1/writer'`, `DELETE FROM public.fugue_meta WHERE key LIKE 'tls-issuance/v1/state/%'`, `ALTER TABLE public.fugue_meta DISABLE TRIGGER fugue_tls_issuer_writer_v1`} {
		tx, err := admin.BeginTx(ctx, nil)
		testkit.NoErr(t, err)
		if _, err := tx.ExecContext(ctx, `SET LOCAL ROLE `+runtimeRole); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		_, err = tx.ExecContext(ctx, statement)
		_ = tx.Rollback()
		var denied *pgconn.PgError
		testkit.Requiref(t, !(!errors.As(err, &denied) || denied.Code != "42501"), "old API could alter TLS authority: %v", err)
	}
	now := time.Now().UTC()
	testkit.NoErr(t, worker.UpdateTLSIssuanceStateForWriter(ctx, tlsissuance.WorkerWriter, policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		if s.Order == nil || s.Order.URI == "" {
			return errors.New("API order was lost")
		}
		s.Owner, s.LeaseUntil = "worker-attempt", now.Add(20*time.Minute)
		return nil
	}))
	testkit.NoErr(t, worker.Close())
	replacement := open()
	defer replacement.Close()
	if state, err := replacement.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host); err != nil || state.Order == nil || state.Owner != "worker-attempt" {
		t.Fatalf("restart lost order or owner: %v", err)
	}
	testkit.ErrIs(t, api.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, host, recordOrder), tlsissuance.ErrDeferred, "old API admitted")
	testkit.ErrIs(t, testkit.Err(replacement.ReadTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, "other.example.test")), tlsissuance.ErrDeferred, "unconfigured domain admitted")
	if got, err := replacement.ReadTLSIssuanceProject(ctx, domain); err != nil || got != project {
		t.Fatalf("project: %q, %v", got, err)
	}
	effect := tlsissuance.Effect{Writer: tlsissuance.WorkerWriter, Policy: policy, Domain: domain, Attempt: "worker-attempt"}
	challenge := model.DNSACMEChallenge{Zone: zone, Name: "_acme-challenge." + host, Value: strings.Repeat("a", 43), TTL: 30, Owner: policy.IssuerID, CreatedBy: "tls-issuer", ExpiresAt: now.Add(10 * time.Minute)}
	proof, err := replacement.PresentIssuerDNSChallenge(ctx, challenge, effect)
	testkit.Requiref(t, !(err != nil || !strings.HasPrefix(proof.ID, "dnsacme_")), "present proof: %q, %v", proof.ID, err)
	newer, err := replacement.PresentIssuerDNSChallenge(ctx, challenge, effect)
	testkit.Requiref(t, !(err != nil || !newer.UpdatedAt.After(proof.UpdatedAt)), "refresh proof: %v", err)
	testkit.ErrIs(t, testkit.Err(replacement.RemoveIssuerDNSChallenge(ctx, proof, effect)), tlsissuance.ErrLeaseLost, "stale proof removed current proof")
	testkit.NoErr(t, testkit.Err(replacement.RemoveIssuerDNSChallenge(ctx, newer, effect)))
	end := now.Add(90 * 24 * time.Hour)
	cert := model.EdgeTLSCertificate{Hostname: host, AppID: app, TenantID: tenant, CertificatePEM: "fixture-chain", PrivateKeyPEM: "fixture-key", CertificateSHA256: "fixture-sha", NotAfter: &end}
	testkit.ErrIs(t, testkit.Err(replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "foreign-fingerprint", effect)), store.ErrConflict, "wrong CAS allowed")
	testkit.NoErr(t, testkit.Err(replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "", effect)))
	if got, err := api.GetEdgeTLSCertificate(host); err != nil || got.CertificateSHA256 != cert.CertificateSHA256 {
		t.Fatalf("serving API read: %v", err)
	}
	if got, err := replacement.ReadTLSIssuanceCertificate(ctx, domain); err != nil || got.PrivateKeyPEM != cert.PrivateKeyPEM {
		t.Fatalf("issuer cannot validate its certificate: %v", err)
	}
	policy.Generation++
	testkit.NoErr(t, api.PutTLSIssuancePolicy(ctx, policy))
	testkit.ErrIs(t, testkit.Err(replacement.PresentIssuerDNSChallenge(ctx, challenge, effect)), tlsissuance.ErrLeaseLost, "old policy published a proof")

	// A verified CNAME enters the same capability boundary as a static entry.
	// No new SQL grants or API-side certificate writer are needed.
	const base = "dns.platform.test"
	alias := model.AppDomain{Hostname: "new.customer.test", TenantID: tenant, AppID: app, Status: model.AppDomainStatusVerified,
		DNSMode: model.AppDomainDNSModeExternal, DNSStatus: model.AppDomainDNSStatusReady, DNSRecordKind: model.AppDomainDNSRecordKindCNAME,
		RouteTarget: model.CustomDomainTargetLabel(tenant, app) + "." + base}
	testkit.NoErr(t, testkit.Err(api.PutAppDomain(alias)))
	policy.Generation++
	policy.VerifiedExternalCNAME = &tlsissuance.ExternalCNAMEPolicy{TargetBase: base, ValidationTargets: []string{"192.0.2.1"}}
	testkit.NoErr(t, api.PutTLSIssuancePolicy(ctx, policy))
	effective := testkit.Must(replacement.ReadTLSIssuancePolicy(ctx))(t)
	member, found := effective.Domain(alias.Hostname)
	testkit.Require(t, found && member.Mode == "http-01" && member.AppID == app && member.TenantID == tenant, "verified owner missing from worker policy")
	testkit.Equal(t, testkit.Must(replacement.ReadTLSIssuanceProject(ctx, member))(t), project)
	testkit.NoErr(t, replacement.UpdateTLSIssuanceStateForWriter(ctx, tlsissuance.WorkerWriter, policy.IssuerID, policy.DirectoryURL, alias.Hostname, func(state *tlsissuance.State) error {
		state.Owner, state.LeaseUntil = "http-attempt", time.Now().Add(time.Minute)
		return nil
	}))
	httpEffect := tlsissuance.Effect{Writer: tlsissuance.WorkerWriter, Policy: effective, Domain: member, Attempt: "http-attempt"}
	cert.Hostname = alias.Hostname
	testkit.NoErr(t, testkit.Err(replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "", httpEffect)))
	testkit.Equal(t, testkit.Must(api.GetEdgeTLSCertificate(alias.Hostname))(t).CertificateSHA256, cert.CertificateSHA256)
	alias.DNSStatus = model.AppDomainDNSStatusPending
	testkit.NoErr(t, testkit.Err(api.PutAppDomain(alias)))
	testkit.ErrIs(t, testkit.Err(replacement.PublishIssuedAppDomainCertificate(ctx, cert, project, "", httpEffect)), store.ErrConflict, "withdrawn DNS proof still admitted")
	testkit.NoErr(t, testkit.Err(api.GetEdgeTLSCertificate(alias.Hostname)), "withdrawal deleted a serving certificate")
}
