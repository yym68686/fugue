package store

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/tlscertificate"
	"fugue/internal/tlsissuance"
)

func TestPostgresTLSIssuanceMembershipUsesExactOwnerAndClaimTransaction(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	const tenant, project, app = "tenant_first", "project_first", "app_first"
	const host, base = "www.customer.test", "dns.platform.test"
	seedStoreTestIdentity(t, s, tenant, project, app)
	p := tlsissuance.Policy{
		Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true, DirectoryURL: "https://ca.example.test/directory",
		IssuerID: "test-issuer", RenewBeforeHours: 720, RetryBaseSeconds: 3600, Domains: []tlsissuance.DomainPolicy{},
		VerifiedExternalCNAME: &tlsissuance.ExternalCNAMEPolicy{TargetBase: base, ValidationTargets: []string{"192.0.2.1"}},
	}
	testkit.NoErr(t, s.PutTLSIssuancePolicy(ctx, p))
	d := model.AppDomain{Hostname: host, TenantID: tenant, AppID: app, DNSMode: model.AppDomainDNSModeExternal,
		Status: model.AppDomainStatusVerified, DNSStatus: model.AppDomainDNSStatusReady, DNSRecordKind: model.AppDomainDNSRecordKindCNAME,
		RouteTarget: model.CustomDomainTargetLabel(tenant, app) + "." + base}
	check := func(want string) {
		t.Helper()
		current := testkit.Must(s.ReadTLSIssuancePolicy(ctx))(t)
		entry, ok := current.Domain(host)
		testkit.Equal(t, ok, want != "", "membership")
		testkit.Equal(t, entry.AppID, want, "app owner")
		testkit.Equal(t, current.Generation, p.Generation, "admin generation")
	}
	for _, mismatch := range []string{"wrong target", "manual DNS", "pending", "flattened"} {
		other := d
		switch mismatch {
		case "wrong target":
			other.RouteTarget = model.CustomDomainTargetLabel("other-tenant", app) + "." + base
		case "manual DNS":
			other.DNSMode = model.AppDomainDNSModeManual
		case "pending":
			other.Status = model.AppDomainStatusPending
		case "flattened":
			other.DNSRecordKind = model.AppDomainDNSRecordKindFlattened
		}
		testkit.NoErr(t, testkit.Err(s.PutAppDomain(other)), mismatch)
		check("")
	}
	testkit.NoErr(t, testkit.Err(s.PutAppDomain(d)))
	check(app)
	tx := testkit.Must(s.db.BeginTx(ctx, nil))(t)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", tlsIssuancePolicyKey)))
	testkit.ErrIs(t, testkit.Err(s.DeleteAppDomain(app, host)), ErrConflict)
	testkit.NoErr(t, tx.Rollback())
	testkit.NoErr(t, testkit.Err(s.GetAppDomain(host)), "withdrawal escaped aborted membership transaction")
	check(app)
	expiry := time.Now().Add(60 * 24 * time.Hour)
	cert := model.EdgeTLSCertificate{Hostname: host, TenantID: tenant, AppID: app, IssuerStorage: tlscertificate.ImportedIssuerStorage,
		NotAfter: &expiry, CertificatePEM: "fixture-cert", PrivateKeyPEM: "fixture-key", MetadataJSON: "{}", CertificateSHA256: strings.Repeat("a", 64)}
	testkit.NoErr(t, testkit.Err(s.ImportAppDomainCertificate(cert, project, "", []string{host})))
	check("")
	testkit.NoErr(t, testkit.Err(s.DeleteAppDomain(app, host)))
	seedStoreTestIdentity(t, s, "tenant_second", "project_second", "app_second")
	d.AppID, d.TenantID = "app_second", "tenant_second"
	testkit.NoErr(t, testkit.Err(s.PutAppDomain(d)))
	check("")
	d.RouteTarget = model.CustomDomainTargetLabel(d.TenantID, d.AppID) + "." + base
	testkit.NoErr(t, testkit.Err(s.PutAppDomain(d)))
	check(d.AppID)
	tx = testkit.Must(s.db.BeginTx(ctx, nil))(t)
	defer tx.Rollback()
	testkit.NoErr(t, s.pgDeleteAppDomainsByAppTx(ctx, tx, d.AppID))
	testkit.NoErr(t, tx.Commit())
	check("")
}
