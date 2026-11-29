package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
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

func TestPostgresTLSIssuanceSideEffectsRequireCurrentWriterAndLease(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	const tenant, project, app = "tenant_issuer_test", "project_issuer_test", "app_issuer_test"
	seedStoreTestIdentity(t, s, tenant, project, app)
	const zone, host = "example.test", "app.example.test"
	if _, err := s.PutHostedZone(model.HostedZone{ZoneName: zone, TenantID: tenant, ProjectID: project,
		Status: "active", DelegationStatus: "ready"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutAppDomain(model.AppDomain{Hostname: host, TenantID: tenant, AppID: app,
		Status: model.AppDomainStatusVerified, DNSMode: model.AppDomainDNSModeManual}); err != nil {
		t.Fatal(err)
	}
	domain := tlsissuance.DomainPolicy{Hostname: host, TenantID: tenant, AppID: app, Mode: "dns-01", DNSZone: zone,
		ValidationTargets: []string{"192.0.2.1:53"}}
	policy := tlsissuance.Policy{Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true,
		DirectoryURL: "https://ca.example.test/directory", IssuerID: "test-issuer", RenewBeforeHours: 720,
		RetryBaseSeconds: 3600, Domains: []tlsissuance.DomainPolicy{domain}}
	if err := s.PutTLSIssuancePolicy(ctx, policy); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	lease := func(writer TLSIssuanceWriter, owner string, until time.Time) {
		t.Helper()
		if err := s.UpdateTLSIssuanceStateForWriter(ctx, writer, policy.IssuerID, policy.DirectoryURL, host, func(state *tlsissuance.State) error {
			state.Owner, state.LeaseUntil = owner, until
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	lease(TLSIssuanceAPIWriter, "old-api", now.Add(time.Hour))
	api := TLSIssuanceEffect{Writer: TLSIssuanceAPIWriter, Attempt: "old-api", Policy: policy, Domain: domain}
	worker := TLSIssuanceEffect{Writer: TLSIssuanceWorkerWriter, Attempt: "worker", Policy: policy, Domain: domain}
	challenge := model.DNSACMEChallenge{Zone: zone, Name: "_acme-challenge." + host, Value: "proof", Owner: policy.IssuerID,
		CreatedBy: "tls-issuer", ExpiresAt: now.Add(time.Hour)}
	first, err := s.PresentIssuerDNSChallenge(ctx, challenge, api)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.PresentIssuerDNSChallenge(ctx, challenge, worker); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("standby presented proof: %v", err)
	}
	lease(TLSIssuanceAPIWriter, "", time.Time{})
	if transferred, err := s.TransferTLSIssuanceToWorker(ctx); err != nil || !transferred {
		t.Fatalf("transfer: %t %v", transferred, err)
	}
	lease(TLSIssuanceWorkerWriter, "worker", now.Add(time.Hour))
	second, err := s.PresentIssuerDNSChallenge(ctx, challenge, worker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.RemoveIssuerDNSChallenge(ctx, first, api); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("old API removed DNS proof: %v", err)
	}
	if _, err = s.RemoveIssuerDNSChallenge(ctx, first, worker); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an old proof receipt removed the replacement proof: %v", err)
	}
	if _, err = s.RemoveIssuerDNSChallenge(ctx, second, worker); err != nil {
		t.Fatalf("current proof cleanup failed: %v", err)
	}
	notAfter := now.Add(24 * time.Hour)
	cert := model.EdgeTLSCertificate{Hostname: host, TenantID: tenant, AppID: app, CertificatePEM: "fixture-certificate",
		PrivateKeyPEM: "fixture-key", CertificateSHA256: strings.Repeat("a", 64), NotAfter: &notAfter}
	if _, err = s.PublishIssuedAppDomainCertificate(ctx, cert, project, "", api); !errors.Is(err, tlsissuance.ErrDeferred) {
		t.Fatalf("old API published a certificate: %v", err)
	}
	stale := worker
	stale.Attempt = "stale-worker"
	if _, err = s.PublishIssuedAppDomainCertificate(ctx, cert, project, "", stale); !errors.Is(err, tlsissuance.ErrLeaseLost) {
		t.Fatalf("stale worker published a certificate: %v", err)
	}
	if _, err = s.PublishIssuedAppDomainCertificate(ctx, cert, project, "", worker); err != nil {
		t.Fatalf("current worker could not publish a certificate: %v", err)
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE fugue_app_domains SET status=$1 WHERE hostname=$2`, model.AppDomainStatusPending, host); err != nil {
		t.Fatal(err)
	}
	if _, err = s.PresentIssuerDNSChallenge(ctx, challenge, worker); !errors.Is(err, tlsissuance.ErrLeaseLost) {
		t.Fatalf("unverified domain presented proof: %v", err)
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE fugue_app_domains SET status=$1 WHERE hostname=$2`, model.AppDomainStatusVerified, host); err != nil {
		t.Fatal(err)
	}
	policy.Generation++
	if err = s.PutTLSIssuancePolicy(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if _, err = s.PresentIssuerDNSChallenge(ctx, challenge, worker); !errors.Is(err, tlsissuance.ErrLeaseLost) {
		t.Fatalf("superseded policy presented proof: %v", err)
	}
}
