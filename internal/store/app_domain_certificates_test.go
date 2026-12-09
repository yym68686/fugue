package store

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/tlscertificate"
)

func TestAppDomainCertificateImportCASAndEdgeReportIsolation(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "certificate-test-"+model.NewID("tenant"))
	project := mustCreateProject(t, s, tenant.ID, "certificate-test", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "certificate-test", "", model.AppSpec{
		Image: "ghcr.io/example/certificate-test:latest", Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)
	host := "certificate-" + strings.ToLower(model.NewID("test")) + ".external.test"
	_, err = s.PutAppDomain(model.AppDomain{Hostname: host, TenantID: tenant.ID, AppID: app.ID,
		Status: model.AppDomainStatusVerified, DNSMode: model.AppDomainDNSModeManual,
		DNSStatus: model.AppDomainDNSStatusReady, TLSStatus: model.AppDomainTLSStatusPending})
	mustNoErr(t, err)
	now := time.Now().UTC()
	firstExpiry := now.Add(30 * 24 * time.Hour)
	first := model.EdgeTLSCertificate{Hostname: host, TenantID: tenant.ID, AppID: app.ID,
		CertificatePEM: "first-certificate", PrivateKeyPEM: "first-key", IssuerStorage: tlscertificate.ImportedIssuerStorage,
		CertificateSHA256: strings.Repeat("a", 64), NotAfter: &firstExpiry}
	stored, err := s.ImportAppDomainCertificate(first, project.ID, "", []string{host})
	testkit.Requiref(t, !(err != nil || stored.CertificateSHA256 != first.CertificateSHA256), "initial import: %+v %v", stored, err)
	if _, err := s.ImportAppDomainCertificate(first, project.ID, "", []string{host}); err != nil {
		t.Fatalf("identical retry: %v", err)
	}
	secondExpiry := now.Add(40 * 24 * time.Hour)
	second := first
	second.CertificatePEM, second.PrivateKeyPEM = "second-certificate", "second-key"
	second.CertificateSHA256, second.NotAfter = strings.Repeat("b", 64), &secondExpiry
	if _, err := s.ImportAppDomainCertificate(second, project.ID, "", []string{host}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale fingerprint accepted: %v", err)
	}
	if _, err := s.ImportAppDomainCertificate(second, "foreign-project", first.CertificateSHA256, []string{host}); !errors.Is(err, ErrConflict) {
		t.Fatalf("foreign project accepted: %v", err)
	}
	var wg sync.WaitGroup
	errorsSeen := make(chan error, 2)
	for _, incoming := range []model.EdgeTLSCertificate{second, func() model.EdgeTLSCertificate {
		third := second
		third.CertificateSHA256 = strings.Repeat("c", 64)
		third.CertificatePEM = "third-certificate"
		return third
	}()} {
		wg.Add(1)
		go func(cert model.EdgeTLSCertificate) {
			defer wg.Done()
			_, err := s.ImportAppDomainCertificate(cert, project.ID, first.CertificateSHA256, []string{host})
			errorsSeen <- err
		}(incoming)
	}
	wg.Wait()
	close(errorsSeen)
	var successes, conflicts int
	for err := range errorsSeen {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrConflict):
			conflicts++
		default:
			t.Fatalf("unexpected CAS failure: %v", err)
		}
	}
	testkit.Requiref(t, !(successes != 1 || conflicts != 1), "CAS allowed %d winners and %d conflicts", successes, conflicts)
	current, err := s.GetEdgeTLSCertificate(host)
	mustNoErr(t, err)
	if _, err := s.PutEdgeTLSCertificate(first); err != nil {
		t.Fatal(err)
	}
	after, err := s.GetEdgeTLSCertificate(host)
	testkit.Requiref(t, !(err != nil || after.CertificateSHA256 != current.CertificateSHA256), "edge report replaced imported certificate: %v", err)
}
