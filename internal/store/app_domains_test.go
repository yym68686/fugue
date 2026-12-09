package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestVerifiedAppDomainResolvesThroughHostnameAndRequestPath(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Custom Domains")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	_, err = s.PutAppDomain(model.AppDomain{
		Hostname:             "www.example.com",
		AppID:                app.ID,
		TenantID:             tenant.ID,
		Status:               model.AppDomainStatusPending,
		VerificationTXTName:  "_fugue-challenge.www.example.com",
		VerificationTXTValue: "token",
		RouteTarget:          "api.example.com",
	})
	mustNoErr(t, err)
	if _, err := s.GetAppByHostname("www.example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected pending domain lookup to fail, got %v", err)
	}
	if _, err := s.GetAppByRoute("www.example.com", "/assets/logo.svg"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected pending domain request lookup to fail, got %v", err)
	}

	domain, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	domain.Status = model.AppDomainStatusVerified
	if _, err := s.PutAppDomain(domain); err != nil {
		t.Fatalf("verify app domain: %v", err)
	}

	found, err := s.GetAppByHostname("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == app.ID, "expected app %s, got %s", app.ID, found.ID)

	pathApp, err := s.CreateAppWithRoute(tenant.ID, project.ID, "assets", "", app.Spec, model.AppRoute{
		Hostname:    "www.example.com",
		PublicURL:   "https://www.example.com/assets",
		PathPrefix:  "/assets",
		ServicePort: 8080,
	})
	mustNoErr(t, err)
	for _, tc := range []struct {
		path    string
		ownerID string
	}{
		{path: "/", ownerID: app.ID},
		{path: "/docs/start", ownerID: app.ID},
		{path: "/assets/logo.svg", ownerID: pathApp.ID},
	} {
		found, err := s.GetAppByRoute("www.example.com", tc.path)
		testkit.Requiref(t, !(err != nil || found.ID != tc.ownerID), "resolve %q: got app %q and error %v, want %q", tc.path, found.ID, err, tc.ownerID)
	}
}

func TestDeleteAppDomainReleasesHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Delete Domains")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:             "www.example.com",
		AppID:                app.ID,
		TenantID:             tenant.ID,
		Status:               model.AppDomainStatusVerified,
		VerificationTXTName:  "_fugue-challenge.www.example.com",
		VerificationTXTValue: "token",
		RouteTarget:          "api.example.com",
	}); err != nil {
		t.Fatalf("put app domain: %v", err)
	}

	if _, err := s.DeleteAppDomain(app.ID, "www.example.com"); err != nil {
		t.Fatalf("delete app domain: %v", err)
	}
	if _, err := s.GetAppDomain("www.example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected app domain to be deleted, got %v", err)
	}
	if _, err := s.GetAppByHostname("www.example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected hostname to be released, got %v", err)
	}
}

func TestPutVerifiedAppDomainDefaultsTLSPending(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "TLS Domains")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	domain, err := s.PutAppDomain(model.AppDomain{
		Hostname:    "www.example.com",
		AppID:       app.ID,
		TenantID:    tenant.ID,
		Status:      model.AppDomainStatusVerified,
		RouteTarget: "d-123.dns.fugue.pro",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusPending, "expected pending TLS status, got %+v", domain)
	testkit.Requiref(t, domain.DNSStatus == model.AppDomainDNSStatusReady, "expected DNS status ready for a verified domain, got %+v", domain)
	testkit.Requiref(t, domain.DNSRecordKind == model.AppDomainDNSRecordKindCNAME, "expected default DNS record kind cname, got %+v", domain)
	testkit.Requiref(t, domain.TLSReadyAt == nil, "expected TLS ready timestamp to be empty, got %+v", domain)
}

func TestPutAppDomainAllowsSubpathRouteOnSameHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "TLS Subpath Domains")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	web, err := s.CreateAppWithRoute(tenant.ID, project.ID, "web", "", model.AppSpec{
		Image:     "ghcr.io/example/web:latest",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "web.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://web.apps.example.com",
		ServicePort: 3000,
	})
	mustNoErr(t, err)
	domain, err := s.PutAppDomain(model.AppDomain{
		Hostname:    "www.example.com",
		AppID:       web.ID,
		TenantID:    tenant.ID,
		Status:      model.AppDomainStatusVerified,
		RouteTarget: "d-123.dns.fugue.pro",
	})
	mustNoErr(t, err)
	if _, err := s.CreateAppWithRoute(tenant.ID, project.ID, "api", "", model.AppSpec{
		Image:     "ghcr.io/example/api:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "www.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://www.example.com/v1",
		PathPrefix:  "/v1",
		ServicePort: 8000,
	}); err != nil {
		t.Fatalf("create subpath app route: %v", err)
	}

	domain.TLSStatus = model.AppDomainTLSStatusReady
	domain.TLSLastMessage = ""
	if _, err := s.PutAppDomain(domain); err != nil {
		t.Fatalf("update app domain TLS fields with subpath route on same hostname: %v", err)
	}
}

func TestRootAppRouteRejectsVerifiedAppDomainHostname(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Root Domain Conflicts")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	web, err := s.CreateAppWithRoute(tenant.ID, project.ID, "web", "", model.AppSpec{
		Image:     "ghcr.io/example/web:latest",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "web.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://web.apps.example.com",
		ServicePort: 3000,
	})
	mustNoErr(t, err)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:    "www.example.com",
		AppID:       web.ID,
		TenantID:    tenant.ID,
		Status:      model.AppDomainStatusVerified,
		RouteTarget: "d-123.dns.fugue.pro",
	}); err != nil {
		t.Fatalf("put verified app domain: %v", err)
	}

	_, err = s.CreateAppWithRoute(tenant.ID, project.ID, "root-api", "", model.AppSpec{
		Image:     "ghcr.io/example/api:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "www.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://www.example.com",
		PathPrefix:  "/",
		ServicePort: 8000,
	})
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ErrConflict for root app route on verified custom domain hostname, got %v", err)

	api, err := s.CreateAppWithRoute(tenant.ID, project.ID, "api", "", model.AppSpec{
		Image:     "ghcr.io/example/api:latest",
		Ports:     []int{8000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "api.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://api.apps.example.com",
		ServicePort: 8000,
	})
	mustNoErr(t, err)
	_, err = s.UpdateAppRoute(api.ID, model.AppRoute{
		Hostname:    "www.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://www.example.com",
		PathPrefix:  "/",
		ServicePort: 8000,
	})
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected ErrConflict for updating root route onto verified custom domain hostname, got %v", err)
}

func TestDeleteAppDomainReleasesEdgeTLSCertificate(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "TLS Domains")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:    "www.example.com",
		AppID:       app.ID,
		TenantID:    tenant.ID,
		Status:      model.AppDomainStatusVerified,
		RouteTarget: "d-123.dns.fugue.pro",
	}); err != nil {
		t.Fatalf("put verified app domain: %v", err)
	}
	if _, err := s.PutEdgeTLSCertificate(model.EdgeTLSCertificate{
		Hostname:       "www.example.com",
		TenantID:       tenant.ID,
		AppID:          app.ID,
		CertificatePEM: "cert",
		PrivateKeyPEM:  "key",
	}); err != nil {
		t.Fatalf("put edge tls certificate: %v", err)
	}

	if _, err := s.DeleteAppDomain(app.ID, "www.example.com"); err != nil {
		t.Fatalf("delete app domain: %v", err)
	}
	if _, err := s.GetEdgeTLSCertificate("www.example.com"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected edge tls certificate to be deleted, got %v", err)
	}
}
