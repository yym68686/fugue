package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestPutAppDomainVerifiesWithCNAMEOnly(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var putResponse struct {
		Domain         model.AppDomain       `json:"domain"`
		Availability   appDomainAvailability `json:"availability"`
		AlreadyCurrent bool                  `json:"already_current"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	testkit.Require(t, !putResponse.AlreadyCurrent, "expected new app domain to be created")
	if got := putResponse.Domain.RouteTarget; got != expectedTarget {
		t.Fatalf("expected route target %q, got %q", expectedTarget, got)
	}
	testkit.Requiref(t, !(putResponse.Domain.VerificationTXTName != "" || putResponse.Domain.VerificationTXTValue != ""), "expected CNAME-only verification, got %+v", putResponse.Domain)
	testkit.Requiref(t, putResponse.Domain.Status == model.AppDomainStatusVerified, "expected verified domain status, got %+v", putResponse.Domain)
	testkit.Requiref(t, putResponse.Domain.TLSStatus == model.AppDomainTLSStatusPending, "expected pending TLS status after verification, got %+v", putResponse.Domain)
	if putResponse.Domain.TLSReadyAt != nil {
		t.Fatalf("expected TLS ready timestamp to be empty before edge report, got %+v", putResponse.Domain)
	}

	found, err := s.GetAppByHostname("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == app.ID, "expected app %s, got %s", app.ID, found.ID)
}

func TestPutAppDomainManagedDNSCreatesHostedRecord(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, _ := setupAppDomainTestServer(t)
	zone := putHostedDNSZoneForEdgeDNSTest(t, s, app.TenantID, "example.com")

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"dns_mode": "managed",
		"hostname": "example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var putResponse struct {
		Domain model.AppDomain `json:"domain"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	testkit.Requiref(t, !(putResponse.Domain.DNSMode != model.AppDomainDNSModeManaged ||
		putResponse.Domain.DNSStatus != model.AppDomainDNSStatusReady ||
		putResponse.Domain.Status != model.AppDomainStatusVerified ||
		putResponse.Domain.DNSZoneID != zone.ID ||
		putResponse.Domain.DNSRecordID == ""), "expected managed DNS verified domain, got %+v", putResponse.Domain)

	record, err := s.GetDNSRecord(zone.ID, putResponse.Domain.DNSRecordID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(record.Type != model.DNSRecordTypeFUGUEAPP ||
		record.Name != "@" ||
		record.Source != model.DNSRecordSourceAppDomain ||
		record.SourceRefType != model.DNSRecordSourceRefTypeAppDomain ||
		record.SourceRefID != "example.com" ||
		strings.Join(record.Values, ",") != app.ID), "unexpected managed DNS record: %+v", record)
}

func TestGetAppDomainDiagnosisPassesManagedDNS(t *testing.T) {
	t.Parallel()

	_, server, apiKey, _, app, _ := setupAppDomainTestServer(t)
	putHostedDNSZoneForEdgeDNSTest(t, server.store, app.TenantID, "example.com")

	putRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"dns_mode": "managed",
		"hostname": "example.com",
	})
	mustStatus(t, putRecorder, http.StatusOK)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains/diagnosis?hostname=example.com", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis appDomainDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Diagnosis.Domain.DNSMode != model.AppDomainDNSModeManaged ||
		!response.Diagnosis.DNSObservation.Verified ||
		response.Diagnosis.DNSObservation.RecordKind != model.AppDomainDNSRecordKindFlattened), "expected managed DNS diagnosis to pass, got %+v", response.Diagnosis)
	for _, check := range response.Diagnosis.Checks {
		if check.Name == "dns_record" && check.Status != "pass" {
			t.Fatalf("expected dns_record check to pass for managed DNS, got %+v", response.Diagnosis.Checks)
		}
	}
	for _, action := range response.Diagnosis.RecommendedActions {
		if strings.Contains(action, "CNAME") {
			t.Fatalf("managed DNS diagnosis must not recommend external CNAME, got %+v", response.Diagnosis.RecommendedActions)
		}
	}
}

func TestVerifyAppDomainRestoresManagedDNSFromOwnedRecord(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, _ := setupAppDomainTestServer(t)
	zone := putHostedDNSZoneForEdgeDNSTest(t, s, app.TenantID, "example.com")
	record, err := s.PutDNSRecord(zone, model.DNSRecord{
		Name:          "@",
		Type:          model.DNSRecordTypeFUGUEAPP,
		Values:        []string{app.ID},
		FlattenMode:   model.DNSRecordFlattenModeApp,
		Source:        model.DNSRecordSourceAppDomain,
		SourceRefType: model.DNSRecordSourceRefTypeAppDomain,
		SourceRefID:   "example.com",
		Status:        model.DNSRecordStatusActive,
	}, false)
	mustNoErr(t, err)
	now := time.Now().UTC().Add(-time.Hour)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:         "example.com",
		AppID:            app.ID,
		TenantID:         app.TenantID,
		Status:           model.AppDomainStatusVerified,
		DNSMode:          model.AppDomainDNSModeExternal,
		DNSStatus:        model.AppDomainDNSStatusReady,
		DNSRecordKind:    model.AppDomainDNSRecordKindFlattened,
		TLSStatus:        model.AppDomainTLSStatusPending,
		RouteTarget:      server.primaryCustomDomainTarget(app),
		LastCheckedAt:    &now,
		DNSLastCheckedAt: &now,
		VerifiedAt:       &now,
		CreatedAt:        now,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("put stale external domain: %v", err)
	}
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains/verify", apiKey, map[string]any{
		"hostname": "example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var response struct {
		Domain   model.AppDomain `json:"domain"`
		Verified bool            `json:"verified"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(!response.Verified ||
		response.Domain.DNSMode != model.AppDomainDNSModeManaged ||
		response.Domain.DNSZoneID != zone.ID ||
		response.Domain.DNSRecordID != record.ID ||
		response.Domain.DNSRecordSource != model.DNSRecordSourceAppDomain), "expected verify to restore managed DNS relationship, got %+v", response.Domain)
}

func TestPutAppDomainManagedDNSDoesNotOverwriteUserRecord(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, _ := setupAppDomainTestServer(t)
	zone := putHostedDNSZoneForEdgeDNSTest(t, s, app.TenantID, "example.com")
	if _, err := s.PutDNSRecord(zone, model.DNSRecord{
		Name:        "@",
		Type:        model.DNSRecordTypeFUGUEAPP,
		Values:      []string{"other-app"},
		FlattenMode: model.DNSRecordFlattenModeApp,
		Source:      model.DNSRecordSourceUser,
		Status:      model.DNSRecordStatusActive,
	}, false); err != nil {
		t.Fatalf("put user owned FUGUE_APP record: %v", err)
	}

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"dns_mode": "managed",
		"hostname": "example.com",
	})
	mustStatus(t, recorder, http.StatusConflict)
	records, err := s.ListDNSRecords(zone.ID)
	mustNoErr(t, err)
	for _, record := range records {
		testkit.Requiref(t, record.Source != model.DNSRecordSourceAppDomain, "managed app domain must not create app_domain record on conflict: %+v", records)
	}
}

func TestListAppDomainsRefreshesStalePendingDomain(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	stale := time.Now().UTC().Add(-time.Minute)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:         "www.example.com",
		AppID:            app.ID,
		TenantID:         app.TenantID,
		Status:           model.AppDomainStatusPending,
		DNSStatus:        model.AppDomainDNSStatusPending,
		RouteTarget:      expectedTarget,
		LastMessage:      "create a CNAME record for www.example.com pointing to " + expectedTarget,
		DNSLastMessage:   "create a CNAME record for www.example.com pointing to " + expectedTarget,
		LastCheckedAt:    &stale,
		DNSLastCheckedAt: &stale,
		CreatedAt:        stale,
		UpdatedAt:        stale,
	}); err != nil {
		t.Fatalf("put stale pending domain: %v", err)
	}
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains", apiKey, nil, http.StatusOK)
	var response struct {
		Domains []model.AppDomain `json:"domains"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, len(response.Domains) == 1, "expected one domain, got %+v", response.Domains)
	domain := response.Domains[0]
	testkit.Requiref(t, !(domain.Status != model.AppDomainStatusVerified || domain.DNSStatus != model.AppDomainDNSStatusReady || domain.DNSRecordKind != model.AppDomainDNSRecordKindCNAME), "expected stale pending domain to refresh to verified, got %+v", domain)
	testkit.Requiref(t, !(domain.VerifiedAt == nil || domain.LastMessage != "" || domain.DNSLastMessage != ""), "expected verification metadata to be refreshed, got %+v", domain)
	persisted, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, !(persisted.Status != model.AppDomainStatusVerified || persisted.DNSStatus != model.AppDomainDNSStatusReady), "expected refreshed domain to persist, got %+v", persisted)
}

func TestGetAppDomainDiagnosisRefreshesStalePendingDomain(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	stale := time.Now().UTC().Add(-time.Minute)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:         "www.example.com",
		AppID:            app.ID,
		TenantID:         app.TenantID,
		Status:           model.AppDomainStatusPending,
		DNSStatus:        model.AppDomainDNSStatusPending,
		RouteTarget:      expectedTarget,
		LastMessage:      "CNAME for www.example.com points to www.example.com; expected " + expectedTarget,
		DNSLastMessage:   "CNAME for www.example.com points to www.example.com; expected " + expectedTarget,
		LastCheckedAt:    &stale,
		DNSLastCheckedAt: &stale,
		CreatedAt:        stale,
		UpdatedAt:        stale,
	}); err != nil {
		t.Fatalf("put stale pending domain: %v", err)
	}
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains/diagnosis?hostname=www.example.com", apiKey, nil, http.StatusOK)
	var response struct {
		Diagnosis appDomainDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, recorder, &response)
	domain := response.Diagnosis.Domain
	if domain.Status != model.AppDomainStatusVerified || domain.DNSStatus != model.AppDomainDNSStatusReady || domain.DNSRecordKind != model.AppDomainDNSRecordKindCNAME {
		t.Fatalf("expected stale pending domain diagnosis to refresh to verified, got %+v", response.Diagnosis)
	}
	testkit.Requiref(t, response.Diagnosis.DNSObservation.Verified == true, "expected refreshed diagnosis DNS observation to verify, got %+v", response.Diagnosis)
	for _, check := range response.Diagnosis.Checks {
		if check.Name == "domain_verified" && check.Status != "pass" {
			t.Fatalf("expected domain_verified check to pass after read refresh, got %+v", response.Diagnosis.Checks)
		}
	}
	persisted, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, !(persisted.Status != model.AppDomainStatusVerified || persisted.DNSStatus != model.AppDomainDNSStatusReady), "expected refreshed diagnosis domain to persist, got %+v", persisted)
}

func TestPutAppDomainVerifiesWithFlattenedTargetIPs(t *testing.T) {
	t.Parallel()

	_, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	edgeIP := net.ParseIP("203.0.113.10")
	resolver.ip["example.com"] = []net.IPAddr{{IP: edgeIP}}
	resolver.ip[expectedTarget] = []net.IPAddr{{IP: edgeIP}}

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var putResponse struct {
		Domain model.AppDomain `json:"domain"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	if got := putResponse.Domain.RouteTarget; got != expectedTarget {
		t.Fatalf("expected route target %q, got %q", expectedTarget, got)
	}
	testkit.Requiref(t, putResponse.Domain.Status == model.AppDomainStatusVerified, "expected verified domain status, got %+v", putResponse.Domain)
	testkit.Requiref(t, putResponse.Domain.TLSStatus == model.AppDomainTLSStatusPending, "expected pending TLS status after verification, got %+v", putResponse.Domain)
}

func TestPutAppDomainCreatesPendingClaimBeforeDNSIsConfigured(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, _ := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var putResponse struct {
		Domain       model.AppDomain       `json:"domain"`
		Availability appDomainAvailability `json:"availability"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	testkit.Requiref(t, !putResponse.Availability.Current, "expected pending hostname to stay non-current, got %+v", putResponse.Availability)
	testkit.Requiref(t, putResponse.Domain.Status == model.AppDomainStatusPending, "expected pending domain status, got %+v", putResponse.Domain)
	testkit.Requiref(t, putResponse.Domain.RouteTarget == expectedTarget, "expected route target %q, got %+v", expectedTarget, putResponse.Domain)
	testkit.Requiref(t, !(!strings.Contains(putResponse.Domain.LastMessage, "CNAME") || !strings.Contains(putResponse.Domain.LastMessage, expectedTarget)), "expected CNAME guidance in pending domain message, got %+v", putResponse.Domain)

	found, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, found.Status == model.AppDomainStatusPending, "expected stored domain to stay pending, got %+v", found)
}

func TestCustomDomainTargetStaysStableWhenAppRouteChanges(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	updatedApp, err := s.UpdateAppRoute(app.ID, model.AppRoute{
		Hostname:    "renamed.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://renamed.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)
	if got := server.primaryCustomDomainTarget(updatedApp); got != expectedTarget {
		t.Fatalf("expected stable target %q after route change, got %q", expectedTarget, got)
	}
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+updatedApp.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	var putResponse struct {
		Domain model.AppDomain `json:"domain"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	if got := putResponse.Domain.RouteTarget; got != expectedTarget {
		t.Fatalf("expected stable route target %q, got %q", expectedTarget, got)
	}
}

func TestEdgeTLSAskAutoVerifiesPendingDomain(t *testing.T) {
	t.Parallel()

	s, server, _, _, app, resolver := setupAppDomainTestServer(t)
	if _, err := s.PutAppDomain(model.AppDomain{
		Hostname:    "www.example.com",
		AppID:       app.ID,
		TenantID:    app.TenantID,
		Status:      model.AppDomainStatusPending,
		RouteTarget: "demo.apps.example.com",
	}); err != nil {
		t.Fatalf("put pending app domain: %v", err)
	}
	resolver.cname["www.example.com"] = "demo.apps.example.com."

	req := httptest.NewRequest(http.MethodGet, "/v1/edge/tls/ask?token=edge-secret&domain=www.example.com", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusOK)
	if contentType := recorder.Header().Get("Content-Type"); contentType != "text/plain" {
		t.Fatalf("expected text/plain response, got %q", contentType)
	}
	if body := recorder.Body.String(); body != "ok" {
		t.Fatalf("expected ok response body, got %q", body)
	}

	domain, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.Status == model.AppDomainStatusVerified, "expected app domain to be auto-verified, got %+v", domain)
}

func TestEdgeAuthorizationErrorsUseJSONContract(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		server    *Server
		target    string
		authorize func(*Server, http.ResponseWriter, *http.Request) bool
		status    int
		message   string
		code      string
		category  string
	}{
		{
			name:   "edge endpoints disabled",
			server: &Server{},
			target: "/v1/edge/domains",
			authorize: func(server *Server, w http.ResponseWriter, r *http.Request) bool {
				return server.authorizeEdgeToken(w, r)
			},
			status:   http.StatusNotFound,
			message:  "edge endpoints are disabled",
			code:     "not_found",
			category: "not_found",
		},
		{
			name: "missing edge credential",
			server: &Server{
				testLegacyEdgeToken: "edge-secret",
			},
			target: "/v1/edge/routes",
			authorize: func(server *Server, w http.ResponseWriter, r *http.Request) bool {
				_, ok := server.authorizeEdgeRequest(w, r)
				return ok
			},
			status:   http.StatusForbidden,
			message:  "forbidden",
			code:     "permission_denied",
			category: "auth",
		},
		{
			name: "invalid edge credential",
			server: &Server{
				testLegacyEdgeToken: "edge-secret",
			},
			target: "/v1/edge/routes?token=wrong",
			authorize: func(server *Server, w http.ResponseWriter, r *http.Request) bool {
				_, ok := server.authorizeEdgeRequest(w, r)
				return ok
			},
			status:   http.StatusForbidden,
			message:  "forbidden",
			code:     "permission_denied",
			category: "auth",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, tc.target, nil)
			testkit.Require(t, !tc.authorize(tc.server, recorder, request), "expected authorization to fail")
			assertHTTPXErrorResponse(t, recorder, tc.status, tc.message, tc.code, tc.category)
		})
	}
}

func TestEdgeTLSAskErrorsMatchJSONContract(t *testing.T) {
	t.Parallel()

	_, server, _, _, _, _ := setupAppDomainTestServer(t)
	tests := []struct {
		name     string
		target   string
		status   int
		message  string
		code     string
		category string
	}{
		{
			name:     "missing token",
			target:   "/v1/edge/tls/ask?domain=unknown.example.com",
			status:   http.StatusForbidden,
			message:  "forbidden",
			code:     "permission_denied",
			category: "auth",
		},
		{
			name:     "invalid token",
			target:   "/v1/edge/tls/ask?token=wrong&domain=unknown.example.com",
			status:   http.StatusForbidden,
			message:  "forbidden",
			code:     "permission_denied",
			category: "auth",
		},
		{
			name:     "missing domain",
			target:   "/v1/edge/tls/ask?token=edge-secret",
			status:   http.StatusBadRequest,
			message:  "domain is required",
			code:     "invalid_request",
			category: "validation",
		},
		{
			name:     "unknown domain",
			target:   "/v1/edge/tls/ask?token=edge-secret&domain=unknown.example.com",
			status:   http.StatusForbidden,
			message:  "forbidden",
			code:     "permission_denied",
			category: "auth",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, tc.target, nil)
			recorder := httptest.NewRecorder()
			server.Handler().ServeHTTP(recorder, request)
			assertHTTPXErrorResponse(t, recorder, tc.status, tc.message, tc.code, tc.category)
		})
	}
}

func assertHTTPXErrorResponse(t *testing.T, recorder *httptest.ResponseRecorder, status int, message, code, category string) {
	t.Helper()
	testkit.Requiref(t, recorder.Code == status, "expected status %d, got %d body=%s", status, recorder.Code, recorder.Body.String())
	if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("expected application/json response, got %q", contentType)
	}
	var response httpx.ErrorResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Error != message || response.Code != code || response.Category != category), "unexpected error response: %+v", response)
}

func TestPutAppDomainAllowsPlatformAdminToClaimPlatformRoot(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, app, resolver := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["fugue.pro"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", platformAdminKey, map[string]any{
		"hostname": "fugue.pro",
	})
	mustStatus(t, recorder, http.StatusOK)

	var putResponse struct {
		Domain model.AppDomain `json:"domain"`
	}
	mustDecodeJSON(t, recorder, &putResponse)
	if got := putResponse.Domain.Hostname; got != "fugue.pro" {
		t.Fatalf("expected hostname %q, got %q", "fugue.pro", got)
	}
	if got := putResponse.Domain.RouteTarget; got != expectedTarget {
		t.Fatalf("expected route target %q, got %q", expectedTarget, got)
	}
	testkit.Requiref(t, putResponse.Domain.Status == model.AppDomainStatusVerified, "expected verified domain status, got %+v", putResponse.Domain)
}

func TestPutAppDomainRejectsPlatformRootForTenantAdmin(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "fugue.pro",
	})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "platform-managed hostnames"), "expected platform-managed hostname error, got body=%s", recorder.Body.String())
	if _, err := s.GetAppDomain("fugue.pro"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected platform root to remain unclaimed, got %v", err)
	}
}

func TestGetAppDomainAvailabilityAllowsOnlyPlatformAdminForPlatformRoot(t *testing.T) {
	t.Parallel()

	_, server, apiKey, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	tenantRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains/availability?hostname=fugue.pro", apiKey, nil, http.StatusOK)
	var tenantResponse struct {
		Availability appDomainAvailability `json:"availability"`
	}
	mustDecodeJSON(t, tenantRecorder, &tenantResponse)
	testkit.Requiref(t, !tenantResponse.Availability.Valid, "expected tenant availability to be invalid, got %+v", tenantResponse.Availability)
	testkit.Requiref(t, strings.Contains(tenantResponse.Availability.Reason, "platform-managed hostnames"), "expected platform-managed hostname error, got %+v", tenantResponse.Availability)

	adminRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains/availability?hostname=fugue.pro", platformAdminKey, nil, http.StatusOK)
	var adminResponse struct {
		Availability appDomainAvailability `json:"availability"`
	}
	mustDecodeJSON(t, adminRecorder, &adminResponse)
	testkit.Requiref(t, !(!adminResponse.Availability.Valid || !adminResponse.Availability.Available), "expected platform admin availability to be valid and available, got %+v", adminResponse.Availability)
	testkit.Requiref(t, adminResponse.Availability.Hostname == "fugue.pro", "expected hostname %q, got %+v", "fugue.pro", adminResponse.Availability)
}

func TestEdgeDomainsListsOnlyManagedVerifiedCustomDomains(t *testing.T) {
	t.Parallel()

	s, server, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := mustTime(t, "2026-03-31T00:00:00Z")
	domains := []model.AppDomain{
		{
			Hostname:    "www.example.com",
			AppID:       app.ID,
			TenantID:    app.TenantID,
			Status:      model.AppDomainStatusVerified,
			RouteTarget: server.primaryCustomDomainTarget(app),
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			Hostname:    "pending.example.com",
			AppID:       app.ID,
			TenantID:    app.TenantID,
			Status:      model.AppDomainStatusPending,
			RouteTarget: server.primaryCustomDomainTarget(app),
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			Hostname:    "fugue.pro",
			AppID:       app.ID,
			TenantID:    app.TenantID,
			Status:      model.AppDomainStatusVerified,
			RouteTarget: server.primaryCustomDomainTarget(app),
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		{
			Hostname:    "d-abc.dns.fugue.pro",
			AppID:       app.ID,
			TenantID:    app.TenantID,
			Status:      model.AppDomainStatusVerified,
			RouteTarget: server.primaryCustomDomainTarget(app),
			CreatedAt:   now,
			UpdatedAt:   now,
		},
	}
	for _, domain := range domains {
		if _, err := s.PutAppDomain(domain); err != nil {
			t.Fatalf("put app domain %s: %v", domain.Hostname, err)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/edge/domains?token=edge-secret", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Domains []struct {
			Hostname string `json:"hostname"`
		} `json:"domains"`
	}
	mustDecodeJSON(t, recorder, &response)
	got := make([]string, 0, len(response.Domains))
	for _, domain := range response.Domains {
		got = append(got, domain.Hostname)
	}
	sort.Strings(got)
	want := []string{"fugue.pro", "www.example.com"}
	testkit.Requiref(t, reflect.DeepEqual(got, want), "expected managed custom domains %v, got %v", want, got)
}

func TestEdgeDomainTLSReportUpdatesVerifiedDomainStatus(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)

	errorReport := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":         "www.example.com",
		"tls_status":       model.AppDomainTLSStatusError,
		"tls_last_message": "certificate issuance failed",
	})
	mustStatus(t, errorReport, http.StatusOK)

	domain, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusError, "expected error TLS status, got %+v", domain)
	testkit.Requiref(t, domain.TLSLastMessage == "certificate issuance failed", "expected TLS error message to be stored, got %+v", domain)
	testkit.Requiref(t, domain.TLSLastCheckedAt != nil, "expected TLS last checked timestamp to be set, got %+v", domain)
	testkit.Requiref(t, domain.TLSReadyAt == nil, "expected TLS ready timestamp to stay empty on error, got %+v", domain)

	certPEM, keyPEM, metadataJSON := generateTestTLSCertificateBundle(t, "www.example.com")
	readyReport := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":         "www.example.com",
		"tls_status":       model.AppDomainTLSStatusReady,
		"tls_last_message": "ignored",
	})
	mustStatus(t, readyReport, http.StatusOK)

	domain, err = s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusPending, "expected pending TLS status without a shared certificate, got %+v", domain)
	testkit.Requiref(t, domain.TLSLastMessage == "ignored", "expected pending report to keep the TLS last message, got %+v", domain)
	testkit.Requiref(t, !(domain.TLSLastCheckedAt == nil || domain.TLSReadyAt != nil), "expected pending report timestamps to reflect the missing certificate, got %+v", domain)

	readyWithCert := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":        "www.example.com",
		"tls_status":      model.AppDomainTLSStatusReady,
		"certificate_pem": certPEM,
		"private_key_pem": keyPEM,
		"metadata_json":   metadataJSON,
		"issuer_storage":  "acme-v02.api.letsencrypt.org-directory",
	})
	mustStatus(t, readyWithCert, http.StatusOK)

	domain, err = s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusReady, "expected ready TLS status after shared certificate upload, got %+v", domain)
	testkit.Requiref(t, domain.TLSLastMessage == "", "expected ready report to clear TLS last message, got %+v", domain)
	testkit.Requiref(t, !(domain.TLSLastCheckedAt == nil || domain.TLSReadyAt == nil), "expected ready report timestamps to be set, got %+v", domain)

	pendingAfterCert := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":         "www.example.com",
		"tls_status":       model.AppDomainTLSStatusPending,
		"tls_last_message": "warmup retry still pending",
	})
	mustStatus(t, pendingAfterCert, http.StatusOK)

	domain, err = s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusReady, "expected shared certificate to prevent TLS downgrade, got %+v", domain)
	testkit.Requiref(t, !(domain.TLSLastMessage != "" || domain.TLSReadyAt == nil), "expected pending report with shared cert to preserve ready state, got %+v", domain)
}

func TestEdgeDomainTLSReportAllowsSubpathRouteOnSameHostname(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServer(t)
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	if _, err := s.CreateAppWithRoute(app.TenantID, app.ProjectID, "api", "", model.AppSpec{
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
		t.Fatalf("create subpath app route on custom domain hostname: %v", err)
	}

	report := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":         "www.example.com",
		"tls_status":       model.AppDomainTLSStatusPending,
		"tls_last_message": "warmup check",
	})
	mustStatus(t, report, http.StatusOK)
	domain, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, !(domain.TLSStatus != model.AppDomainTLSStatusPending || domain.TLSLastMessage != "warmup check"), "expected TLS report to update the custom domain, got %+v", domain)
}

func TestEdgeDomainTLSReportAcceptsPlatformRootCustomDomain(t *testing.T) {
	t.Parallel()

	s, server, _, platformAdminKey, app, resolver := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["fugue.pro"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", platformAdminKey, map[string]any{
		"hostname": "fugue.pro",
	})
	mustStatus(t, recorder, http.StatusOK)

	certPEM, keyPEM, metadataJSON := generateTestTLSCertificateBundle(t, "fugue.pro")
	report := performJSONRequest(t, server, http.MethodPost, "/v1/edge/domains/tls-report?token=edge-secret", "", map[string]any{
		"hostname":        "fugue.pro",
		"tls_status":      model.AppDomainTLSStatusReady,
		"certificate_pem": certPEM,
		"private_key_pem": keyPEM,
		"metadata_json":   metadataJSON,
		"issuer_storage":  "acme-v02.api.letsencrypt.org-directory",
	})
	mustStatus(t, report, http.StatusOK)

	domain, err := s.GetAppDomain("fugue.pro")
	mustNoErr(t, err)
	testkit.Requiref(t, domain.TLSStatus == model.AppDomainTLSStatusReady, "expected ready TLS status, got %+v", domain)
	testkit.Requiref(t, !(domain.TLSReadyAt == nil || domain.TLSLastCheckedAt == nil), "expected ready timestamps to be set, got %+v", domain)
}

func TestAppDomainDiagnosisAndRepairUseSharedTLSCertificate(t *testing.T) {
	t.Parallel()

	s, server, apiKey, _, app, resolver := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname["www.example.com"] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)

	diagnosisResponse := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/domains/diagnosis?hostname=www.example.com", apiKey, nil, http.StatusOK)
	var diagnosisEnvelope struct {
		Diagnosis appDomainDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, diagnosisResponse, &diagnosisEnvelope)
	testkit.Requiref(t, diagnosisEnvelope.Diagnosis.DNSObservation.Verified == true, "expected DNS to verify, got %+v", diagnosisEnvelope.Diagnosis)
	testkit.Requiref(t, !diagnosisEnvelope.Diagnosis.SharedTLSCertificate.Present, "expected no shared certificate before upload, got %+v", diagnosisEnvelope.Diagnosis)

	certPEM, keyPEM, metadataJSON := generateTestTLSCertificateBundle(t, "www.example.com")
	putBundle := performJSONRequest(t, server, http.MethodPut, "/v1/edge/domains/www.example.com/tls-bundle?token=edge-secret", "", map[string]any{
		"certificate_pem": certPEM,
		"private_key_pem": keyPEM,
		"metadata_json":   metadataJSON,
		"issuer_storage":  "acme-v02.api.letsencrypt.org-directory",
	})
	mustStatus(t, putBundle, http.StatusOK)
	var putBundleEnvelope struct {
		Certificate model.EdgeTLSCertificate `json:"certificate"`
		Domain      model.AppDomain          `json:"domain"`
	}
	mustDecodeJSON(t, putBundle, &putBundleEnvelope)
	testkit.Requiref(t, putBundleEnvelope.Domain.TLSStatus == model.AppDomainTLSStatusReady, "expected shared bundle upload to mark TLS ready, got %+v", putBundleEnvelope.Domain)

	getBundle := mustJSONRequest(t, server, http.MethodGet, "/v1/edge/domains/www.example.com/tls-bundle?token=edge-secret", "", nil, http.StatusOK)
	var getBundleEnvelope struct {
		Certificate model.EdgeTLSCertificate `json:"certificate"`
	}
	mustDecodeJSON(t, getBundle, &getBundleEnvelope)
	testkit.Requiref(t, getBundleEnvelope.Certificate.CertificateSHA256 != "", "expected stored certificate sha, got %+v", getBundleEnvelope.Certificate)

	domain, err := s.GetAppDomain("www.example.com")
	mustNoErr(t, err)
	domain.TLSStatus = model.AppDomainTLSStatusPending
	domain.TLSReadyAt = nil
	domain.TLSLastCheckedAt = nil
	domain.TLSLastMessage = "stale"
	if _, err := s.PutAppDomain(domain); err != nil {
		t.Fatalf("make domain pending for repair: %v", err)
	}

	repairResponse := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains/repair", apiKey, map[string]any{
		"hostname": "www.example.com",
	})
	mustStatus(t, repairResponse, http.StatusOK)
	var repairEnvelope struct {
		Domain    model.AppDomain    `json:"domain"`
		Diagnosis appDomainDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, repairResponse, &repairEnvelope)
	testkit.Requiref(t, repairEnvelope.Domain.TLSStatus == model.AppDomainTLSStatusReady, "expected repair to restore TLS ready, got %+v", repairEnvelope.Domain)
	testkit.Requiref(t, repairEnvelope.Diagnosis.SharedTLSCertificate.Present, "expected repair diagnosis to report shared certificate, got %+v", repairEnvelope.Diagnosis)
}

func TestPrimaryCustomDomainTargetDefaultsToDNSNamespace(t *testing.T) {
	t.Parallel()

	_, server, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	expectedLabel := stableCustomDomainTargetLabel(app)
	expectedTarget := expectedLabel + ".dns.fugue.pro"
	if got := server.primaryCustomDomainTarget(app); got != expectedTarget {
		t.Fatalf("expected primary custom-domain target %q, got %q", expectedTarget, got)
	}
}

func generateTestTLSCertificateBundle(t *testing.T, hostname string) (string, string, string) {
	return generateTestTLSCertificateBundleAt(t, hostname, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
}
func generateTestTLSCertificateBundleAt(t *testing.T, hostname string, notBefore, notAfter time.Time) (string, string, string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	mustNoErr(t, err)
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 62)
	serialNumber, err := rand.Int(rand.Reader, serialLimit)
	mustNoErr(t, err)
	template := x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			CommonName: hostname,
		},
		DNSNames:              []string{hostname},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	mustNoErr(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	mustNoErr(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
	metadata := `{"issuer_storage":"acme-v02.api.letsencrypt.org-directory"}`
	return strings.TrimSpace(string(certPEM)), strings.TrimSpace(string(keyPEM)), metadata
}

func setupAppDomainTestServer(t *testing.T) (*store.Store, *Server, string, string, model.App, *fakeAppDomainResolver) {
	t.Helper()
	return setupAppDomainTestServerWithDomains(t, "apps.example.com")
}

func setupAppDomainTestServerWithDomains(t *testing.T, appBaseDomain string) (*store.Store, *Server, string, string, model.App, *fakeAppDomainResolver) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "App Domain Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	_, platformAdminKey := mustCreateAPIKey(t, s, tenant.ID, "platform-admin", []string{"platform.admin"})
	routeHostname := "demo." + appBaseDomain
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppRoute{
		Hostname:    routeHostname,
		BaseDomain:  appBaseDomain,
		PublicURL:   "https://" + routeHostname,
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:                          appBaseDomain,
		APIPublicDomain:                        "api.example.com",
		EdgeQualityRankingMode:                 "active",
		BundleSigningKey:                       "platform-artifact-api-test-signing-key",
		BundleSigningKeyID:                     "platform-artifact-api-test",
		EdgeActivationPlanSigningKey:           "edge-activation-api-test-signing-key-material",
		EdgeActivationPlanSigningKeyID:         "public-data-plane-release",
		EdgeActivationPlanSigningKeyGeneration: "generation-test-0001",
	})
	// Test-only fixture for legacy-auth coverage. Production Server instances
	// cannot set this unexported field and authenticate only scoped node tokens.
	server.testLegacyEdgeToken = "edge-secret"
	resolver := &fakeAppDomainResolver{
		cname: map[string]string{},
		ip:    map[string][]net.IPAddr{},
	}
	server.dnsResolver = resolver
	return s, server, apiKey, platformAdminKey, app, resolver
}

type fakeAppDomainResolver struct {
	cname map[string]string
	ip    map[string][]net.IPAddr
}

func mustTime(t *testing.T, raw string) time.Time {
	t.Helper()
	value, err := time.Parse(time.RFC3339, raw)
	mustNoErr(t, err)
	return value
}

func (f *fakeAppDomainResolver) LookupCNAME(_ context.Context, host string) (string, error) {
	if value, ok := f.cname[normalizeExternalAppDomain(host)]; ok {
		return value, nil
	}
	return "", &net.DNSError{IsNotFound: true}
}

func (f *fakeAppDomainResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	if values, ok := f.ip[normalizeExternalAppDomain(host)]; ok {
		return values, nil
	}
	return nil, &net.DNSError{IsNotFound: true}
}
