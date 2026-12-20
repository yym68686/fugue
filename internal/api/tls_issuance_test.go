package api

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/tlsissuance"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestExternalCNAMEIssuanceFollowsVerifiedBindings(t *testing.T) {
	state, server, ordinary, admin, app, resolver := setupAppDomainTestServerWithDomains(t, "platform.test")
	ctx := t.Context()
	const policyPath = "/v1/admin/tls-issuance/policy"
	const first, second, manual = "existing.customer.test", "new.customer.test", "external.customer.test"
	bind := func(host string) {
		t.Helper()
		resolver.cname[host] = server.primaryCustomDomainTarget(app) + "."
		r := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", ordinary, map[string]string{"hostname": host})
		mustStatus(t, r, http.StatusOK)
	}
	bind(first)
	bind(manual)
	profile := &tlsissuance.ExternalCNAMEPolicy{TargetBase: "dns.other.test", ValidationTargets: []string{"192.0.2.9"}}
	policy := tlsissuance.Policy{
		Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true,
		DirectoryURL: "https://ca.example.test/directory", IssuerID: "test-issuer",
		RenewBeforeHours: 720, RetryBaseSeconds: 3600, VerifiedExternalCNAME: profile,
		Domains: []tlsissuance.DomainPolicy{{Hostname: manual, AppID: app.ID, TenantID: app.TenantID, Mode: "external"}},
	}
	put := func(status int) {
		t.Helper()
		r := performJSONRequest(t, server, http.MethodPut, policyPath, admin, policy)
		mustStatus(t, r, status)
	}
	put(http.StatusBadRequest)
	profile.TargetBase = "dns.platform.test"
	put(http.StatusOK)
	bind(second)
	put(http.StatusOK)
	check := func(names ...string) {
		t.Helper()
		p := testkit.Must(state.ReadTLSIssuancePolicy(ctx))(t)
		testkit.Equal(t, len(p.Domains), len(names)+1)
		testkit.Equal(t, p.Domains[0].Mode, "external")
		testkit.Equal(t, p.Domains[0].Hostname, manual)
		for _, name := range names {
			want := tlsissuance.DomainPolicy{Hostname: name, AppID: app.ID, TenantID: app.TenantID, Mode: "http-01", ValidationTargets: profile.ValidationTargets}
			got, ok := p.Domain(name)
			testkit.Requiref(t, ok && reflect.DeepEqual(got, want), "incorrect issuance membership for %s: %+v", name, got)
		}
		r := performJSONRequest(t, server, http.MethodGet, policyPath, admin, nil)
		mustStatus(t, r, http.StatusOK)
		var declared tlsissuance.Policy
		mustDecodeJSON(t, r, &declared)
		testkit.Requiref(t, reflect.DeepEqual(declared, policy), "membership changed the admin declaration: %+v", declared)
	}
	check(first, second)
	token := strings.Repeat("a", 32)
	proof := token + "." + strings.Repeat("b", 43)
	path := "/v1/acme/http-01/" + first + "/" + token
	serve := func() int {
		t.Helper()
		r := performJSONRequest(t, server, http.MethodGet, path, "", nil)
		if r.Code == http.StatusOK {
			testkit.Equal(t, r.Body.String(), proof)
			testkit.Equal(t, r.Header().Get("Cache-Control"), "no-store")
		}
		return r.Code
	}
	order := func(owner string) {
		t.Helper()
		testkit.NoErr(t, state.UpdateTLSIssuanceState(ctx, policy.IssuerID, policy.DirectoryURL, first, func(s *tlsissuance.State) error {
			s.Order = &tlsissuance.OrderProgress{TenantID: app.TenantID, AppID: owner}
			s.Token, s.KeyAuthorization, s.ChallengeExpires = token, proof, time.Now().Add(time.Minute)
			return nil
		}))
	}
	order("previous-owner")
	testkit.Equal(t, serve(), http.StatusNotFound)
	order(app.ID)
	testkit.Equal(t, serve(), http.StatusOK)
	domain := testkit.Must(state.GetAppDomain(first))(t)
	domain.DNSStatus = model.AppDomainDNSStatusPending
	testkit.NoErr(t, testkit.Err(state.PutAppDomain(domain)))
	check(second)
	testkit.Equal(t, serve(), http.StatusNotFound)
	domain.DNSStatus = model.AppDomainDNSStatusReady
	domain.TLSStatus = model.AppDomainTLSStatusReady
	testkit.NoErr(t, testkit.Err(state.PutAppDomain(domain)))
	check(first, second)
	testkit.NoErr(t, testkit.Err(state.DeleteAppDomain(app.ID, first)))
	check(second)
	testkit.Equal(t, serve(), http.StatusNotFound)
	policy.Generation++
	policy.VerifiedExternalCNAME = nil
	put(http.StatusOK)
	check()
}

func TestTLSIssuancePolicyAndPublicChallengeIsolation(t *testing.T) {
	state, server, ordinary, admin, app, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	host := "customer.external.test"
	testkit.NoErr(t, testkit.Err(state.PutAppDomain(model.AppDomain{Hostname: host, AppID: app.ID, TenantID: app.TenantID, Status: model.AppDomainStatusVerified})))
	policy := tlsissuance.Policy{Schema: "fugue.tls-issuance-policy/v1", Generation: 1, Enabled: true, DirectoryURL: "https://ca.example/directory", IssuerID: "issuer-fixture", Contact: "mailto:ops@example.test", RenewBeforeHours: 720, RetryBaseSeconds: 3600, Domains: []tlsissuance.DomainPolicy{{Hostname: host, AppID: app.ID, TenantID: app.TenantID, Mode: "http-01", ValidationTargets: []string{"192.0.2.8"}}}}
	path := "/v1/admin/tls-issuance/policy"
	if r := performJSONRequest(t, server, http.MethodPut, path, ordinary, policy); r.Code != 403 {
		t.Fatal("ordinary writer gained issuance authority", r.Code)
	}
	if r := performJSONRequest(t, server, http.MethodPut, path, admin, policy); r.Code != 200 {
		t.Fatal(r.Code, r.Body.String())
	}
	policy.Generation = 3
	if r := performJSONRequest(t, server, http.MethodPut, path, admin, policy); r.Code != 409 {
		t.Fatal("generation gap accepted", r.Code, r.Body.String())
	}
	policy.Generation = 1
	token := strings.Repeat("a", 32)
	proof := token + "." + strings.Repeat("b", 43)
	testkit.NoErr(t, state.UpdateTLSIssuanceState(context.Background(), policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error {
		s.Token = token
		s.KeyAuthorization = proof
		s.ChallengeExpires = time.Now().Add(time.Minute)
		s.AccountKeyPEM = "private-account-fixture"
		return nil
	}))
	challengePath := "/v1/acme/http-01/" + host + "/" + token
	if r := performJSONRequest(t, server, http.MethodGet, challengePath, "", nil); r.Code != 200 || r.Body.String() != proof || r.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("public proof incorrect", r.Code, r.Body.String())
	}
	for _, path := range []string{challengePath + "x", "/v1/acme/http-01/other.external.test/" + token} {
		if r := performJSONRequest(t, server, http.MethodGet, path, "", nil); r.Code != 404 || strings.Contains(r.Body.String(), "private-account-fixture") {
			t.Fatal("challenge escaped identity", r.Code, r.Body.String())
		}
	}
	state.UpdateTLSIssuanceState(context.Background(), policy.IssuerID, policy.DirectoryURL, host, func(s *tlsissuance.State) error { s.ChallengeExpires = time.Now().Add(-time.Second); return nil })
	if r := performJSONRequest(t, server, http.MethodGet, challengePath, "", nil); r.Code != 404 {
		t.Fatal("expired proof served", r.Code)
	}
	policy.Generation = 2
	policy.Domains[0].TenantID = "other-owner"
	if r := performJSONRequest(t, server, http.MethodPut, "/v1/admin/tls-issuance/policy", admin, policy); r.Code != 409 {
		t.Fatal("owner mismatch accepted", r.Code)
	}
}
