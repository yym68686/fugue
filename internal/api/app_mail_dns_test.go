package api

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"fugue/internal/appmail"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppMailDNSAPIRequiresOwnershipAndDoesNotQueryInactiveBindings(t *testing.T) {
	st, server, writer, reader, app, _ := setupAppDomainTestServer(t)
	cfg := model.MailPlatformConfig{MailflareAppID: app.ID, Enabled: true, DNSRecords: []model.AppMailDNSRecord{{Name: "@", Type: "MX", Values: []string{"10 mx.example.test."}, TTL: 60}}}
	cfg.AppDNSRecords = map[string][]model.AppMailDNSRecord{"peer-app": {{Name: "_key", Type: "TXT", Values: []string{"peer-only-key"}, TTL: 60}}}
	mustNoErr(t, st.AppMailIntent().SaveMailPlatformConfig(cfg))
	binding, err := st.AppMailIntent().SaveAppMailBinding(model.AppMailBinding{AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, Hostname: app.Route.Hostname, LocalPart: "support", State: "active"}, 0)
	mustNoErr(t, err)
	var calls atomic.Int32
	server.mailDNSLookup = func(_ context.Context, name, kind string) ([]string, error) {
		calls.Add(1)
		testkit.Check(t, !(name != app.Route.Hostname || kind != "MX"), name, kind)
		return []string{"10 mx.example.test."}, nil
	}
	path := "/v1/apps/" + app.ID + "/mail/dns"
	if res := performJSONRequest(t, server, http.MethodGet, path, writer, nil); res.Code != 403 {
		t.Fatal("write-only credential read DNS", res.Code)
	}
	res := performJSONRequest(t, server, http.MethodGet, path, reader, nil)
	var observation struct {
		Status  string                         `json:"status"`
		Records []appmail.DNSRecordObservation `json:"records"`
	}
	if res.Code != 200 {
		t.Fatal(res.Code, res.Body.String())
	}
	mustDecodeJSON(t, res, &observation)
	testkit.Require(t, !(observation.Status != "verified" || len(observation.Records) != 1 || res.Header().Get("Cache-Control") != "no-store"), observation)
	other, _ := st.CreateTenant("DNS peer")
	_, key := mustCreateAPIKey(t, st, other.ID, "peer", []string{"app.read"})
	if res := performJSONRequest(t, server, http.MethodGet, path, key, nil); res.Code != 403 && res.Code != 404 {
		t.Fatal(res.Code)
	}
	testkit.Require(t, calls.Load() == 1, "foreign tenant queried DNS")
	binding.State = "suspended"
	if _, err = st.AppMailIntent().SaveAppMailBinding(binding, 1); err != nil {
		t.Fatal(err)
	}
	res = performJSONRequest(t, server, http.MethodGet, path, reader, nil)
	testkit.Require(t, res.Code == 200, res.Code)
	mustDecodeJSON(t, res, &observation)
	if observation.Status != "inactive" || len(observation.Records) != 0 || calls.Load() != 1 {
		t.Fatal(observation, calls.Load())
	}
}

func TestAppMailServiceURLNeverContainsCredentialsOrAPath(t *testing.T) {
	st, server, _, _, app, _ := setupAppDomainTestServer(t)
	mustNoErr(t, st.AppMailIntent().SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: app.ID, Enabled: true}))
	result := map[string]any{}
	server.addMailServiceURL(result)
	testkit.Require(t, result["service_url"] == app.Route.PublicURL, result)
	for _, raw := range []string{"http://mail.example.test", "https://user:private@mail.example.test", "https://mail.example.test/?token=private", "https://mail.example.test/#private", "https://foreign.example.test", "https://mail.example.test/nested"} {
		if origin := appMailServiceOrigin(model.AppRoute{Hostname: "mail.example.test", PublicURL: raw}); origin != "" {
			t.Fatal("unsafe origin", origin)
		}
	}
}

func TestAppMailDNSDiscardsConcurrentIntentChange(t *testing.T) {
	st, server, _, reader, app, _ := setupAppDomainTestServer(t)
	mustNoErr(t, st.AppMailIntent().SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: app.ID, Enabled: true, DNSRecords: []model.AppMailDNSRecord{{Name: "@", Type: "MX", Values: []string{"10 mx.example.test."}, TTL: 60}}}))
	b, err := st.AppMailIntent().SaveAppMailBinding(model.AppMailBinding{AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, Hostname: app.Route.Hostname, LocalPart: "support", State: "active"}, 0)
	mustNoErr(t, err)
	server.mailDNSLookup = func(context.Context, string, string) ([]string, error) {
		b.State = "suspended"
		_, err := st.AppMailIntent().SaveAppMailBinding(b, 1)
		if err != nil {
			return nil, errors.New("fixture update failed")
		}
		return []string{"10 mx.example.test."}, nil
	}
	res := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/mail/dns", reader, nil)
	if res.Code != 409 {
		t.Fatal(res.Code, res.Body.String())
	}
}
