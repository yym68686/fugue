package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
)

func TestAppMailAPIRequiresOwnershipCASAndReportsUnreconciledIntent(t *testing.T) {
	s, server, writer, admin, app, _ := setupAppDomainTestServer(t)
	if err := s.AppMailIntent().SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: app.ID, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	for _, input := range []any{map[string]any{"state": "active"}, map[string]any{"state": "active", "expected_generation": 0, "local_part": "invalid@name"}, map[string]any{"state": "active", "expected_generation": 0, "extra": true}} {
		if res := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/mail", writer, input); res.Code != 400 {
			t.Fatal(res.Code, res.Body.String())
		}
	}
	res := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/mail", writer, map[string]any{"state": "active", "expected_generation": 0})
	if res.Code != 200 {
		t.Fatal(res.Code, res.Body.String())
	}
	var observed struct {
		Binding    model.AppMailBinding `json:"binding"`
		Reconciled bool                 `json:"reconciled"`
		Error      string               `json:"error"`
	}
	mustDecodeJSON(t, res, &observed)
	if observed.Reconciled || observed.Error == "" || observed.Binding.Generation != 1 {
		t.Fatal("unavailable provider reported success", observed)
	}
	if res = performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/mail", writer, map[string]any{"state": "suspended", "expected_generation": 0}); res.Code != 409 {
		t.Fatal(res.Code, res.Body.String())
	}
	if res = performJSONRequest(t, server, http.MethodGet, "/v1/admin/mail", writer, nil); res.Code != 403 {
		t.Fatal("nonadmin read platform config", res.Code)
	}
	if res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/mail", admin, nil); res.Code != 200 {
		t.Fatal(res.Code, res.Body.String())
	}
	other, _ := s.CreateTenant("Other mail tenant")
	_, key, err := s.CreateAPIKey(other.ID, "other", []string{"app.read", "app.write"})
	if err != nil {
		t.Fatal(err)
	}
	if res = performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/mail", key, nil); res.Code != 403 && res.Code != 404 {
		t.Fatal("cross tenant mail read", res.Code)
	}
	if res = performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/mail", key, map[string]any{"state": "revoked", "expected_generation": 1}); res.Code != 403 && res.Code != 404 {
		t.Fatal("cross tenant mail write", res.Code)
	}
}

func TestMailboxLoginRequiresExplicitActionExactGenerationAndOwnership(t *testing.T) {
	s, server, writer, _, app, _ := setupAppDomainTestServer(t)
	if err := s.AppMailIntent().SaveMailPlatformConfig(model.MailPlatformConfig{MailflareAppID: app.ID, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	res := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/mail", writer, map[string]any{"state": "active", "expected_generation": 0})
	if res.Code != 200 {
		t.Fatal(res.Code, res.Body.String())
	}
	path := "/v1/apps/" + app.ID + "/mail/login"
	for _, input := range []any{map[string]any{"generation": 1, "mailbox_id": "mailbox"}, map[string]any{"generation": 0, "mailbox_id": "mailbox", "enabled": true}, map[string]any{"generation": 1, "mailbox_id": "", "enabled": false}, map[string]any{"generation": 1, "mailbox_id": "mailbox", "enabled": false, "extra": true}} {
		if r := performJSONRequest(t, server, http.MethodPost, path, writer, input); r.Code != 400 {
			t.Fatal(r.Code, r.Body.String())
		}
	}
	input := map[string]any{"generation": 2, "mailbox_id": "mailbox", "enabled": true}
	if r := performJSONRequest(t, server, http.MethodPost, path, writer, input); r.Code != 409 {
		t.Fatal(r.Code, r.Body.String())
	}
	other, _ := s.CreateTenant("Mailbox peer")
	_, key, err := s.CreateAPIKey(other.ID, "peer", []string{"app.write"})
	if err != nil {
		t.Fatal(err)
	}
	input["generation"] = 1
	if r := performJSONRequest(t, server, http.MethodPost, path, key, input); r.Code != 403 && r.Code != 404 {
		t.Fatal("cross-tenant mailbox login", r.Code)
	}
	if r := performJSONRequest(t, server, http.MethodPost, path, writer, input); r.Code != 502 {
		t.Fatal("provider failure reported login success", r.Code)
	}
}
