package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAppSSHKeyAndEndpointLifecycle(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app := setupAppSSHTestServer(t)

	createKey := performJSONRequest(t, server, http.MethodPost, "/v1/ssh/keys", apiKey, map[string]any{
		"label":      "laptop",
		"public_key": testAPISSHPublicKey,
	})
	mustStatus(t, createKey, http.StatusCreated)
	var createKeyResp struct {
		SSHKey model.SSHKey `json:"ssh_key"`
	}
	mustDecodeJSON(t, createKey, &createKeyResp)
	testkit.Requiref(t, createKeyResp.SSHKey.Fingerprint != "", "expected key fingerprint, got %+v", createKeyResp.SSHKey)

	listKeys := mustJSONRequest(t, server, http.MethodGet, "/v1/ssh/keys", apiKey, nil, http.StatusOK)
	var listKeysResp struct {
		SSHKeys []model.SSHKey `json:"ssh_keys"`
	}
	mustDecodeJSON(t, listKeys, &listKeysResp)
	testkit.Requiref(t, !(len(listKeysResp.SSHKeys) != 1 || listKeysResp.SSHKeys[0].ID != createKeyResp.SSHKey.ID), "expected created key in list, got %+v", listKeysResp.SSHKeys)

	enable := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/ssh", apiKey, map[string]any{
		"enabled":            true,
		"target_port":        2222,
		"authorized_key_ids": []string{createKeyResp.SSHKey.ID},
	})
	mustStatus(t, enable, http.StatusAccepted)
	var enableResp struct {
		SSH       model.AppSSHStatus   `json:"ssh"`
		Endpoint  model.AppSSHEndpoint `json:"endpoint"`
		Operation model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, enable, &enableResp)
	testkit.Requiref(t, !(!enableResp.SSH.Ready || !enableResp.SSH.RouteConfigured || enableResp.SSH.IdentityVerified || enableResp.SSH.IdentityState != "unmanaged"), "legacy clients must retain routing readiness without claiming managed identity verification: %+v", enableResp.SSH)
	testkit.Requiref(t, !(enableResp.SSH.Hostname != "ssh.fugue.pro" || enableResp.SSH.PublicPort != model.DefaultAppSSHPublicPortStart || enableResp.SSH.TargetPort != 2222), "unexpected SSH status after enable: %+v", enableResp.SSH)
	testkit.Requiref(t, !(enableResp.SSH.User != model.DefaultAppSSHUser || enableResp.Endpoint.User != model.DefaultAppSSHUser), "expected default SSH user %q, got status=%q endpoint=%q", model.DefaultAppSSHUser, enableResp.SSH.User, enableResp.Endpoint.User)
	testkit.Requiref(t, enableResp.Operation.ID != "", "expected deploy operation after enabling SSH, got %+v", enableResp.Operation)

	storedApp, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	if storedApp.Spec.SSH == nil || len(storedApp.Spec.SSH.AuthorizedKeys) != 1 {
		t.Fatalf("expected app spec to include resolved SSH keys, got %+v", storedApp.Spec.SSH)
	}

	diagnose := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/ssh/diagnose", apiKey, nil, http.StatusOK)
	var diagnoseResp struct {
		Checks []appSSHDiagnosisCheck `json:"checks"`
	}
	mustDecodeJSON(t, diagnose, &diagnoseResp)
	testkit.Requiref(t, !(!appSSHTestCheckPassed(diagnoseResp.Checks, "ssh_enabled") || !appSSHTestCheckPassed(diagnoseResp.Checks, "edge_route")), "expected ssh_enabled and edge_route checks to pass, got %+v", diagnoseResp.Checks)

	rotate := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/ssh/rotate-port", apiKey, nil, http.StatusOK)
	var rotateResp struct {
		SSH model.AppSSHStatus `json:"ssh"`
	}
	mustDecodeJSON(t, rotate, &rotateResp)
	testkit.Requiref(t, rotateResp.SSH.PublicPort != enableResp.SSH.PublicPort, "expected rotated port to change from %d, got %+v", enableResp.SSH.PublicPort, rotateResp.SSH)

	disable := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/ssh", apiKey, map[string]any{
		"enabled": false,
	})
	mustStatus(t, disable, http.StatusAccepted)
	var disableResp struct {
		SSH model.AppSSHStatus `json:"ssh"`
	}
	mustDecodeJSON(t, disable, &disableResp)
	testkit.Requiref(t, !disableResp.SSH.Ready, "expected disabled SSH to be not ready, got %+v", disableResp.SSH)

	mustJSONRequest(t, server, http.MethodDelete, "/v1/ssh/keys/"+createKeyResp.SSHKey.ID, apiKey, nil, http.StatusOK)
}

func TestEdgeSSHRoutesPublishesFilteredBundle(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app := setupAppSSHTestServer(t)
	enable := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/ssh", apiKey, map[string]any{
		"enabled":         true,
		"authorized_keys": []string{testAPISSHPublicKey},
	})
	mustStatus(t, enable, http.StatusAccepted)

	routes := mustJSONRequest(t, server, http.MethodGet, "/v1/edge/ssh/routes?token=edge-secret&edge_group_id=edge-group-country-us", "", nil, http.StatusOK)
	var bundle model.EdgeSSHRouteBundle
	mustDecodeJSON(t, routes, &bundle)
	testkit.Requiref(t, !(bundle.Version == "" || bundle.EdgeGroupID != "edge-group-country-us"), "unexpected bundle metadata: %+v", bundle)
	testkit.Requiref(t, !(len(bundle.Routes) != 1 || bundle.Routes[0].AppID != app.ID || bundle.Routes[0].PublicPort != model.DefaultAppSSHPublicPortStart), "unexpected SSH routes: %+v", bundle.Routes)

	empty := mustJSONRequest(t, server, http.MethodGet, "/v1/edge/ssh/routes?token=edge-secret&edge_group_id=edge-group-country-de", "", nil, http.StatusOK)
	var emptyBundle model.EdgeSSHRouteBundle
	mustDecodeJSON(t, empty, &emptyBundle)
	testkit.Requiref(t, len(emptyBundle.Routes) == 0, "expected filtered bundle to be empty, got %+v", emptyBundle.Routes)
}

const testAPISSHPublicKey = "ssh-ed25519 AQIDBAUGBwg= laptop"

func setupAppSSHTestServer(t *testing.T) (*store.Store, *Server, string, model.App) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Acme")
	project := mustCreateProject(t, s, tenant.ID, "Apps", "")
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "us-runtime", model.RuntimeTypeManagedOwned, "", map[string]string{
		runtimepkg.LocationCountryCodeLabelKey: "us",
		runtimepkg.EdgeGroupIDLabelKey:         "edge-group-country-us",
	})
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "agent", "", model.AppSpec{
		Image:     "ghcr.io/example/agent:ssh",
		RuntimeID: runtimeObj.ID,
		Replicas:  1,
	})
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "ssh-admin", []string{"ssh.key.read", "ssh.key.write", "app.ssh.read", "app.ssh.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:      "fugue.pro",
		SSHPublicPortStart: model.DefaultAppSSHPublicPortStart,
		SSHPublicPortEnd:   model.DefaultAppSSHPublicPortStart + 10,
	})
	server.testLegacyEdgeToken = "edge-secret"
	return s, server, apiKey, app
}

func appSSHTestCheckPassed(checks []appSSHDiagnosisCheck, name string) bool {
	for _, check := range checks {
		if check.Name == name {
			return check.Pass
		}
	}
	return false
}
