package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestIncidentRecoveryAuthorizationAndPrivateProbeInput(t *testing.T) {
	st, server, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "registry.example/service:v1", RuntimeID: "runtime_managed_shared", Replicas: 1, Ports: []int{8080}})
	zero := int64(0)
	req := model.AppRecoveryStartRequest{AuthorizeOverlap: true, StorageStrategy: "fresh", RetentionSeconds: &zero, Probes: []model.AppReleaseProbe{{Path: "/business", Body: "private-business-payload", Headers: map[string]string{"Authorization": "Bearer private-probe-credential"}, ExpectedBodyContains: "accepted"}}}
	endpoint := "/v1/apps/" + app.ID + "/recoveries"
	_, readKey := mustCreateAPIKey(t, st, app.TenantID, "observer", []string{"app.read"})
	mustJSONRequest(t, server, http.MethodPost, endpoint, readKey, req, http.StatusForbidden)
	created := mustJSONRequest(t, server, http.MethodPost, endpoint, key, req, http.StatusAccepted)
	var record model.AppRecovery
	mustNoErr(t, json.Unmarshal(created.Body.Bytes(), &record))
	for _, response := range []string{created.Body.String(), performJSONRequest(t, server, http.MethodGet, endpoint, key, nil).Body.String(), performJSONRequest(t, server, http.MethodGet, endpoint+"/"+record.ID, key, nil).Body.String()} {
		for _, secret := range []string{"private-probe-credential", "private-business-payload", "source_spec", "replacement_spec"} {
			testkit.Requiref(t, !strings.Contains(response, secret), "private input leaked: %s", secret)
		}
	}
	records, err := st.ListAppRecoveries(app.ID)
	testkit.Require(t, !(err != nil || len(records) != 1 || records[0].Request.Probes[0].Headers["Authorization"] != "Bearer private-probe-credential"), "execution input was not durably retained", err)
	mustJSONRequest(t, server, http.MethodPost, endpoint, key, req, http.StatusConflict)
	mustJSONRequest(t, server, http.MethodPost, endpoint+"/"+record.ID+"/release", key, nil, http.StatusAccepted)
}
