package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAdminProjectTransferRequiresPlatformAdmin(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	src := testkit.Must(db.CreateTenant("source"))(t)
	dst := testkit.Must(db.CreateTenant("destination"))(t)
	project := testkit.Must(db.CreateProject(src.ID, "example", ""))(t)
	_, admin := testkit.Must2(db.CreateAPIKey(src.ID, "administrator", []string{"platform.admin"}))(t)
	_, user := testkit.Must2(db.CreateAPIKey(src.ID, "writer", []string{"project.write", "app.write"}))(t)
	s := NewServer(db, auth.New(db, ""), nil, ServerConfig{})
	for _, tc := range []struct {
		token   string
		confirm bool
		status  int
	}{{"", false, 401}, {user, false, 403}, {user, true, 403}, {admin, false, 200}, {admin, true, 400}} {
		body := testkit.Must(json.Marshal(model.ProjectTransferRequest{SourceTenantID: src.ID, TargetTenantID: dst.ID, Confirm: tc.confirm}))(t)
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/projects/"+project.ID+"/transfer", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, req)
		testkit.Requiref(t, rec.Code == tc.status, "wanted %d, got %d: %s", tc.status, rec.Code, rec.Body.String())
		if tc.status == 200 {
			var plan model.ProjectTransferPlan
			testkit.NoErr(t, json.Unmarshal(rec.Body.Bytes(), &plan))
			testkit.Require(t, plan.OperationID == "" && plan.ProjectID == project.ID && len(plan.Blockers) > 0 && plan.Blockers[0].Code == "no_application", "unexpected preview")
		}
	}
	testkit.Require(t, testkit.Must(db.GetProject(project.ID))(t).TenantID == src.ID, "unauthorized request or preview transferred ownership")
}
