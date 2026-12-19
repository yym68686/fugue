package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBeginEdgeHostServingRequiresSelectedScopedReceiver(t *testing.T) {
	t.Parallel()
	st, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	_, scoped := testkit.Must2(st.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a", Status: model.EdgeHealthHealthy}))(t)
	valid := `{"instance_uid":"host-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","release_epoch":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","invocation":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	for _, tc := range []struct {
		name, node, query, body string
		credentials             []string
		want                    int
	}{
		{"query credential", "edge-a", "?token=" + scoped, valid, nil, http.StatusForbidden},
		{"ambiguous credential", "edge-a", "", valid, []string{scoped, scoped}, http.StatusForbidden},
		{"legacy shared credential", "edge-a", "", valid, []string{"edge-secret"}, http.StatusForbidden},
		{"different node", "edge-b", "", valid, []string{scoped}, http.StatusForbidden},
		{"missing identity", "edge-a", "", "{}", []string{scoped}, http.StatusBadRequest},
		{"no fenced and confirmed receiver", "edge-a", "", valid, []string{scoped}, http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/edge/nodes/"+tc.node+"/host-serving"+tc.query, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			for _, token := range tc.credentials {
				req.Header.Add("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, req)
			if w.Code != tc.want || strings.Contains(w.Body.String(), `"token":`) {
				t.Errorf("status=%d, want %d with no platform credential", w.Code, tc.want)
			}
		})
	}
}
