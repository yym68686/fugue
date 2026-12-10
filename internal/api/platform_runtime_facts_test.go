package api

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"testing"
	"time"
)

func TestRuntimeFactsQueryFiltersBeforeLimitAndIncludesProducerHistory(t *testing.T) {
	state, s, tenant, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	at := time.Now().UTC()
	e := model.AuditEvent{ID: "runtime-history", ActorType: "bootstrap", ActorID: "producer", Action: "platform_config.serving_verified", TargetType: "platform_release_set", TargetID: "synthetic-parent", CreatedAt: at}
	mustNoErr(t, state.AppendAuditEvent(e))
	mustNoErr(t, state.AppendAuditEvent(model.AuditEvent{ID: "unrelated-newer", ActorType: "bootstrap", ActorID: "operator", Action: "app.updated", TargetType: "app", CreatedAt: at.Add(time.Second)}))
	path := "/v1/admin/platform-state/runtime-facts?release_set_id=synthetic-parent&artifact_kind=release_set&limit=1"
	r := performJSONRequest(t, s, http.MethodGet, path, admin, nil)
	testkit.Require(t, r.Code == 200, r.Code, r.Body.String())
	var out struct {
		Facts       []model.AuditEvent `json:"runtime_facts"`
		GeneratedAt time.Time          `json:"generated_at"`
	}
	mustDecodeJSON(t, r, &out)
	testkit.Require(t, !(len(out.Facts) != 1 || out.Facts[0].ID != e.ID || out.GeneratedAt.IsZero()), out)
	for _, suffix := range []string{"0", "-1", "1001", "bad", "", "1&limit=2"} {
		r = performJSONRequest(t, s, http.MethodGet, "/v1/admin/platform-state/runtime-facts?limit="+suffix, admin, nil)
		testkit.Require(t, r.Code == 400, "invalid limit accepted", suffix, r.Code)
	}
	r = performJSONRequest(t, s, http.MethodGet, path, tenant, nil)
	testkit.Require(t, r.Code == 403, "tenant can read global facts", r.Code)
}
