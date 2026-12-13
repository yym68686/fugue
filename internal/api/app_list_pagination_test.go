package api

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
)

func TestListAppsOptInPaginationIsStableAndLegacyCompatible(t *testing.T) {
	t.Parallel()
	stateStore, server, apiKey, firstApp := setupSearchTestServer(t)
	for _, name := range []string{"alpha", "bravo", "charlie", "delta", "echo"} {
		if _, err := stateStore.CreateApp(firstApp.TenantID, firstApp.ProjectID, name, "", model.AppSpec{Image: "ghcr.io/example/" + name + ":latest", Ports: []int{8080}, Replicas: 1}); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	legacy := mustJSONRequest(t, server, http.MethodGet, "/v1/apps?include_resource_usage=false", apiKey, nil, http.StatusOK)
	var legacyPayload map[string]json.RawMessage
	mustNoErr(t, json.Unmarshal(legacy.Body.Bytes(), &legacyPayload))
	if _, present := legacyPayload["page_info"]; present {
		t.Fatal("legacy unpaginated response unexpectedly includes page_info")
	}
	type response struct {
		Apps []model.App     `json:"apps"`
		Page appListPageInfo `json:"page_info"`
	}
	seen := make(map[string]struct{})
	cursor := ""
	firstNextCursor := ""
	firstPageIDs := make([]string, 0, 2)
	for {
		target := "/v1/apps?include_resource_usage=false&limit=2&sort=name_asc"
		if cursor != "" {
			target += "&cursor=" + url.QueryEscape(cursor)
		}
		recorder := mustJSONRequest(t, server, http.MethodGet, target, apiKey, nil, http.StatusOK)
		var payload response
		mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
		testkit.Requiref(t, len(payload.Apps) <= 2, "page exceeded limit: %d", len(payload.Apps))
		testkit.Requiref(t, payload.Page.TotalItems == 6, "unexpected total %d", payload.Page.TotalItems)
		for _, app := range payload.Apps {
			if _, duplicate := seen[app.ID]; duplicate {
				t.Fatalf("duplicate app %s", app.ID)
			}
			seen[app.ID] = struct{}{}
		}
		if cursor == "" {
			for _, app := range payload.Apps {
				firstPageIDs = append(firstPageIDs, app.ID)
			}
		}
		if !payload.Page.HasNextPage {
			break
		}
		testkit.Require(t, payload.Page.NextCursor != "", "has_next_page without next_cursor")
		if firstNextCursor == "" {
			firstNextCursor = payload.Page.NextCursor
		}
		cursor = payload.Page.NextCursor
	}
	testkit.Requiref(t, len(seen) == 6, "pagination omitted apps: got %d", len(seen))
	secondRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps?include_resource_usage=false&limit=2&sort=name_asc&cursor="+url.QueryEscape(firstNextCursor), apiKey, nil, http.StatusOK)
	var secondPage response
	mustNoErr(t, json.Unmarshal(secondRecorder.Body.Bytes(), &secondPage))
	testkit.Require(t, secondPage.Page.PreviousCursor != "", "second page is missing previous_cursor")
	previousRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps?include_resource_usage=false&limit=2&sort=name_asc&cursor="+url.QueryEscape(secondPage.Page.PreviousCursor), apiKey, nil, http.StatusOK)
	var previousPage response
	mustNoErr(t, json.Unmarshal(previousRecorder.Body.Bytes(), &previousPage))
	previousIDs := make([]string, 0, len(previousPage.Apps))
	for _, app := range previousPage.Apps {
		previousIDs = append(previousIDs, app.ID)
	}
	testkit.Requiref(t, slices.Equal(previousIDs, firstPageIDs), "previous page changed: got %v want %v", previousIDs, firstPageIDs)
	mustJSONRequest(t, server, http.MethodGet, "/v1/apps?include_resource_usage=false&limit=2&sort=name_asc&q=changed&cursor="+url.QueryEscape(cursor), apiKey, nil, http.StatusBadRequest)
}

func TestListAppsPaginationRejectsOutOfRangeLimit(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _ := setupSearchTestServer(t)
	mustJSONRequest(t, server, http.MethodGet, "/v1/apps?limit=201", apiKey, nil, http.StatusBadRequest)
}

func TestListAppsLiteralFiltersIndependentOfWindowAndView(t *testing.T) {
	t.Parallel()
	st, server, key, app := setupSearchTestServer(t)
	imported := testkit.Must(st.CreateImportedApp(app.TenantID, app.ProjectID, "blue", "literal 75% insight\\demo", model.AppSpec{Image: "test.invalid/one:v1", Replicas: 1}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://example.invalid/sample/source", RepoBranch: "Topic_V2", RepoAuthToken: "excluded-marker"}, model.AppRoute{Hostname: "blue.apps.invalid"}))(t)
	for host, status := range map[string]string{"custom.example.org": model.AppDomainStatusVerified, "pending.example.org": model.AppDomainStatusPending} {
		testkit.Must(st.PutAppDomain(model.AppDomain{AppID: app.ID, TenantID: app.TenantID, Hostname: host, Status: status, RouteTarget: "app.example.org"}))(t)
	}
	for _, tc := range []struct{ field, value, want string }{
		{"q", "%", imported.ID}, {"q", `\demo`, imported.ID}, {"q", "sa_ple", ""}, {"q", "SAMPLE-API", app.ID},
		{"source_ref", "topic_v2", imported.ID}, {"source_ref", "topic%v2", ""}, {"source_ref", "repo_branch", ""}, {"q", "repo_branch", ""},
		{"q", "excluded-marker", ""}, {"source_ref", "excluded-marker", ""}, {"domain", "custom.example", app.ID}, {"domain", "pending.example", ""},
		{"domain", "blue.apps", imported.ID}, {"domain", "blue%apps", ""}, {"q", "custom.exa", app.ID}, {"q", "public_url", ""},
	} {
		t.Run(tc.field+"="+tc.value, func(t *testing.T) {
			for _, suffix := range []string{"", "&view=summary", "&limit=1", "&sort=name_asc", "&view=summary&sort=updated_at_desc&limit=5"} {
				target := "/v1/apps?include_resource_usage=false&" + tc.field + "=" + url.QueryEscape(tc.value) + suffix
				rec := mustJSONRequest(t, server, http.MethodGet, target, key, nil, http.StatusOK)
				var body struct {
					Apps []model.App      `json:"apps"`
					Page *appListPageInfo `json:"page_info"`
				}
				mustDecodeJSON(t, rec, &body)
				var ids []string
				for _, a := range body.Apps {
					ids = append(ids, a.ID)
				}
				var want []string
				if tc.want != "" {
					want = []string{tc.want}
				}
				if !slices.Equal(ids, want) {
					t.Errorf("%s returned %v, want %v", suffix, ids, want)
				}
				if body.Page != nil && body.Page.TotalItems != int64(len(want)) {
					t.Errorf("%s total = %d, want %d", suffix, body.Page.TotalItems, len(want))
				}
			}
		})
	}
	for _, suffix := range []string{"", "&limit=1"} {
		mustJSONRequest(t, server, http.MethodGet, "/v1/apps?q="+url.QueryEscape(strings.Repeat("文", 200))+suffix, key, nil, http.StatusOK)
		mustJSONRequest(t, server, http.MethodGet, "/v1/apps?q="+strings.Repeat("x", 201)+suffix, key, nil, http.StatusBadRequest)
	}
}
