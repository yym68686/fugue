package api

import (
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestListAppsOptInPaginationIsStableAndLegacyCompatible(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, firstApp := setupSearchTestServer(t)
	for _, name := range []string{"alpha", "bravo", "charlie", "delta", "echo"} {
		if _, err := stateStore.CreateApp(firstApp.TenantID, firstApp.ProjectID, name, "", model.AppSpec{
			Image:    "ghcr.io/example/" + name + ":latest",
			Ports:    []int{8080},
			Replicas: 1,
		}); err != nil {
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
