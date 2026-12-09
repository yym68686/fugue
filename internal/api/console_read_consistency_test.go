package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/api/internal/responsecache"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPlatformAppListPreservesPaginationAndSubsequentWrites(t *testing.T) {
	t.Parallel()
	stateStore, server, _, app := setupSearchTestServer(t)
	_, key := mustCreateAPIKey(t, stateStore, app.TenantID, "platform-reader", []string{"platform.admin"})
	path := "/v1/apps?include_resource_usage=false&include_live_status=false"
	mustJSONRequest(t, server, http.MethodGet, path, key, nil, http.StatusOK)
	if _, err := stateStore.CreateApp(app.TenantID, app.ProjectID, "second-service", "", model.AppSpec{
		Image: "ghcr.io/example/second:latest", Ports: []int{8080}, Replicas: 1,
	}); err != nil {
		t.Fatal(err)
	}
	latest := performJSONRequest(t, server, http.MethodGet, path, key, nil)
	var list struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, latest, &list)
	testkit.Requiref(t, len(list.Apps) == 2, "write not visible in next list: %d apps", len(list.Apps))
	page := performJSONRequest(t, server, http.MethodGet, path+"&limit=1", key, nil)
	var paged struct {
		Apps []model.App      `json:"apps"`
		Page *appListPageInfo `json:"page_info"`
	}
	mustDecodeJSON(t, page, &paged)
	if len(paged.Apps) != 1 || paged.Page == nil || !paged.Page.HasNextPage {
		t.Fatalf("platform pagination ignored: count=%d page=%+v", len(paged.Apps), paged.Page)
	}
	mustJSONRequest(t, server, http.MethodGet, path+"&limit=201", key, nil, http.StatusBadRequest)
}

func TestBillingReadsChangesWrittenByAnotherProcess(t *testing.T) {
	t.Parallel()
	stateStore, server, key, app := setupSearchTestServer(t)
	path := "/v1/billing?include_current_usage=false"
	mustJSONRequest(t, server, http.MethodGet, path, key, nil, http.StatusOK)
	updated, err := stateStore.SetTenantBillingBalance(app.TenantID, 12345, nil)
	mustNoErr(t, err)
	latest := performJSONRequest(t, server, http.MethodGet, path, key, nil)
	var response struct {
		Billing model.TenantBillingSummary `json:"billing"`
	}
	mustDecodeJSON(t, latest, &response)
	testkit.Requiref(t, response.Billing.BalanceMicroCents == updated.BalanceMicroCents, "billing reused a process-local stale balance: got %d want %d", response.Billing.BalanceMicroCents, updated.BalanceMicroCents)
	testkit.Require(t, response.Billing.CurrentUsage == nil, "include_current_usage=false unexpectedly returned usage")
}

func TestGalleryDoesNotServeExpiredSummaryIndefinitely(t *testing.T) {
	t.Parallel()
	_, server, _, app := setupSearchTestServer(t)
	principal := model.Principal{TenantID: app.TenantID}
	key := consoleGalleryCacheKey(principal, false)
	clock := time.Now().Add(-time.Hour)
	server.consoleGalleryCache = responsecache.New[consoleGalleryResponse](time.Minute, func() time.Time { return clock })
	server.consoleGalleryCache.Set(key, consoleGalleryResponse{Projects: []consoleProjectSummary{{ID: "expired-project"}}})
	clock = time.Now()
	response, err := server.cachedConsoleGalleryResponse(context.Background(), principal, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(response.Projects) != 1 || response.Projects[0].ID != app.ProjectID), "expired summary substituted for current projects: %+v", response.Projects)
}

func TestBillingServerTimingDistinguishesLedgerAndUsage(t *testing.T) {
	t.Parallel()
	_, server, key, _ := setupSearchTestServer(t)
	response := mustJSONRequest(t, server, http.MethodGet, "/v1/billing?include_current_usage=true", key, nil, http.StatusOK)
	header := response.Header().Get("Server-Timing")
	for _, name := range []string{"billing_summary", "billing_current_usage"} {
		testkit.Requiref(t, strings.Contains(header, name+";dur="), "missing %s timing in %q", name, header)
	}
	response = performJSONRequest(t, server, http.MethodGet, "/v1/billing?include_current_usage=false", key, nil)
	testkit.Require(t, !strings.Contains(response.Header().Get("Server-Timing"), "billing_current_usage"), "usage timing present when usage was not requested")
}
