package store

import (
	"context"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
)

func TestPostgresAppPageQueryPlanUsesBoundedSortIndex(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("FUGUE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL to run app pagination query-plan integration test")
	}

	stateStore := New(databaseURL)
	mustNoErr(t, stateStore.Init())
	defer stateStore.db.Close()

	page := testkit.Must(stateStore.ListAppsPage(AppListPageOptions{Limit: 50, PlatformAdmin: true, Sort: AppListSortCreatedAtDesc}))(t)
	testkit.Requiref(t, len(page.Apps) <= 50, "page exceeded limit: %d", len(page.Apps))

	tx := testkit.Must(stateStore.db.BeginTx(context.Background(), nil))(t)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(tx.Exec("SET LOCAL enable_seqscan = off")), "disable sequential scan for index viability check")
	rows := testkit.Must(tx.Query(`
EXPLAIN (COSTS OFF)
SELECT id
FROM fugue_apps
WHERE lower(trim(COALESCE(status_json->>'phase', ''))) NOT IN ('deleted', 'deleting')
ORDER BY created_at DESC, id DESC
LIMIT 51
`))(t)
	defer rows.Close()
	planLines := make([]string, 0)
	for rows.Next() {
		var line string
		mustNoErr(t, rows.Scan(&line))
		planLines = append(planLines, line)
	}
	mustNoErr(t, rows.Err())
	plan := strings.Join(planLines, "\n")
	testkit.Requiref(t, strings.Contains(plan, "idx_fugue_apps_created_id_desc"), "expected created/id pagination index, plan:\n%s", plan)
}
