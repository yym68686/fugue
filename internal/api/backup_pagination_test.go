package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBackupRunListCursorPaginationIsStableAndFilterBound(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	base := time.Date(2026, 7, 31, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 6; i++ {
		createdAt := base.Add(time.Duration(i/2) * time.Minute)
		if _, err := stateStore.CreateBackupRun(model.BackupRun{
			ID:        fmt.Sprintf("backup_run_page_%02d", i),
			Target:    model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
			CreatedAt: createdAt,
		}); err != nil {
			t.Fatalf("create run %d: %v", i, err)
		}
	}

	type pageInfo struct {
		HasNextPage bool   `json:"has_next_page"`
		Limit       int    `json:"limit"`
		NextCursor  string `json:"next_cursor"`
	}
	type response struct {
		Runs     []model.BackupRun `json:"runs"`
		PageInfo pageInfo          `json:"page_info"`
	}

	seen := make(map[string]struct{})
	cursor := ""
	firstCursor := ""
	for {
		target := "/v1/backups/runs?limit=2&status=blocked"
		if cursor != "" {
			target += "&cursor=" + url.QueryEscape(cursor)
		}
		recorder := mustJSONRequest(t, server, http.MethodGet, target, "bootstrap-secret", nil, http.StatusOK)
		var payload response
		mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
		testkit.Requiref(t, payload.PageInfo.Limit == 2, "unexpected page limit: %+v", payload.PageInfo)
		testkit.Requiref(t, len(payload.Runs) <= 2, "page exceeded limit: %d", len(payload.Runs))
		for _, run := range payload.Runs {
			if _, duplicate := seen[run.ID]; duplicate {
				t.Fatalf("duplicate run %s", run.ID)
			}
			seen[run.ID] = struct{}{}
		}
		if !payload.PageInfo.HasNextPage {
			break
		}
		testkit.Require(t, payload.PageInfo.NextCursor != "", "has_next_page without next_cursor")
		if firstCursor == "" {
			firstCursor = payload.PageInfo.NextCursor
		}
		cursor = payload.PageInfo.NextCursor
	}
	testkit.Requiref(t, len(seen) == 6, "pagination omitted runs: got %d", len(seen))

	changedFilter := performJSONRequest(t, server, http.MethodGet,
		"/v1/backups/runs?limit=2&status=failed&cursor="+url.QueryEscape(firstCursor),
		"bootstrap-secret", nil)
	mustStatus(t, changedFilter, http.StatusBadRequest)
}

func TestBackupListsRejectOversizedServerPageInsteadOfSilentlyTruncating(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	for _, path := range []string{
		"/v1/backups/runs?limit=501",
		"/v1/backups/artifacts?limit=501",
	} {
		mustJSONRequest(t, server, http.MethodGet, path, "bootstrap-secret", nil, http.StatusBadRequest)
	}
}

func TestBackupArtifactListCursorPaginationReturnsEveryArtifact(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	base := time.Date(2026, 7, 31, 2, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		if _, err := stateStore.CreateBackupArtifact(model.BackupArtifact{
			ID: fmt.Sprintf("backup_artifact_page_%02d", i),
			Target: model.BackupTarget{
				Type: model.BackupTargetControlPlaneDatabase,
			},
			Kind:      model.BackupArtifactKindControlPlanePGDump,
			Status:    model.BackupArtifactStatusActive,
			CreatedAt: base.Add(time.Duration(i/2) * time.Minute),
		}); err != nil {
			t.Fatalf("create artifact %d: %v", i, err)
		}
	}

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	seen := make(map[string]struct{})
	cursor := ""
	for {
		target := "/v1/backups/artifacts?limit=2"
		if cursor != "" {
			target += "&cursor=" + url.QueryEscape(cursor)
		}
		recorder := mustJSONRequest(t, server, http.MethodGet, target, "bootstrap-secret", nil, http.StatusOK)
		var payload struct {
			Artifacts []model.BackupArtifact `json:"artifacts"`
			PageInfo  struct {
				HasNextPage bool   `json:"has_next_page"`
				NextCursor  string `json:"next_cursor"`
			} `json:"page_info"`
		}
		mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
		for _, artifact := range payload.Artifacts {
			if _, duplicate := seen[artifact.ID]; duplicate {
				t.Fatalf("duplicate artifact %s", artifact.ID)
			}
			seen[artifact.ID] = struct{}{}
		}
		if !payload.PageInfo.HasNextPage {
			break
		}
		testkit.Require(t, payload.PageInfo.NextCursor != "", "artifact page omitted next cursor")
		cursor = payload.PageInfo.NextCursor
	}
	testkit.Requiref(t, len(seen) == 5, "pagination omitted artifacts: got %d", len(seen))
}
