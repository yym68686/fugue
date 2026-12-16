package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/buildadmission"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBuildMemoryHistorySurvivesRestartAndConcurrentWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := &Service{Store: newStoreTestDatabase(t, path)}
	mustNoErr(t, s.Store.Init())
	app := model.App{TenantID: "tenant-fixture", ID: "app-fixture"}
	source := model.AppSource{Type: "github_public", RepoURL: "https://github.com/example/service", CommitSHA: "old"}
	key := "builder-memory/v1/" + app.TenantID + "/" + app.ID
	scope := buildadmission.MemoryScope(source, model.AppSpec{})
	profile := strings.Repeat("a", 64)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			// Concurrent writes may commit in any order. Use a steady workload.
			testkit.CheckNoErr(t, s.buildAdmission().RecordMemoryPeak(ctx, app, profile, fmt.Sprint(i), 8<<20))
		}(i)
	}
	wg.Wait()
	s = &Service{Store: newStoreTestDatabase(t, path)}
	target, err := s.buildAdmission().MemoryTarget(t.Context(), app, profile)
	testkit.Require(t, !(err != nil || target != 139<<20), target, err)
	mustNoErr(t, s.buildAdmission().RecordMemoryPeak(t.Context(), app, profile, "7", 1<<20))
	raw, err := s.Store.ReadObservationCheckpoint(t.Context(), key)
	mustNoErr(t, err)
	var ledger struct {
		Profiles map[string][]json.RawMessage
	}
	err = json.Unmarshal(raw, &ledger)
	testkit.Require(t, !(err != nil || len(ledger.Profiles[profile]) != 8), "duplicate UID recorded", ledger, err)
	source.CommitSHA = "new"
	source.RepoAuthToken = "never-persist"
	testkit.Require(t, buildadmission.MemoryScope(source, model.AppSpec{}) == scope, "ordinary release lost history")
	for _, other := range []model.App{{TenantID: "other", ID: app.ID}, {TenantID: app.TenantID, ID: "other"}} {
		if target, err := s.buildAdmission().MemoryTarget(t.Context(), other, profile); target != 0 || err != nil {
			t.Fatalf("tenant/app history shared: %v %v", target, err)
		}
	}
	testkit.Require(t, buildadmission.MemoryScope(source, model.AppSpec{Env: map[string]string{"MODE": "changed"}}) != scope, "config change retained history")
	testkit.Require(t, !strings.Contains(string(raw), "never-persist"), "credentials persisted")
}
