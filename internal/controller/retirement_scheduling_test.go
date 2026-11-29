package controller

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestRetirementUnboundMissingWorkloadBacksOffWithoutRetiring(t *testing.T) {
	s, app, release, fixture := newDrainWorkloadFixtureWithOutcome(t, true, true)
	// This synthetic app has no runtime record; keep its historical placement
	// empty so the test reaches the actual missing Kubernetes workload.
	release.RuntimeID = ""
	release.SpecSnapshot.RuntimeID = ""
	var err error
	release, err = s.Store.UpdateAppRelease(release)
	if err != nil {
		t.Fatal(err)
	}
	var missing, lists atomic.Int64
	fixture.extra = func(w http.ResponseWriter, r *http.Request) bool {
		if strings.Contains(r.URL.Path, "/deployments/") {
			missing.Add(1)
			http.NotFound(w, r)
			return true
		}
		if strings.HasSuffix(r.URL.Path, "/pods") || strings.HasSuffix(r.URL.Path, "/replicasets") {
			lists.Add(1)
		}
		return false
	}
	now := time.Now()
	s.now = func() time.Time { return now }
	run := func() {
		t.Helper()
		if err := s.retryDrainingAppReleaseRetirement(t.Context(), app); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if missing.Load() != 1 {
		t.Fatal("missing workload was not observed", missing.Load())
	}
	before := lists.Load()
	run()
	if missing.Load() != 1 || lists.Load() != before {
		t.Fatal("no-progress retry repeated expensive discovery")
	}
	now = now.Add(11 * time.Second)
	run()
	if missing.Load() != 2 {
		t.Fatal("retry did not resume after deadline")
	}
	// A changed durable release bypasses the scheduling hint immediately.
	release.StatusReason = "updated lifecycle evidence"
	if _, err := s.Store.UpdateAppRelease(release); err != nil {
		t.Fatal(err)
	}
	run()
	if missing.Load() != 3 {
		t.Fatal("state change did not bypass backoff")
	}
	got, err := s.Store.GetAppRelease(app.TenantID, true, release.ID)
	if err != nil || got.Status == model.AppReleaseStatusRetired || fixture.deleteCalls != 0 {
		t.Fatal("missing evidence authorized retirement/deletion", err)
	}
}
