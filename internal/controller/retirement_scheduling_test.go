package controller

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRetirementUnboundMissingWorkloadBacksOffWithoutRetiring(t *testing.T) {
	s, app, release, fixture := newDrainWorkloadFixtureWithOutcome(t, true, true)
	// This synthetic app has no runtime record; keep its historical placement
	// empty so the test reaches the actual missing Kubernetes workload.
	release.RuntimeID = ""
	release.SpecSnapshot.RuntimeID = ""
	var err error
	release, err = s.Store.UpdateAppRelease(release)
	mustNoErr(t, err)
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
		mustNoErr(t, s.retryDrainingAppReleaseRetirement(t.Context(), app))
	}
	run()
	if missing.Load() != 1 {
		t.Fatal("missing workload was not observed", missing.Load())
	}
	before := lists.Load()
	run()
	testkit.Require(t, !(missing.Load() != 1 || lists.Load() != before), "no-progress retry repeated expensive discovery")
	now = now.Add(11 * time.Second)
	run()
	testkit.Require(t, missing.Load() == 2, "retry did not resume after deadline")
	// A changed durable release bypasses the scheduling hint immediately.
	release.StatusReason = "updated lifecycle evidence"
	if _, err := s.Store.UpdateAppRelease(release); err != nil {
		t.Fatal(err)
	}
	run()
	testkit.Require(t, missing.Load() == 3, "state change did not bypass backoff")
	got, err := s.Store.GetAppRelease(app.TenantID, true, release.ID)
	testkit.Require(t, !(err != nil || got.Status == model.AppReleaseStatusRetired || fixture.deleteCalls != 0), "missing evidence authorized retirement/deletion", err)
}
