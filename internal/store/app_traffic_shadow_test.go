package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestAppTrafficShadowPostgresFencesStaleResults(t *testing.T) {
	s := billingBatchPGStore(t)
	ctx := context.Background()
	tenant := billingBatchPGTenant(t, s)
	project, err := s.CreateProject(tenant.ID, "shadow", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "shadow", "", model.AppSpec{Image: "registry.example/image:v1", Ports: []int{8080}, Replicas: 1})
	if err != nil {
		t.Fatal(err)
	}
	createRelease := func(version string) model.AppRelease {
		t.Helper()
		release, err := s.CreateAppRelease(model.AppRelease{
			TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing,
			UpstreamURL: "http://" + version, ResolvedImageRef: "registry.example/image:" + version,
		})
		if err != nil {
			t.Fatal(err)
		}
		return release
	}
	first, second := createRelease("old"), createRelease("new")
	policy := model.AppTrafficPolicy{TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: first.ID, StableWeight: 100}
	if _, err := s.UpsertAppTrafficPolicy(policy); err != nil {
		t.Fatal(err)
	}
	w, err := s.NextAppTrafficShadow(ctx)
	if err != nil || w.AppID != app.ID || len(w.Proposal) != 0 {
		t.Fatalf("expected pending work for the changed app, got %+v, %v", w, err)
	}
	captured, rt, capturedPolicy, releases, err := s.CaptureAppTrafficShadow(ctx, w)
	if err != nil || captured.ID != app.ID || capturedPolicy.StableReleaseID != first.ID || len(releases) != 1 || releases[0].ID != first.ID {
		t.Fatalf("captured wrong app or release inputs: policy=%+v, releases=%d, error=%v", capturedPolicy, len(releases), err)
	}
	if rt.ID != model.DefaultManagedRuntimeID || rt.ID != captured.Spec.RuntimeID {
		t.Fatalf("runtime not captured with the application: app=%q runtime=%q", captured.Spec.RuntimeID, rt.ID)
	}
	now := time.Now().Add(-time.Second)
	proposal := json.RawMessage(`{"route":"test"}`)
	if saved, err := s.RecordAppTrafficShadow(ctx, w, "computed", proposal, now); err != nil || !saved {
		t.Fatalf("store shadow proposal: saved=%v, error=%v", saved, err)
	}
	current, err := s.NextAppTrafficShadow(ctx)
	if err != nil || current.Attempts != 1 || !json.Valid(current.Proposal) {
		t.Fatalf("expected persisted JSON and next attempt, got %+v, %v", current, err)
	}
	if saved, err := s.RecordAppTrafficShadow(ctx, w, "different", proposal, now); err != nil || saved {
		t.Fatalf("old attempt overwrote the proposal: saved=%v, error=%v", saved, err)
	}
	policy.StableReleaseID = second.ID
	if _, err := s.UpsertAppTrafficPolicy(policy); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := s.CaptureAppTrafficShadow(ctx, current); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale work did not lose its revision: %v", err)
	}
	if saved, err := s.RecordAppTrafficShadow(ctx, current, "equivalent", proposal, now); err != nil || saved {
		t.Fatalf("old revision overwrote its successor: saved=%v, error=%v", saved, err)
	}
	fresh, err := s.NextAppTrafficShadow(ctx)
	if err != nil || fresh.Revision <= current.Revision || fresh.Attempts != 0 || fresh.Proposal != nil {
		t.Fatalf("successor inherited stale result: %+v, %v", fresh, err)
	}
}
