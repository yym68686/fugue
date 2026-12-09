package api

import (
	"context"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestManagedAppStoreSnapshotMatchesPointReads(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "snapshot tenant")
	project := mustCreateProject(t, state, tenant.ID, "snapshot project", "")
	app, err := state.CreateApp(tenant.ID, project.ID, "snapshot app", "", model.AppSpec{
		Image: "registry.example/fugue-apps/demo:current", Ports: []int{8080}, Replicas: 1,
		RuntimeID: model.DefaultManagedRuntimeID,
	})
	mustNoErr(t, err)
	release, err := state.CreateAppRelease(model.AppRelease{
		TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable,
		ResolvedImageRef: app.Spec.Image, DeploymentName: "stable-deployment", Status: model.AppReleaseStatusServing,
		SpecSnapshot: &model.AppSpec{Env: map[string]string{"SECRET": "not-needed-for-observation"}},
	})
	mustNoErr(t, err)
	_, err = state.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle,
		StableReleaseID: release.ID, StableWeight: 100,
	})
	mustNoErr(t, err)
	s := &Server{store: state}
	snapshot, err := s.loadManagedAppStoreSnapshot(context.Background(), app.ID)
	mustNoErr(t, err)
	want, wantFound := s.servingReleaseTrafficTarget(app)
	testkit.Require(t, want.SpecSnapshot != nil, "full release unexpectedly omitted config")
	want.SpecSnapshot = nil
	got, gotFound := s.servingReleaseTrafficTargetWithSnapshot(app, snapshot)
	testkit.Requiref(t, !(!wantFound || gotFound != wantFound || !reflect.DeepEqual(got, want)), "snapshot serving target differs from point read: got=%+v found=%t want=%+v found=%t", got, gotFound, want, wantFound)
	// A complete snapshot remains internally stable during a concurrent policy
	// change; the next refresh must observe that change rather than retain it.
	_, err = state.UpsertAppTrafficPolicy(model.AppTrafficPolicy{
		TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle,
		StableReleaseID: release.ID, StableWeight: 90, CandidateWeight: 10,
	})
	mustNoErr(t, err)
	if _, found := s.servingReleaseTrafficTargetWithSnapshot(app, snapshot); !found {
		t.Fatal("concurrent policy write mutated an already loaded snapshot")
	}
	fresh, err := s.loadManagedAppStoreSnapshot(context.Background())
	mustNoErr(t, err)
	if _, found := s.servingReleaseTrafficTargetWithSnapshot(app, fresh); found {
		t.Fatal("new snapshot reused an outdated serving policy")
	}
}

func TestServingReleaseTrafficTargetAcceptsReadyStableBaseline(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "ready baseline tenant")
	project := mustCreateProject(t, state, tenant.ID, "ready baseline project", "")
	app, err := state.CreateApp(tenant.ID, project.ID, "ready baseline app", "", model.AppSpec{Image: "registry.example/app:v1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID})
	mustNoErr(t, err)
	release, err := state.CreateAppRelease(model.AppRelease{TenantID: tenant.ID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusReady, ResolvedImageRef: app.Spec.Image, DeploymentName: "stable", ServiceName: "stable"})
	mustNoErr(t, err)
	if _, err = state.UpsertAppTrafficPolicy(model.AppTrafficPolicy{TenantID: tenant.ID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: release.ID, StableWeight: 100}); err != nil {
		t.Fatal(err)
	}
	server := &Server{store: state}
	if _, found := server.servingReleaseTrafficTarget(app); !found {
		t.Fatal("ready stable baseline was excluded from exact serving observation")
	}
}

func TestManagedAppStoreSnapshotImageEvidenceRetainsIdentityAndPrecedence(t *testing.T) {
	app := model.App{ID: "app", TenantID: "tenant", Spec: model.AppSpec{Image: "registry.example/fugue-apps/demo:current"}}
	now := time.Now().UTC()
	base := model.ImageLocation{AppID: app.ID, TenantID: app.TenantID, RuntimeID: "target", ImageRef: app.Spec.Image, UpdatedAt: now}
	for _, test := range []struct {
		name    string
		rows    []model.ImageLocation
		present *bool
		status  string
	}{
		{name: "absence is unknown"},
		{name: "fresh missing", rows: []model.ImageLocation{{Status: model.ImageLocationStatusMissing}}, present: boolForSnapshotTest(false), status: model.ImageLocationStatusMissing},
		{name: "pending overrides negative", rows: []model.ImageLocation{{Status: model.ImageLocationStatusMissing}, {Status: model.ImageLocationStatusPulling}}, status: model.ImageLocationStatusPulling},
		{name: "present overrides pending", rows: []model.ImageLocation{{Status: model.ImageLocationStatusPulling}, {Status: model.ImageLocationStatusPresent}}, present: boolForSnapshotTest(true), status: model.ImageLocationStatusPresent},
		{name: "source runtime is not target evidence", rows: []model.ImageLocation{{Status: model.ImageLocationStatusPresent, RuntimeID: "source"}}},
		{name: "other tenant is not evidence", rows: []model.ImageLocation{{Status: model.ImageLocationStatusPresent, TenantID: "other"}}},
		{name: "expired evidence is unknown", rows: []model.ImageLocation{{Status: model.ImageLocationStatusPresent, UpdatedAt: now.Add(-24 * time.Hour)}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rows := make([]model.ImageLocation, 0, len(test.rows))
			for _, override := range test.rows {
				row := base
				row.Status = override.Status
				if override.RuntimeID != "" {
					row.RuntimeID = override.RuntimeID
				}
				if override.TenantID != "" {
					row.TenantID = override.TenantID
				}
				if !override.UpdatedAt.IsZero() {
					row.UpdatedAt = override.UpdatedAt
				}
				rows = append(rows, row)
			}
			snapshot := &managedAppStoreSnapshot{locations: map[string][]model.ImageLocation{app.ID: rows}}
			s := &Server{store: newStoreTestDatabase(t, "")}
			present, observation, err := s.currentManagedImagePresenceWithStoreSnapshot(app, app.Spec.Image, "target", snapshot)
			testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(present, test.present) || observation.status != test.status), "got present=%v observation=%+v err=%v", present, observation, err)
		})
	}
}

func boolForSnapshotTest(value bool) *bool { return &value }

func TestManagedAppStoreSnapshotLoadsNegativeAndPendingLocations(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "snapshot-image-locations")
	s := &Server{store: state}
	for _, status := range []string{model.ImageLocationStatusPresent, model.ImageLocationStatusPulling, model.ImageLocationStatusMissing, model.ImageLocationStatusFailed} {
		app := model.App{ID: "app_" + status, TenantID: tenant.ID, Spec: model.AppSpec{Image: "registry.example/demo:" + status}}
		_, err := state.UpsertImageLocation(model.ImageLocation{TenantID: app.TenantID, AppID: app.ID, ImageRef: app.Spec.Image, RuntimeID: "target", Status: status})
		mustNoErr(t, err)
		snapshot, err := s.loadManagedAppStoreSnapshot(context.Background())
		mustNoErr(t, err)
		want, wantObservation, err := s.currentManagedImagePresenceWithObservation(app, app.Spec.Image, "target")
		mustNoErr(t, err)
		got, gotObservation, err := s.currentManagedImagePresenceWithStoreSnapshot(app, app.Spec.Image, "target", snapshot)
		testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(gotObservation, wantObservation)), "status %s changed in batch: got=%v %+v want=%v %+v err=%v", status, got, gotObservation, want, wantObservation, err)
	}
}
