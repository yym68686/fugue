package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"sync"
	"testing"
)

func TestAppReleaseWorkloadBinding(t *testing.T) {
	s, _, _, app := newAppImageTrackingTestStore(t)
	testAppReleaseWorkloadBinding(t, s, app)
}

func TestAppReleaseWorkloadBindingPostgres(t *testing.T) {
	s := billingBatchPGStore(t)
	mustNoErr(t, s.ensureDatabaseReady())
	mustNoErr(t, schemamigrate.MigrateAppReleaseWorkload(context.Background(), os.Getenv("FUGUE_TEST_DATABASE_URL")))
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "revision", "")
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "revision", "", model.AppSpec{Image: "registry.example/app:v1", Replicas: 1, Ports: []int{8080}}))(t)
	testAppReleaseWorkloadBinding(t, s, app)
}

func testAppReleaseWorkloadBinding(t *testing.T, s *Store, app model.App) {
	t.Helper()
	op, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec, ExecutionMode: model.ExecutionModeManaged})
	mustNoErr(t, err)
	op, claimed, err := queuetest.Start(s.OperationQueue(), op)
	testkit.Requiref(t, !(err != nil || !claimed), "claim: %v %t", err, claimed)
	release, err := s.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusCreating, RuntimeID: "runtime", ResolvedImageRef: app.Spec.Image, DeploymentName: "revision", ServiceName: "revision", SpecSnapshot: &app.Spec})
	mustNoErr(t, err)
	workload := model.AppReleaseWorkload{OperationID: op.ID, Namespace: "tenant", DeploymentName: "revision", DeploymentUID: "deployment-uid", DeploymentGeneration: 1, ServiceName: "revision", ServiceUID: "service-uid", ReleaseKey: "key", RuntimeID: "runtime", ImageRef: app.Spec.Image}
	for _, field := range []string{"operation", "image", "target", "owner", "stale"} {
		expected, w := release, workload
		switch field {
		case "operation":
			w.OperationID = "missing"
		case "image":
			w.ImageRef = "wrong"
		case "target":
			w.DeploymentName = "canonical"
		case "owner":
			expected.TenantID = "other"
		case "stale":
			expected.UpdatedAt = expected.UpdatedAt.Add(-1)
		}
		testkit.WantErr(t, testkit.Err(s.BindAppReleaseWorkload(context.Background(), expected, w)), "invalid bind accepted", field)
	}
	injected := release
	injected.RevisionWorkload = &workload
	testkit.WantErr(t, testkit.Err(s.UpdateAppRelease(injected)), "ordinary update bound a workload")
	testkit.WantErr(t, testkit.Err(s.CreateAppRelease(injected)), "ordinary create bound a workload")
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, uid := range []string{"first", "second"} {
		wg.Add(1)
		go func(uid string) {
			defer wg.Done()
			w := workload
			w.DeploymentUID = uid
			_, err := s.BindAppReleaseWorkload(context.Background(), release, w)
			results <- err
		}(uid)
	}
	wg.Wait()
	close(results)
	wins, conflicts := 0, 0
	for err := range results {
		if err == nil {
			wins++
		} else if errors.Is(err, ErrConflict) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	testkit.Requiref(t, !(wins != 1 || conflicts != 1), "concurrent bind: wins=%d conflicts=%d", wins, conflicts)
	bound, err := s.GetAppRelease(app.TenantID, false, release.ID)
	testkit.Require(t, !(err != nil || bound.RevisionWorkload == nil), "binding missing", err)
	identity := *bound.RevisionWorkload
	w := identity
	w.BoundAt = workload.BoundAt
	if repeated, err := s.BindAppReleaseWorkload(context.Background(), release, w); err != nil || !reflect.DeepEqual(repeated.RevisionWorkload, bound.RevisionWorkload) {
		t.Fatal("idempotent bind failed", err)
	}
	// A stale writer that predates the binding still updates routing/status.
	release.DeploymentName = "canonical"
	release.ServiceName = "canonical"
	release.Status = model.AppReleaseStatusServing
	release.Role = model.AppReleaseRoleStable
	updated, err := s.UpdateAppRelease(release)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(updated.RevisionWorkload, &identity)), "canonical update lost identity", err)
	bad := updated
	copy := identity
	copy.DeploymentUID = "replacement"
	bad.RevisionWorkload = &copy
	testkit.WantErr(t, testkit.Err(s.UpdateAppRelease(bad)), "binding replaced by status update")
	bad = updated
	bad.TenantID = "other"
	testkit.WantErr(t, testkit.Err(s.UpdateAppRelease(bad)), "binding moved to another tenant")
	for _, field := range []string{"source", "image", "runtime", "snapshot", "missing_snapshot"} {
		bad = updated
		// Also exercise an old writer that does not know the binding column.
		bad.RevisionWorkload = nil
		switch field {
		case "source":
			bad.SourceRef = "new-source"
		case "image":
			bad.ResolvedImageRef = "registry.example/app:replacement"
		case "runtime":
			bad.RuntimeID = "new-runtime"
		case "snapshot":
			spec := *bad.SpecSnapshot
			spec.Env = map[string]string{"CONFIG_VERSION": "new"}
			bad.SpecSnapshot = &spec
		case "missing_snapshot":
			bad.SpecSnapshot = nil
		}
		if _, err := s.UpdateAppRelease(bad); !errors.Is(err, ErrConflict) {
			t.Fatalf("bound %s mutation must conflict: %v", field, err)
		}
		got, err := s.GetAppRelease(app.TenantID, true, updated.ID)
		testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(got, updated)), "rejected %s update changed the release: %v", field, err)
	}
	metadata, err := s.ListAppReleaseMetadata(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID})
	testkit.Require(t, !(err != nil || len(metadata) != 1 || metadata[0].SpecSnapshot != nil || !reflect.DeepEqual(metadata[0].RevisionWorkload, &identity)), "metadata projection lost binding", err)
	full, err := s.GetAppRelease(app.TenantID, false, release.ID)
	testkit.Require(t, !(err != nil || full.SpecSnapshot == nil), "metadata read lost executable snapshot", err)
}
