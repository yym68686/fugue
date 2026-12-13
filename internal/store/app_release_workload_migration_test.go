package store

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestHistoricalReleaseWorkloadMigration(t *testing.T) {
	s, _, _, app := newAppImageTrackingTestStore(t)
	testHistoricalReleaseWorkloadMigration(t, s, app)
	testStoppedHistoricalRetirement(t, s, app)
}

func TestHistoricalReleaseWorkloadMigrationPostgres(t *testing.T) {
	s := billingBatchPGStore(t)
	mustNoErr(t, s.ensureDatabaseReady())
	mustNoErr(t, schemamigrate.MigrateAppReleaseWorkload(context.Background(), os.Getenv("FUGUE_TEST_DATABASE_URL")))
	mustNoErr(t, schemamigrate.MigrateAppReleaseRetirement(context.Background(), os.Getenv("FUGUE_TEST_DATABASE_URL")))
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "history", "")
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "history", "", model.AppSpec{Image: "registry.example/app:v1", Replicas: 1, Ports: []int{8080}}))(t)
	testHistoricalReleaseWorkloadMigration(t, s, app)
	testStoppedHistoricalRetirement(t, s, app)
}

func testStoppedHistoricalRetirement(t *testing.T, s *Store, app model.App) {
	for _, scenario := range []string{"valid", "missing_source", "policy_changed", "retention", "operation_changed", "release_changed", "canceled", "concurrent_reactivate"} {
		t.Run("atomic_stopped_"+scenario, func(t *testing.T) {
			op, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec, ExecutionMode: model.ExecutionModeManaged})
			mustNoErr(t, err)
			if _, ok, err := queuetest.Start(s.OperationQueue(), op); err != nil || !ok {
				t.Fatal(err)
			}
			r, err := s.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRolePrevious, Status: model.AppReleaseStatusDraining, RuntimeID: "runtime", ResolvedImageRef: app.Spec.Image, SpecSnapshot: &app.Spec})
			mustNoErr(t, err)
			now := time.Now().UTC()
			r.PromotedAt = &now
			r, err = s.UpdateAppRelease(r)
			mustNoErr(t, err)
			if scenario != "missing_source" {
				mustNoErr(t, s.AppendAuditEvent(model.AuditEvent{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller", Action: "app.release.promote", TargetType: "app_release", TargetID: r.ID, Metadata: map[string]string{"app_id": app.ID, "app_release_id": r.ID, "operation_id": op.ID, "mode": "safe_zero_downtime"}}))
			}
			testkit.NoErr(t, testkit.Err(s.completeFixture(op.ID, "", "done")))
			op, err = s.GetOperation(op.ID)
			mustNoErr(t, err)
			stable, err := s.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleStable, Status: model.AppReleaseStatusServing})
			mustNoErr(t, err)
			policy, err := s.UpsertAppTrafficPolicy(model.AppTrafficPolicy{TenantID: app.TenantID, AppID: app.ID, Mode: model.AppTrafficModeSingle, StableReleaseID: stable.ID, StableWeight: 100})
			mustNoErr(t, err)
			w := model.AppReleaseWorkload{OperationID: op.ID, Namespace: "tenant", DeploymentName: "revision", DeploymentUID: "dep-uid", DeploymentGeneration: 1, ServiceName: "revision", ServiceUID: "svc-uid", ReleaseKey: "observed-key", RuntimeID: r.RuntimeID, ImageRef: r.ResolvedImageRef}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "policy_changed":
				copy := policy
				copy.StableReleaseID = r.ID
				testkit.NoErr(t, testkit.Err(s.UpsertAppTrafficPolicy(copy)))
			case "retention":
				future := time.Now().Add(time.Hour)
				r.RetentionUntil = &future
				r, err = s.UpdateAppRelease(r)
				mustNoErr(t, err)
			case "operation_changed":
				op.UpdatedAt = op.UpdatedAt.Add(-time.Second)
			case "release_changed":
				copy := r
				copy.UpstreamURL = "http://changed"
				testkit.NoErr(t, testkit.Err(s.UpdateAppRelease(copy)))
			case "canceled":
				cancel()
			}
			if scenario == "concurrent_reactivate" {
				start := make(chan struct{})
				results := make(chan error, 2)
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					<-start
					_, err := s.AppReleaseRetirement(r.TenantID, r.AppID).RetireStoppedHistorical(ctx, r, stable, policy, op, w)
					results <- err
				}()
				go func() {
					defer wg.Done()
					<-start
					p := policy
					p.StableReleaseID = r.ID
					_, err := s.UpsertAppTrafficPolicy(p)
					results <- err
				}()
				close(start)
				wg.Wait()
				close(results)
				wins := 0
				for err := range results {
					if err == nil {
						wins++
					}
				}
				testkit.Requiref(t, wins == 1, "concurrent commits=%d", wins)
				stored := testkit.Must(s.GetAppRelease(app.TenantID, false, r.ID))(t)
				testkit.Require(t, (stored.RevisionWorkload != nil) == AppReleaseIsRetired(stored), "binding visible outside tombstone")
				return
			}
			retired, err := s.AppReleaseRetirement(r.TenantID, r.AppID).RetireStoppedHistorical(ctx, r, stable, policy, op, w)
			if scenario != "valid" {
				testkit.Require(t, err != nil, "unsafe atomic retirement accepted")
				stored, _ := s.GetAppRelease(app.TenantID, false, r.ID)
				testkit.Require(t, !(stored.RevisionWorkload != nil || AppReleaseIsRetired(stored)), "failed transaction left binding or retired state")
				return
			}
			testkit.Require(t, !(err != nil || !AppReleaseIsRetired(retired) || retired.RevisionWorkload == nil || !reflect.DeepEqual(retired.SpecSnapshot, r.SpecSnapshot)), "atomic stopped retirement failed", err)
			testkit.WantErr(t, testkit.Err(s.UpdateAppRelease(r)), "old writer resurrected tombstone")
		})
	}
}

func testHistoricalReleaseWorkloadMigration(t *testing.T, s *Store, app model.App) {
	for _, scenario := range []string{"previous", "failed", "final_spec_changed", "missing_promotion", "promotion_after_receipt", "wrong_mode", "missing_source", "wrong_actor", "wrong_app", "ambiguous_source", "stale_release", "stale_operation", "running_operation", "canceled", "concurrent"} {
		t.Run(scenario, func(t *testing.T) {
			op, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec, ExecutionMode: model.ExecutionModeManaged})
			mustNoErr(t, err)
			if _, claimed, err := queuetest.Start(s.OperationQueue(), op); err != nil || !claimed {
				t.Fatal("claim", err)
			}
			role, status := model.AppReleaseRolePrevious, model.AppReleaseStatusDraining
			action := "app.release.promote"
			if scenario == "failed" {
				role, status, action = model.AppReleaseRoleCandidate, model.AppReleaseStatusFailed, "app.release.abort.auto"
			}
			r, err := s.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: role, Status: status, SpecSnapshot: &app.Spec, RuntimeID: "runtime", ResolvedImageRef: app.Spec.Image, DeploymentName: "canonical", ServiceName: "canonical"})
			mustNoErr(t, err)
			if status == model.AppReleaseStatusDraining {
				now := time.Now().UTC()
				r.PromotedAt = &now
				r = testkit.Must(s.UpdateAppRelease(r))(t)
			}
			event := model.AuditEvent{TenantID: app.TenantID, ActorType: model.ActorTypeSystem, ActorID: "safe-rollout-controller", Action: action, TargetType: "app_release", TargetID: r.ID, Metadata: map[string]string{"app_id": app.ID, "app_release_id": r.ID, "operation_id": op.ID, "mode": "safe_zero_downtime"}}
			if scenario == "wrong_actor" {
				event.ActorID = "unrelated-controller"
			}
			if scenario == "wrong_app" {
				event.Metadata["app_id"] = "other-app"
			}
			if scenario == "wrong_mode" {
				event.Metadata["mode"] = "other"
			}
			if scenario != "missing_source" {
				mustNoErr(t, s.AppendAuditEvent(event))
			}
			if scenario == "ambiguous_source" {
				event.Metadata["operation_id"] = "another-operation"
				mustNoErr(t, s.AppendAuditEvent(event))
			}
			if scenario == "failed" {
				_, err = s.FailOperation(op.ID, "canary gate failed")
			} else if scenario == "final_spec_changed" {
				final := app.Spec
				final.Env = map[string]string{"REVISION": "later"}
				_, err = s.completeFixtureWithResult(op.ID, "", "done", &final, nil)
			} else if scenario == "running_operation" {
				t.Cleanup(func() {
					_, err := cancelOperationForTest(s, op, "end of isolated running-operation scenario")
					mustNoErr(t, err)
				})
			} else {
				_, err = s.completeFixture(op.ID, "", "done")
			}
			mustNoErr(t, err)
			op, err = s.GetOperation(op.ID)
			mustNoErr(t, err)
			testkit.NoErr(t, testkit.Err(s.SetOperationControllerTiming(op.ID, []model.OperationControllerTimingSegment{{Name: "apply", DurationMilliseconds: 42}})))
			op, err = s.GetOperation(op.ID)
			testkit.Require(t, !(err != nil || len(op.ControllerTimingSegments) != 1), "missing timing facts", err)
			if scenario == "missing_promotion" || scenario == "promotion_after_receipt" {
				r.PromotedAt = nil
				if scenario == "promotion_after_receipt" {
					future := time.Now().Add(time.Hour)
					r.PromotedAt = &future
				}
				r = testkit.Must(s.UpdateAppRelease(r))(t)
			}
			w := model.AppReleaseWorkload{OperationID: op.ID, Namespace: "tenant", DeploymentName: "revision", DeploymentUID: "dep-uid", DeploymentGeneration: 1, ServiceName: "revision", ServiceUID: "svc-uid", ReleaseKey: "key", RuntimeID: r.RuntimeID, ImageRef: r.ResolvedImageRef}
			id, sourceErr := s.FindAppReleaseWorkloadSource(context.Background(), r)
			invalidSource := scenario == "missing_source" || scenario == "wrong_actor" || scenario == "wrong_app" || scenario == "ambiguous_source" || scenario == "wrong_mode" || scenario == "missing_promotion" || scenario == "promotion_after_receipt"
			testkit.Require(t, !(invalidSource == (sourceErr == nil) || !invalidSource && id != op.ID), "unexpected source resolution", id, sourceErr)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if scenario == "canceled" {
				cancel()
			}
			if scenario == "stale_release" {
				updated := r
				updated.ServiceName = "changed"
				testkit.NoErr(t, testkit.Err(s.UpdateAppRelease(updated)))
			}
			if scenario == "stale_operation" {
				op.UpdatedAt = op.UpdatedAt.Add(-time.Second)
			}
			if scenario == "concurrent" {
				var wg sync.WaitGroup
				results := make(chan error, 2)
				for _, uid := range []string{"first", "second"} {
					wg.Add(1)
					go func(uid string) {
						defer wg.Done()
						copy := w
						copy.DeploymentUID = uid
						_, err := s.MigrateAppReleaseWorkload(ctx, r, op, copy)
						results <- err
					}(uid)
				}
				wg.Wait()
				close(results)
				wins := 0
				for err := range results {
					if err == nil {
						wins++
					}
				}
				testkit.Requiref(t, wins == 1, "concurrent migration winners=%d", wins)
				return
			}
			bound, err := s.MigrateAppReleaseWorkload(ctx, r, op, w)
			if scenario != "previous" && scenario != "failed" && scenario != "final_spec_changed" {
				testkit.Require(t, err != nil, "invalid migration accepted")
				stored, _ := s.GetAppRelease(app.TenantID, false, r.ID)
				testkit.Require(t, stored.RevisionWorkload == nil, "rejection wrote a binding")
				return
			}
			testkit.Require(t, !(err != nil || bound.RevisionWorkload == nil || bound.RevisionWorkload.BoundAt.IsZero()), "binding failed", err)
			copy := bound
			copy.RevisionWorkload, copy.UpdatedAt = nil, r.UpdatedAt
			testkit.Require(t, reflect.DeepEqual(copy, r), "migration changed serving/lifecycle data")
			testkit.WantErr(t, testkit.Err(s.MigrateAppReleaseWorkload(ctx, r, op, w)), "stale migration rewrote immutable binding")
		})
	}
}
