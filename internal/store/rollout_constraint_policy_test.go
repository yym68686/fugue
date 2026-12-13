package store

import (
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestRolloutConstraintPolicyOperation(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testRolloutConstraintPolicyOperation(t, s)
}

func TestRolloutConstraintPolicyOperationPostgres(t *testing.T) {
	s := billingBatchPGStore(t)
	mustNoErr(t, s.ensureDatabaseReady())
	testRolloutConstraintPolicyOperation(t, s)
}

func testRolloutConstraintPolicyOperation(t *testing.T, s *Store) {
	t.Helper()
	tenant := mustCreateTenant(t, s, model.NewID("constraint-policy"))
	project := mustCreateProject(t, s, tenant.ID, "policy", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:v1", Replicas: 1, Ports: []int{8080}, Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeSafe, Strategy: model.AppZeroDowntimeStrategyStableCandidate}}})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Continuity = model.CloneAppContinuityPolicy(app.Spec.Continuity)
	desired.Continuity.ZeroDowntime.Gate = &model.AppReleaseGatePolicy{LatencyCohortModel: true}
	op, err := s.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, ExecutionMode: model.ExecutionModeManaged, DesiredSpec: &desired})
	mustNoErr(t, err)
	before, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, reflect.DeepEqual(before.Status, app.Status), "policy enqueue changed runtime status")
	op, claimed, err := queuetest.Start(s.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), "claim", err)
	before, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, reflect.DeepEqual(before.Status, app.Status), "policy claim changed runtime status")
	releases, err := s.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, PlatformAdmin: true, IncludeRetired: true})
	mustNoErr(t, err)
	completed, err := s.CompleteRolloutConstraintPolicyOperation(op, before, "policy recorded")
	testkit.Require(t, !(err != nil || completed.Status != model.OperationStatusCompleted), "complete", err)
	after, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, reflect.DeepEqual(after.Spec, desired), "policy not stored exactly")
	wantStatus := before.Status
	wantStatus.LastOperationID, wantStatus.LastMessage = op.ID, "policy recorded"
	testkit.Require(t, reflect.DeepEqual(after.Status, wantStatus), "configuration fabricated runtime facts", after.Status, wantStatus)
	nextReleases, err := s.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, PlatformAdmin: true, IncludeRetired: true})
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(releases, nextReleases)), "configuration changed executable release history", err)
	if _, err := s.CompleteRolloutConstraintPolicyOperation(op, before, "late commit"); !errors.Is(err, ErrConflict) {
		t.Fatal("replay bypassed operation fence", err)
	}
	// A concurrent configuration edit cannot be overwritten by the old reader.
	second := after.Spec
	second.Continuity = model.CloneAppContinuityPolicy(after.Spec.Continuity)
	second.Continuity.ZeroDowntime.RetireGraceSeconds = 900
	op2, err := s.CreateOperation(model.Operation{AppID: app.ID, TenantID: app.TenantID, Type: model.OperationTypeDeploy, ExecutionMode: model.ExecutionModeManaged, DesiredSpec: &second})
	mustNoErr(t, err)
	op2, claimed, err = queuetest.Start(s.OperationQueue(), op2)
	testkit.Require(t, !(err != nil || !claimed), err)
	stale := after
	stale.Spec.Image = "registry.example/service:stale"
	if _, err := s.CompleteRolloutConstraintPolicyOperation(op2, stale, "stale"); !errors.Is(err, ErrConflict) {
		t.Fatal("stale configuration accepted", err)
	}
	testkit.NoErr(t, testkit.Err(cancelOperationForTest(s, op2, "cancel")))
	if _, err := s.CompleteRolloutConstraintPolicyOperation(op2, after, "cancelled"); !errors.Is(err, ErrConflict) {
		t.Fatal("cancelled policy completed", err)
	}
}
