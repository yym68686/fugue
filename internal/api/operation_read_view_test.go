package api

import (
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"testing"
)

func TestOperationReadReportsFirstExecutionAndCurrentSafeRolloutWait(t *testing.T) {
	for _, tc := range []struct {
		reason         model.OperationWaitReason
		wait, category string
	}{
		{model.WaitTrafficConfirmation, "confirming new traffic", "safe-rollout-traffic-confirmation"},
		{model.WaitCanonicalHandoff, "draining connections", "safe-rollout-canonical-handoff"},
		{model.WaitCanonicalEdge, "confirming final route", "safe-rollout-final-edge-confirmation"},
	} {
		t.Run(tc.category, func(t *testing.T) {
			st, server, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
			op, err := st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, ExecutionMode: model.ExecutionModeManaged, DesiredSpec: &app.Spec})
			mustNoErr(t, err)
			first, claimed, err := queuetest.Start(st.OperationQueue(), op)
			testkit.Require(t, !(err != nil || !claimed || first.StartedAt == nil), "first claim", claimed, err)
			persistedFirst, err := st.GetOperation(op.ID)
			testkit.Require(t, !(err != nil || persistedFirst.StartedAt == nil), "first claim was not persisted", err)
			attempt, err := st.CreateReleaseAttempt(model.ReleaseAttempt{TenantID: app.TenantID, AppID: app.ID, TriggerType: model.ReleaseAttemptTriggerImageTrackingAuto, RootOperationID: op.ID})
			mustNoErr(t, err)
			testkit.NoErr(t, testkit.Err(st.RecordReleaseStep(model.ReleaseStep{TenantID: app.TenantID, ReleaseAttemptID: attempt.ID, OperationID: op.ID, Type: model.ReleaseStepTypeDeployApply, Status: model.ReleaseStepStatusRunning, StartedAt: *first.StartedAt})))
			pending := testkit.Must(st.DeferManagedOperation(first, tc.reason, tc.wait))(t)
			latest, claimed, err := queuetest.Start(st.OperationQueue(), pending)
			testkit.Require(t, !(err != nil || !claimed || latest.StartedAt == nil || !latest.StartedAt.After(*first.StartedAt)), "second claim did not advance the fence", latest, err)
			testkit.ErrIs(t, testkit.Err(st.DeferManagedOperation(first, tc.reason, tc.wait)), store.ErrConflict, "stale claim could change operation")
			testkit.NoErr(t, testkit.Err(st.DeferManagedOperation(latest, tc.reason, tc.wait)))
			path := "/v1/operations/" + op.ID
			rec := performJSONRequest(t, server, http.MethodGet, path, key, nil)
			var detail struct{ Operation model.Operation }
			mustDecodeJSON(t, rec, &detail)
			testkit.Require(t, !(detail.Operation.StartedAt == nil || !detail.Operation.StartedAt.Equal(*persistedFirst.StartedAt)), "detail lost first execution time", detail.Operation.StartedAt)
			rec = performJSONRequest(t, server, http.MethodGet, "/v1/operations?status=pending&app_id="+app.ID, key, nil)
			var list struct{ Operations []model.Operation }
			mustDecodeJSON(t, rec, &list)
			if len(list.Operations) != 1 {
				t.Fatalf("expected a single pending operation, got %d", len(list.Operations))
			}
			summary := list.Operations[0]
			if summary.StartedAt == nil || !summary.StartedAt.Equal(*persistedFirst.StartedAt) {
				t.Fatal("summary lost first execution time")
			}
			if summary.Stage == "" || summary.WaitReason != tc.reason || summary.RetryAt == nil {
				t.Fatalf("incomplete summary wait: %+v", summary.OperationWait)
			}
			if detail.Operation.WaitReason != tc.reason || detail.Operation.Stage != summary.Stage || detail.Operation.RetryAt == nil || !summary.RetryAt.Equal(*detail.Operation.RetryAt) {
				t.Fatalf("detail and summary waits differ: %+v vs %+v", detail.Operation.OperationWait, summary.OperationWait)
			}
			rec = performJSONRequest(t, server, http.MethodGet, path+"/diagnosis", key, nil)
			var diagnosis struct{ Diagnosis model.OperationDiagnosis }
			mustDecodeJSON(t, rec, &diagnosis)
			if diagnosis.Diagnosis.Category != tc.category || diagnosis.Diagnosis.ControllerLane != nil || diagnosis.Diagnosis.Summary != tc.wait {
				t.Fatalf("in-progress rollout was misdiagnosed: %+v", diagnosis.Diagnosis)
			}
		})
	}
}
