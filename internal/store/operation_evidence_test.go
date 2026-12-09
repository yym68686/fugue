package store

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestOperationStartedTimelineDoesNotBackdateLaterProgress(t *testing.T) {
	t.Parallel()
	started := time.Now().UTC().Add(-30 * time.Minute)
	op := model.Operation{ID: "op_example", CreatedAt: started, StartedAt: &started}
	for _, message := range []string{"", "import still running (24m30s)", "build completed; deployment queued"} {
		op.ResultMessage = message
		starts := 0
		for _, entry := range BuildOperationTimeline(op, nil, false) {
			if entry.Type == model.OperationEvidenceTypeOperationStarted {
				starts++
				testkit.Requiref(t, !(entry.Summary != "operation started" || !entry.At.Equal(started)), "later progress changed the historical start: %+v", entry)
			}
		}
		testkit.Requiref(t, starts == 1, "expected one immutable start event, got %d", starts)
	}
}

func setupOperationEvidenceStore(t *testing.T) (*Store, model.Tenant, model.Project, model.App, model.Operation) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Evidence Tenant")
	project := mustCreateProject(t, s, tenant.ID, "ops", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "api", "", model.AppSpec{Image: "ghcr.io/example/api", Replicas: 1})
	mustNoErr(t, err)
	spec := app.Spec
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &spec})
	mustNoErr(t, err)
	return s, tenant, project, app, op
}

func TestOperationEvidenceStoreRecordsListsTimelinePayloadLimitAndMetrics(t *testing.T) {
	t.Parallel()

	s, tenant, project, app, op := setupOperationEvidenceStore(t)
	observed := time.Now().UTC().Add(-2 * time.Minute)
	first, err := s.RecordOperationEvidence(model.OperationEvidence{
		TenantID:        tenant.ID,
		ProjectID:       project.ID,
		AppID:           app.ID,
		OperationID:     op.ID,
		Type:            model.OperationEvidenceTypeRolloutPreviousLogs,
		Source:          model.OperationEvidenceSourceAppLogs,
		Severity:        model.OperationEvidenceSeverityError,
		Confidence:      model.OperationEvidenceConfidenceConfirmed,
		ObservedAt:      observed,
		Summary:         "captured previous logs",
		Message:         "startup failed",
		RedactionStatus: model.OperationEvidenceRedactionRedacted,
		Payload: map[string]any{
			"log_tail": strings.Repeat("x", maxOperationEvidencePayloadBytes+4096),
		},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, first.Payload["payload_truncated"] == true, "expected oversized payload to be marked truncated, got %#v", first.Payload)
	_, err = s.RecordOperationEvidence(model.OperationEvidence{
		TenantID:        tenant.ID,
		ProjectID:       project.ID,
		AppID:           app.ID,
		OperationID:     op.ID,
		Type:            model.OperationEvidenceTypeRolloutDeploymentSnapshot,
		Source:          model.OperationEvidenceSourceKubernetesAPI,
		Severity:        model.OperationEvidenceSeverityInfo,
		Confidence:      model.OperationEvidenceConfidenceConfirmed,
		Summary:         "captured deployment snapshot",
		RedactionStatus: model.OperationEvidenceRedactionRedacted,
	})
	mustNoErr(t, err)
	third, err := s.RecordOperationEvidence(model.OperationEvidence{
		TenantID:        tenant.ID,
		ProjectID:       project.ID,
		AppID:           app.ID,
		OperationID:     op.ID,
		Type:            model.OperationEvidenceTypeRolloutContainerTerminated,
		Source:          model.OperationEvidenceSourceRolloutObserver,
		Severity:        model.OperationEvidenceSeverityError,
		Confidence:      model.OperationEvidenceConfidenceConfirmed,
		Summary:         "container exited",
		RedactionStatus: model.OperationEvidenceRedactionNone,
	})
	mustNoErr(t, err)

	listed, err := s.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: tenant.ID, OperationID: op.ID, Limit: 1})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(listed) != 1 || listed[0].ID != third.ID), "expected limit to return newest evidence %s, got %+v", third.ID, listed)
	logsOnly, err := s.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: tenant.ID, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeRolloutPreviousLogs}})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(logsOnly) != 1 || logsOnly[0].ID != first.ID), "expected logs evidence, got %+v", logsOnly)

	timeline, err := s.ListOperationTimeline(tenant.ID, false, op.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(timeline) < 3 || timeline[0].Type != model.OperationEvidenceTypeOperationCreated), "expected operation-created timeline plus evidence, got %+v", timeline)
	testkit.Requiref(t, !timelineHasPayload(timeline), "expected payload omitted from timeline when includePayload=false: %+v", timeline)
	timeline, err = s.ListOperationTimeline(tenant.ID, false, op.ID, true)
	mustNoErr(t, err)
	testkit.Requiref(t, timelineHasPayload(timeline), "expected payload in timeline when includePayload=true: %+v", timeline)

	records, captures, rollouts, err := s.CountOperationEvidenceMetricGroups()
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(records) == 0 || len(captures) == 0 || len(rollouts) == 0), "expected evidence metric counts, records=%+v captures=%+v rollouts=%+v", records, captures, rollouts)
}

func TestReleaseAttemptStoreRecordsTimelineAndMetrics(t *testing.T) {
	t.Parallel()

	s, tenant, project, app, op := setupOperationEvidenceStore(t)
	attempt, err := s.CreateReleaseAttempt(model.ReleaseAttempt{
		TenantID:          tenant.ID,
		ProjectID:         project.ID,
		AppID:             app.ID,
		TriggerType:       model.ReleaseAttemptTriggerImageTrackingManualSync,
		TriggerActorType:  model.ReleaseAttemptActorUser,
		TriggerActorID:    "tester",
		SourceOperationID: op.ID,
		RootOperationID:   op.ID,
		Status:            model.ReleaseAttemptStatusImporting,
		Confidence:        model.OperationEvidenceConfidenceEvidenceBacked,
	})
	mustNoErr(t, err)
	step, err := s.RecordReleaseStep(model.ReleaseStep{
		TenantID:         tenant.ID,
		ReleaseAttemptID: attempt.ID,
		OperationID:      op.ID,
		Type:             model.ReleaseStepTypeImageImport,
		Status:           model.ReleaseStepStatusRunning,
		Summary:          "image import running",
	})
	mustNoErr(t, err)
	found, ok, err := s.FindReleaseAttemptForOperation(op.ID)
	testkit.Requiref(t, !(err != nil || !ok), "find release attempt found=%v err=%v", ok, err)
	testkit.Requiref(t, found.ID == attempt.ID, "expected attempt %s, got %+v", attempt.ID, found)
	timeline, err := s.ListReleaseTimeline(tenant.ID, false, attempt.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(timeline) != 1 || timeline[0].ID != step.ID), "expected release step in timeline, got %+v", timeline)
	counts, err := s.CountReleaseAttemptMetricGroups()
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(counts) != 1 || counts[0].TriggerType != model.ReleaseAttemptTriggerImageTrackingManualSync || counts[0].Status != model.ReleaseAttemptStatusImporting || counts[0].Count != 1), "unexpected release attempt metrics: %+v", counts)
}

func TestOperationEvidenceRetentionKeepsRecentBoundedHistory(t *testing.T) {
	t.Parallel()

	s, tenant, project, app, op := setupOperationEvidenceStore(t)
	now := time.Now().UTC()
	old, err := s.RecordOperationEvidence(model.OperationEvidence{
		TenantID:    tenant.ID,
		ProjectID:   project.ID,
		AppID:       app.ID,
		OperationID: op.ID,
		Type:        model.OperationEvidenceTypeRolloutProgress,
		Source:      model.OperationEvidenceSourceRolloutObserver,
		Severity:    model.OperationEvidenceSeverityInfo,
		Confidence:  model.OperationEvidenceConfidenceEvidenceBacked,
		CollectedAt: now.Add(-operationEvidenceRetentionWindow - time.Hour),
		Summary:     "old progress sample",
	})
	mustNoErr(t, err)

	for i := 0; i < operationEvidenceRetentionLimitPerOperation+5; i++ {
		if _, err := s.RecordOperationEvidence(model.OperationEvidence{
			TenantID:    tenant.ID,
			ProjectID:   project.ID,
			AppID:       app.ID,
			OperationID: op.ID,
			Type:        model.OperationEvidenceTypeRolloutProgress,
			Source:      model.OperationEvidenceSourceRolloutObserver,
			Severity:    model.OperationEvidenceSeverityInfo,
			Confidence:  model.OperationEvidenceConfidenceEvidenceBacked,
			CollectedAt: now.Add(time.Duration(i) * time.Millisecond),
			Summary:     "recent progress sample",
		}); err != nil {
			t.Fatalf("record evidence %d: %v", i, err)
		}
	}

	listed, err := s.ListOperationEvidence(model.OperationEvidenceFilter{
		TenantID:    tenant.ID,
		OperationID: op.ID,
		Limit:       maxOperationEvidenceLimit,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(listed) == operationEvidenceRetentionLimitPerOperation, "expected %d retained evidence records, got %d", operationEvidenceRetentionLimitPerOperation, len(listed))
	for _, item := range listed {
		testkit.Requiref(t, item.ID != old.ID, "expected old evidence %s to be pruned", old.ID)
	}
	if listed[0].CollectedAt.After(listed[len(listed)-1].CollectedAt) {
		t.Fatalf("expected oldest-first order after retention, got first=%s last=%s", listed[0].CollectedAt, listed[len(listed)-1].CollectedAt)
	}
}

func TestReleaseEvidenceResearchCountsEnvPatchTrackingSyncAndMigrationSignals(t *testing.T) {
	t.Parallel()

	s, tenant, project, app, op := setupOperationEvidenceStore(t)
	now := time.Now().UTC()
	envAttempt, err := s.CreateReleaseAttempt(model.ReleaseAttempt{
		TenantID:          tenant.ID,
		ProjectID:         project.ID,
		AppID:             app.ID,
		TriggerType:       model.ReleaseAttemptTriggerEnvPatch,
		TriggerActorType:  model.ReleaseAttemptActorUser,
		TriggerActorID:    "tester",
		SourceOperationID: op.ID,
		RootOperationID:   op.ID,
		Status:            model.ReleaseAttemptStatusDeploying,
		Confidence:        model.OperationEvidenceConfidenceEvidenceBacked,
		StartedAt:         now,
	})
	mustNoErr(t, err)
	_, err = s.CreateReleaseAttempt(model.ReleaseAttempt{
		TenantID:          tenant.ID,
		ProjectID:         project.ID,
		AppID:             app.ID,
		TriggerType:       model.ReleaseAttemptTriggerImageTrackingManualSync,
		TriggerActorType:  model.ReleaseAttemptActorUser,
		TriggerActorID:    "tester",
		SourceOperationID: op.ID,
		RootOperationID:   op.ID,
		Status:            model.ReleaseAttemptStatusImporting,
		Confidence:        model.OperationEvidenceConfidenceEvidenceBacked,
		StartedAt:         envAttempt.StartedAt.Add(5 * time.Minute),
	})
	mustNoErr(t, err)
	if _, err := s.RecordOperationEvidence(model.OperationEvidence{
		TenantID:    tenant.ID,
		ProjectID:   project.ID,
		AppID:       app.ID,
		OperationID: op.ID,
		Type:        model.OperationEvidenceTypeRolloutPreviousLogs,
		Source:      model.OperationEvidenceSourceAppLogs,
		Severity:    model.OperationEvidenceSeverityError,
		Confidence:  model.OperationEvidenceConfidenceConfirmed,
		Summary:     "captured migration failure logs",
		Message:     "startup failed: apply schema: ERROR: deadlock detected (SQLSTATE 40P01)",
		Payload: map[string]any{
			"log_tail": "startup failed: apply schema: ERROR: deadlock detected (SQLSTATE 40P01)",
		},
	}); err != nil {
		t.Fatalf("record migration evidence: %v", err)
	}

	releaseResearch, migrationCounts, err := s.CountReleaseEvidenceResearchGroups()
	mustNoErr(t, err)
	testkit.Requiref(t, !(releaseResearch.EnvPatchAttempts != 1 || releaseResearch.TrackingSyncAttempts != 1 || releaseResearch.EnvPatchThenTrackingSyncAttempts != 1), "unexpected release research summary: %+v", releaseResearch)
	testkit.Requiref(t, !(!migrationCountHasSignal(migrationCounts, "schema_or_migration_log", model.OperationEvidenceConfidenceConfirmed) ||
		!migrationCountHasSignal(migrationCounts, "sqlstate_log", model.OperationEvidenceConfidenceConfirmed) ||
		!migrationCountHasSignal(migrationCounts, "deadlock_log", model.OperationEvidenceConfidenceConfirmed)), "expected migration evidence signals, got %+v", migrationCounts)
}

func migrationCountHasSignal(items []MigrationEvidenceMetricCount, signal, confidence string) bool {
	for _, item := range items {
		if item.Signal == signal && item.Confidence == confidence && item.Count > 0 {
			return true
		}
	}
	return false
}

func timelineHasPayload(entries []model.OperationTimelineEntry) bool {
	for _, entry := range entries {
		if len(entry.Payload) > 0 {
			return true
		}
	}
	return false
}
