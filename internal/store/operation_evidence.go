package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"sort"
	"strings"
	"time"
)

type OperationEvidenceRecordMetricCount struct {
	Type       string
	Severity   string
	Confidence string
	Count      int64
}

type OperationEvidenceCaptureMetricCount struct {
	Result string
	Count  int64
}

type OperationEvidenceRolloutFailureMetricCount struct {
	Reason     string
	Confidence string
	Count      int64
}

type ReleaseAttemptMetricCount struct {
	TriggerType string
	Status      string
	Count       int64
}

type ReleaseEvidenceResearchSummary struct {
	EnvPatchAttempts                 int64 `json:"env_patch_attempts"`
	TrackingSyncAttempts             int64 `json:"tracking_sync_attempts"`
	EnvPatchThenTrackingSyncAttempts int64 `json:"env_patch_then_tracking_sync_attempts"`
	WindowSeconds                    int64 `json:"window_seconds"`
}

type MigrationEvidenceMetricCount struct {
	Signal     string `json:"signal"`
	Confidence string `json:"confidence"`
	Count      int64  `json:"count"`
}

const (
	defaultOperationEvidenceLimit = 200
	maxOperationEvidenceLimit     = 1000
	// Used only by the internal, migration-only ledger reader. A 90-day safety
	// ledger must not silently truncate at the diagnostic API's page limit.
	unboundedMigrationEvidenceLimit = -1
	defaultReleaseAttemptLimit      = 50
	maxReleaseAttemptLimit          = 500

	operationEvidenceRetentionLimitPerApp       = 2000
	operationEvidenceRetentionLimitPerOperation = 500
	operationEvidenceRetentionLimitPerTenant    = 5000
	operationEvidenceRetentionWindow            = 30 * 24 * time.Hour
	operationMigrationLedgerRetentionWindow     = 90 * 24 * time.Hour
	releaseEvidenceResearchFollowupWindow       = time.Hour
)

func (s *Store) CountOperationEvidenceMetricGroups() ([]OperationEvidenceRecordMetricCount, []OperationEvidenceCaptureMetricCount, []OperationEvidenceRolloutFailureMetricCount, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	recordRows, err := s.db.QueryContext(ctx, `
SELECT evidence_type, severity, confidence, COUNT(*)
FROM fugue_operation_evidence
GROUP BY evidence_type, severity, confidence
ORDER BY evidence_type, severity, confidence
`)
	if err != nil {
		return nil, nil, nil, mapDBErr(err)
	}
	defer recordRows.Close()
	records := []OperationEvidenceRecordMetricCount{}
	for recordRows.Next() {
		var item OperationEvidenceRecordMetricCount
		if err := recordRows.Scan(&item.Type, &item.Severity, &item.Confidence, &item.Count); err != nil {
			return nil, nil, nil, mapDBErr(err)
		}
		records = append(records, item)
	}
	if err := recordRows.Err(); err != nil {
		return nil, nil, nil, mapDBErr(err)
	}

	captureTypes := operationEvidenceCaptureMetricTypes()
	captureArgs := make([]any, 0, len(captureTypes)+1)
	captureArgs = append(captureArgs, model.OperationEvidenceTypeCollectorError)
	for _, value := range captureTypes {
		captureArgs = append(captureArgs, value)
	}
	captureRows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT CASE WHEN evidence_type = $1 THEN 'error' ELSE 'success' END AS result, COUNT(*)
FROM fugue_operation_evidence
WHERE evidence_type IN (%s)
GROUP BY result
ORDER BY result
`, sqlPlaceholderList(2, len(captureTypes))), captureArgs...)
	if err != nil {
		return nil, nil, nil, mapDBErr(err)
	}
	defer captureRows.Close()
	captures := []OperationEvidenceCaptureMetricCount{}
	for captureRows.Next() {
		var item OperationEvidenceCaptureMetricCount
		if err := captureRows.Scan(&item.Result, &item.Count); err != nil {
			return nil, nil, nil, mapDBErr(err)
		}
		captures = append(captures, item)
	}
	if err := captureRows.Err(); err != nil {
		return nil, nil, nil, mapDBErr(err)
	}

	rolloutTypes := operationEvidenceRolloutFailureMetricTypes()
	rolloutArgs := make([]any, 0, len(rolloutTypes))
	for _, value := range rolloutTypes {
		rolloutArgs = append(rolloutArgs, value)
	}
	rolloutRows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT evidence_type, confidence, COUNT(*)
FROM fugue_operation_evidence
WHERE evidence_type IN (%s)
GROUP BY evidence_type, confidence
ORDER BY evidence_type, confidence
`, sqlPlaceholderList(1, len(rolloutTypes))), rolloutArgs...)
	if err != nil {
		return nil, nil, nil, mapDBErr(err)
	}
	defer rolloutRows.Close()
	rolloutByKey := map[string]OperationEvidenceRolloutFailureMetricCount{}
	for rolloutRows.Next() {
		var evidenceType, confidence string
		var count int64
		if err := rolloutRows.Scan(&evidenceType, &confidence, &count); err != nil {
			return nil, nil, nil, mapDBErr(err)
		}
		reason := rolloutFailureMetricReason(evidenceType)
		if reason == "" {
			continue
		}
		key := reason + "\x00" + confidence
		item := rolloutByKey[key]
		item.Reason = reason
		item.Confidence = confidence
		item.Count += count
		rolloutByKey[key] = item
	}
	if err := rolloutRows.Err(); err != nil {
		return nil, nil, nil, mapDBErr(err)
	}
	return records, captures, operationEvidenceRolloutMetricCounts(rolloutByKey), nil
}

func (s *Store) CountReleaseAttemptMetricGroups() ([]ReleaseAttemptMetricCount, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]ReleaseAttemptMetricCount, error) {
		rows, err := s.db.QueryContext(ctx, `
SELECT trigger_type, status, COUNT(*)
FROM fugue_release_attempts
GROUP BY trigger_type, status
ORDER BY trigger_type, status
`)
		if err != nil {
			return nil, mapDBErr(err)
		}
		defer rows.Close()
		items := []ReleaseAttemptMetricCount{}
		for rows.Next() {
			var item ReleaseAttemptMetricCount
			if err := rows.Scan(&item.TriggerType, &item.Status, &item.Count); err != nil {
				return nil, mapDBErr(err)
			}
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			return nil, mapDBErr(err)
		}
		return items, nil
	})
}

func (s *Store) CountReleaseEvidenceResearchGroups() (ReleaseEvidenceResearchSummary, []MigrationEvidenceMetricCount, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	summary := ReleaseEvidenceResearchSummary{WindowSeconds: int64(releaseEvidenceResearchFollowupWindow.Seconds())}
	if err := s.db.QueryRowContext(ctx, `
SELECT
	COUNT(*) FILTER (WHERE trigger_type = $1),
	COUNT(*) FILTER (WHERE trigger_type IN ($2, $3)),
	COUNT(*) FILTER (
		WHERE trigger_type = $1
		  AND EXISTS (
			SELECT 1
			FROM fugue_release_attempts followup
			WHERE followup.app_id = fugue_release_attempts.app_id
			  AND followup.trigger_type IN ($2, $3)
			  AND followup.started_at >= fugue_release_attempts.started_at
			  AND followup.started_at <= fugue_release_attempts.started_at + ($4::interval)
		  )
	)
FROM fugue_release_attempts
`, model.ReleaseAttemptTriggerEnvPatch, model.ReleaseAttemptTriggerImageTrackingAuto, model.ReleaseAttemptTriggerImageTrackingManualSync, fmt.Sprintf("%d seconds", summary.WindowSeconds)).Scan(
		&summary.EnvPatchAttempts,
		&summary.TrackingSyncAttempts,
		&summary.EnvPatchThenTrackingSyncAttempts,
	); err != nil {
		return ReleaseEvidenceResearchSummary{}, nil, mapDBErr(err)
	}

	rows, err := s.db.QueryContext(ctx, `
WITH log_evidence AS (
	SELECT confidence, lower(summary || E'\n' || message || E'\n' || payload_json::text) AS haystack
	FROM fugue_operation_evidence
	WHERE evidence_type IN ($1, $2)
)
SELECT 'schema_or_migration_log' AS signal, confidence, COUNT(*)
FROM log_evidence
WHERE haystack LIKE '%migration%' OR haystack LIKE '%schema%'
GROUP BY confidence
UNION ALL
SELECT 'sqlstate_log' AS signal, confidence, COUNT(*)
FROM log_evidence
WHERE haystack LIKE '%sqlstate%'
GROUP BY confidence
UNION ALL
SELECT 'deadlock_log' AS signal, confidence, COUNT(*)
FROM log_evidence
WHERE haystack LIKE '%deadlock%'
GROUP BY confidence
ORDER BY signal, confidence
`, model.OperationEvidenceTypeRolloutPreviousLogs, model.OperationEvidenceTypeRolloutCurrentLogs)
	if err != nil {
		return ReleaseEvidenceResearchSummary{}, nil, mapDBErr(err)
	}
	defer rows.Close()
	migrationCounts := []MigrationEvidenceMetricCount{}
	for rows.Next() {
		var item MigrationEvidenceMetricCount
		if err := rows.Scan(&item.Signal, &item.Confidence, &item.Count); err != nil {
			return ReleaseEvidenceResearchSummary{}, nil, mapDBErr(err)
		}
		migrationCounts = append(migrationCounts, item)
	}
	if err := rows.Err(); err != nil {
		return ReleaseEvidenceResearchSummary{}, nil, mapDBErr(err)
	}
	return summary, migrationCounts, nil
}

func rolloutFailureMetricReason(evidenceType string) string {
	switch strings.TrimSpace(evidenceType) {
	case model.OperationEvidenceTypeImagePullFailure:
		return "image_pull"
	case model.OperationEvidenceTypeSchedulerFailure:
		return "scheduling"
	case model.OperationEvidenceTypeVolumeMountFailure:
		return "volume_mount"
	case model.OperationEvidenceTypeReadinessProbeFailure:
		return "readiness_probe"
	case model.OperationEvidenceTypeLivenessProbeFailure:
		return "liveness_probe"
	case model.OperationEvidenceTypeStartupProbeFailure:
		return "startup_probe"
	case model.OperationEvidenceTypeRolloutContainerTerminated:
		return "container_terminated"
	case model.OperationEvidenceTypeRolloutPodFailure:
		return "pod_failure"
	case model.OperationEvidenceTypeRolloutTimeout:
		return "timeout"
	case model.OperationEvidenceTypeAppReleaseGateFailure:
		return "app_release_gate"
	default:
		return ""
	}
}

func operationEvidenceRolloutMetricCounts(byKey map[string]OperationEvidenceRolloutFailureMetricCount) []OperationEvidenceRolloutFailureMetricCount {
	items := make([]OperationEvidenceRolloutFailureMetricCount, 0, len(byKey))
	for _, item := range byKey {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Reason != items[j].Reason {
			return items[i].Reason < items[j].Reason
		}
		return items[i].Confidence < items[j].Confidence
	})
	return items
}

func firstNonEmptyOperationEvidenceString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func (s *Store) RecordOperationEvidence(evidence model.OperationEvidence) (model.OperationEvidence, error) {
	switch strings.TrimSpace(evidence.Type) {
	case model.OperationEvidenceTypePostgresResizeApplying, model.OperationEvidenceTypePostgresResizeAccepted:
		return model.OperationEvidence{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.OperationEvidence, error) {
		return recordOperationEvidenceTx(ctx, tx, evidence)
	})
}

// RecordResizeCheckpoint makes the intent durable before the Pod mutation.
// A late worker cannot issue a checkpoint for a later execution or another app.
func (s *Store) RecordResizeCheckpoint(expected model.Operation, e model.OperationEvidence) error {
	if e.Source != model.OperationEvidenceSourceKubernetesAPI || e.SubjectUID == "" || expected.Type != model.OperationTypeDatabaseResize || expected.TenantID != e.TenantID || expected.ID != e.OperationID || expected.AppID != e.AppID {
		return ErrInvalidInput
	}
	switch e.Type {
	case model.OperationEvidenceTypePostgresResizeApplying, model.OperationEvidenceTypePostgresResizeAccepted, model.OperationEvidenceTypePostgresResizeVerified:
	default:
		return ErrInvalidInput
	}
	_, err := withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.OperationEvidence, error) {
		current, err := s.pgGetOperationTx(ctx, tx, expected.ID, true)
		if err != nil {
			return model.OperationEvidence{}, mapDBErr(err)
		}
		if err := validateOperationFinalization(current, model.App{}, &operationFinalizationGuard{Operation: expected}); err != nil {
			return model.OperationEvidence{}, err
		}
		e.StartedAt = current.StartedAt
		e.CollectedAt = time.Now().UTC()
		return recordOperationEvidenceTx(ctx, tx, e)
	})
	return err
}

// LatestResizeCheckpoint loads the last stage of this attempt in one read.
// An earlier accepted stage must never hide a newer in-flight intent.
func (s *Store) LatestResizeCheckpoint(op model.Operation) (model.OperationEvidence, error) {
	if op.Type != model.OperationTypeDatabaseResize || op.ID == "" || op.AppID == "" || op.TenantID == "" || op.StartedAt == nil {
		return model.OperationEvidence{}, ErrInvalidInput
	}
	items, err := s.ListOperationEvidence(model.OperationEvidenceFilter{TenantID: op.TenantID, AppID: op.AppID, OperationID: op.ID, Types: []string{model.OperationEvidenceTypePostgresResizeApplying, model.OperationEvidenceTypePostgresResizeAccepted}, Limit: 1})
	if err != nil || len(items) == 0 {
		return model.OperationEvidence{}, err
	}
	e := items[0]
	if e.Source != model.OperationEvidenceSourceKubernetesAPI || e.CollectedAt.Before(*op.StartedAt) ||
		(e.StartedAt != nil && !operationexecution.SameTimestamp(e.StartedAt, op.StartedAt)) {
		return model.OperationEvidence{}, ErrConflict
	}
	return items[0], nil
}

func recordOperationEvidenceTx(ctx context.Context, tx *sql.Tx, evidence model.OperationEvidence) (model.OperationEvidence, error) {
	evidence = normalizeOperationEvidence(evidence)
	if strings.TrimSpace(evidence.TenantID) == "" || strings.TrimSpace(evidence.OperationID) == "" || strings.TrimSpace(evidence.Type) == "" {
		return model.OperationEvidence{}, ErrInvalidInput
	}
	payloadJSON, err := marshalJSON(evidence.Payload)
	if err != nil {
		return model.OperationEvidence{}, err
	}
	out, err := scanOperationEvidence(tx.QueryRowContext(ctx, `
INSERT INTO fugue_operation_evidence (
	id, tenant_id, project_id, app_id, operation_id, release_attempt_id, evidence_type, source,
	severity, confidence, subject_kind, subject_name, subject_namespace, subject_uid,
	observed_at, collected_at, summary, message, reason, exit_code, started_at, finished_at,
	container_name, pod_name, deployment_name, replica_set_name, node_name, redaction_status,
	payload_json, payload_version, created_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19, $20, $21, $22,
	$23, $24, $25, $26, $27, $28,
	$29, $30, $31
)
RETURNING `+operationEvidenceSelectColumns,
		evidence.ID, evidence.TenantID, evidence.ProjectID, evidence.AppID, evidence.OperationID, evidence.ReleaseAttemptID, evidence.Type, evidence.Source,
		evidence.Severity, evidence.Confidence, evidence.SubjectKind, evidence.SubjectName, evidence.SubjectNamespace, evidence.SubjectUID,
		evidence.ObservedAt, evidence.CollectedAt, evidence.Summary, evidence.Message, evidence.Reason, evidence.ExitCode, evidence.StartedAt, evidence.FinishedAt,
		evidence.ContainerName, evidence.PodName, evidence.DeploymentName, evidence.ReplicaSetName, evidence.NodeName, evidence.RedactionStatus,
		payloadJSON, evidence.PayloadVersion, evidence.CreatedAt))
	if err != nil {
		return model.OperationEvidence{}, mapDBErr(err)
	}
	if err := pruneOperationEvidenceTx(ctx, tx, evidence); err != nil {
		return model.OperationEvidence{}, err
	}
	return out, nil
}

// ImportForDeploy requires an explicit, unambiguous edge in the same tenant
// and app. Missing or expired evidence cannot be reconstructed from timestamps.
func (s *Store) ImportForDeploy(ctx context.Context, deploy model.Operation) (string, error) {
	if deploy.Type != model.OperationTypeDeploy || deploy.ID == "" {
		return "", ErrInvalidInput
	}
	var id string
	err := s.db.QueryRowContext(ctx, `
SELECT min(parent.id)
FROM fugue_operation_evidence e
JOIN fugue_operations parent ON parent.id=e.operation_id AND parent.tenant_id=e.tenant_id AND parent.app_id=e.app_id
WHERE e.tenant_id=$1 AND e.app_id=$2 AND e.evidence_type='deploy_queued' AND e.source=$3
 AND e.payload_json->>'queued_deploy_operation_id'=$4 AND parent.type=$5
HAVING count(DISTINCT parent.id)=1`, deploy.TenantID, deploy.AppID, model.OperationEvidenceSourceImportController, deploy.ID, model.OperationTypeImport).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return id, err
}

func (s *Store) ListOperationEvidence(filter model.OperationEvidenceFilter) ([]model.OperationEvidence, error) {
	filter = normalizeOperationEvidenceFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.OperationEvidence, error) {

		clauses := []string{}
		args := []any{}
		if !filter.PlatformAdmin {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		} else if strings.TrimSpace(filter.TenantID) != "" {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		}
		if filter.OperationID != "" {
			args = append(args, filter.OperationID)
			clauses = append(clauses, fmt.Sprintf("operation_id = $%d", len(args)))
		}
		if filter.AppID != "" {
			args = append(args, filter.AppID)
			clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
		}
		if filter.ReleaseAttemptID != "" {
			args = append(args, filter.ReleaseAttemptID)
			clauses = append(clauses, fmt.Sprintf("release_attempt_id = $%d", len(args)))
		}
		if !filter.IncludeMigrationLedger {
			clauses = append(clauses, "evidence_type NOT IN ('migration_started', 'migration_completed', 'migration_failed')")
		}
		if types := normalizedOperationFilterValues(filter.Types); len(types) > 0 {
			clauses = append(clauses, fmt.Sprintf("lower(evidence_type) IN (%s)", sqlPlaceholderList(len(args)+1, len(types))))
			for _, value := range types {
				args = append(args, value)
			}
		}
		if severities := normalizedOperationFilterValues(filter.Severities); len(severities) > 0 {
			clauses = append(clauses, fmt.Sprintf("lower(severity) IN (%s)", sqlPlaceholderList(len(args)+1, len(severities))))
			for _, value := range severities {
				args = append(args, value)
			}
		}
		if filter.Since != nil {
			args = append(args, filter.Since.UTC())
			clauses = append(clauses, fmt.Sprintf("collected_at >= $%d", len(args)))
		}
		query := `SELECT ` + operationEvidenceSelectColumns + ` FROM fugue_operation_evidence`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY collected_at DESC, id DESC"
		if filter.Limit > 0 {
			args = append(args, filter.Limit)
			query += fmt.Sprintf(" LIMIT $%d", len(args))
		}

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, mapDBErr(err)
		}
		defer rows.Close()
		items, err := scanOperationEvidenceRows(rows)
		if err != nil {
			return nil, err
		}
		sortOperationEvidenceOldestFirst(items)
		return items, nil
	})
}

func (s *Store) ListOperationTimeline(tenantID string, platformAdmin bool, operationID string, includePayload bool) ([]model.OperationTimelineEntry, error) {
	operationID = strings.TrimSpace(operationID)
	if operationID == "" {
		return nil, ErrInvalidInput
	}
	op, err := s.GetOperation(operationID)
	if err != nil {
		return nil, err
	}
	if !platformAdmin && strings.TrimSpace(op.TenantID) != strings.TrimSpace(tenantID) {
		return nil, ErrNotFound
	}
	evidence, err := s.ListOperationEvidence(model.OperationEvidenceFilter{
		TenantID:               tenantID,
		PlatformAdmin:          platformAdmin,
		OperationID:            operationID,
		Limit:                  maxOperationEvidenceLimit,
		IncludeMigrationLedger: true,
	})
	if err != nil {
		return nil, err
	}
	return BuildOperationTimeline(op, evidence, includePayload), nil
}

func BuildOperationTimeline(op model.Operation, evidence []model.OperationEvidence, includePayload bool) []model.OperationTimelineEntry {
	entries := make([]model.OperationTimelineEntry, 0, len(evidence)+3)
	if !op.CreatedAt.IsZero() {
		entries = append(entries, model.OperationTimelineEntry{
			ID:          op.ID + ":created",
			OperationID: op.ID,
			Type:        model.OperationEvidenceTypeOperationCreated,
			Source:      model.OperationEvidenceSourceAPI,
			Severity:    model.OperationEvidenceSeverityInfo,
			Confidence:  model.OperationEvidenceConfidenceConfirmed,
			Summary:     "operation created",
			At:          op.CreatedAt,
		})
	}
	if op.StartedAt != nil && !op.StartedAt.IsZero() {
		entries = append(entries, model.OperationTimelineEntry{
			ID:          op.ID + ":started",
			OperationID: op.ID,
			Type:        model.OperationEvidenceTypeOperationStarted,
			Source:      model.OperationEvidenceSourceController,
			Severity:    model.OperationEvidenceSeverityInfo,
			Confidence:  model.OperationEvidenceConfidenceConfirmed,
			Summary:     "operation started",
			At:          op.StartedAt.UTC(),
		})
	}
	for _, item := range evidence {
		entry := model.OperationTimelineEntry{
			ID:               item.ID,
			OperationID:      item.OperationID,
			ReleaseAttemptID: item.ReleaseAttemptID,
			Type:             item.Type,
			Source:           item.Source,
			Severity:         item.Severity,
			Confidence:       item.Confidence,
			Summary:          item.Summary,
			Message:          item.Message,
			Reason:           item.Reason,
			EvidenceID:       item.ID,
			At:               item.CollectedAt,
		}
		if includePayload {
			entry.Payload = clonePayloadMap(item.Payload)
		}
		if entry.At.IsZero() {
			entry.At = item.ObservedAt
		}
		if entry.At.IsZero() {
			entry.At = item.CreatedAt
		}
		entries = append(entries, entry)
	}
	if op.CompletedAt != nil && !op.CompletedAt.IsZero() {
		entryType := model.OperationEvidenceTypeOperationCompleted
		severity := model.OperationEvidenceSeverityInfo
		if strings.EqualFold(strings.TrimSpace(op.Status), model.OperationStatusFailed) {
			entryType = model.OperationEvidenceTypeOperationFailed
			severity = model.OperationEvidenceSeverityError
		}
		entries = append(entries, model.OperationTimelineEntry{
			ID:          op.ID + ":finished",
			OperationID: op.ID,
			Type:        entryType,
			Source:      model.OperationEvidenceSourceController,
			Severity:    severity,
			Confidence:  model.OperationEvidenceConfidenceConfirmed,
			Summary:     firstNonEmptyOperationEvidenceString(op.ErrorMessage, op.ResultMessage, "operation finished"),
			At:          op.CompletedAt.UTC(),
		})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].At.Equal(entries[j].At) {
			return entries[i].ID < entries[j].ID
		}
		return entries[i].At.Before(entries[j].At)
	})
	return entries
}

func (s *Store) CreateReleaseAttempt(attempt model.ReleaseAttempt) (model.ReleaseAttempt, error) {
	attempt = normalizeReleaseAttempt(attempt)
	if strings.TrimSpace(attempt.TenantID) == "" || strings.TrimSpace(attempt.AppID) == "" || strings.TrimSpace(attempt.TriggerType) == "" {
		return model.ReleaseAttempt{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ReleaseAttempt, error) {

		desiredJSON, err := marshalJSON(attempt.DesiredSource)
		if err != nil {
			return model.ReleaseAttempt{}, err
		}
		out, err := scanReleaseAttempt(s.db.QueryRowContext(ctx, `
INSERT INTO fugue_release_attempts (
	id, tenant_id, project_id, app_id, trigger_type, trigger_actor_type, trigger_actor_id,
	source_operation_id, root_operation_id, image_ref, target_digest, previous_digest,
	desired_source_json, status, confidence, failure_operation_id, failure_evidence_id,
	summary, started_at, finished_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12,
	$13, $14, $15, $16, $17,
	$18, $19, $20, $21, $22
)
RETURNING `+releaseAttemptSelectColumns,
			attempt.ID, attempt.TenantID, attempt.ProjectID, attempt.AppID, attempt.TriggerType, attempt.TriggerActorType, attempt.TriggerActorID,
			attempt.SourceOperationID, attempt.RootOperationID, attempt.ImageRef, attempt.TargetDigest, attempt.PreviousDigest,
			desiredJSON, attempt.Status, attempt.Confidence, attempt.FailureOperationID, attempt.FailureEvidenceID,
			attempt.Summary, attempt.StartedAt, attempt.FinishedAt, attempt.CreatedAt, attempt.UpdatedAt))
		return out, mapDBErr(err)
	})
}

func (s *Store) UpdateReleaseAttempt(attempt model.ReleaseAttempt) (model.ReleaseAttempt, error) {
	attempt = normalizeReleaseAttempt(attempt)
	if strings.TrimSpace(attempt.ID) == "" {
		return model.ReleaseAttempt{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ReleaseAttempt, error) {

		desiredJSON, err := marshalJSON(attempt.DesiredSource)
		if err != nil {
			return model.ReleaseAttempt{}, err
		}
		out, err := scanReleaseAttempt(s.db.QueryRowContext(ctx, `
UPDATE fugue_release_attempts
SET tenant_id = $2,
	project_id = $3,
	app_id = $4,
	trigger_type = $5,
	trigger_actor_type = $6,
	trigger_actor_id = $7,
	source_operation_id = $8,
	root_operation_id = $9,
	image_ref = $10,
	target_digest = $11,
	previous_digest = $12,
	desired_source_json = $13,
	status = $14,
	confidence = $15,
	failure_operation_id = $16,
	failure_evidence_id = $17,
	summary = $18,
	started_at = $19,
	finished_at = $20,
	updated_at = $21
WHERE id = $1
RETURNING `+releaseAttemptSelectColumns,
			attempt.ID, attempt.TenantID, attempt.ProjectID, attempt.AppID, attempt.TriggerType, attempt.TriggerActorType, attempt.TriggerActorID,
			attempt.SourceOperationID, attempt.RootOperationID, attempt.ImageRef, attempt.TargetDigest, attempt.PreviousDigest,
			desiredJSON, attempt.Status, attempt.Confidence, attempt.FailureOperationID, attempt.FailureEvidenceID,
			attempt.Summary, attempt.StartedAt, attempt.FinishedAt, attempt.UpdatedAt))
		return out, mapDBErr(err)
	})
}

func (s *Store) GetReleaseAttempt(id string) (model.ReleaseAttempt, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.ReleaseAttempt{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ReleaseAttempt, error) {

		out, err := scanReleaseAttempt(s.db.QueryRowContext(ctx, `SELECT `+releaseAttemptSelectColumns+` FROM fugue_release_attempts WHERE id = $1`, id))
		return out, mapDBErr(err)
	})
}

func (s *Store) ListReleaseAttempts(filter model.ReleaseAttemptFilter) ([]model.ReleaseAttempt, error) {
	filter = normalizeReleaseAttemptFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ReleaseAttempt, error) {

		clauses := []string{}
		args := []any{}
		if !filter.PlatformAdmin {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		} else if strings.TrimSpace(filter.TenantID) != "" {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		}
		if filter.AppID != "" {
			args = append(args, filter.AppID)
			clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
		}
		if filter.Status != "" {
			args = append(args, filter.Status)
			clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
		}
		query := `SELECT ` + releaseAttemptSelectColumns + ` FROM fugue_release_attempts`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY started_at DESC, id DESC"
		args = append(args, filter.Limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, mapDBErr(err)
		}
		defer rows.Close()
		return scanReleaseAttemptRows(rows)
	})
}

func (s *Store) FindReleaseAttemptForOperation(operationID string) (model.ReleaseAttempt, bool, error) {
	operationID = strings.TrimSpace(operationID)
	if operationID == "" {
		return model.ReleaseAttempt{}, false, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	item, err := scanReleaseAttempt(s.db.QueryRowContext(ctx, `
SELECT `+releaseAttemptSelectColumns+`
FROM fugue_release_attempts ra
WHERE ra.source_operation_id = $1
   OR ra.root_operation_id = $1
   OR ra.failure_operation_id = $1
   OR EXISTS (
       SELECT 1
       FROM fugue_release_steps rs
       WHERE rs.release_attempt_id = ra.id
         AND rs.operation_id = $1
   )
ORDER BY ra.started_at DESC, ra.id DESC
LIMIT 1
`, operationID))
	if err != nil {
		if err == sql.ErrNoRows {
			return model.ReleaseAttempt{}, false, nil
		}
		return model.ReleaseAttempt{}, false, mapDBErr(err)
	}
	return item, true, nil
}

func (s *Store) RecordReleaseStep(step model.ReleaseStep) (model.ReleaseStep, error) {
	step = normalizeReleaseStep(step)
	if strings.TrimSpace(step.TenantID) == "" || strings.TrimSpace(step.ReleaseAttemptID) == "" || strings.TrimSpace(step.Type) == "" {
		return model.ReleaseStep{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ReleaseStep, error) {

		payloadJSON, err := marshalJSON(step.Payload)
		if err != nil {
			return model.ReleaseStep{}, err
		}
		out, err := scanReleaseStep(s.db.QueryRowContext(ctx, `
INSERT INTO fugue_release_steps (
	id, tenant_id, release_attempt_id, operation_id, step_type, status, started_at,
	finished_at, summary, evidence_id, payload_json, created_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12
)
RETURNING `+releaseStepSelectColumns,
			step.ID, step.TenantID, step.ReleaseAttemptID, step.OperationID, step.Type, step.Status, step.StartedAt,
			step.FinishedAt, step.Summary, step.EvidenceID, payloadJSON, step.CreatedAt))
		return out, mapDBErr(err)
	})
}

func (s *Store) ListReleaseSteps(tenantID string, platformAdmin bool, releaseAttemptID string) ([]model.ReleaseStep, error) {
	releaseAttemptID = strings.TrimSpace(releaseAttemptID)
	if releaseAttemptID == "" {
		return nil, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ReleaseStep, error) {

		args := []any{strings.TrimSpace(releaseAttemptID)}
		query := `SELECT rs.` + strings.ReplaceAll(releaseStepSelectColumns, ", ", ", rs.") + `
FROM fugue_release_steps rs
JOIN fugue_release_attempts ra ON ra.id = rs.release_attempt_id
WHERE rs.release_attempt_id = $1`
		if !platformAdmin {
			args = append(args, strings.TrimSpace(tenantID))
			query += fmt.Sprintf(" AND ra.tenant_id = $%d", len(args))
		}
		query += " ORDER BY rs.started_at ASC, rs.id ASC"
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, mapDBErr(err)
		}
		defer rows.Close()
		return scanReleaseStepRows(rows)
	})
}

func (s *Store) ListReleaseTimeline(tenantID string, platformAdmin bool, releaseAttemptID string) ([]model.ReleaseTimelineEntry, error) {
	steps, err := s.ListReleaseSteps(tenantID, platformAdmin, releaseAttemptID)
	if err != nil {
		return nil, err
	}
	entries := make([]model.ReleaseTimelineEntry, 0, len(steps))
	for _, step := range steps {
		at := step.StartedAt
		if at.IsZero() && step.FinishedAt != nil {
			at = step.FinishedAt.UTC()
		}
		entries = append(entries, model.ReleaseTimelineEntry{
			ID:               step.ID,
			ReleaseAttemptID: step.ReleaseAttemptID,
			OperationID:      step.OperationID,
			Type:             step.Type,
			Status:           step.Status,
			Summary:          step.Summary,
			EvidenceID:       step.EvidenceID,
			At:               at,
			Payload:          clonePayloadMap(step.Payload),
		})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].At.Equal(entries[j].At) {
			return entries[i].ID < entries[j].ID
		}
		return entries[i].At.Before(entries[j].At)
	})
	return entries, nil
}

const maxOperationEvidencePayloadBytes = 128 * 1024

func enforceOperationEvidencePayloadSize(payload map[string]any) map[string]any {
	if len(payload) == 0 {
		return payload
	}
	data, err := json.Marshal(payload)
	if err != nil || len(data) <= maxOperationEvidencePayloadBytes {
		return payload
	}
	originalBytes := len(data)
	trimmed := clonePayloadMap(payload)
	for key, value := range trimmed {
		text, ok := value.(string)
		if !ok || len(text) <= 4096 {
			continue
		}
		trimmed[key] = text[len(text)-4096:]
	}
	trimmed["payload_truncated"] = true
	trimmed["original_payload_bytes"] = originalBytes
	data, err = json.Marshal(trimmed)
	if err == nil && len(data) <= maxOperationEvidencePayloadBytes {
		return trimmed
	}
	return map[string]any{
		"schema_version":         1,
		"payload_truncated":      true,
		"original_payload_bytes": originalBytes,
		"truncation_reason":      "operation evidence payload exceeded storage limit",
	}
}

func normalizeOperationEvidence(in model.OperationEvidence) model.OperationEvidence {
	now := time.Now().UTC()
	in.ID = strings.TrimSpace(in.ID)
	if in.ID == "" {
		in.ID = model.NewID("evid")
	}
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	in.AppID = strings.TrimSpace(in.AppID)
	in.OperationID = strings.TrimSpace(in.OperationID)
	in.ReleaseAttemptID = strings.TrimSpace(in.ReleaseAttemptID)
	in.Type = strings.TrimSpace(in.Type)
	in.Source = firstNonEmptyOperationEvidenceString(in.Source, model.OperationEvidenceSourceController)
	in.Severity = normalizeEvidenceSeverity(in.Severity)
	in.Confidence = normalizeEvidenceConfidence(in.Confidence)
	in.SubjectKind = strings.TrimSpace(in.SubjectKind)
	in.SubjectName = strings.TrimSpace(in.SubjectName)
	in.SubjectNamespace = strings.TrimSpace(in.SubjectNamespace)
	in.SubjectUID = strings.TrimSpace(in.SubjectUID)
	if in.ObservedAt.IsZero() {
		in.ObservedAt = now
	} else {
		in.ObservedAt = in.ObservedAt.UTC()
	}
	if in.CollectedAt.IsZero() {
		in.CollectedAt = now
	} else {
		in.CollectedAt = in.CollectedAt.UTC()
	}
	in.Summary = strings.TrimSpace(in.Summary)
	in.Message = strings.TrimSpace(in.Message)
	in.Reason = strings.TrimSpace(in.Reason)
	in.ContainerName = strings.TrimSpace(in.ContainerName)
	in.PodName = strings.TrimSpace(in.PodName)
	in.DeploymentName = strings.TrimSpace(in.DeploymentName)
	in.ReplicaSetName = strings.TrimSpace(in.ReplicaSetName)
	in.NodeName = strings.TrimSpace(in.NodeName)
	in.RedactionStatus = normalizeEvidenceRedactionStatus(in.RedactionStatus)
	if in.Payload == nil {
		in.Payload = map[string]any{}
	}
	in.Payload = enforceOperationEvidencePayloadSize(in.Payload)
	if in.PayloadVersion <= 0 {
		in.PayloadVersion = 1
	}
	if in.CreatedAt.IsZero() {
		in.CreatedAt = now
	} else {
		in.CreatedAt = in.CreatedAt.UTC()
	}
	return in
}

func normalizeOperationEvidenceFilter(in model.OperationEvidenceFilter) model.OperationEvidenceFilter {
	unboundedMigrationOnly := in.Limit == unboundedMigrationEvidenceLimit && in.IncludeMigrationLedger && len(in.Types) > 0
	for _, value := range in.Types {
		if !isLongLivedMigrationEvidenceType(value) {
			unboundedMigrationOnly = false
			break
		}
	}
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.OperationID = strings.TrimSpace(in.OperationID)
	in.AppID = strings.TrimSpace(in.AppID)
	in.ReleaseAttemptID = strings.TrimSpace(in.ReleaseAttemptID)
	if in.Limit <= 0 && !unboundedMigrationOnly {
		in.Limit = defaultOperationEvidenceLimit
	}
	if in.Limit > maxOperationEvidenceLimit && !unboundedMigrationOnly {
		in.Limit = maxOperationEvidenceLimit
	}
	for _, value := range in.Types {
		if isLongLivedMigrationEvidenceType(value) {
			in.IncludeMigrationLedger = true
			break
		}
	}
	return in
}

func normalizeEvidenceSeverity(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case model.OperationEvidenceSeverityError:
		return model.OperationEvidenceSeverityError
	case model.OperationEvidenceSeverityWarning:
		return model.OperationEvidenceSeverityWarning
	case model.OperationEvidenceSeverityInfo, "":
		return model.OperationEvidenceSeverityInfo
	default:
		return model.OperationEvidenceSeverityInfo
	}
}

func normalizeEvidenceConfidence(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case model.OperationEvidenceConfidenceConfirmed:
		return model.OperationEvidenceConfidenceConfirmed
	case model.OperationEvidenceConfidenceEvidenceBacked:
		return model.OperationEvidenceConfidenceEvidenceBacked
	case model.OperationEvidenceConfidenceProbable:
		return model.OperationEvidenceConfidenceProbable
	case model.OperationEvidenceConfidenceInsufficientEvidence:
		return model.OperationEvidenceConfidenceInsufficientEvidence
	default:
		return model.OperationEvidenceConfidenceInsufficientEvidence
	}
}

func normalizeEvidenceRedactionStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case model.OperationEvidenceRedactionRedacted:
		return model.OperationEvidenceRedactionRedacted
	case model.OperationEvidenceRedactionNone:
		return model.OperationEvidenceRedactionNone
	default:
		return model.OperationEvidenceRedactionNone
	}
}

func sortOperationEvidenceOldestFirst(items []model.OperationEvidence) {
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].CollectedAt.Equal(items[j].CollectedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].CollectedAt.Before(items[j].CollectedAt)
	})
}

func isLongLivedMigrationEvidenceType(evidenceType string) bool {
	if isPostgresMutationSafetyEvidence(evidenceType) {
		return true
	}
	switch strings.TrimSpace(evidenceType) {
	case model.OperationEvidenceTypeMigrationStarted,
		model.OperationEvidenceTypeMigrationCompleted,
		model.OperationEvidenceTypeMigrationFailed:
		return true
	default:
		return false
	}
}

// Physical-mutation intent must outlive diagnostic history and time limits;
// recovery may still own an unresolved, accepted Kubernetes mutation.
func isPostgresMutationSafetyEvidence(kind string) bool {
	switch kind {
	case "postgres_image_migration_baseline", "postgres_image_migration_intent", "postgres_image_migration_verified", "postgres_image_migration_drain_abort", "postgres_source_retirement_intent", "postgres_source_retirement_verified":
		return true
	default:
		return false
	}
}

func normalizeReleaseAttempt(in model.ReleaseAttempt) model.ReleaseAttempt {
	now := time.Now().UTC()
	in.ID = strings.TrimSpace(in.ID)
	if in.ID == "" {
		in.ID = model.NewID("rel")
	}
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	in.AppID = strings.TrimSpace(in.AppID)
	in.TriggerType = strings.TrimSpace(in.TriggerType)
	in.TriggerActorType = firstNonEmptyOperationEvidenceString(in.TriggerActorType, model.ReleaseAttemptActorSystem)
	in.TriggerActorID = strings.TrimSpace(in.TriggerActorID)
	in.SourceOperationID = strings.TrimSpace(in.SourceOperationID)
	in.RootOperationID = strings.TrimSpace(in.RootOperationID)
	in.ImageRef = strings.TrimSpace(in.ImageRef)
	in.TargetDigest = strings.TrimSpace(in.TargetDigest)
	in.PreviousDigest = strings.TrimSpace(in.PreviousDigest)
	in.Status = normalizeReleaseAttemptStatus(in.Status)
	in.Confidence = normalizeEvidenceConfidence(in.Confidence)
	in.FailureOperationID = strings.TrimSpace(in.FailureOperationID)
	in.FailureEvidenceID = strings.TrimSpace(in.FailureEvidenceID)
	in.Summary = strings.TrimSpace(in.Summary)
	if in.StartedAt.IsZero() {
		in.StartedAt = now
	} else {
		in.StartedAt = in.StartedAt.UTC()
	}
	if in.CreatedAt.IsZero() {
		in.CreatedAt = now
	} else {
		in.CreatedAt = in.CreatedAt.UTC()
	}
	if in.UpdatedAt.IsZero() {
		in.UpdatedAt = now
	} else {
		in.UpdatedAt = in.UpdatedAt.UTC()
	}
	if in.DesiredSource == nil {
		in.DesiredSource = map[string]any{}
	}
	return in
}

func normalizeReleaseAttemptStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case model.ReleaseAttemptStatusImporting:
		return model.ReleaseAttemptStatusImporting
	case model.ReleaseAttemptStatusDeploying:
		return model.ReleaseAttemptStatusDeploying
	case model.ReleaseAttemptStatusRollingOut:
		return model.ReleaseAttemptStatusRollingOut
	case model.ReleaseAttemptStatusHealthChecking:
		return model.ReleaseAttemptStatusHealthChecking
	case model.ReleaseAttemptStatusCompleted:
		return model.ReleaseAttemptStatusCompleted
	case model.ReleaseAttemptStatusFailed:
		return model.ReleaseAttemptStatusFailed
	case model.ReleaseAttemptStatusCancelled:
		return model.ReleaseAttemptStatusCancelled
	case model.ReleaseAttemptStatusSuperseded:
		return model.ReleaseAttemptStatusSuperseded
	default:
		return model.ReleaseAttemptStatusPending
	}
}

func normalizeReleaseAttemptFilter(in model.ReleaseAttemptFilter) model.ReleaseAttemptFilter {
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.AppID = strings.TrimSpace(in.AppID)
	in.Status = strings.TrimSpace(in.Status)
	if in.Limit <= 0 {
		in.Limit = defaultReleaseAttemptLimit
	}
	if in.Limit > maxReleaseAttemptLimit {
		in.Limit = maxReleaseAttemptLimit
	}
	return in
}

func normalizeReleaseStep(in model.ReleaseStep) model.ReleaseStep {
	now := time.Now().UTC()
	in.ID = strings.TrimSpace(in.ID)
	if in.ID == "" {
		in.ID = model.NewID("relstep")
	}
	in.TenantID = strings.TrimSpace(in.TenantID)
	in.ReleaseAttemptID = strings.TrimSpace(in.ReleaseAttemptID)
	in.OperationID = strings.TrimSpace(in.OperationID)
	in.Type = strings.TrimSpace(in.Type)
	in.Status = normalizeReleaseStepStatus(in.Status)
	in.Summary = strings.TrimSpace(in.Summary)
	in.EvidenceID = strings.TrimSpace(in.EvidenceID)
	if in.Payload == nil {
		in.Payload = map[string]any{}
	}
	if in.StartedAt.IsZero() {
		in.StartedAt = now
	} else {
		in.StartedAt = in.StartedAt.UTC()
	}
	if in.CreatedAt.IsZero() {
		in.CreatedAt = now
	} else {
		in.CreatedAt = in.CreatedAt.UTC()
	}
	return in
}

func normalizeReleaseStepStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case model.ReleaseStepStatusRunning:
		return model.ReleaseStepStatusRunning
	case model.ReleaseStepStatusCompleted:
		return model.ReleaseStepStatusCompleted
	case model.ReleaseStepStatusFailed:
		return model.ReleaseStepStatusFailed
	case model.ReleaseStepStatusSkipped:
		return model.ReleaseStepStatusSkipped
	default:
		return model.ReleaseStepStatusPending
	}
}

func clonePayloadMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

const operationEvidenceSelectColumns = `id, tenant_id, project_id, app_id, operation_id, release_attempt_id, evidence_type, source, severity, confidence, subject_kind, subject_name, subject_namespace, subject_uid, observed_at, collected_at, summary, message, reason, exit_code, started_at, finished_at, container_name, pod_name, deployment_name, replica_set_name, node_name, redaction_status, payload_json, payload_version, created_at`
const releaseAttemptSelectColumns = `id, tenant_id, project_id, app_id, trigger_type, trigger_actor_type, trigger_actor_id, source_operation_id, root_operation_id, image_ref, target_digest, previous_digest, desired_source_json, status, confidence, failure_operation_id, failure_evidence_id, summary, started_at, finished_at, created_at, updated_at`
const releaseStepSelectColumns = `id, tenant_id, release_attempt_id, operation_id, step_type, status, started_at, finished_at, summary, evidence_id, payload_json, created_at`

func scanOperationEvidenceRows(rows *sql.Rows) ([]model.OperationEvidence, error) {
	out := []model.OperationEvidence{}
	for rows.Next() {
		item, err := scanOperationEvidence(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return out, nil
}

func scanOperationEvidence(scanner sqlScanner) (model.OperationEvidence, error) {
	var item model.OperationEvidence
	var payloadJSON []byte
	var exitCode sql.NullInt64
	var startedAt sql.NullTime
	var finishedAt sql.NullTime
	if err := scanner.Scan(
		&item.ID,
		&item.TenantID,
		&item.ProjectID,
		&item.AppID,
		&item.OperationID,
		&item.ReleaseAttemptID,
		&item.Type,
		&item.Source,
		&item.Severity,
		&item.Confidence,
		&item.SubjectKind,
		&item.SubjectName,
		&item.SubjectNamespace,
		&item.SubjectUID,
		&item.ObservedAt,
		&item.CollectedAt,
		&item.Summary,
		&item.Message,
		&item.Reason,
		&exitCode,
		&startedAt,
		&finishedAt,
		&item.ContainerName,
		&item.PodName,
		&item.DeploymentName,
		&item.ReplicaSetName,
		&item.NodeName,
		&item.RedactionStatus,
		&payloadJSON,
		&item.PayloadVersion,
		&item.CreatedAt,
	); err != nil {
		return model.OperationEvidence{}, err
	}
	if exitCode.Valid {
		value := int(exitCode.Int64)
		item.ExitCode = &value
	}
	if startedAt.Valid {
		t := startedAt.Time.UTC()
		item.StartedAt = &t
	}
	if finishedAt.Valid {
		t := finishedAt.Time.UTC()
		item.FinishedAt = &t
	}
	if len(payloadJSON) > 0 {
		if err := json.Unmarshal(payloadJSON, &item.Payload); err != nil {
			return model.OperationEvidence{}, err
		}
	}
	if item.Payload == nil {
		item.Payload = map[string]any{}
	}
	return item, nil
}

func pruneOperationEvidenceTx(ctx context.Context, tx *sql.Tx, inserted model.OperationEvidence) error {
	cutoffBase := inserted.CollectedAt
	if cutoffBase.IsZero() {
		cutoffBase = time.Now().UTC()
	}
	cutoff := cutoffBase.UTC().Add(-operationEvidenceRetentionWindow)
	migrationCutoff := cutoffBase.UTC().Add(-operationMigrationLedgerRetentionWindow)
	if operationID := strings.TrimSpace(inserted.OperationID); operationID != "" {
		if err := pruneOperationEvidenceScopeTx(ctx, tx, "operation_id", operationID, cutoff, migrationCutoff, operationEvidenceRetentionLimitPerOperation); err != nil {
			return err
		}
	}
	if appID := strings.TrimSpace(inserted.AppID); appID != "" {
		return pruneOperationEvidenceScopeTx(ctx, tx, "app_id", appID, cutoff, migrationCutoff, operationEvidenceRetentionLimitPerApp)
	}
	if tenantID := strings.TrimSpace(inserted.TenantID); tenantID != "" {
		return pruneOperationEvidenceTenantWithoutAppTx(ctx, tx, tenantID, cutoff, migrationCutoff)
	}
	return nil
}

func pruneOperationEvidenceScopeTx(ctx context.Context, tx *sql.Tx, column, value string, cutoff, migrationCutoff time.Time, limit int) error {
	if strings.TrimSpace(value) == "" || limit <= 0 {
		return nil
	}
	if column != "operation_id" && column != "app_id" {
		return ErrInvalidInput
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
DELETE FROM fugue_operation_evidence
WHERE %s = $1
  AND evidence_type IN ($3, $4, $5)
  AND collected_at < $2
`, column), value, migrationCutoff, model.OperationEvidenceTypeMigrationStarted, model.OperationEvidenceTypeMigrationCompleted, model.OperationEvidenceTypeMigrationFailed); err != nil {
		return mapDBErr(err)
	}
	_, err := tx.ExecContext(ctx, fmt.Sprintf(`
DELETE FROM fugue_operation_evidence
WHERE %s = $1
  AND evidence_type NOT IN ($4, $5, $6, 'postgres_image_migration_baseline', 'postgres_image_migration_intent', 'postgres_image_migration_verified', 'postgres_image_migration_drain_abort', 'postgres_source_retirement_intent', 'postgres_source_retirement_verified')
  AND NOT (evidence_type IN ('postgres_resize_applying','postgres_resize_accepted') AND EXISTS (
 SELECT 1 FROM fugue_operations o WHERE o.id=fugue_operation_evidence.operation_id AND o.status='running'))
  AND (
	collected_at < $2
	OR id NOT IN (
		SELECT id
		FROM fugue_operation_evidence
		WHERE %s = $1
		  AND evidence_type NOT IN ($4, $5, $6, 'postgres_image_migration_baseline', 'postgres_image_migration_intent', 'postgres_image_migration_verified', 'postgres_image_migration_drain_abort', 'postgres_source_retirement_intent', 'postgres_source_retirement_verified')
		ORDER BY collected_at DESC, id DESC
		LIMIT $3
	)
  )
`, column, column), value, cutoff, limit, model.OperationEvidenceTypeMigrationStarted, model.OperationEvidenceTypeMigrationCompleted, model.OperationEvidenceTypeMigrationFailed)
	return mapDBErr(err)
}

func pruneOperationEvidenceTenantWithoutAppTx(ctx context.Context, tx *sql.Tx, tenantID string, cutoff, migrationCutoff time.Time) error {
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_operation_evidence
WHERE tenant_id = $1
  AND app_id = ''
  AND evidence_type IN ($3, $4, $5)
  AND collected_at < $2
`, tenantID, migrationCutoff, model.OperationEvidenceTypeMigrationStarted, model.OperationEvidenceTypeMigrationCompleted, model.OperationEvidenceTypeMigrationFailed); err != nil {
		return mapDBErr(err)
	}
	_, err := tx.ExecContext(ctx, `
DELETE FROM fugue_operation_evidence
WHERE tenant_id = $1
  AND app_id = ''
  AND evidence_type NOT IN ($4, $5, $6, 'postgres_image_migration_baseline', 'postgres_image_migration_intent', 'postgres_image_migration_verified', 'postgres_image_migration_drain_abort', 'postgres_source_retirement_intent', 'postgres_source_retirement_verified')
  AND (
	collected_at < $2
	OR id NOT IN (
		SELECT id
		FROM fugue_operation_evidence
		WHERE tenant_id = $1
		  AND app_id = ''
		  AND evidence_type NOT IN ($4, $5, $6, 'postgres_image_migration_baseline', 'postgres_image_migration_intent', 'postgres_image_migration_verified', 'postgres_image_migration_drain_abort', 'postgres_source_retirement_intent', 'postgres_source_retirement_verified')
		ORDER BY collected_at DESC, id DESC
		LIMIT $3
	)
  )
`, tenantID, cutoff, operationEvidenceRetentionLimitPerTenant, model.OperationEvidenceTypeMigrationStarted, model.OperationEvidenceTypeMigrationCompleted, model.OperationEvidenceTypeMigrationFailed)
	return mapDBErr(err)
}

func scanReleaseAttemptRows(rows *sql.Rows) ([]model.ReleaseAttempt, error) {
	out := []model.ReleaseAttempt{}
	for rows.Next() {
		item, err := scanReleaseAttempt(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return out, nil
}

func scanReleaseAttempt(scanner sqlScanner) (model.ReleaseAttempt, error) {
	var item model.ReleaseAttempt
	var desiredJSON []byte
	var finishedAt sql.NullTime
	if err := scanner.Scan(
		&item.ID,
		&item.TenantID,
		&item.ProjectID,
		&item.AppID,
		&item.TriggerType,
		&item.TriggerActorType,
		&item.TriggerActorID,
		&item.SourceOperationID,
		&item.RootOperationID,
		&item.ImageRef,
		&item.TargetDigest,
		&item.PreviousDigest,
		&desiredJSON,
		&item.Status,
		&item.Confidence,
		&item.FailureOperationID,
		&item.FailureEvidenceID,
		&item.Summary,
		&item.StartedAt,
		&finishedAt,
		&item.CreatedAt,
		&item.UpdatedAt,
	); err != nil {
		return model.ReleaseAttempt{}, err
	}
	if len(desiredJSON) > 0 {
		if err := json.Unmarshal(desiredJSON, &item.DesiredSource); err != nil {
			return model.ReleaseAttempt{}, err
		}
	}
	if item.DesiredSource == nil {
		item.DesiredSource = map[string]any{}
	}
	if finishedAt.Valid {
		t := finishedAt.Time.UTC()
		item.FinishedAt = &t
	}
	return item, nil
}

// AppTrafficDeliveryVerifiedAt is historical, versioned evidence, not a live
// serving assertion. The lookup is anchored by the immutable workload binding's
// operation; timestamps from another app, release or policy cannot be reused.
func (s *Store) AppTrafficDeliveryVerifiedAt(ctx context.Context, release model.AppRelease, policy model.AppTrafficPolicy) (*time.Time, error) {
	if release.RevisionWorkload == nil || release.PromotedAt == nil || release.ID != policy.StableReleaseID ||
		release.AppID != policy.AppID || release.TenantID != policy.TenantID || policy.UpdatedAt.IsZero() ||
		policy.Mode != model.AppTrafficModeSingle || policy.StableWeight != 100 || policy.CandidateReleaseID != "" || policy.CandidateWeight != 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var observed sql.NullTime
	err := s.db.QueryRowContext(ctx, `SELECT MIN(rs.started_at)
FROM fugue_release_steps rs
JOIN fugue_release_attempts ra ON ra.id = rs.release_attempt_id
WHERE rs.operation_id = $1 AND rs.operation_id <> '' AND ra.tenant_id = $2
  AND rs.tenant_id = $2 AND ra.app_id = $3
  AND rs.step_type = $4 AND rs.status = $5 AND rs.started_at >= GREATEST($6::timestamptz, $7::timestamptz)
  AND rs.payload_json->>'app_release_id' = $8
  AND rs.payload_json->>'phase' IN ('edge_bundle_wait', 'stable_release_edge_bundle_wait')
  AND rs.payload_json->>'verified_traffic_policy_updated_at' = $9`, release.RevisionWorkload.OperationID,
		release.TenantID, release.AppID, model.ReleaseStepTypeHealthCheck, model.ReleaseStepStatusCompleted,
		*release.PromotedAt, policy.UpdatedAt, release.ID, policy.UpdatedAt.UTC().Format(time.RFC3339Nano)).Scan(&observed)
	if err != nil {
		return nil, mapDBErr(err)
	}
	if !observed.Valid {
		return nil, nil
	}
	at := observed.Time.UTC()
	return &at, nil
}

func scanReleaseStepRows(rows *sql.Rows) ([]model.ReleaseStep, error) {
	out := []model.ReleaseStep{}
	for rows.Next() {
		item, err := scanReleaseStep(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return out, nil
}

func scanReleaseStep(scanner sqlScanner) (model.ReleaseStep, error) {
	var item model.ReleaseStep
	var payloadJSON []byte
	var finishedAt sql.NullTime
	if err := scanner.Scan(
		&item.ID,
		&item.TenantID,
		&item.ReleaseAttemptID,
		&item.OperationID,
		&item.Type,
		&item.Status,
		&item.StartedAt,
		&finishedAt,
		&item.Summary,
		&item.EvidenceID,
		&payloadJSON,
		&item.CreatedAt,
	); err != nil {
		return model.ReleaseStep{}, err
	}
	if finishedAt.Valid {
		t := finishedAt.Time.UTC()
		item.FinishedAt = &t
	}
	if len(payloadJSON) > 0 {
		if err := json.Unmarshal(payloadJSON, &item.Payload); err != nil {
			return model.ReleaseStep{}, err
		}
	}
	if item.Payload == nil {
		item.Payload = map[string]any{}
	}
	return item, nil
}

func operationEvidenceCaptureMetricTypes() []string {
	return []string{
		model.OperationEvidenceTypeCollectorError,
		model.OperationEvidenceTypeRolloutPodFailure,
		model.OperationEvidenceTypeRolloutContainerTerminated,
		model.OperationEvidenceTypeRolloutPreviousLogs,
		model.OperationEvidenceTypeRolloutCurrentLogs,
		model.OperationEvidenceTypeRolloutKubernetesEvent,
		model.OperationEvidenceTypeRolloutDeploymentSnapshot,
		model.OperationEvidenceTypeRolloutReplicaSetSnapshot,
		model.OperationEvidenceTypeRolloutPodSnapshot,
		model.OperationEvidenceTypeImagePullFailure,
		model.OperationEvidenceTypeSchedulerFailure,
		model.OperationEvidenceTypeVolumeMountFailure,
		model.OperationEvidenceTypeReadinessProbeFailure,
		model.OperationEvidenceTypeLivenessProbeFailure,
		model.OperationEvidenceTypeStartupProbeFailure,
		model.OperationEvidenceTypeAppReleaseGateFailure,
	}
}

func operationEvidenceRolloutFailureMetricTypes() []string {
	return []string{
		model.OperationEvidenceTypeRolloutPodFailure,
		model.OperationEvidenceTypeRolloutContainerTerminated,
		model.OperationEvidenceTypeRolloutTimeout,
		model.OperationEvidenceTypeImagePullFailure,
		model.OperationEvidenceTypeSchedulerFailure,
		model.OperationEvidenceTypeVolumeMountFailure,
		model.OperationEvidenceTypeReadinessProbeFailure,
		model.OperationEvidenceTypeLivenessProbeFailure,
		model.OperationEvidenceTypeStartupProbeFailure,
	}
}
