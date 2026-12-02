package backuppg

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"fugue/internal/model"
	"fugue/internal/store/contract"

	"github.com/jackc/pgx/v5/pgconn"
)

type rowScanner interface{ Scan(...any) error }

func ScanBackend(scanner rowScanner) (model.BackupBackend, error) {
	var backend model.BackupBackend
	var capabilitiesRaw, credentialsRaw []byte
	var tenantID sql.NullString
	var lastTestedAt sql.NullTime
	if err := scanner.Scan(&backend.ID, &tenantID, &backend.Name, &backend.Slug, &backend.Provider, &backend.Bucket, &backend.Region, &backend.Endpoint, &backend.BaseURL, &backend.Prefix, &backend.Status, &capabilitiesRaw, &credentialsRaw, &backend.CredentialSecretID, &backend.FugueManaged, &backend.Billable, &lastTestedAt, &backend.LastTestResult, &backend.ErrorMessage, &backend.CreatedAt, &backend.UpdatedAt); err != nil {
		return model.BackupBackend{}, MapError(err)
	}
	if tenantID.Valid {
		backend.TenantID = tenantID.String
	}
	capabilities, err := decodeJSONValue[model.DataBackendCapabilities](capabilitiesRaw)
	if err != nil {
		return model.BackupBackend{}, err
	}
	credentials, err := decodeJSONValue[model.DataBackendCredentials](credentialsRaw)
	if err != nil {
		return model.BackupBackend{}, err
	}
	backend.Capabilities = capabilities
	backend.Credentials = credentials
	if lastTestedAt.Valid {
		backend.LastTestedAt = &lastTestedAt.Time
	}
	return model.NormalizeBackupBackend(backend), nil
}

func BackendColumns() string {
	return `id, tenant_id, name, slug, provider, bucket, region, endpoint, base_url, prefix, status, capabilities_json, credentials_json, credential_secret_id, fugue_managed, billable, last_tested_at, last_test_result, error_message, created_at, updated_at`
}

func ScanPolicy(scanner rowScanner) (model.BackupPolicy, error) {
	var policy model.BackupPolicy
	var tenantID, projectID, appID, backendID sql.NullString
	var targetRaw, retentionRaw []byte
	var lastRunAt, lastSuccessfulAt, nextRunAt sql.NullTime
	if err := scanner.Scan(&policy.ID, &tenantID, &projectID, &appID, &policy.Name, &policy.Slug, &policy.Scope, &targetRaw, &backendID, &policy.Enabled, &policy.Status, &policy.DisabledReason, &policy.Schedule, &policy.RetainCount, &retentionRaw, &policy.Version, &policy.LastRunID, &policy.LastSuccessfulRunID, &lastRunAt, &lastSuccessfulAt, &nextRunAt, &policy.CreatedBy, &policy.CreatedAt, &policy.UpdatedAt); err != nil {
		return model.BackupPolicy{}, MapError(err)
	}
	if tenantID.Valid {
		policy.TenantID = tenantID.String
	}
	if projectID.Valid {
		policy.ProjectID = projectID.String
	}
	if appID.Valid {
		policy.AppID = appID.String
	}
	if backendID.Valid {
		policy.BackendID = backendID.String
	}
	target, err := decodeJSONValue[model.BackupTarget](targetRaw)
	if err != nil {
		return model.BackupPolicy{}, err
	}
	retention, err := decodeJSONValue[model.BackupRetentionPolicy](retentionRaw)
	if err != nil {
		return model.BackupPolicy{}, err
	}
	policy.Target = target
	policy.Retention = retention
	if lastRunAt.Valid {
		policy.LastRunAt = &lastRunAt.Time
	}
	if lastSuccessfulAt.Valid {
		policy.LastSuccessfulAt = &lastSuccessfulAt.Time
	}
	if nextRunAt.Valid {
		policy.NextRunAt = &nextRunAt.Time
	}
	return model.NormalizeBackupPolicy(policy), nil
}

func PolicyColumns() string {
	return `id, tenant_id, project_id, app_id, name, slug, scope, target_json, backend_id, enabled, status, disabled_reason, schedule, retain_count, retention_json, version, last_run_id, last_successful_run_id, last_run_at, last_successful_at, next_run_at, created_by, created_at, updated_at`
}

func ScanRun(scanner rowScanner) (model.BackupRun, error) {
	var run model.BackupRun
	var tenantID, projectID, appID, policyID, backendID sql.NullString
	var targetRaw []byte
	var lockedUntil, heartbeatAt, nextRetryAt, startedAt, finishedAt sql.NullTime
	if err := scanner.Scan(&run.ID, &policyID, &tenantID, &projectID, &appID, &targetRaw, &backendID, &run.Trigger, &run.Version, &run.Status, &run.Attempt, &run.RetryCount, &run.RequestedByType, &run.RequestedByID, &run.LeaseOwner, &lockedUntil, &heartbeatAt, &run.BytesWritten, &run.LogicalBytes, &run.ArtifactCount, &run.ErrorCode, &run.ErrorMessage, &nextRetryAt, &run.CreatedAt, &run.UpdatedAt, &startedAt, &finishedAt); err != nil {
		return model.BackupRun{}, MapError(err)
	}
	if policyID.Valid {
		run.PolicyID = policyID.String
	}
	if tenantID.Valid {
		run.TenantID = tenantID.String
	}
	if projectID.Valid {
		run.ProjectID = projectID.String
	}
	if appID.Valid {
		run.AppID = appID.String
	}
	if backendID.Valid {
		run.BackendID = backendID.String
	}
	target, err := decodeJSONValue[model.BackupTarget](targetRaw)
	if err != nil {
		return model.BackupRun{}, err
	}
	run.Target = target
	if lockedUntil.Valid {
		run.LockedUntil = &lockedUntil.Time
	}
	if heartbeatAt.Valid {
		run.HeartbeatAt = &heartbeatAt.Time
	}
	if nextRetryAt.Valid {
		run.NextRetryAt = &nextRetryAt.Time
	}
	if startedAt.Valid {
		run.StartedAt = &startedAt.Time
	}
	if finishedAt.Valid {
		run.FinishedAt = &finishedAt.Time
	}
	return model.NormalizeBackupRun(run), nil
}

func RunColumns() string {
	return `id, policy_id, tenant_id, project_id, app_id, target_json, backend_id, trigger, version, status, attempt, retry_count, requested_by_type, requested_by_id, lease_owner, locked_until, heartbeat_at, bytes_written, logical_bytes, artifact_count, error_code, error_message, next_retry_at, created_at, updated_at, started_at, finished_at`
}

func ScanArtifact(scanner rowScanner) (model.BackupArtifact, error) {
	var artifact model.BackupArtifact
	var tenantID, projectID, appID, policyID, runID, backendID sql.NullString
	var targetRaw, manifestRaw []byte
	var deletedAt sql.NullTime
	if err := scanner.Scan(&artifact.ID, &runID, &policyID, &tenantID, &projectID, &appID, &targetRaw, &backendID, &artifact.Kind, &artifact.Version, &artifact.ObjectKey, &artifact.ManifestObjectKey, &artifact.SHA256, &artifact.SizeBytes, &artifact.LogicalBytes, &artifact.Status, &artifact.Protected, &artifact.Billable, &artifact.BillingClass, &artifact.ManifestDigest, &manifestRaw, &artifact.CreatedAt, &deletedAt); err != nil {
		return model.BackupArtifact{}, MapError(err)
	}
	if runID.Valid {
		artifact.RunID = runID.String
	}
	if policyID.Valid {
		artifact.PolicyID = policyID.String
	}
	if tenantID.Valid {
		artifact.TenantID = tenantID.String
	}
	if projectID.Valid {
		artifact.ProjectID = projectID.String
	}
	if appID.Valid {
		artifact.AppID = appID.String
	}
	if backendID.Valid {
		artifact.BackendID = backendID.String
	}
	target, err := decodeJSONValue[model.BackupTarget](targetRaw)
	if err != nil {
		return model.BackupArtifact{}, err
	}
	manifest, err := decodeJSONValue[model.BackupManifest](manifestRaw)
	if err != nil {
		return model.BackupArtifact{}, err
	}
	artifact.Target = target
	artifact.Manifest = manifest
	if deletedAt.Valid {
		artifact.DeletedAt = &deletedAt.Time
	}
	return model.NormalizeBackupArtifact(artifact), nil
}

func ArtifactColumns() string {
	return `id, run_id, policy_id, tenant_id, project_id, app_id, target_json, backend_id, kind, version, object_key, manifest_object_key, sha256, size_bytes, logical_bytes, status, protected, billable, billing_class, manifest_digest, manifest_json, created_at, deleted_at`
}

func decodeJSONValue[T any](raw []byte) (T, error) {
	var out T
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return out, nil
	}
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return out, fmt.Errorf("unmarshal json value: %w", err)
	}
	return out, nil
}

// MapError preserves Store's PostgreSQL error contract for backup repositories.
func MapError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return contract.ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "23505" || pgErr.Code == "40001") {
		return contract.ErrConflict
	}
	return err
}
