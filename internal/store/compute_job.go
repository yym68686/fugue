package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	JobQueued    = "queued"
	JobStarting  = "starting"
	JobRunning   = "running"
	JobUnknown   = "unknown"
	JobSucceeded = "succeeded"
	JobFailed    = "failed"
	JobTimedOut  = "timed_out"
	JobLogLimit  = 65536
)

type JobResources struct {
	CPU       int64 `json:"cpu_millicores"`
	Memory    int64 `json:"memory_mebibytes"`
	Ephemeral int64 `json:"ephemeral_storage_mebibytes"`
}

type ComputeJobRequest struct {
	AppID         string            `json:"app_id"`
	Image         string            `json:"image,omitempty"`
	Command       []string          `json:"command"`
	SecretEnv     map[string]string `json:"secret_env,omitempty"`
	Resources     JobResources      `json:"resources"`
	Timeout       int               `json:"timeout_seconds"`
	RestartPolicy string            `json:"restart_policy,omitempty"`
}

// ComputeJob is the public receipt. Neither launch inputs nor lease metadata
// can be projected by serializing it.
type ComputeJob struct {
	RequestKey string       `json:"request_key"`
	ID         string       `json:"id"`
	TenantID   string       `json:"tenant_id"`
	ProjectID  string       `json:"project_id"`
	AppID      string       `json:"app_id"`
	Image      string       `json:"image"`
	Resources  JobResources `json:"resources"`
	Timeout    int          `json:"timeout_seconds"`
	Status     string       `json:"status"`
	Reason     string       `json:"reason,omitempty"`
	ExitCode   *int         `json:"exit_code,omitempty"`
	StartedAt  *time.Time   `json:"started_at,omitempty"`
	FinishedAt *time.Time   `json:"finished_at,omitempty"`
	CreatedAt  time.Time    `json:"created_at"`
	UpdatedAt  time.Time    `json:"updated_at"`
}

type ComputeJobLogs struct {
	JobID     string `json:"job_id"`
	Available bool   `json:"available"`
	Truncated bool   `json:"truncated"`
	Text      string `json:"text"`
}

var (
	jobKey      = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	jobVariable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
)

func (r ComputeJobRequest) Validate(key string) error {
	if !jobKey.MatchString(key) {
		return errors.New("invalid or missing Idempotency-Key")
	}
	if strings.TrimSpace(r.AppID) == "" || len(r.Command) < 1 || len(r.Command) > 64 || strings.TrimSpace(r.Command[0]) == "" {
		return errors.New("an app_id and executable command are required")
	}
	for _, v := range r.Command {
		if len(v) > 4096 || strings.ContainsRune(v, 0) {
			return errors.New("invalid command argument")
		}
	}
	if len(r.SecretEnv) > 32 {
		return errors.New("at most 32 job variables are allowed")
	}
	for k, v := range r.SecretEnv {
		if !jobVariable.MatchString(k) || len(v) > 16384 || strings.ContainsRune(v, 0) {
			return errors.New("invalid job variable")
		}
	}
	if r.Timeout < 30 || r.Timeout > 7200 || r.RestartPolicy != "" && r.RestartPolicy != "never" {
		return errors.New("jobs require a timeout of 30 to 7200 seconds and restart policy never")
	}
	q := r.Resources
	if q.CPU < 25 || q.CPU > 4000 || q.Memory < 64 || q.Memory > 8192 || q.Ephemeral < 64 || q.Ephemeral > 16384 {
		return errors.New("job limits must be 25–4000m CPU, 64–8192 MiB memory and 64–16384 MiB ephemeral storage")
	}
	return nil
}

const jobColumns = `id,request_key,tenant_id,project_id,app_id,image,cpu_millicores,memory_mebibytes,
 ephemeral_storage_mebibytes,timeout_seconds,status,reason,exit_code,started_at,finished_at,created_at,updated_at`

func jobDest(j *ComputeJob) []any {
	return []any{&j.ID, &j.RequestKey, &j.TenantID, &j.ProjectID, &j.AppID, &j.Image, &j.Resources.CPU, &j.Resources.Memory,
		&j.Resources.Ephemeral, &j.Timeout, &j.Status, &j.Reason, &j.ExitCode, &j.StartedAt, &j.FinishedAt, &j.CreatedAt, &j.UpdatedAt}
}

func scanComputeJob(row sqlScanner) (ComputeJob, error) {
	var j ComputeJob
	err := row.Scan(jobDest(&j)...)
	return j, mapDBErr(err)
}

func (s *Store) GetComputeJob(ctx context.Context, id string) (ComputeJob, error) {
	return scanComputeJob(s.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM fugue_compute_jobs WHERE id=$1`, id))
}

func (s *Store) ListComputeJobs(ctx context.Context, app model.App) ([]ComputeJob, error) {
	return queryList(ctx, s.db, scanComputeJob, `SELECT `+jobColumns+` FROM fugue_compute_jobs
 WHERE tenant_id=$1 AND project_id=$2 AND app_id=$3 ORDER BY created_at DESC,id DESC LIMIT 50`,
		app.TenantID, app.ProjectID, app.ID)
}

func (s *Store) ComputeJobLogs(ctx context.Context, j ComputeJob) (ComputeJobLogs, error) {
	l := ComputeJobLogs{JobID: j.ID}
	err := s.db.QueryRowContext(ctx, `SELECT log_tail IS NOT NULL,log_truncated,coalesce(log_tail,'')
 FROM fugue_compute_jobs WHERE id=$1 AND tenant_id=$2 AND app_id=$3`, j.ID, j.TenantID, j.AppID).Scan(&l.Available, &l.Truncated, &l.Text)
	return l, mapDBErr(err)
}

// Job pods never take an app selector. This prevents routing service
// traffic to them and means an app-specific network policy cannot safely be
// inherited. Check the same prerequisite at admission and before dispatch.
func ComputeJobSourceReady(app model.App) bool {
	return app.Status.Phase == "deployed" && app.Status.CurrentReplicas > 0 && app.Spec.Image != "" &&
		app.Spec.RuntimeID == app.Status.CurrentRuntimeID && app.Spec.NetworkPolicy == nil
}

func (s *Store) CreateComputeJob(owner model.App, actor, key string, r ComputeJobRequest) (ComputeJob, error) {
	if err := r.Validate(key); err != nil {
		return ComputeJob{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if r.AppID != owner.ID || actor == "" {
		return ComputeJob{}, ErrInvalidInput
	}
	r.RestartPolicy = "never"
	body, err := json.Marshal(r)
	if err != nil || len(body) > 128<<10 {
		return ComputeJob{}, ErrInvalidInput
	}
	digest := sha256.Sum256(body)
	hash := hex.EncodeToString(digest[:])
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (ComputeJob, error) {
		var j ComputeJob
		app, err := s.pgGetAppTx(ctx, tx, r.AppID, true)
		if err != nil {
			return j, mapDBErr(err)
		}
		if app.TenantID != owner.TenantID || app.ProjectID != owner.ProjectID || isDeletedApp(app) {
			return j, ErrNotFound
		}
		var previous string
		err = tx.QueryRowContext(ctx, `SELECT `+jobColumns+`,request_hash FROM fugue_compute_jobs
  WHERE tenant_id=$1 AND project_id=$2 AND app_id=$3 AND request_key=$4`, app.TenantID, app.ProjectID, app.ID, key).Scan(append(jobDest(&j), &previous)...)
		if err == nil {
			if previous != hash {
				return ComputeJob{}, ErrIdempotencyMismatch
			}
			return j, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return j, err
		}
		if !ComputeJobSourceReady(app) {
			return j, ErrConflict
		}
		if r.Image != "" && r.Image != app.Spec.Image {
			return j, ErrConflict
		}
		if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
			return j, err
		}
		held, err := appMutationHeldTx(ctx, tx, app.ID)
		if err != nil {
			return j, err
		}
		if held {
			return j, ErrConflict
		}
		record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, time.Now().UTC())
		if err != nil {
			return j, err
		}
		if !isBillableManagedRuntimeType(index.runtimeType(app.Spec.RuntimeID)) {
			return j, ErrInvalidInput
		}
		current := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&state, index, record), tenantRecoveryReservedResources(&state, app.TenantID))
		demand := model.BillingResourceSpec{CPUMilliCores: r.Resources.CPU, MemoryMebibytes: r.Resources.Memory}
		if err := validateTenantOperationBilling(record, current, addResourceSpec(current, demand), 0, 0); err != nil {
			return j, err
		}
		id := model.NewID("job")
		inputs, err := encodeJobInputs(id, r)
		if err != nil {
			return j, err
		}
		return scanComputeJob(tx.QueryRowContext(ctx, `INSERT INTO fugue_compute_jobs
   (id,tenant_id,project_id,app_id,runtime_id,image,actor_id,request_key,request_hash,inputs,cpu_millicores,memory_mebibytes,ephemeral_storage_mebibytes,timeout_seconds)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11,$12,$13,$14) RETURNING `+jobColumns,
			id, app.TenantID, app.ProjectID, app.ID, app.Spec.RuntimeID, app.Spec.Image, actor, key, hash, string(inputs), r.Resources.CPU, r.Resources.Memory, r.Resources.Ephemeral, r.Timeout))
	})
}
