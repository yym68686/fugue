// Package backupworker executes one durable backup claim and keeps both leases
// current until the engine and its completion have returned.
package backupworker

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

const (
	LeaseTTL                 = 2 * time.Minute
	backupRunHeartbeatPeriod = 30 * time.Second
)

type ExecutionStore interface {
	WithBackupExecutionAttempt(context.Context, string, func()) (bool, error)
	GetBackupRun(id, tenantID string, platformAdmin bool) (model.BackupRun, error)
	ClaimBackupRun(id, leaseOwner string, now time.Time, leaseTTL time.Duration) (model.BackupRun, error)
	HeartbeatBackupRunContext(ctx context.Context, id, leaseOwner string, now time.Time, leaseTTL time.Duration) (model.BackupRun, error)
	FinishBackupRun(id, leaseOwner string, finish storecontract.BackupRunFinish) (model.BackupRun, error)
}

type CoordinationLease interface {
	TryAcquireOrRenew(context.Context, time.Time) (bool, error)
	Release(context.Context, time.Time) (bool, error)
	Close()
}

type Executor struct {
	Store                            ExecutionStore
	Log                              *log.Logger
	Timeout, CoordinationRenewPeriod time.Duration
	LeaseOwner                       string
	NewCoordinationLease             func(string) (CoordinationLease, error)
	Check                            func(model.BackupRun) error
	LonghornResultForClaim           func(context.Context, model.BackupRun) (model.BackupArtifact, error)
	RecoverAfterShutdown             bool
	Backup                           func(context.Context, model.BackupRun) ([]model.BackupArtifact, error)
	ScheduleRetry                    func(context.Context, model.BackupRun, error)
}

func (e Executor) Run(parent context.Context, runID string) {
	if parent == nil {
		parent = context.Background()
	}
	_, err := e.Store.WithBackupExecutionAttempt(parent, runID, func() {
		e.runAttempt(parent, runID)
	})
	if err != nil && parent.Err() == nil && e.Log != nil {
		e.Log.Printf("backup run %s remains pending: admit execution attempt: %v", runID, err)
	}
}

func (e Executor) runAttempt(parent context.Context, runID string) {
	runTimeout := e.Timeout
	ctx, cancel := context.WithTimeout(parent, runTimeout)
	defer cancel()
	candidate, err := e.Store.GetBackupRun(runID, "", true)
	if err != nil {
		if !errors.Is(err, storecontract.ErrNotFound) && e.Log != nil {
			e.Log.Printf("read backup run %s before claim failed: %v", runID, err)
		}
		return
	}
	if candidate.Status != model.BackupRunStatusPending {
		return
	}

	var (
		coordinationLease         CoordinationLease
		coordinationLeaseLost     atomic.Bool
		stopCoordinationHeartbeat func()
	)
	if model.BackupRunNeedsCoordinationLease(candidate) {
		var leaseErr error
		coordinationLease, leaseErr = e.NewCoordinationLease(runID)
		if leaseErr != nil {
			if e.Log != nil {
				e.Log.Printf("coordinated backup run %s remains pending: initialize coordination Lease: %v", runID, leaseErr)
			}
			return
		}
		if coordinationLease == nil {
			if e.Log != nil {
				e.Log.Printf("coordinated backup run %s remains pending: coordination Lease factory returned nil", runID)
			}
			return
		}
		held, leaseErr := coordinationLease.TryAcquireOrRenew(ctx, time.Now().UTC())
		if leaseErr != nil || !held {
			coordinationLease.Close()
			if e.Log != nil {
				if leaseErr != nil {
					e.Log.Printf("coordinated backup run %s remains pending: acquire coordination Lease: %v", runID, leaseErr)
				} else {
					e.Log.Printf("coordinated backup run %s remains pending: coordination Lease is held", runID)
				}
			}
			return
		}
		defer func() {
			if stopCoordinationHeartbeat != nil {
				stopCoordinationHeartbeat()
			}
			releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer releaseCancel()
			released, releaseErr := coordinationLease.Release(releaseCtx, time.Now().UTC())
			if releaseErr != nil && e.Log != nil {
				e.Log.Printf("release backup coordination Lease for run %s failed: %v", runID, releaseErr)
			} else if !released && e.Log != nil {
				e.Log.Printf("backup coordination Lease for run %s was already transferred", runID)
			}
			coordinationLease.Close()
		}()
		stopCoordinationHeartbeat = e.startControlPlaneBackupCoordinationHeartbeat(ctx, cancel, coordinationLease, runID, &coordinationLeaseLost)
	}

	claimStartedAt := time.Now()
	leaseOwner := model.NewID(e.LeaseOwner)
	run, err := e.Store.ClaimBackupRun(runID, leaseOwner, claimStartedAt.UTC(), LeaseTTL)
	if err != nil {
		if errors.Is(err, storecontract.ErrConflict) {
			return
		}
		if e.Log != nil {
			e.Log.Printf("claim backup run %s failed: %v", runID, err)
		}
		return
	}
	if e.Log != nil {
		e.Log.Printf("backup run %s claimed with execution timeout %s", run.ID, runTimeout)
	}
	if coordinationLease != nil {
		// The process may have stopped between the first Kubernetes Lease acquire
		// and the durable DB claim long enough for the same pending run to be
		// recovered with a new fencing token. Stop the asynchronous renewer, wait
		// for it to quiesce, and synchronously prove that this exact token still
		// owns the Lease before any backup side effect can start.
		stopCoordinationHeartbeat()
		if coordinationLeaseLost.Load() {
			return
		}
		verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 10*time.Second)
		held, verifyErr := coordinationLease.TryAcquireOrRenew(verifyCtx, time.Now().UTC())
		verifyCancel()
		if verifyErr != nil || !held {
			coordinationLeaseLost.Store(true)
			cancel()
			if e.Log != nil {
				if verifyErr != nil {
					e.Log.Printf("backup run %s stopped before runner start: verify coordination Lease after DB claim: %v", run.ID, verifyErr)
				} else {
					e.Log.Printf("backup run %s stopped before runner start: coordination Lease changed after DB claim", run.ID)
				}
			}
			return
		}
		stopCoordinationHeartbeat = e.startControlPlaneBackupCoordinationHeartbeat(ctx, cancel, coordinationLease, runID, &coordinationLeaseLost)
	}
	var claimLost atomic.Bool
	stopHeartbeat := e.startBackupRunHeartbeat(ctx, cancel, run.ID, leaseOwner, claimStartedAt, &claimLost)
	artifacts, err := e.performBackup(ctx, run)
	finishedAt := time.Now().UTC()
	stopHeartbeat()
	if claimLost.Load() {
		return
	}
	// A stopped worker leaves interrupted work with its original identity so
	// recovery can find the existing snapshot request or durable artifact.
	if e.RecoverAfterShutdown && parent.Err() != nil && err != nil {
		return
	}
	if coordinationLease != nil {
		stopCoordinationHeartbeat()
		if coordinationLeaseLost.Load() {
			if e.Log != nil {
				e.Log.Printf("backup run %s stopped without finalizing after coordination Lease loss", run.ID)
			}
			return
		}
		verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 10*time.Second)
		held, verifyErr := coordinationLease.TryAcquireOrRenew(verifyCtx, time.Now().UTC())
		verifyCancel()
		if verifyErr != nil || !held {
			coordinationLeaseLost.Store(true)
			cancel()
			if e.Log != nil {
				if verifyErr != nil {
					e.Log.Printf("backup run %s stopped without finalizing: verify coordination Lease: %v", run.ID, verifyErr)
				} else {
					e.Log.Printf("backup run %s stopped without finalizing: coordination Lease is no longer held", run.ID)
				}
			}
			return
		}
	}
	status := model.BackupRunStatusSucceeded
	if err != nil {
		status = model.BackupRunStatusFailed
		code := backupErrorCode(err)
		message := err.Error()
		finished, finishErr := e.Store.FinishBackupRun(run.ID, leaseOwner, storecontract.BackupRunFinish{
			Status:       status,
			ErrorCode:    code,
			ErrorMessage: message,
			FinishedAt:   finishedAt,
		})
		if e.Log != nil {
			e.Log.Printf("backup run %s failed: %v", run.ID, err)
		}
		if finishErr != nil {
			if e.Log != nil && !errors.Is(finishErr, storecontract.ErrConflict) {
				e.Log.Printf("finish failed backup run %s failed: %v", run.ID, finishErr)
			}
			return
		}
		e.ScheduleRetry(context.WithoutCancel(parent), finished, err)
		return
	}
	var bytesWritten int64
	for _, artifact := range artifacts {
		bytesWritten += artifact.SizeBytes
	}
	count := len(artifacts)
	_, finishErr := e.Store.FinishBackupRun(run.ID, leaseOwner, storecontract.BackupRunFinish{
		Status:        status,
		BytesWritten:  bytesWritten,
		ArtifactCount: count,
		FinishedAt:    finishedAt,
	})
	if finishErr != nil && e.Log != nil && !errors.Is(finishErr, storecontract.ErrConflict) {
		e.Log.Printf("finish successful backup run %s failed: %v", run.ID, finishErr)
	}
}

func (e Executor) performBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// Longhorn recovery requeues the same run. A process can disappear after
	// registering its completed remote backup and before finishing its claim.
	if e.LonghornResultForClaim != nil && run.Target.Engine == model.BackupEngineLonghornSnapshot {
		artifact, err := e.LonghornResultForClaim(ctx, run)
		if err == nil {
			return []model.BackupArtifact{artifact}, nil
		}
		if !errors.Is(err, storecontract.ErrNotFound) {
			return nil, err
		}
	}
	if err := e.Check(run); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return e.Backup(ctx, run)
}

func (e Executor) startControlPlaneBackupCoordinationHeartbeat(
	ctx context.Context,
	cancel context.CancelFunc,
	lease CoordinationLease,
	runID string,
	lost *atomic.Bool,
) func() {
	if ctx == nil {
		ctx = context.Background()
	}
	period := e.CoordinationRenewPeriod
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		if period <= 0 {
			if lost != nil {
				lost.Store(true)
			}
			if e.Log != nil {
				e.Log.Printf("control-plane backup run %s lost coordination Lease: renew period is not configured", runID)
			}
			if cancel != nil {
				cancel()
			}
			return
		}
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				held, err := lease.TryAcquireOrRenew(ctx, time.Now().UTC())
				if err == nil && held {
					continue
				}
				if e.Log != nil {
					if err != nil {
						e.Log.Printf("control-plane backup run %s lost coordination Lease during renew: %v", runID, err)
					} else {
						e.Log.Printf("control-plane backup run %s lost coordination Lease during renew", runID)
					}
				}
				if lost != nil {
					lost.Store(true)
				}
				if cancel != nil {
					cancel()
				}
				return
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(stop)
			<-done
		})
	}
}

func (e Executor) startBackupRunHeartbeat(ctx context.Context, cancel context.CancelFunc, runID, leaseOwner string, claimStartedAt time.Time, lost *atomic.Bool) func() {
	heartbeatCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ok := keepBackupRunLease(heartbeatCtx, claimStartedAt, LeaseTTL, backupRunHeartbeatPeriod, func(renewCtx context.Context, sentAt time.Time) error {
			_, err := e.Store.HeartbeatBackupRunContext(renewCtx, runID, leaseOwner, sentAt.UTC(), LeaseTTL)
			if err != nil && !errors.Is(err, storecontract.ErrConflict) && renewCtx.Err() == nil && e.Log != nil {
				e.Log.Printf("heartbeat backup run %s failed: %v", runID, err)
			}
			return err
		})
		if !ok {
			lost.Store(true)
			cancel()
			if e.Log != nil {
				e.Log.Printf("backup run %s stopped without finalizing after durable claim loss", runID)
			}
		}
	}()
	return func() {
		stop()
		<-done
	}
}

// keepBackupRunLease retries transient errors only while a confirmed lease is
// still safe to use. The last heartbeat interval is reserved for cancellation
// and unwinding before another process may recover the run.
func keepBackupRunLease(ctx context.Context, confirmedAt time.Time, ttl, period time.Duration, renew func(context.Context, time.Time) error) bool {
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	safeUntil := confirmedAt.Add(ttl - period)
	budget := time.NewTimer(time.Until(safeUntil))
	defer budget.Stop()
	for {
		select {
		case <-budget.C:
			return false
		case <-ctx.Done():
			return time.Now().Before(safeUntil)
		case <-ticker.C:
			sentAt := time.Now()
			if !sentAt.Before(safeUntil) {
				return false
			}
			renewCtx, cancel := context.WithDeadline(ctx, safeUntil)
			err := renew(renewCtx, sentAt)
			cancel()
			if errors.Is(err, storecontract.ErrConflict) || !time.Now().Before(safeUntil) {
				return false
			}
			if err == nil {
				safeUntil = sentAt.Add(ttl - period)
				budget.Reset(time.Until(safeUntil))
			}
		}
	}
}

func backupErrorCode(err error) string {
	message := err.Error()
	if idx := strings.Index(message, ":"); idx > 0 {
		code := strings.TrimSpace(message[:idx])
		if strings.Contains(code, "_") || strings.Contains(code, "-") {
			return code
		}
	}
	return "backup_failed"
}
