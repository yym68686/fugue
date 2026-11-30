package api

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/model"
)

// StartEmbeddedBackupExecution serves installations that have no external
// backup worker. PostgreSQL still fences all execution by its durable owner.
func (s *Server) StartEmbeddedBackupExecution(ctx context.Context) {
	if !s.embeddedBackupExecution {
		return
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	scheduler := s.backupScheduler()
	for ctx.Err() == nil {
		scheduler.Scan(ctx)
		go s.sweepDeletedBackupArtifacts(ctx)
		go s.sweepFailedBackupRunObjects(ctx)
		go s.sweepLonghornErrorBackups(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) sweepEmbeddedBackupCleanup(ctx context.Context) {
	s.sweepDeletedBackupArtifacts(ctx)
	s.sweepFailedBackupRunObjects(ctx)
	s.sweepLonghornErrorBackups(ctx)
}

func (s *Server) dispatchEmbeddedBackup(ctx context.Context, runID string) {
	if s.embeddedBackupExecution {
		go s.executeBackupRun(context.WithoutCancel(ctx), runID)
	}
}

func (s *Server) executeAndObserveEmbeddedBackup(request, watch context.Context, principal model.Principal, run model.BackupRun) model.BackupRun {
	s.executeBackupRun(context.WithoutCancel(request), run.ID)
	current, err := s.store.GetBackupRun(run.ID, principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		return run
	}
	if model.BackupRunNeedsCoordinationLease(current) && !model.BackupRunTerminalStatus(current.Status) {
		ownerCheck, cancel := context.WithTimeout(watch, 2*time.Second)
		apiOwns, err := s.store.APIOwnsBackupExecution(ownerCheck)
		cancel()
		if err != nil || apiOwns {
			return current
		}
	}
	return s.waitForBackup(watch, principal, current)
}

func (s *Server) backupScheduler() backupworker.Scheduler {
	return backupworker.Scheduler{
		Store: s.store, Log: s.log, OwnsExecution: s.store.APIOwnsBackupExecution,
		RebindTarget: s.rebindAppDatabaseBackupTarget,
		Execute: func(ctx context.Context, id string) {
			s.executeBackupRun(context.WithoutCancel(ctx), id)
		},
	}
}

func (s *Server) executeBackupRun(ctx context.Context, runID string) {
	factory := s.newBackupCoordinationLease
	if factory == nil {
		factory = s.newKubernetesControlPlaneBackupCoordinationLease
	}
	runner := s.backupRunner
	if runner == nil {
		runner = s.runBackup
	}
	hostname, _ := os.Hostname()
	owner := "fugue-api"
	if hostname = strings.TrimSpace(hostname); hostname != "" {
		owner += "/" + hostname
	}
	executor := backupworker.Executor{
		Store: s.store, Log: s.log, Timeout: configuredBackupRunTimeout(), LeaseOwner: owner,
		CoordinationRenewPeriod: s.backupCoordination.RenewPeriod,
		NewCoordinationLease:    factory,
		Check:                   s.backupClaimChecks().Check,
		Backup:                  runner,
		ScheduleRetry: func(_ context.Context, finished model.BackupRun, err error) {
			if !errors.Is(err, backupworker.ErrManagedPostgresSuspended) && !errors.Is(err, backupworker.ErrPolicyDisabled) {
				s.backupScheduler().ScheduleRetry(finished)
			}
		},
	}
	executor.Run(ctx, runID)
}
