package backupworker

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"fugue/internal/kubelease"
	"fugue/internal/model"
)

const CoordinationTokenAnnotation = "fugue.pro/coordination-token"

type CoordinationConfig struct {
	LeaseName      string
	LeaseNamespace string
	LeaseDuration  time.Duration
	RenewPeriod    time.Duration
}

type coordinationLease struct {
	*kubelease.Manager
	closeClient func()
}

func (l coordinationLease) Close() {
	if l.closeClient != nil {
		l.closeClient()
	}
}

func (config CoordinationConfig) NewLease(runID string, newClient func() (kubelease.Client, func(), error), getRun func(string) (model.BackupRun, error)) (CoordinationLease, error) {
	name := strings.TrimSpace(config.LeaseName)
	if name == "" {
		return nil, fmt.Errorf("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAME is empty")
	}
	namespace := strings.TrimSpace(config.LeaseNamespace)
	if namespace == "" {
		return nil, fmt.Errorf("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAMESPACE is empty")
	}
	if config.LeaseDuration < time.Second {
		return nil, fmt.Errorf("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_DURATION_SECONDS must be at least 1")
	}
	if config.RenewPeriod <= 0 || config.RenewPeriod >= config.LeaseDuration {
		return nil, fmt.Errorf("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_RENEW_SECONDS must be greater than 0 and less than the lease duration")
	}
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return nil, fmt.Errorf("control-plane backup run id is empty")
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return nil, fmt.Errorf("generate control-plane backup coordination token: %w", err)
	}
	client, closeClient, err := newClient()
	if err != nil {
		return nil, fmt.Errorf("initialize Kubernetes Lease client: %w", err)
	}
	return coordinationLease{
		closeClient: closeClient,
		Manager: &kubelease.Manager{
			Client:             client,
			Namespace:          namespace,
			Name:               name,
			HolderIdentity:     "backup/" + runID,
			Duration:           config.LeaseDuration,
			TokenAnnotationKey: CoordinationTokenAnnotation,
			Token:              hex.EncodeToString(raw),
			CanTakeOverExpired: func(holder string) bool {
				return CanTakeOverExpiredCoordinationHolder(runID, holder, getRun)
			},
		},
	}, nil
}

func CanTakeOverExpiredCoordinationHolder(requestedRunID, holder string, getRun func(string) (model.BackupRun, error)) bool {
	holder = strings.TrimSpace(holder)
	if getRun == nil || !strings.HasPrefix(holder, "backup/") {
		// Release holders belong to the platform release process.
		return false
	}
	heldRunID := strings.TrimSpace(strings.TrimPrefix(holder, "backup/"))
	requestedRunID = strings.TrimSpace(requestedRunID)
	if heldRunID == "" || requestedRunID == "" {
		return false
	}
	heldRun, err := getRun(heldRunID)
	if err != nil || !model.BackupRunNeedsCoordinationLease(heldRun) {
		return false
	}
	if heldRunID == requestedRunID {
		return heldRun.Status == model.BackupRunStatusPending
	}
	return model.BackupRunTerminalStatus(heldRun.Status)
}
