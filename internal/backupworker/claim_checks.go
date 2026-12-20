package backupworker

import (
	"errors"
	"strings"

	"fugue/internal/model"
)

const ManagedPostgresSuspendedMessage = "managed_postgres_suspended: resume before backup"

var (
	ErrManagedPostgresSuspended = errors.New(ManagedPostgresSuspendedMessage)
	ErrPolicyDisabled           = errors.New("backup_policy_disabled: queued automatic backup policy is no longer active")
)

// ClaimChecks revalidates queued policy and runtime state before external work starts.
type ClaimChecks struct {
	GetApp          func(string) (model.App, error)
	GetBackupPolicy func(string, string, bool) (model.BackupPolicy, error)
}

func (c ClaimChecks) Check(run model.BackupRun) error {
	if err := c.ValidateAutomaticPolicy(run); err != nil {
		return err
	}
	suspended, err := c.TargetDatabaseSuspended(run)
	if err != nil {
		return err
	}
	if suspended {
		return ErrManagedPostgresSuspended
	}
	return nil
}

// A queued retry can outlive its policy. Recheck after claiming the run, before
// starting any export or upload. Already-running exports are not canceled by a
// schedule change, and explicit manual runs keep their existing semantics.
func (c ClaimChecks) ValidateAutomaticPolicy(run model.BackupRun) error {
	protected := run.Target.ProtectionRequirement != "" || run.Target.SourceRevision != "" || run.Target.Engine == model.BackupEngineLonghornSnapshot
	if run.PolicyID == "" || run.Trigger == model.BackupRunTriggerManual && !protected {
		return nil
	}
	policy, err := c.GetBackupPolicy(run.PolicyID, "", true)
	if err != nil {
		return err
	}
	if !policy.Enabled || policy.Status != model.BackupPolicyStatusActive {
		return ErrPolicyDisabled
	}
	if !policy.AuthorizesRun(run) {
		return SourceChanged()
	}
	if protected && (policy.Engine != run.Target.Engine || policy.BackendID != run.BackendID || policy.TenantID != run.TenantID ||
		policy.ProjectID != run.ProjectID || policy.AppID != run.AppID) {
		return SourceChanged()
	}
	return nil
}

func (c ClaimChecks) TargetDatabaseSuspended(run model.BackupRun) (bool, error) {
	target := model.NormalizeBackupTarget(run.Target)
	if target.Type != model.BackupTargetAppDatabase {
		return false, nil
	}
	appID := firstNonEmptyString(run.AppID, target.AppID)
	if appID == "" {
		return false, nil
	}
	app, err := c.GetApp(appID)
	if err != nil {
		return false, err
	}
	return ManagedPostgresTargetSuspended(app, target), nil
}

func ManagedPostgresTargetSuspended(app model.App, target model.BackupTarget) bool {
	target = model.NormalizeBackupTarget(target)
	if target.Type != model.BackupTargetAppDatabase {
		return false
	}
	targetServiceName := strings.TrimSpace(target.ServiceName)
	matchedService := false
	for idx := range app.BackingServices {
		service := app.BackingServices[idx]
		if service.Type != model.BackingServiceTypePostgres ||
			service.Provisioner != model.BackingServiceProvisionerManaged ||
			service.Status == model.BackingServiceStatusDeleted ||
			service.Spec.Postgres == nil {
			continue
		}
		if targetServiceName != "" {
			if targetServiceName != strings.TrimSpace(service.Name) &&
				targetServiceName != strings.TrimSpace(service.Spec.Postgres.ServiceName) {
				continue
			}
		} else if !appReferencesManagedPostgresService(app, service) {
			continue
		}
		matchedService = true
		if service.Spec.Postgres.Suspended {
			return true
		}
		if service.RuntimeStatus != nil {
			switch strings.TrimSpace(strings.ToLower(service.RuntimeStatus.Phase)) {
			case model.ManagedPostgresRuntimePhaseSuspending, model.ManagedPostgresRuntimePhaseSuspended:
				return true
			}
		}
	}
	if matchedService {
		return false
	}
	return app.Spec.Postgres != nil && app.Spec.Postgres.Suspended
}

func appReferencesManagedPostgresService(app model.App, service model.BackingService) bool {
	if strings.TrimSpace(service.OwnerAppID) == strings.TrimSpace(app.ID) {
		return true
	}
	for _, binding := range app.Bindings {
		if strings.TrimSpace(binding.AppID) == strings.TrimSpace(app.ID) &&
			strings.TrimSpace(binding.ServiceID) == strings.TrimSpace(service.ID) {
			return true
		}
	}
	return false
}
