package schemamigrate

import (
	"context"
	"fmt"
)

// MigrateAll applies the independently owned schema migrations in release order.
func MigrateAll(ctx context.Context, databaseURL string) error {
	if err := MigrateStorageMaintenance(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateWorkspaceMaintenanceQueue(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate workspace maintenance standby: %w", err)
	}
	if err := MigrateBoundedContent(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate bounded content stores: %w", err)
	}
	if err := MigratePlatformArtifactContent(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate artifact content references: %w", err)
	}
	if err := MigrateCompilerInputCodec(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate compiler input codec: %w", err)
	}
	if err := MigrateCompilerInputShared(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate shared compiler input: %w", err)
	}
	if err := MigrateCompilerInputSeparated(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate separated compiler input: %w", err)
	}
	if err := MigrateCompilerInputArchive(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate compiler input archive ledger: %w", err)
	}
	if err := MigrateAppReleaseWorkload(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateAppTrafficShadow(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateAppReleaseRetirement(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateObjectStorage(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateSSHIdentity(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateSourceUploadSessions(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigratePlatformShadowConsumers(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateHostedProposalGuards(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateCompilerContract(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigratePlatformState(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate platform-state schema: %w", err)
	}
	if err := MigratePlatformConsumerRetirements(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigratePlatformArtifactReadIndex(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate platform-artifact read index: %w", err)
	}
	if err := MigratePlatformHistoryFKIndexes(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate platform history foreign-key indexes: %w", err)
	}
	if err := MigrateCompilerInputHotIndex(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate compiler input dependency index: %w", err)
	}
	if err := MigrateNodeUpdateTaskScheduler(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigratePlatformRuntimeFactIndexes(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate runtime fact read indexes: %w", err)
	}
	if err := MigrateImageRetirement(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateImageCacheManifestGraph(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate image-cache manifest graph schema: %w", err)
	}
	if err := MigrateEdgeTransfers(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate edge transfer receipts: %w", err)
	}
	if err := MigrateEdgeInstanceFencing(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate edge-instance fencing schema: %w", err)
	}
	if err := MigratePassiveASNWorker(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateAppMail(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigratePlatformRecoveryStandby(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate platform recovery standby: %w", err)
	}
	if err := MigrateRouteProjectionInstaller(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate route projection installer: %w", err)
	}
	if err := MigrateRouteProjectionAuthorization(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate route projection authorization: %w", err)
	}
	if err := MigrateNodeWorkerPublicationWindow(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate node Worker publication interlock: %w", err)
	}
	if err := MigratePostgresResizePreflight(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateBackupProtection(ctx, databaseURL); err != nil {
		return err
	}
	if err := MigrateStorageCapacity(ctx, databaseURL); err != nil {
		return err
	}
	if err := applyStorageSchema(ctx, databaseURL, "package releases", PackageReleasesSQL); err != nil {
		return err
	}
	if err := applyStorageSchema(ctx, databaseURL, "site verifications", SiteVerificationSQL); err != nil {
		return err
	}
	if err := applyStorageSchema(ctx, databaseURL, "compute jobs", ComputeJobsSQL); err != nil {
		return err
	}
	return MigrateOperationWait(ctx, databaseURL)
}
