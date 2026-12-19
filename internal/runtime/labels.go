package runtime

const (
	FugueLabelAccountClaim       = "fugue.pro/account-claim"
	FugueLabelName               = "app.kubernetes.io/name"
	FugueLabelManagedBy          = "app.kubernetes.io/managed-by"
	FugueLabelManagedByValue     = "fugue"
	FugueLabelComponent          = "app.kubernetes.io/component"
	FugueLabelAppID              = "fugue.pro/app-id"
	FugueLabelTenantID           = "fugue.pro/tenant-id"
	FugueLabelProjectID          = "fugue.pro/project-id"
	FugueLabelManagedApp         = "fugue.pro/managed-app"
	FugueLabelAppReleaseID       = "fugue.pro/app-release-id"
	FugueLabelAppReleaseRole     = "fugue.pro/app-release-role"
	FugueLabelAppWorkload        = "fugue.pro/app-workload"
	FugueLabelBackingServiceID   = "fugue.pro/backing-service-id"
	FugueLabelBackingServiceType = "fugue.pro/backing-service-type"
	FugueLabelOwnerAppID         = "fugue.pro/owner-app-id"
	FugueLabelFenceEpoch         = "fugue.pro/fence-epoch"

	FugueAnnotationReleaseKey              = "fugue.pro/release-key"
	FugueAnnotationZeroDowntimeRequired    = "fugue.pro/zero-downtime-required"
	FugueAnnotationZeroDowntimeSource      = "fugue.pro/zero-downtime-source"
	FugueAnnotationOrphanPostgresLifecycle = "fugue.pro/orphan-postgres-lifecycle"
	OrphanPostgresLifecycleAutomatic       = "automatic"
	OrphanPostgresLifecycleExplicit        = "explicit"
)
