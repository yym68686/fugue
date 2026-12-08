package cli

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
)

type appRouteAvailability struct {
	Input      string `json:"input,omitempty"`
	Label      string `json:"label,omitempty"`
	Hostname   string `json:"hostname,omitempty"`
	PathPrefix string `json:"path_prefix,omitempty"`
	BaseDomain string `json:"base_domain,omitempty"`
	PublicURL  string `json:"public_url,omitempty"`
	Valid      bool   `json:"valid"`
	Available  bool   `json:"available"`
	Current    bool   `json:"current"`
	Reason     string `json:"reason,omitempty"`
}

type appRoutePatchResponse struct {
	App            model.App            `json:"app"`
	Availability   appRouteAvailability `json:"availability"`
	AlreadyCurrent bool                 `json:"already_current"`
}

type appBindingsResponse struct {
	Bindings        []model.ServiceBinding `json:"bindings"`
	BackingServices []model.BackingService `json:"backing_services"`
}

type appBindingMutationResponse struct {
	Binding        model.ServiceBinding `json:"binding"`
	BackingService model.BackingService `json:"backing_service"`
	Operation      model.Operation      `json:"operation"`
}

type appImageSummary struct {
	VersionCount         int   `json:"version_count"`
	CurrentVersionCount  int   `json:"current_version_count"`
	StaleVersionCount    int   `json:"stale_version_count"`
	TotalSizeBytes       int64 `json:"total_size_bytes"`
	CurrentSizeBytes     int64 `json:"current_size_bytes"`
	StaleSizeBytes       int64 `json:"stale_size_bytes"`
	ReclaimableSizeBytes int64 `json:"reclaimable_size_bytes"`
}

type appImageVersion struct {
	ImageRef               string           `json:"image_ref"`
	RuntimeImageRef        string           `json:"runtime_image_ref,omitempty"`
	Digest                 string           `json:"digest,omitempty"`
	Status                 string           `json:"status"`
	Current                bool             `json:"current"`
	SizeBytes              int64            `json:"size_bytes,omitempty"`
	SizeMeasurementStatus  string           `json:"size_measurement_status,omitempty"`
	SizeMeasurementReasons []string         `json:"size_measurement_reasons,omitempty"`
	ReclaimableSizeBytes   int64            `json:"reclaimable_size_bytes,omitempty"`
	DeleteSupported        bool             `json:"delete_supported"`
	RedeploySupported      bool             `json:"redeploy_supported"`
	RedeployBlockedReason  string           `json:"redeploy_blocked_reason,omitempty"`
	FreshReplicaObserved   *bool            `json:"fresh_replica_observed,omitempty"`
	LastDeployedAt         *time.Time       `json:"last_deployed_at,omitempty"`
	Source                 *model.AppSource `json:"source,omitempty"`
}

type appImageInventoryResponse struct {
	AppID              string            `json:"app_id"`
	RegistryConfigured bool              `json:"registry_configured"`
	DesiredSpecHash    string            `json:"desired_spec_hash,omitempty"`
	ReclaimRequiresGC  bool              `json:"reclaim_requires_gc"`
	ReclaimNote        string            `json:"reclaim_note,omitempty"`
	MeasurementStatus  string            `json:"measurement_status,omitempty"`
	MeasurementNote    string            `json:"measurement_note,omitempty"`
	MeasurementReasons []string          `json:"measurement_reasons,omitempty"`
	Summary            appImageSummary   `json:"summary"`
	Versions           []appImageVersion `json:"versions"`
}

type appImageDeleteResponse struct {
	Image              *appImageVersion `json:"image,omitempty"`
	Deleted            bool             `json:"deleted"`
	AlreadyMissing     bool             `json:"already_missing"`
	RegistryConfigured bool             `json:"registry_configured"`
	ReclaimRequiresGC  bool             `json:"reclaim_requires_gc"`
	ReclaimNote        string           `json:"reclaim_note,omitempty"`
	ReclaimedSizeBytes int64            `json:"reclaimed_size_bytes,omitempty"`
}

type appImageRedeployResponse struct {
	Image     *appImageVersion `json:"image,omitempty"`
	Operation model.Operation  `json:"operation"`
}

type rebuildPlan struct {
	SourceType       string `json:"source_type,omitempty"`
	ImageRef         string `json:"image_ref,omitempty"`
	ResolvedImageRef string `json:"resolved_image_ref,omitempty"`
	Branch           string `json:"branch,omitempty"`
	UploadID         string `json:"upload_id,omitempty"`
	SourceDir        string `json:"source_dir,omitempty"`
	DockerfilePath   string `json:"dockerfile_path,omitempty"`
	BuildContextDir  string `json:"build_context_dir,omitempty"`
	BuildStrategy    string `json:"build_strategy,omitempty"`
	ComposeService   string `json:"compose_service,omitempty"`
	ClearFiles       bool   `json:"clear_files,omitempty"`
}

type rebuildPlanRequest struct {
	Branch          string `json:"branch,omitempty"`
	ImageRef        string `json:"image_ref,omitempty"`
	SourceDir       string `json:"source_dir,omitempty"`
	DockerfilePath  string `json:"dockerfile_path,omitempty"`
	BuildContextDir string `json:"build_context_dir,omitempty"`
	RepoAuthToken   string `json:"repo_auth_token,omitempty"`
	ClearFiles      bool   `json:"clear_files,omitempty"`
}

type appRebuildResponse struct {
	Operation model.Operation `json:"operation"`
	Build     rebuildPlan     `json:"build"`
}

type appDisableResponse struct {
	App             *model.App       `json:"app,omitempty"`
	Operation       *model.Operation `json:"operation,omitempty"`
	AlreadyDisabled bool             `json:"already_disabled,omitempty"`
}

type appContinuityAppFailoverRequest struct {
	Enabled         bool   `json:"enabled"`
	TargetRuntimeID string `json:"target_runtime_id,omitempty"`
}

type appContinuityDatabaseFailoverRequest struct {
	Enabled         bool   `json:"enabled"`
	TargetRuntimeID string `json:"target_runtime_id,omitempty"`
	RebalanceNow    bool   `json:"rebalance_now,omitempty"`
}

type appContinuityZeroDowntimeRequest struct {
	Enabled               bool                        `json:"enabled"`
	Mode                  string                      `json:"mode,omitempty"`
	Strategy              string                      `json:"strategy,omitempty"`
	Canary                *model.AppRolloutCanarySpec `json:"canary,omitempty"`
	Gate                  *model.AppReleaseGatePolicy `json:"gate,omitempty"`
	RollbackWindowSeconds int                         `json:"rollback_window_seconds,omitempty"`
	RetireGraceSeconds    int                         `json:"retire_grace_seconds,omitempty"`
}

type patchAppContinuityRequest struct {
	AppFailover      *appContinuityAppFailoverRequest      `json:"app_failover,omitempty"`
	DatabaseFailover *appContinuityDatabaseFailoverRequest `json:"database_failover,omitempty"`
	ZeroDowntime     *appContinuityZeroDowntimeRequest     `json:"zero_downtime,omitempty"`
}

type appContinuityResponse struct {
	AppFailover           *model.AppFailoverSpec       `json:"app_failover,omitempty"`
	ZeroDowntime          *model.AppZeroDowntimePolicy `json:"zero_downtime,omitempty"`
	ZeroDowntimeEffective *bool                        `json:"zero_downtime_effective,omitempty"`
	ZeroDowntimeSource    string                       `json:"zero_downtime_source,omitempty"`
	Database              *model.AppPostgresSpec       `json:"database,omitempty"`
	AlreadyCurrent        bool                         `json:"already_current,omitempty"`
	Operation             *model.Operation             `json:"operation,omitempty"`
}

type projectImageUsageAppSummary struct {
	AppID                string   `json:"app_id"`
	AppName              string   `json:"app_name"`
	VersionCount         int      `json:"version_count"`
	CurrentVersionCount  int      `json:"current_version_count"`
	StaleVersionCount    int      `json:"stale_version_count"`
	TotalSizeBytes       int64    `json:"total_size_bytes"`
	CurrentSizeBytes     int64    `json:"current_size_bytes"`
	StaleSizeBytes       int64    `json:"stale_size_bytes"`
	ReclaimableSizeBytes int64    `json:"reclaimable_size_bytes"`
	MeasurementStatus    string   `json:"measurement_status,omitempty"`
	MeasurementReasons   []string `json:"measurement_reasons,omitempty"`
}

type projectImageUsageSummary struct {
	ProjectID            string                        `json:"project_id"`
	VersionCount         int                           `json:"version_count"`
	CurrentVersionCount  int                           `json:"current_version_count"`
	StaleVersionCount    int                           `json:"stale_version_count"`
	TotalSizeBytes       int64                         `json:"total_size_bytes"`
	CurrentSizeBytes     int64                         `json:"current_size_bytes"`
	StaleSizeBytes       int64                         `json:"stale_size_bytes"`
	ReclaimableSizeBytes int64                         `json:"reclaimable_size_bytes"`
	Apps                 []projectImageUsageAppSummary `json:"apps"`
	MeasurementStatus    string                        `json:"measurement_status,omitempty"`
	MeasurementReasons   []string                      `json:"measurement_reasons,omitempty"`
}

type projectImageUsageResponse struct {
	RegistryConfigured bool                       `json:"registry_configured"`
	ReclaimRequiresGC  bool                       `json:"reclaim_requires_gc"`
	ReclaimNote        string                     `json:"reclaim_note,omitempty"`
	ImageStoreMode     string                     `json:"image_store_mode,omitempty"`
	MeasurementStatus  string                     `json:"measurement_status,omitempty"`
	MeasurementNote    string                     `json:"measurement_note,omitempty"`
	MeasurementReasons []string                   `json:"measurement_reasons,omitempty"`
	ObservedAt         *time.Time                 `json:"observed_at,omitempty"`
	Projects           []projectImageUsageSummary `json:"projects"`
}

type projectRouteTableResponse struct {
	Project    model.Project           `json:"project"`
	RouteTable model.ProjectRouteTable `json:"route_table"`
	Deleted    bool                    `json:"deleted,omitempty"`
}

type backingServiceMigrateResponse struct {
	BackingService  model.BackingService `json:"backing_service"`
	Operation       *model.Operation     `json:"operation,omitempty"`
	AlreadyCurrent  bool                 `json:"already_current,omitempty"`
	DryRun          bool                 `json:"dry_run,omitempty"`
	TargetRuntimeID string               `json:"target_runtime_id,omitempty"`
}

type backingServiceLifecycleResponse struct {
	BackingService model.BackingService `json:"backing_service"`
	Operation      *model.Operation     `json:"operation,omitempty"`
	AlreadyCurrent bool                 `json:"already_current"`
}

type orphanBackingServiceSummary struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Type             string `json:"type"`
	RuntimeID        string `json:"runtime_id,omitempty"`
	ServiceName      string `json:"service_name,omitempty"`
	StorageSize      string `json:"storage_size,omitempty"`
	Suspended        bool   `json:"suspended"`
	RuntimePhase     string `json:"runtime_phase,omitempty"`
	ReadyInstances   int    `json:"ready_instances"`
	DesiredInstances int    `json:"desired_instances"`
}

type orphanManagedApp struct {
	AppID             string                        `json:"app_id"`
	TenantID          string                        `json:"tenant_id"`
	ProjectID         string                        `json:"project_id"`
	Name              string                        `json:"name"`
	Namespace         string                        `json:"namespace"`
	ManagedAppName    string                        `json:"managed_app_name"`
	Phase             string                        `json:"phase"`
	Message           string                        `json:"message,omitempty"`
	Actionable        bool                          `json:"actionable"`
	ValidationStatus  string                        `json:"validation_status"`
	ValidationMessage string                        `json:"validation_message,omitempty"`
	BackingServices   []orphanBackingServiceSummary `json:"backing_services"`
}

type orphanManagedAppAdoptResponse struct {
	App             model.App              `json:"app"`
	BackingServices []model.BackingService `json:"backing_services"`
	AlreadyAdopted  bool                   `json:"already_adopted"`
}

type orphanManagedAppLifecycleResponse struct {
	Orphan         orphanManagedApp `json:"orphan"`
	AlreadyCurrent bool             `json:"already_current"`
}

type orphanManagedAppDeleteResponse struct {
	Deleted           bool   `json:"deleted"`
	DeletionRequested bool   `json:"deletion_requested"`
	AppID             string `json:"app_id"`
}

type createBackingServiceRequest struct {
	TenantID    string                   `json:"tenant_id,omitempty"`
	ProjectID   string                   `json:"project_id,omitempty"`
	Name        string                   `json:"name"`
	Description string                   `json:"description,omitempty"`
	Spec        model.BackingServiceSpec `json:"spec"`
}

type apiKeySecretResponse struct {
	APIKey model.APIKey `json:"api_key"`
	Secret string       `json:"secret"`
}

type deleteAPIKeyResponse struct {
	Deleted bool         `json:"deleted"`
	APIKey  model.APIKey `json:"api_key"`
}

type patchAPIKeyRequest struct {
	Label  *string   `json:"label,omitempty"`
	Scopes *[]string `json:"scopes,omitempty"`
}

type rotateAPIKeyRequest struct {
	Label  *string   `json:"label,omitempty"`
	Scopes *[]string `json:"scopes,omitempty"`
}

type nodeKeySecretResponse struct {
	NodeKey model.NodeKey `json:"node_key"`
	Secret  string        `json:"secret"`
}

type nodeKeyUsagesResponse struct {
	NodeKey    model.NodeKey   `json:"node_key"`
	UsageCount int             `json:"usage_count"`
	Runtimes   []model.Runtime `json:"runtimes"`
}

type revokeNodeKeyResponse struct {
	NodeKey model.NodeKey  `json:"node_key"`
	Cleanup nodeKeyCleanup `json:"cleanup"`
}

type nodeKeyCleanup struct {
	DeletedClusterNodes      []string `json:"deleted_cluster_nodes,omitempty"`
	DeletedBootstrapTokenIDs []string `json:"deleted_bootstrap_token_ids,omitempty"`
	DetachedRuntimeIDs       []string `json:"detached_runtime_ids,omitempty"`
	Warnings                 []string `json:"warnings,omitempty"`
}

type setClusterNodePolicyRequest struct {
	AllowAppRuntime          *bool   `json:"allow_app_runtime,omitempty"`
	AllowBuilds              *bool   `json:"allow_builds,omitempty"`
	AllowSharedPool          *bool   `json:"allow_shared_pool,omitempty"`
	AllowEdge                *bool   `json:"allow_edge,omitempty"`
	EdgeGroupID              *string `json:"edge_group_id,omitempty"`
	EdgeAdmissionID          *string `json:"edge_admission_id,omitempty"`
	AllowDNS                 *bool   `json:"allow_dns,omitempty"`
	AllowInternalMaintenance *bool   `json:"allow_internal_maintenance,omitempty"`
	DesiredControlPlaneRole  *string `json:"desired_control_plane_role,omitempty"`
}

type setClusterNodePolicyResponse struct {
	ClusterNode    model.ClusterNode `json:"cluster_node"`
	NodeReconciled bool              `json:"node_reconciled"`
	ReconcileError string            `json:"reconcile_error,omitempty"`
}

type nodeUpdateTaskCreateRequest struct {
	NodeUpdaterID   string            `json:"node_updater_id,omitempty"`
	ClusterNodeName string            `json:"cluster_node_name,omitempty"`
	RuntimeID       string            `json:"runtime_id,omitempty"`
	Type            string            `json:"type"`
	Payload         map[string]string `json:"payload,omitempty"`
}

type nodeUpdateTaskCreateResponse struct {
	Task model.NodeUpdateTask `json:"task"`
}

type runtimeCreateResponse struct {
	Runtime    model.Runtime `json:"runtime"`
	RuntimeKey string        `json:"runtime_key"`
}

type createRuntimeRequest struct {
	TenantID string            `json:"tenant_id,omitempty"`
	Name     string            `json:"name"`
	Type     string            `json:"type"`
	Endpoint string            `json:"endpoint,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
}

type runtimeSharingResponse struct {
	Runtime model.Runtime              `json:"runtime"`
	Grants  []model.RuntimeAccessGrant `json:"grants"`
}

type runtimeAccessModeResponse struct {
	Runtime model.Runtime `json:"runtime"`
}

type runtimePoolModeResponse struct {
	Runtime        model.Runtime `json:"runtime"`
	NodeReconciled bool          `json:"node_reconciled"`
}

type runtimeDeleteResponse struct {
	Deleted bool          `json:"deleted"`
	Runtime model.Runtime `json:"runtime"`
}

type setRuntimePublicOfferRequest struct {
	ReferenceBundle                 model.BillingResourceSpec `json:"reference_bundle"`
	ReferenceMonthlyPriceMicroCents int64                     `json:"reference_monthly_price_microcents,omitempty"`
	Free                            bool                      `json:"free,omitempty"`
	FreeCPU                         bool                      `json:"free_cpu,omitempty"`
	FreeMemory                      bool                      `json:"free_memory,omitempty"`
	FreeStorage                     bool                      `json:"free_storage,omitempty"`
}

type enrollmentTokenSecretResponse struct {
	EnrollmentToken model.EnrollmentToken `json:"enrollment_token"`
	Secret          string                `json:"secret"`
}

type clusterNodePolicyStatusResponse struct {
	Summary      model.ClusterNodePolicyStatusSummary `json:"summary"`
	NodePolicies []model.ClusterNodePolicyStatus      `json:"node_policies"`
}

type deleteTenantCleanup struct {
	Namespace                string   `json:"namespace"`
	NamespaceDeleteRequested bool     `json:"namespace_delete_requested"`
	OwnedNodes               int      `json:"owned_nodes"`
	ManagedOwnedNodes        int      `json:"managed_owned_nodes"`
	Warnings                 []string `json:"warnings,omitempty"`
}

type deleteTenantResponse struct {
	Tenant  model.Tenant        `json:"tenant"`
	Cleanup deleteTenantCleanup `json:"cleanup"`
}

type inspectGitHubTemplateRequest struct {
	RepoURL        string `json:"repo_url"`
	RepoVisibility string `json:"repo_visibility,omitempty"`
	RepoAuthToken  string `json:"repo_auth_token,omitempty"`
	Branch         string `json:"branch,omitempty"`
}

type inspectGitHubTemplateRepository struct {
	RepoURL           string `json:"repo_url"`
	RepoVisibility    string `json:"repo_visibility"`
	RepoOwner         string `json:"repo_owner"`
	RepoName          string `json:"repo_name"`
	Branch            string `json:"branch"`
	CommitSHA         string `json:"commit_sha"`
	CommitCommittedAt string `json:"commit_committed_at"`
	DefaultAppName    string `json:"default_app_name"`
}

type templateTopologyInference struct {
	Level    string `json:"level"`
	Category string `json:"category"`
	Service  string `json:"service"`
	Message  string `json:"message"`
}

type persistentStorageSeedFile struct {
	Path        string `json:"path"`
	Mode        int32  `json:"mode"`
	SeedContent string `json:"seed_content"`
}

type templateTopologyDomain struct {
	Name         string `json:"name,omitempty"`
	Host         string `json:"host,omitempty"`
	TLS          string `json:"tls,omitempty"`
	OwnerService string `json:"owner_service,omitempty"`
}

type templateTopologyEntrypointRoute struct {
	Path        string `json:"path,omitempty"`
	PathPrefix  string `json:"path_prefix,omitempty"`
	Service     string `json:"service,omitempty"`
	StripPrefix bool   `json:"strip_prefix,omitempty"`
	Rewrite     string `json:"rewrite,omitempty"`
}

type templateTopologyEntrypoint struct {
	Name   string                            `json:"name,omitempty"`
	Domain string                            `json:"domain,omitempty"`
	Routes []templateTopologyEntrypointRoute `json:"routes,omitempty"`
}

type inspectGitHubTemplateManifestService struct {
	Service                    string                      `json:"service"`
	Kind                       string                      `json:"kind"`
	ServiceType                string                      `json:"service_type,omitempty"`
	BackingService             bool                        `json:"backing_service,omitempty"`
	BuildStrategy              string                      `json:"build_strategy"`
	InternalPort               int                         `json:"internal_port"`
	ComposeService             string                      `json:"compose_service"`
	Published                  bool                        `json:"published"`
	SourceDir                  string                      `json:"source_dir"`
	DockerfilePath             string                      `json:"dockerfile_path"`
	BuildContextDir            string                      `json:"build_context_dir"`
	BindingTargets             []string                    `json:"binding_targets,omitempty"`
	PersistentStorageSeedFiles []persistentStorageSeedFile `json:"persistent_storage_seed_files"`
}

type inspectGitHubTemplateManifest struct {
	ManifestPath    string                                 `json:"manifest_path"`
	PrimaryService  string                                 `json:"primary_service"`
	Domains         []templateTopologyDomain               `json:"domains,omitempty"`
	Entrypoints     []templateTopologyEntrypoint           `json:"entrypoints,omitempty"`
	Services        []inspectGitHubTemplateManifestService `json:"services"`
	Warnings        []string                               `json:"warnings"`
	InferenceReport []templateTopologyInference            `json:"inference_report"`
}

type inspectGitHubTemplateComposeStack struct {
	ComposePath     string                                 `json:"compose_path"`
	PrimaryService  string                                 `json:"primary_service"`
	Services        []inspectGitHubTemplateManifestService `json:"services"`
	Warnings        []string                               `json:"warnings"`
	InferenceReport []templateTopologyInference            `json:"inference_report"`
}

type templateVariable struct {
	Key          string `json:"key"`
	Label        string `json:"label"`
	Description  string `json:"description"`
	DefaultValue string `json:"default_value"`
	Secret       bool   `json:"secret"`
	Required     bool   `json:"required"`
	Generate     string `json:"generate"`
}

type templateMetadata struct {
	Slug           string             `json:"slug"`
	Name           string             `json:"name"`
	Description    string             `json:"description"`
	DemoURL        string             `json:"demo_url"`
	DocsURL        string             `json:"docs_url"`
	SourceMode     string             `json:"source_mode"`
	DefaultRuntime string             `json:"default_runtime"`
	Variables      []templateVariable `json:"variables"`
}

type inspectGitHubTemplateResponse struct {
	Repository    inspectGitHubTemplateRepository    `json:"repository"`
	FugueManifest *inspectGitHubTemplateManifest     `json:"fugue_manifest,omitempty"`
	ComposeStack  *inspectGitHubTemplateComposeStack `json:"compose_stack,omitempty"`
	Template      *templateMetadata                  `json:"template,omitempty"`
}

type inspectUploadTemplateUpload struct {
	ArchiveFilename  string `json:"archive_filename"`
	ArchiveSHA256    string `json:"archive_sha256"`
	ArchiveSizeBytes int64  `json:"archive_size_bytes"`
	DefaultAppName   string `json:"default_app_name"`
	SourceKind       string `json:"source_kind,omitempty"`
	SourcePath       string `json:"source_path,omitempty"`
}

type inspectUploadTemplateResponse struct {
	Upload        inspectUploadTemplateUpload        `json:"upload"`
	FugueManifest *inspectGitHubTemplateManifest     `json:"fugue_manifest,omitempty"`
	ComposeStack  *inspectGitHubTemplateComposeStack `json:"compose_stack,omitempty"`
}

type projectDeleteResponse struct {
	Project                model.Project     `json:"project"`
	Deleted                bool              `json:"deleted"`
	DeleteRequested        bool              `json:"delete_requested"`
	Operations             []model.Operation `json:"operations,omitempty"`
	QueuedOperations       int               `json:"queued_operations,omitempty"`
	AlreadyDeletingApps    int               `json:"already_deleting_apps,omitempty"`
	DeletedBackingServices int               `json:"deleted_backing_services,omitempty"`
}

type projectMovePlan struct {
	DryRun          bool                   `json:"dry_run"`
	SourceProject   model.Project          `json:"source_project"`
	TargetProjects  []model.Project        `json:"target_projects"`
	CreatedProjects []model.Project        `json:"created_projects,omitempty"`
	Apps            []model.App            `json:"apps,omitempty"`
	BackingServices []model.BackingService `json:"backing_services,omitempty"`
	Bindings        []model.ServiceBinding `json:"bindings,omitempty"`
	Warnings        []string               `json:"warnings,omitempty"`
	Blockers        []string               `json:"blockers,omitempty"`
}

type appProjectMoveRequest struct {
	TargetProjectID      string `json:"target_project_id,omitempty"`
	TargetProjectName    string `json:"target_project_name,omitempty"`
	CreateProject        bool   `json:"create_project,omitempty"`
	IncludeOwnedServices bool   `json:"include_owned_services"`
	IncludeBoundServices bool   `json:"include_bound_services,omitempty"`
	OnConflict           string `json:"on_conflict,omitempty"`
	DryRun               bool   `json:"dry_run,omitempty"`
}

type serviceProjectMoveRequest struct {
	TargetProjectID   string `json:"target_project_id,omitempty"`
	TargetProjectName string `json:"target_project_name,omitempty"`
	CreateProject     bool   `json:"create_project,omitempty"`
	OnConflict        string `json:"on_conflict,omitempty"`
	DryRun            bool   `json:"dry_run,omitempty"`
}

type projectSplitTargetRequest struct {
	AppID             string `json:"app_id,omitempty"`
	AppName           string `json:"app_name,omitempty"`
	TargetProjectID   string `json:"target_project_id,omitempty"`
	TargetProjectName string `json:"target_project_name,omitempty"`
}

type projectSplitRequest struct {
	Targets              []projectSplitTargetRequest `json:"targets"`
	CreateProjects       bool                        `json:"create_projects,omitempty"`
	IncludeOwnedServices bool                        `json:"include_owned_services"`
	IncludeBoundServices bool                        `json:"include_bound_services,omitempty"`
	OnConflict           string                      `json:"on_conflict,omitempty"`
	DryRun               bool                        `json:"dry_run,omitempty"`
}

func (c *Client) CreateTenant(name string) (model.Tenant, error) {
	return doOpenAPI[model.Tenant](c, opCreateTenant, map[string]string{"name": strings.TrimSpace(name)})
}

func (c *Client) CreateProject(tenantID, name, description string, defaultRuntimeID ...string) (model.Project, error) {
	request := map[string]any{"name": name}
	if strings.TrimSpace(tenantID) != "" {
		request["tenant_id"] = strings.TrimSpace(tenantID)
	}
	if strings.TrimSpace(description) != "" {
		request["description"] = strings.TrimSpace(description)
	}
	if len(defaultRuntimeID) > 0 && strings.TrimSpace(defaultRuntimeID[0]) != "" {
		request["default_runtime_id"] = strings.TrimSpace(defaultRuntimeID[0])
	}
	return doOpenAPI[model.Project](c, opCreateProject, request)
}

func (c *Client) PatchProjectFields(id string, name, description, defaultRuntimeID *string, clearDefaultRuntimeID bool) (model.Project, error) {
	request := map[string]any{}
	if name != nil {
		request["name"] = strings.TrimSpace(*name)
	}
	if description != nil {
		request["description"] = *description
	}
	if defaultRuntimeID != nil {
		request["default_runtime_id"] = strings.TrimSpace(*defaultRuntimeID)
	}
	if clearDefaultRuntimeID {
		request["clear_default_runtime_id"] = true
	}
	return doOpenAPI[model.Project](c, opPatchProject, request, id)
}

func (c *Client) DeleteProject(id string) (model.Project, error) {
	response, err := c.DeleteProjectDetailed(id, false)
	if err != nil {
		return model.Project{}, err
	}
	return response.Project, nil
}

func (c *Client) DeleteProjectDetailed(id string, cascade bool) (projectDeleteResponse, error) {
	query := url.Values{}
	setBoolTrueQuery(query, "cascade", cascade)
	return doOpenAPIQuery[projectDeleteResponse](c, opDeleteProject, query, nil, id)
}

func (c *Client) SplitProject(id string, request projectSplitRequest) (projectMovePlan, error) {
	return doOpenAPI[projectMovePlan](c, opSplitProject, request, id)
}

func (c *Client) PlanProjectSplit(id string, request projectSplitRequest) (projectMovePlan, error) {
	request.DryRun = true
	return doOpenAPI[projectMovePlan](c, opPlanProjectSplit, request, id)
}

func (c *Client) ListProjectRuntimeReservations(projectID string) ([]model.ProjectRuntimeReservation, error) {
	return doOpenAPI[[]model.ProjectRuntimeReservation](c, opListProjectRuntimeReservations, nil, projectID)
}

func (c *Client) ReserveProjectRuntime(projectID, runtimeID string) (model.ProjectRuntimeReservation, error) {
	return doOpenAPI[model.ProjectRuntimeReservation](c, opReserveProjectRuntime, map[string]string{"runtime_id": strings.TrimSpace(runtimeID)}, projectID)
}

func (c *Client) DeleteProjectRuntimeReservation(projectID, runtimeID string) (model.ProjectRuntimeReservation, error) {
	return doOpenAPIQueryField[model.ProjectRuntimeReservation](c, opDeleteProjectRuntimeReservation, nil, nil, "runtime_reservation", projectID, runtimeID)
}

func (c *Client) ListProjectImageUsage() (projectImageUsageResponse, error) {
	return doOpenAPI[projectImageUsageResponse](c, opListProjectImageUsage, nil)
}

func (c *Client) GetProjectRouteTable(projectID string) (projectRouteTableResponse, error) {
	return doOpenAPI[projectRouteTableResponse](c, opGetProjectRoutes, nil, projectID)
}

func (c *Client) PutProjectRouteTable(projectID string, table model.ProjectRouteTable) (projectRouteTableResponse, error) {
	request := map[string]any{
		"domains":     table.Domains,
		"entrypoints": table.Entrypoints,
	}
	return doOpenAPI[projectRouteTableResponse](c, opPutProjectRoutes, request, projectID)
}

func (c *Client) DeleteProjectRouteTable(projectID string) (projectRouteTableResponse, error) {
	return doOpenAPI[projectRouteTableResponse](c, opDeleteProjectRoutes, nil, projectID)
}

func (c *Client) GetAppRouteAvailability(id, hostname, pathPrefix string) (appRouteAvailability, error) {
	return doOpenAPIQuery[appRouteAvailability](c, opGetAppRouteAvailability, queryValues("hostname", hostname, "path_prefix", pathPrefix), nil, id)
}

func (c *Client) PatchAppRoute(id, hostname, pathPrefix string) (appRoutePatchResponse, error) {
	request := map[string]string{"hostname": strings.TrimSpace(hostname)}
	if trimmed := strings.TrimSpace(pathPrefix); trimmed != "" {
		request["path_prefix"] = trimmed
	}
	return doOpenAPI[appRoutePatchResponse](c, opPatchAppRoute, request, id)
}

func (c *Client) ListAppBindings(id string) (appBindingsResponse, error) {
	return doOpenAPI[appBindingsResponse](c, opListAppBindings, nil, id)
}

func (c *Client) CreateAppBinding(id, serviceID, alias string, env map[string]string) (appBindingMutationResponse, error) {
	request := map[string]any{"service_id": strings.TrimSpace(serviceID)}
	if trimmed := strings.TrimSpace(alias); trimmed != "" {
		request["alias"] = trimmed
	}
	if len(env) > 0 {
		request["env"] = env
	}
	return doOpenAPI[appBindingMutationResponse](c, opCreateAppBinding, request, id)
}

func (c *Client) DeleteAppBinding(id, bindingID string) (appBindingMutationResponse, error) {
	return doOpenAPI[appBindingMutationResponse](c, opDeleteAppBinding, nil, id, bindingID)
}

func (c *Client) GetAppImages(id string) (appImageInventoryResponse, error) {
	return doOpenAPI[appImageInventoryResponse](c, opGetAppImages, nil, id)
}

func (c *Client) GetAppImageTracking(id string) (appImageTrackingResponse, error) {
	return doOpenAPI[appImageTrackingResponse](c, opGetAppImageTracking, nil, id)
}

func (c *Client) GetAppImageTrackingHistory(id string, limit int) (appImageTrackingHistoryResponse, error) {
	query := url.Values{}
	setPositiveIntQuery(query, "limit", limit)
	return doOpenAPIQuery[appImageTrackingHistoryResponse](c, opGetAppImageTrackingHistory, query, nil, id)
}

func (c *Client) GetAppImageTrackingDiagnosis(id string) (appImageTrackingDiagnosisResponse, error) {
	return doOpenAPI[appImageTrackingDiagnosisResponse](c, opGetAppImageTrackingDiagnosis, nil, id)
}

func (c *Client) PutAppImageTracking(id, imageRef string, enabled bool) (appImageTrackingResponse, error) {
	request := map[string]any{
		"image_ref": strings.TrimSpace(imageRef),
		"enabled":   enabled,
	}
	return doOpenAPI[appImageTrackingResponse](c, opPutAppImageTracking, request, id)
}

func (c *Client) SyncAppImage(id, imageRef, event, deliveryID string) (appImageSyncResponse, error) {
	request := map[string]string{}
	if trimmed := strings.TrimSpace(imageRef); trimmed != "" {
		request["image_ref"] = trimmed
	}
	if trimmed := strings.TrimSpace(event); trimmed != "" {
		request["event"] = trimmed
	}
	if trimmed := strings.TrimSpace(deliveryID); trimmed != "" {
		request["delivery_id"] = trimmed
	}
	return doOpenAPI[appImageSyncResponse](c, opSyncAppImage, request, id)
}

func (c *Client) RedeployAppImageForSpec(id, imageRef, specHash string, idempotencyKey ...string) (appImageRedeployResponse, error) {
	request := map[string]string{"image_ref": strings.TrimSpace(imageRef)}
	if len(idempotencyKey) > 1 {
		request["expected_digest"] = idempotencyKey[1]
	}
	key := ""
	hasKey := len(idempotencyKey) > 0 && idempotencyKey[0] != ""
	if hasKey {
		key = idempotencyKey[0]
	}
	return doOpenAPIWithSpecPrecondition[appImageRedeployResponse](c, opRedeployAppImage, request, specHash, key, hasKey, id)
}

func (c *Client) DeleteAppImage(id, imageRef string) (appImageDeleteResponse, error) {
	return doOpenAPI[appImageDeleteResponse](c, opDeleteAppImage, map[string]string{"image_ref": strings.TrimSpace(imageRef)}, id)
}

func (c *Client) RebuildApp(id string, request rebuildPlanRequest) (appRebuildResponse, error) {
	return doOpenAPI[appRebuildResponse](c, opRebuildApp, request, id)
}

func (c *Client) DeployApp(id string, spec *model.AppSpec) (operationResponse, error) {
	return c.DeployAppWithWorkspace(id, spec, nil)
}

func (c *Client) DeployAppWithWorkspace(id string, spec *model.AppSpec, workspace *model.AppWorkspaceSpec) (operationResponse, error) {
	request := map[string]any{}
	if spec != nil {
		request["spec"] = spec
	}
	if workspace != nil {
		request["workspace"] = workspace
	}
	var body any
	if len(request) > 0 {
		body = request
	}
	return doOpenAPI[operationResponse](c, opDeployApp, body, id)
}

type appDatabaseRecoveryResponse struct {
	App       model.App        `json:"app"`
	Operation *model.Operation `json:"operation,omitempty"`
	Plan      map[string]any   `json:"plan,omitempty"`
}

type backingServiceRecoveryResponse struct {
	BackingService model.BackingService `json:"backing_service"`
	Operation      *model.Operation     `json:"operation,omitempty"`
	Plan           map[string]any       `json:"plan,omitempty"`
}

func (c *Client) RecoverBackingService(id string, dryRun bool, opts databaseLocalizeRequest) (backingServiceRecoveryResponse, error) {
	request := map[string]any{
		"dry_run":            dryRun,
		"target_runtime_id":  strings.TrimSpace(opts.TargetRuntimeID),
		"target_node_name":   strings.TrimSpace(opts.TargetNodeName),
		"storage_size":       strings.TrimSpace(opts.StorageSize),
		"storage_class_name": strings.TrimSpace(opts.StorageClassName),
	}
	return doOpenAPI[backingServiceRecoveryResponse](c, opRecoverBackingService, request, id)
}

func (c *Client) RecoverAppDatabase(id string, dryRun bool, targetRuntimeID, targetNodeName string) (appDatabaseRecoveryResponse, error) {
	request := map[string]any{"dry_run": dryRun}
	if trimmed := strings.TrimSpace(targetRuntimeID); trimmed != "" {
		request["target_runtime_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(targetNodeName); trimmed != "" {
		request["target_node_name"] = trimmed
	}
	return doOpenAPI[appDatabaseRecoveryResponse](c, opRecoverAppDatabase, request, id)
}

func (c *Client) PatchAppStartupCommand(id string, startupCommand *string) (appPatchResponse, error) {
	request := map[string]any{}
	if startupCommand != nil {
		request["startup_command"] = strings.TrimSpace(*startupCommand)
	}
	return doOpenAPI[appPatchResponse](c, opPatchApp, request, id)
}

func (c *Client) PatchAppVolumeReplication(id string, replication *model.AppVolumeReplicationSpec) (appPatchResponse, error) {
	if replication == nil {
		replication = &model.AppVolumeReplicationSpec{Mode: model.AppVolumeReplicationModeDisabled}
	}
	return doOpenAPI[appPatchResponse](c, opPatchApp, map[string]any{"volume_replication": replication}, id)
}

func (c *Client) PatchAppRightSizing(id string, rightSizing *model.AppRightSizingSpec) (appPatchResponse, error) {
	request := map[string]any{}
	if rightSizing != nil {
		request["right_sizing"] = rightSizing
	}
	return doOpenAPI[appPatchResponse](c, opPatchApp, request, id)
}

func (c *Client) PatchAppOriginSource(id string, originSource *model.AppSource) (appPatchResponse, error) {
	request := map[string]any{}
	if originSource != nil {
		request["origin_source"] = originSource
	}
	return doOpenAPI[appPatchResponse](c, opPatchAppSource, request, id)
}

func (c *Client) DisableApp(id string) (appDisableResponse, error) {
	return doOpenAPI[appDisableResponse](c, opDisableApp, nil, id)
}

func (c *Client) MoveAppProject(id string, request appProjectMoveRequest) (projectMovePlan, error) {
	return doOpenAPI[projectMovePlan](c, opMoveAppProject, request, id)
}

func (c *Client) FailoverApp(id, targetRuntimeID string) (operationResponse, error) {
	var body any
	if trimmed := strings.TrimSpace(targetRuntimeID); trimmed != "" {
		body = map[string]any{"target_runtime_id": trimmed}
	}
	return doOpenAPI[operationResponse](c, opFailoverApp, body, id)
}

func (c *Client) PatchAppContinuity(id string, request patchAppContinuityRequest) (appContinuityResponse, error) {
	return doOpenAPI[appContinuityResponse](c, opPatchAppContinuity, request, id)
}

func (c *Client) SwitchoverAppDatabase(id, targetRuntimeID string) (operationResponse, error) {
	return doOpenAPI[operationResponse](c, opSwitchoverAppDatabase, map[string]string{"target_runtime_id": strings.TrimSpace(targetRuntimeID)}, id)
}

type databaseLocalizeRequest struct {
	TargetNodeName   string
	TargetRuntimeID  string
	StorageSize      string
	StorageClassName string
}

func (c *Client) LocalizeAppDatabase(id, targetNodeName, targetRuntimeID string) (operationResponse, error) {
	return c.LocalizeAppDatabaseWithOptions(id, databaseLocalizeRequest{
		TargetNodeName:  targetNodeName,
		TargetRuntimeID: targetRuntimeID,
	})
}

func (c *Client) LocalizeAppDatabaseWithOptions(id string, opts databaseLocalizeRequest) (operationResponse, error) {
	request := map[string]string{}
	if trimmed := strings.TrimSpace(opts.TargetNodeName); trimmed != "" {
		request["target_node_name"] = trimmed
	}
	if trimmed := strings.TrimSpace(opts.TargetRuntimeID); trimmed != "" {
		request["target_runtime_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(opts.StorageSize); trimmed != "" {
		request["storage_size"] = trimmed
	}
	if trimmed := strings.TrimSpace(opts.StorageClassName); trimmed != "" {
		request["storage_class_name"] = trimmed
	}
	return doOpenAPI[operationResponse](c, opLocalizeAppDatabase, request, id)
}

func (c *Client) ListBackingServices() ([]model.BackingService, error) {
	return c.ListBackingServicesFiltered("", "", "", false)
}

func (c *Client) ListBackingServicesFiltered(tenant, project, name string, metadataOnly bool) ([]model.BackingService, error) {
	values := url.Values{}
	if tenant != "" {
		values.Set("tenant_id", tenant)
	}
	if project != "" {
		values.Set("project_id", project)
	}
	if name != "" {
		values.Set("name", name)
	}
	if metadataOnly {
		values.Set("include_live_status", "false")
		values.Set("include_resource_usage", "false")
	}
	return doOpenAPIQuery[[]model.BackingService](c, opListBackingServices, values, nil)
}

func (c *Client) GetBackingService(id string) (model.BackingService, error) {
	return doOpenAPIQueryField[model.BackingService](c, opGetBackingService, nil, nil, "backing_service", id)
}

func (c *Client) CreateBackingService(request createBackingServiceRequest) (model.BackingService, error) {
	return doOpenAPIQueryField[model.BackingService](c, opCreateBackingService, nil, request, "backing_service")
}

func (c *Client) DeleteBackingService(id string) (model.BackingService, error) {
	return doOpenAPIQueryField[model.BackingService](c, opDeleteBackingService, nil, nil, "backing_service", id)
}

func (c *Client) MigrateBackingService(id, targetRuntimeID string) (backingServiceMigrateResponse, error) {
	return c.migrateBackingService(id, targetRuntimeID, false)
}

func (c *Client) MigrateBackingServiceDryRun(id, targetRuntimeID string) (backingServiceMigrateResponse, error) {
	return c.migrateBackingService(id, targetRuntimeID, true)
}

func (c *Client) migrateBackingService(id, targetRuntimeID string, dryRun bool) (backingServiceMigrateResponse, error) {
	request := map[string]any{"target_runtime_id": strings.TrimSpace(targetRuntimeID)}
	if dryRun {
		request["dry_run"] = true
	}
	return doOpenAPI[backingServiceMigrateResponse](c, opMigrateBackingService, request, id)
}

func (c *Client) SuspendBackingService(id string) (backingServiceLifecycleResponse, error) {
	return doOpenAPI[backingServiceLifecycleResponse](c, opSuspendBackingService, nil, id)
}

func (c *Client) ResumeBackingService(id string) (backingServiceLifecycleResponse, error) {
	return doOpenAPI[backingServiceLifecycleResponse](c, opResumeBackingService, nil, id)
}

func (c *Client) ListOrphanManagedApps() ([]orphanManagedApp, error) {
	return doOpenAPI[[]orphanManagedApp](c, opListManagedPostgresOrphans, nil)
}

func (c *Client) AdoptOrphanManagedApp(appID string) (orphanManagedAppAdoptResponse, error) {
	return doOpenAPI[orphanManagedAppAdoptResponse](c, opAdoptManagedPostgresOrphan, nil, appID)
}

func (c *Client) SuspendOrphanManagedApp(appID string) (orphanManagedAppLifecycleResponse, error) {
	return doOpenAPI[orphanManagedAppLifecycleResponse](c, opSuspendManagedPostgresOrphan, nil, appID)
}

func (c *Client) ResumeOrphanManagedApp(appID string) (orphanManagedAppLifecycleResponse, error) {
	return doOpenAPI[orphanManagedAppLifecycleResponse](c, opResumeManagedPostgresOrphan, nil, appID)
}

func (c *Client) DeleteOrphanManagedApp(appID, backupArtifactID string) (orphanManagedAppDeleteResponse, error) {
	return doOpenAPI[orphanManagedAppDeleteResponse](c, opDeleteManagedPostgresOrphan, map[string]string{
		"confirm_app_id":     appID,
		"backup_artifact_id": backupArtifactID,
	}, appID)
}

func (c *Client) MoveBackingServiceProject(id string, request serviceProjectMoveRequest) (projectMovePlan, error) {
	return doOpenAPI[projectMovePlan](c, opMoveBackingServiceProject, request, id)
}

func (c *Client) LocalizeBackingService(id, targetRuntimeID, targetNodeName string) (backingServiceMigrateResponse, error) {
	return c.LocalizeBackingServiceWithOptions(id, databaseLocalizeRequest{
		TargetRuntimeID: targetRuntimeID,
		TargetNodeName:  targetNodeName,
	})
}

func (c *Client) LocalizeBackingServiceWithOptions(id string, opts databaseLocalizeRequest) (backingServiceMigrateResponse, error) {
	request := map[string]string{"target_runtime_id": strings.TrimSpace(opts.TargetRuntimeID)}
	if trimmed := strings.TrimSpace(opts.TargetNodeName); trimmed != "" {
		request["target_node_name"] = trimmed
	}
	if trimmed := strings.TrimSpace(opts.StorageSize); trimmed != "" {
		request["storage_size"] = trimmed
	}
	if trimmed := strings.TrimSpace(opts.StorageClassName); trimmed != "" {
		request["storage_class_name"] = trimmed
	}
	return doOpenAPI[backingServiceMigrateResponse](c, opLocalizeBackingService, request, id)
}

func (c *Client) RetireBackingServicePostgresReplica(id, node, uid string) (backingServiceMigrateResponse, error) {
	request := map[string]string{"replica_node": node}
	if uid != "" {
		request["expected_replica_pod_uid"] = uid
	}
	return doOpenAPI[backingServiceMigrateResponse](c, opRetireBackingServicePostgresReplica, request, id)
}

func (c *Client) ListOperations(appID string) ([]model.Operation, error) {
	return c.ListOperationsFiltered(listOperationsOptions{AppID: appID})
}

func (c *Client) ListOperationsWithDesiredState(appID string) ([]model.Operation, error) {
	return c.ListOperationsFiltered(listOperationsOptions{AppID: appID, IncludeDesired: true})
}

type listOperationsOptions struct {
	AppID          string
	TenantID       string
	ProjectID      string
	Types          []string
	Statuses       []string
	Limit          int
	IncludeDesired bool
}

func (c *Client) ListOperationsFiltered(opts listOperationsOptions) ([]model.Operation, error) {
	query := queryValues("app_id", opts.AppID, "tenant_id", opts.TenantID, "project_id", opts.ProjectID)
	for _, value := range opts.Types {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			query.Add("type", trimmed)
		}
	}
	for _, value := range opts.Statuses {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			query.Add("status", trimmed)
		}
	}
	setPositiveIntQuery(query, "limit", opts.Limit)
	setBoolTrueQuery(query, "include_desired", opts.IncludeDesired)
	return doOpenAPIQuery[[]model.Operation](c, opListOperations, query, nil)
}

func (c *Client) ListAuditEvents() ([]model.AuditEvent, error) {
	return c.ListAuditEventsByRequestID("")
}

func (c *Client) ListAuditEventsByRequestID(requestID string) ([]model.AuditEvent, error) {
	query := url.Values{}
	if requestID != "" {
		query.Set("request_id", requestID)
	}
	return doOpenAPIQuery[[]model.AuditEvent](c, opListAuditEvents, query, nil)
}

func (c *Client) ListAPIKeys() ([]model.APIKey, error) {
	return doOpenAPI[[]model.APIKey](c, opListAPIKeys, nil)
}

func (c *Client) CreateAPIKey(tenantID, label string, scopes []string) (apiKeySecretResponse, error) {
	request := map[string]any{
		"label":  strings.TrimSpace(label),
		"scopes": scopes,
	}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	return doOpenAPI[apiKeySecretResponse](c, opCreateAPIKey, request)
}

func (c *Client) PatchAPIKey(id string, request patchAPIKeyRequest) (model.APIKey, error) {
	return doOpenAPI[model.APIKey](c, opPatchAPIKey, request, id)
}

func (c *Client) RotateAPIKey(id string, request *rotateAPIKeyRequest) (apiKeySecretResponse, error) {
	var body any
	if request != nil {
		body = request
	}
	return doOpenAPI[apiKeySecretResponse](c, opRotateAPIKey, body, id)
}

func (c *Client) DisableAPIKey(id string) (model.APIKey, error) {
	return doOpenAPI[model.APIKey](c, opDisableAPIKey, nil, id)
}

func (c *Client) EnableAPIKey(id string) (model.APIKey, error) {
	return doOpenAPI[model.APIKey](c, opEnableAPIKey, nil, id)
}

func (c *Client) DeleteAPIKey(id string) (deleteAPIKeyResponse, error) {
	return doOpenAPI[deleteAPIKeyResponse](c, opDeleteAPIKey, nil, id)
}

func (c *Client) ListNodeKeys() ([]model.NodeKey, error) {
	return doOpenAPI[[]model.NodeKey](c, opListNodeKeys, nil)
}

func (c *Client) CreateNodeKey(tenantID, label string) (nodeKeySecretResponse, error) {
	request := map[string]any{}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(label); trimmed != "" {
		request["label"] = trimmed
	}
	var body any
	if len(request) > 0 {
		body = request
	}
	return doOpenAPI[nodeKeySecretResponse](c, opCreateNodeKey, body)
}

func (c *Client) GetNodeKeyUsages(id string) (nodeKeyUsagesResponse, error) {
	return doOpenAPI[nodeKeyUsagesResponse](c, opGetNodeKeyUsages, nil, id)
}

func (c *Client) RevokeNodeKey(id string) (revokeNodeKeyResponse, error) {
	return doOpenAPI[revokeNodeKeyResponse](c, opRevokeNodeKey, nil, id)
}

func (c *Client) GetRuntime(id string) (model.Runtime, error) {
	return doOpenAPIQueryField[model.Runtime](c, opGetRuntime, nil, nil, "runtime", id)
}

func (c *Client) CreateRuntime(request createRuntimeRequest) (runtimeCreateResponse, error) {
	return doOpenAPI[runtimeCreateResponse](c, opCreateRuntime, request)
}

func (c *Client) DeleteRuntime(id string) (runtimeDeleteResponse, error) {
	return doOpenAPI[runtimeDeleteResponse](c, opDeleteRuntime, nil, id)
}

func (c *Client) GetRuntimeSharing(id string) (runtimeSharingResponse, error) {
	return doOpenAPI[runtimeSharingResponse](c, opGetRuntimeSharing, nil, id)
}

func (c *Client) GrantRuntimeAccess(id, tenantID string) (model.RuntimeAccessGrant, error) {
	return doOpenAPI[model.RuntimeAccessGrant](c, opGrantRuntimeAccess, map[string]string{"tenant_id": strings.TrimSpace(tenantID)}, id)
}

func (c *Client) RevokeRuntimeAccess(id, tenantID string) (bool, error) {
	return doOpenAPI[bool](c, opRevokeRuntimeAccess, nil, id, tenantID)
}

func (c *Client) SetRuntimeAccessMode(id, accessMode string) (model.Runtime, error) {
	return doOpenAPI[model.Runtime](c, opSetRuntimeAccessMode, map[string]string{"access_mode": strings.TrimSpace(accessMode)}, id)
}

func (c *Client) SetRuntimePublicOffer(id string, request setRuntimePublicOfferRequest) (model.Runtime, error) {
	return doOpenAPI[model.Runtime](c, opSetRuntimePublicOffer, request, id)
}

func (c *Client) SetRuntimePoolMode(id, poolMode string) (runtimePoolModeResponse, error) {
	return doOpenAPI[runtimePoolModeResponse](c, opSetRuntimePoolMode, map[string]string{"pool_mode": strings.TrimSpace(poolMode)}, id)
}

func (c *Client) ListEnrollmentTokens(tenantID string) ([]model.EnrollmentToken, error) {
	return doOpenAPIQueryField[[]model.EnrollmentToken](c, opListEnrollmentTokens, queryValues("tenant_id", tenantID), nil, "enrollment_tokens")
}

func (c *Client) CreateEnrollmentToken(tenantID, label string, ttlSeconds int) (enrollmentTokenSecretResponse, error) {
	request := map[string]any{"ttl_seconds": ttlSeconds}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(label); trimmed != "" {
		request["label"] = trimmed
	}
	return doOpenAPI[enrollmentTokenSecretResponse](c, opCreateEnrollmentToken, request)
}

func (c *Client) ListClusterNodes() ([]model.ClusterNode, error) {
	return doOpenAPI[[]model.ClusterNode](c, opListClusterNodes, nil)
}

func (c *Client) ListClusterNodePolicies() ([]model.ClusterNodePolicyStatus, error) {
	return doOpenAPI[[]model.ClusterNodePolicyStatus](c, opListClusterNodePolicies, nil)
}

func (c *Client) GetClusterNodePolicy(nodeName string) (model.ClusterNodePolicyStatus, error) {
	return doOpenAPI[model.ClusterNodePolicyStatus](c, opGetClusterNodePolicy, nil, nodeName)
}

func (c *Client) GetClusterNodePolicyStatus() (model.ClusterNodePolicyStatusSummary, []model.ClusterNodePolicyStatus, error) {
	response, err := doOpenAPI[clusterNodePolicyStatusResponse](c, opGetClusterNodePolicyStatus, nil)
	if err != nil {
		return model.ClusterNodePolicyStatusSummary{}, nil, err
	}
	return response.Summary, response.NodePolicies, nil
}

func (c *Client) SetClusterNodePolicy(nodeName string, request setClusterNodePolicyRequest) (setClusterNodePolicyResponse, error) {
	return doOpenAPI[setClusterNodePolicyResponse](c, opSetClusterNodePolicy, request, nodeName)
}

func (c *Client) GetControlPlaneStatus() (model.ControlPlaneStatus, error) {
	return doOpenAPI[model.ControlPlaneStatus](c, opGetControlPlaneStatus, nil)
}

func (c *Client) GetSourceUpload(id string) (model.SourceUploadInspection, error) {
	return doOpenAPIQueryField[model.SourceUploadInspection](c, opGetSourceUpload, nil, nil, "source_upload", id)
}

func (c *Client) DownloadSourceUploadArchive(id, downloadToken string) (model.SourceUpload, []byte, error) {
	inspection, err := c.GetSourceUpload(id)
	if err != nil {
		return model.SourceUpload{}, nil, err
	}
	relative := opGetSourceUploadArchive.buildURL(queryValues("download_token", downloadToken), id)
	payload, err := c.doJSONRaw(opGetSourceUploadArchive.Method, relative, nil)
	if err != nil {
		return model.SourceUpload{}, nil, err
	}
	return inspection.Upload, payload, nil
}

func (c *Client) GetDiscoveryBundle() (model.DiscoveryBundle, error) {
	return doOpenAPI[model.DiscoveryBundle](c, opGetDiscoveryBundle, nil)
}

func (c *Client) ListNodeUpdaters() ([]model.NodeUpdater, error) {
	return doOpenAPI[[]model.NodeUpdater](c, opListNodeUpdaters, nil)
}

func (c *Client) ListNodeDeepHealthResults() ([]model.NodeDeepHealthResult, error) {
	return doOpenAPIQueryField[[]model.NodeDeepHealthResult](c, opListNodeDeepHealth, nil, nil, "results")
}

func (c *Client) GetNodeDeepHealthResult(nodeUpdaterID string) (model.NodeDeepHealthResult, error) {
	return doOpenAPI[model.NodeDeepHealthResult](c, opGetNodeDeepHealth, nil, nodeUpdaterID)
}

func (c *Client) ListNodeUpdateTasks(nodeUpdaterID, status string) ([]model.NodeUpdateTask, error) {
	return c.ListNodeUpdateTasksWithOptions(nodeUpdaterID, status, "", 0, true)
}

func (c *Client) ListNodeUpdateTasksWithOptions(nodeUpdaterID, status, taskID string, limit int, details bool) ([]model.NodeUpdateTask, error) {
	query := queryValues("details", fmt.Sprint(details), "task_id", taskID, "node_updater_id", nodeUpdaterID, "status", status)
	setPositiveIntQuery(query, "limit", limit)
	return doOpenAPIQuery[[]model.NodeUpdateTask](c, opListNodeUpdateTasks, query, nil)
}

func (c *Client) CreateNodeUpdateTask(request nodeUpdateTaskCreateRequest) (model.NodeUpdateTask, error) {
	return doOpenAPI[model.NodeUpdateTask](c, opCreateNodeUpdateTask, request)
}

func (c *Client) GetBilling(tenantID string) (model.TenantBillingSummary, error) {
	return doOpenAPIQuery[model.TenantBillingSummary](c, opGetBilling, queryValues("tenant_id", tenantID), nil)
}

func (c *Client) UpdateBilling(tenantID string, managedCap model.BillingResourceSpec) (model.TenantBillingSummary, error) {
	request := map[string]any{"managed_cap": managedCap}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	return doOpenAPI[model.TenantBillingSummary](c, opUpdateBilling, request)
}

func (c *Client) SetBillingBalance(tenantID string, balanceCents int64, note string) (model.TenantBillingSummary, error) {
	request := map[string]any{"balance_cents": balanceCents}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(note); trimmed != "" {
		request["note"] = trimmed
	}
	return doOpenAPI[model.TenantBillingSummary](c, opSetBillingBalance, request)
}

func (c *Client) TopUpBilling(tenantID string, amountCents int64, note string) (model.TenantBillingSummary, error) {
	request := map[string]any{"amount_cents": amountCents}
	if trimmed := strings.TrimSpace(tenantID); trimmed != "" {
		request["tenant_id"] = trimmed
	}
	if trimmed := strings.TrimSpace(note); trimmed != "" {
		request["note"] = trimmed
	}
	return doOpenAPI[model.TenantBillingSummary](c, opTopUpBilling, request)
}

func (c *Client) DeleteTenant(id string) (deleteTenantResponse, error) {
	return doOpenAPI[deleteTenantResponse](c, opDeleteTenant, nil, id)
}

func (c *Client) InspectGitHubTemplate(request inspectGitHubTemplateRequest) (inspectGitHubTemplateResponse, error) {
	return doOpenAPI[inspectGitHubTemplateResponse](c, opInspectGitHubTemplate, request)
}

func (c *Client) GetJoinClusterScript() (string, error) {
	httpReq, err := http.NewRequest(opJoinClusterInstallScript.Method, c.resolveURL(opJoinClusterInstallScript.Path), nil)
	if err != nil {
		return "", fmt.Errorf("build request: %w", err)
	}
	if strings.TrimSpace(c.token) != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}
	payload, err := c.do(httpReq)
	if err != nil {
		return "", err
	}
	return string(payload), nil
}
