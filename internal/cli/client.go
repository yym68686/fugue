package cli

//go:generate go run ../../cmd/fugue-openapi-gen -spec ../../openapi/openapi.yaml -cli-client-out ./client_openapi_gen.go

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	sourceUploadChunkRequestTimeout = 5 * time.Minute
	sourceUploadClientTimeout       = 6 * time.Minute
)

type Client struct {
	strictReferences         bool
	context                  context.Context
	baseURL                  string
	token                    string
	cookie                   string
	sourceUploadChunkTimeout time.Duration
	httpClient               *http.Client
	dataObjectHTTPClient     *http.Client
	observer                 requestObserver
	readRetryCount           int
	readRetryDelay           time.Duration
}

type clientOptions struct {
	StrictReferences         bool
	Context                  context.Context
	Cookie                   string
	Observer                 requestObserver
	RequireToken             bool
	RequestTimeout           time.Duration
	SourceUploadChunkTimeout time.Duration
	ReadRetryCount           int
	ReadRetryDelay           time.Duration
}

type importProjectRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type createAppRequest struct {
	TenantID    string           `json:"tenant_id,omitempty"`
	ProjectID   string           `json:"project_id,omitempty"`
	Name        string           `json:"name,omitempty"`
	Description string           `json:"description,omitempty"`
	Spec        model.AppSpec    `json:"spec"`
	Source      *model.AppSource `json:"source,omitempty"`
}

type importGitHubPersistentStorageSeedFile struct {
	Service     string `json:"service"`
	Path        string `json:"path"`
	SeedContent string `json:"seed_content"`
}

type importUploadRequest struct {
	AppID                    string                                            `json:"app_id,omitempty"`
	TenantID                 string                                            `json:"tenant_id,omitempty"`
	ProjectID                string                                            `json:"project_id,omitempty"`
	Project                  *importProjectRequest                             `json:"project,omitempty"`
	SourceDir                string                                            `json:"source_dir,omitempty"`
	Name                     string                                            `json:"name,omitempty"`
	Description              string                                            `json:"description,omitempty"`
	BuildStrategy            string                                            `json:"build_strategy,omitempty"`
	RuntimeID                string                                            `json:"runtime_id,omitempty"`
	Replicas                 int                                               `json:"replicas,omitempty"`
	NetworkMode              string                                            `json:"network_mode,omitempty"`
	ServicePort              int                                               `json:"service_port,omitempty"`
	DockerfilePath           string                                            `json:"dockerfile_path,omitempty"`
	BuildContextDir          string                                            `json:"build_context_dir,omitempty"`
	Env                      map[string]string                                 `json:"env,omitempty"`
	ServiceEnv               map[string]map[string]string                      `json:"service_env,omitempty"`
	ServicePersistentStorage map[string]model.ServicePersistentStorageOverride `json:"service_persistent_storage,omitempty"`
	ConfigContent            string                                            `json:"config_content,omitempty"`
	Files                    []model.AppFile                                   `json:"files,omitempty"`
	StartupCommand           *string                                           `json:"startup_command,omitempty"`
	PersistentStorage        *model.AppPersistentStorageSpec                   `json:"persistent_storage,omitempty"`
	Postgres                 *model.AppPostgresSpec                            `json:"postgres,omitempty"`
	ClearFiles               bool                                              `json:"clear_files,omitempty"`
	ReplaceSource            bool                                              `json:"replace_source,omitempty"`
	UpdateExisting           bool                                              `json:"update_existing,omitempty"`
	DeleteMissing            bool                                              `json:"delete_missing,omitempty"`
	DryRun                   bool                                              `json:"dry_run,omitempty"`
}

type importGitHubRequest struct {
	TenantID                   string                                            `json:"tenant_id,omitempty"`
	ProjectID                  string                                            `json:"project_id,omitempty"`
	Project                    *importProjectRequest                             `json:"project,omitempty"`
	RepoURL                    string                                            `json:"repo_url,omitempty"`
	RepoVisibility             string                                            `json:"repo_visibility,omitempty"`
	RepoAuthToken              string                                            `json:"repo_auth_token,omitempty"`
	Branch                     string                                            `json:"branch,omitempty"`
	SourceDir                  string                                            `json:"source_dir,omitempty"`
	Name                       string                                            `json:"name,omitempty"`
	Description                string                                            `json:"description,omitempty"`
	BuildStrategy              string                                            `json:"build_strategy,omitempty"`
	RuntimeID                  string                                            `json:"runtime_id,omitempty"`
	Replicas                   int                                               `json:"replicas,omitempty"`
	NetworkMode                string                                            `json:"network_mode,omitempty"`
	ServicePort                int                                               `json:"service_port,omitempty"`
	DockerfilePath             string                                            `json:"dockerfile_path,omitempty"`
	BuildContextDir            string                                            `json:"build_context_dir,omitempty"`
	Env                        map[string]string                                 `json:"env,omitempty"`
	ServiceEnv                 map[string]map[string]string                      `json:"service_env,omitempty"`
	ServicePersistentStorage   map[string]model.ServicePersistentStorageOverride `json:"service_persistent_storage,omitempty"`
	ConfigContent              string                                            `json:"config_content,omitempty"`
	Files                      []model.AppFile                                   `json:"files,omitempty"`
	StartupCommand             *string                                           `json:"startup_command,omitempty"`
	PersistentStorage          *model.AppPersistentStorageSpec                   `json:"persistent_storage,omitempty"`
	PersistentStorageSeedFiles []importGitHubPersistentStorageSeedFile           `json:"persistent_storage_seed_files,omitempty"`
	Postgres                   *model.AppPostgresSpec                            `json:"postgres,omitempty"`
	IdempotencyKey             string                                            `json:"idempotency_key,omitempty"`
	UpdateExisting             bool                                              `json:"update_existing,omitempty"`
	DeleteMissing              bool                                              `json:"delete_missing,omitempty"`
	DryRun                     bool                                              `json:"dry_run,omitempty"`
}

type importGitHubIdempotency struct {
	Key      string `json:"key"`
	Status   string `json:"status"`
	Replayed bool   `json:"replayed,omitempty"`
}

type importGitHubResponse struct {
	App               *model.App                `json:"app,omitempty"`
	Operation         *model.Operation          `json:"operation,omitempty"`
	Apps              []model.App               `json:"apps,omitempty"`
	Operations        []model.Operation         `json:"operations,omitempty"`
	Plan              *model.TopologyDeployPlan `json:"plan,omitempty"`
	ComposeStack      map[string]any            `json:"compose_stack,omitempty"`
	FugueManifest     map[string]any            `json:"fugue_manifest,omitempty"`
	Idempotency       *importGitHubIdempotency  `json:"idempotency,omitempty"`
	RequestInProgress bool                      `json:"request_in_progress,omitempty"`
}

type importUploadResponse struct {
	App           *model.App                `json:"app,omitempty"`
	Operation     *model.Operation          `json:"operation,omitempty"`
	Apps          []model.App               `json:"apps,omitempty"`
	Operations    []model.Operation         `json:"operations,omitempty"`
	Plan          *model.TopologyDeployPlan `json:"plan,omitempty"`
	ComposeStack  map[string]any            `json:"compose_stack,omitempty"`
	FugueManifest map[string]any            `json:"fugue_manifest,omitempty"`
}

type importImageRequest struct {
	TenantID          string                          `json:"tenant_id,omitempty"`
	ProjectID         string                          `json:"project_id,omitempty"`
	Project           *importProjectRequest           `json:"project,omitempty"`
	ImageRef          string                          `json:"image_ref,omitempty"`
	Name              string                          `json:"name,omitempty"`
	Description       string                          `json:"description,omitempty"`
	RuntimeID         string                          `json:"runtime_id,omitempty"`
	Replicas          int                             `json:"replicas,omitempty"`
	NetworkMode       string                          `json:"network_mode,omitempty"`
	ServicePort       int                             `json:"service_port,omitempty"`
	Env               map[string]string               `json:"env,omitempty"`
	ConfigContent     string                          `json:"config_content,omitempty"`
	Files             []model.AppFile                 `json:"files,omitempty"`
	StartupCommand    *string                         `json:"startup_command,omitempty"`
	PersistentStorage *model.AppPersistentStorageSpec `json:"persistent_storage,omitempty"`
	Postgres          *model.AppPostgresSpec          `json:"postgres,omitempty"`
}

type importImageResponse struct {
	App       model.App       `json:"app"`
	Operation model.Operation `json:"operation"`
}

type buildLogsResponse struct {
	OperationID     string                  `json:"operation_id"`
	OperationStatus string                  `json:"operation_status"`
	JobName         string                  `json:"job_name"`
	Available       bool                    `json:"available"`
	Source          string                  `json:"source"`
	Logs            string                  `json:"logs"`
	Summary         string                  `json:"summary,omitempty"`
	BuildStrategy   string                  `json:"build_strategy"`
	ErrorMessage    string                  `json:"error_message"`
	ResultMessage   string                  `json:"result_message"`
	LastUpdatedAt   time.Time               `json:"last_updated_at"`
	CompletedAt     *time.Time              `json:"completed_at,omitempty"`
	StartedAt       *time.Time              `json:"started_at,omitempty"`
	ArtifactSummary *appBuildArtifactReport `json:"artifact_summary,omitempty"`
}

type runtimeLogsOptions struct {
	Component string
	Pod       string
	TailLines int
	Previous  bool
	Grep      string
}

type runtimeLogsResponse struct {
	Component string   `json:"component"`
	Namespace string   `json:"namespace"`
	Selector  string   `json:"selector"`
	Container string   `json:"container"`
	Pods      []string `json:"pods"`
	Logs      string   `json:"logs"`
	Warnings  []string `json:"warnings"`
}

type restartAppResponse struct {
	DesiredSpecHash string          `json:"desired_spec_hash,omitempty"`
	Operation       model.Operation `json:"operation"`
	RestartToken    string          `json:"restart_token"`
}

type operationResponse struct {
	Operation model.Operation `json:"operation"`
}

type appResourceRecommendationResponse struct {
	Recommendation model.AppRightSizingRecommendation `json:"recommendation"`
}

type appResourceRecommendationApplyResponse struct {
	Recommendation model.AppRightSizingRecommendation `json:"recommendation"`
	AlreadyCurrent bool                               `json:"already_current"`
	Operation      *model.Operation                   `json:"operation,omitempty"`
}

type appEnvResponse struct {
	Env            map[string]string     `json:"env"`
	Entries        []model.AppEnvEntry   `json:"entries,omitempty"`
	AlreadyCurrent bool                  `json:"already_current,omitempty"`
	Operation      *model.Operation      `json:"operation,omitempty"`
	ReleaseAttempt *model.ReleaseAttempt `json:"release_attempt,omitempty"`
}

type appFilesResponse struct {
	Files          []model.AppFile  `json:"files"`
	AlreadyCurrent bool             `json:"already_current,omitempty"`
	Operation      *model.Operation `json:"operation,omitempty"`
}

type appImageTrackingResponse struct {
	AppID    string                  `json:"app_id"`
	Tracking *model.AppImageTracking `json:"tracking,omitempty"`
}

type appImageTrackingHistoryResponse struct {
	AppID    string                        `json:"app_id"`
	Tracking *model.AppImageTracking       `json:"tracking,omitempty"`
	Checks   []model.AppImageTrackingCheck `json:"checks"`
}

type appImageTrackingDiagnosis struct {
	Category         string                        `json:"category"`
	Summary          string                        `json:"summary"`
	Hint             string                        `json:"hint,omitempty"`
	AppID            string                        `json:"app_id"`
	Tracking         *model.AppImageTracking       `json:"tracking,omitempty"`
	LatestCheck      *model.AppImageTrackingCheck  `json:"latest_check,omitempty"`
	RecentChecks     []model.AppImageTrackingCheck `json:"recent_checks"`
	RemoteDigest     string                        `json:"remote_digest,omitempty"`
	CurrentAppDigest string                        `json:"current_app_digest,omitempty"`
	ActiveOperation  *model.Operation              `json:"active_operation,omitempty"`
	Evidence         []string                      `json:"evidence"`
	Warnings         []string                      `json:"warnings"`
}

type appImageTrackingDiagnosisResponse struct {
	AppID     string                    `json:"app_id"`
	Diagnosis appImageTrackingDiagnosis `json:"diagnosis"`
}

type appImageSyncResponse struct {
	AppID          string                  `json:"app_id"`
	Tracking       *model.AppImageTracking `json:"tracking,omitempty"`
	Operation      *model.Operation        `json:"operation,omitempty"`
	ReleaseAttempt *model.ReleaseAttempt   `json:"release_attempt,omitempty"`
	Digest         string                  `json:"digest,omitempty"`
	Changed        bool                    `json:"changed"`
	AlreadyCurrent bool                    `json:"already_current"`
	RolloutPending bool                    `json:"rollout_pending,omitempty"`
	AppPhase       string                  `json:"app_phase,omitempty"`
	Message        string                  `json:"message,omitempty"`
}

type appDomainAvailability struct {
	Input     string `json:"input,omitempty"`
	Hostname  string `json:"hostname,omitempty"`
	Valid     bool   `json:"valid"`
	Available bool   `json:"available"`
	Current   bool   `json:"current"`
	Reason    string `json:"reason,omitempty"`
}

type appDomainPutResponse struct {
	Domain         model.AppDomain       `json:"domain"`
	Availability   appDomainAvailability `json:"availability"`
	AlreadyCurrent bool                  `json:"already_current"`
}

type appDomainVerifyResponse struct {
	Domain   model.AppDomain `json:"domain"`
	Verified bool            `json:"verified"`
}

type appDomainDNSObservation struct {
	Verified      bool     `json:"verified"`
	RecordKind    string   `json:"record_kind,omitempty"`
	CNAME         string   `json:"cname,omitempty"`
	MatchedTarget string   `json:"matched_target,omitempty"`
	HostIPs       []string `json:"host_ips,omitempty"`
	TargetIPs     []string `json:"target_ips,omitempty"`
	Message       string   `json:"message,omitempty"`
}

type appDomainTLSCertificateSummary struct {
	Present               bool       `json:"present"`
	CertificateSHA256     string     `json:"certificate_sha256,omitempty"`
	NotAfter              *time.Time `json:"not_after,omitempty"`
	IssuerStorage         string     `json:"issuer_storage,omitempty"`
	UploadedByEdgeID      string     `json:"uploaded_by_edge_id,omitempty"`
	UploadedByEdgeGroupID string     `json:"uploaded_by_edge_group_id,omitempty"`
	UpdatedAt             *time.Time `json:"updated_at,omitempty"`
}

type appDomainDiagnosticCheck struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Message    string `json:"message,omitempty"`
	Repairable bool   `json:"repairable,omitempty"`
}

type appDomainDiagnosis struct {
	Domain               model.AppDomain                `json:"domain"`
	DNSTargets           []string                       `json:"dns_targets"`
	DNSObservation       appDomainDNSObservation        `json:"dns_observation"`
	SharedTLSCertificate appDomainTLSCertificateSummary `json:"shared_tls_certificate"`
	Checks               []appDomainDiagnosticCheck     `json:"checks"`
	RecommendedActions   []string                       `json:"recommended_actions,omitempty"`
}

type appDomainDiagnosisResponse struct {
	Diagnosis appDomainDiagnosis `json:"diagnosis"`
}

type appDomainRepairResponse struct {
	Domain    model.AppDomain    `json:"domain"`
	Diagnosis appDomainDiagnosis `json:"diagnosis"`
}

type appDomainRepairRequest struct {
	Hostname    string `json:"hostname"`
	DNSMode     string `json:"dns_mode,omitempty"`
	DNSZoneID   string `json:"dns_zone_id,omitempty"`
	DNSRecordID string `json:"dns_record_id,omitempty"`
	Overwrite   bool   `json:"overwrite,omitempty"`
}

type appDomainMutationRequest struct {
	Hostname    string `json:"hostname"`
	DNSMode     string `json:"dns_mode,omitempty"`
	DNSZoneID   string `json:"dns_zone_id,omitempty"`
	DNSRecordID string `json:"dns_record_id,omitempty"`
	Overwrite   bool   `json:"overwrite,omitempty"`
}

type appFilesystemEntry struct {
	Name        string    `json:"name"`
	Path        string    `json:"path"`
	Kind        string    `json:"kind"`
	Size        int64     `json:"size"`
	Mode        int32     `json:"mode,omitempty"`
	ModifiedAt  time.Time `json:"modified_at"`
	HasChildren bool      `json:"has_children"`
}

type appFilesystemTreeResponse struct {
	Component     string               `json:"component"`
	Pod           string               `json:"pod"`
	Path          string               `json:"path"`
	Depth         int                  `json:"depth"`
	WorkspaceRoot string               `json:"workspace_root"`
	Entries       []appFilesystemEntry `json:"entries"`
}

type appFilesystemFileResponse struct {
	Component     string    `json:"component"`
	Pod           string    `json:"pod"`
	Path          string    `json:"path"`
	WorkspaceRoot string    `json:"workspace_root"`
	Content       string    `json:"content"`
	Encoding      string    `json:"encoding"`
	Size          int64     `json:"size"`
	Mode          int32     `json:"mode"`
	ModifiedAt    time.Time `json:"modified_at"`
	Truncated     bool      `json:"truncated"`
}

type appFilesystemMutationResponse struct {
	Component     string     `json:"component"`
	Pod           string     `json:"pod"`
	Path          string     `json:"path"`
	WorkspaceRoot string     `json:"workspace_root"`
	Kind          string     `json:"kind,omitempty"`
	Size          int64      `json:"size,omitempty"`
	Mode          int32      `json:"mode,omitempty"`
	ModifiedAt    *time.Time `json:"modified_at,omitempty"`
	Deleted       bool       `json:"deleted,omitempty"`
}

type appDeleteResponse struct {
	Operation       *model.Operation `json:"operation,omitempty"`
	AlreadyDeleting bool             `json:"already_deleting,omitempty"`
}

type apiError struct {
	Error     string         `json:"error"`
	Code      string         `json:"code,omitempty"`
	Category  string         `json:"category,omitempty"`
	Retryable bool           `json:"retryable,omitempty"`
	Details   map[string]any `json:"details,omitempty"`
}

type apiServerError struct {
	StatusCode int
	Response   apiError
	Headers    http.Header
}

func (e *apiServerError) Error() string {
	if e == nil {
		return ""
	}
	if message := strings.TrimSpace(e.Response.Error); message != "" {
		return message
	}
	return fmt.Sprintf("request failed: status=%d", e.StatusCode)
}

func (e *apiServerError) IsRetryable() bool {
	return e != nil && e.Response.Retryable
}

type authContextResponse struct {
	Capabilities struct {
		AppActionReceipts bool `json:"app_action_receipts"`
	} `json:"capabilities"`
	Principal authPrincipalContext `json:"principal"`
}

type authPrincipalContext struct {
	ActorType     string   `json:"actor_type"`
	ActorID       string   `json:"actor_id"`
	TenantID      string   `json:"tenant_id,omitempty"`
	ProjectID     string   `json:"project_id,omitempty"`
	AppID         string   `json:"app_id,omitempty"`
	Scopes        []string `json:"scopes"`
	PlatformAdmin bool     `json:"platform_admin"`
}

func NewClient(baseURL, token string) (*Client, error) {
	return newClientWithOptions(baseURL, token, clientOptions{RequireToken: true})
}

func newClientWithOptions(baseURL, token string, opts clientOptions) (*Client, error) {
	baseURL = strings.TrimSpace(baseURL)
	token = strings.TrimSpace(token)
	if baseURL == "" {
		return nil, fmt.Errorf("base url is required; pass --base-url or set FUGUE_BASE_URL/FUGUE_API_URL")
	}
	if opts.RequireToken && token == "" {
		return nil, fmt.Errorf("API key is required; run `fugue auth login --token <key>`, pass --token, or set FUGUE_API_KEY, FUGUE_TOKEN, or FUGUE_BOOTSTRAP_KEY")
	}
	if !opts.RequireToken && token == "" && strings.TrimSpace(opts.Cookie) == "" {
		return nil, fmt.Errorf("either an API key or cookie is required")
	}
	if _, err := url.Parse(baseURL); err != nil {
		return nil, fmt.Errorf("parse base url %q: %w", baseURL, err)
	}
	timeout := opts.RequestTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	sourceUploadChunkTimeout := opts.SourceUploadChunkTimeout
	if sourceUploadChunkTimeout <= 0 {
		sourceUploadChunkTimeout = sourceUploadChunkRequestTimeout
	}
	readRetryCount := opts.ReadRetryCount
	if readRetryCount == 0 {
		readRetryCount = 2
	}
	if readRetryCount < 0 {
		readRetryCount = 0
	}
	readRetryDelay := opts.ReadRetryDelay
	if readRetryDelay <= 0 {
		readRetryDelay = 250 * time.Millisecond
	}
	return &Client{
		strictReferences:         opts.StrictReferences,
		context:                  opts.Context,
		baseURL:                  strings.TrimRight(baseURL, "/"),
		token:                    token,
		cookie:                   strings.TrimSpace(opts.Cookie),
		sourceUploadChunkTimeout: sourceUploadChunkTimeout,
		httpClient: &http.Client{
			Timeout: timeout,
		},
		dataObjectHTTPClient: newDataObjectHTTPClient(),
		observer:             opts.Observer,
		readRetryCount:       readRetryCount,
		readRetryDelay:       readRetryDelay,
	}, nil
}

func (c *Client) ListTenants() ([]model.Tenant, error) {
	return doOpenAPI[[]model.Tenant](c, opListTenants, nil)
}

func (c *Client) GetAuthContext() (authContextResponse, error) {
	return doOpenAPI[authContextResponse](c, opGetAuthContext, nil)
}

func (c *Client) ListProjects(tenantID string) ([]model.Project, error) {
	return doOpenAPIQuery[[]model.Project](c, opListProjects, queryValues("tenant_id", tenantID), nil)
}

func (c *Client) ListApps() ([]model.App, error) {
	return c.ListAppsWithLiveStatus(true)
}

func (c *Client) ListAppsWithLiveStatus(includeLiveStatus bool) ([]model.App, error) {
	return c.ListAppsWithOptions(listAppsOptions{
		IncludeLiveStatus:    includeLiveStatus,
		IncludeResourceUsage: true,
	})
}

type listAppsOptions struct {
	IncludeLiveStatus    bool
	IncludeResourceUsage bool
	TenantID             string
	ProjectID            string
	Query                string
	Domain               string
	SourceRef            string
}

func (c *Client) ListAppsWithOptions(options listAppsOptions) ([]model.App, error) {
	values := queryValues(
		"include_live_status", fmt.Sprintf("%t", options.IncludeLiveStatus),
		"include_resource_usage", fmt.Sprintf("%t", options.IncludeResourceUsage),
		"tenant_id", options.TenantID,
		"project_id", options.ProjectID,
		"q", options.Query,
		"domain", options.Domain,
		"source_ref", options.SourceRef,
	)
	return doOpenAPIQueryField[[]model.App](c, opListApps, values, nil, "apps")
}

func (c *Client) SearchResources(query string, types []string, limit int) (model.SearchResponse, error) {
	values := url.Values{}
	values.Set("q", strings.TrimSpace(query))
	if len(types) > 0 {
		normalized := make([]string, 0, len(types))
		for _, value := range types {
			if value = strings.TrimSpace(value); value != "" {
				normalized = append(normalized, value)
			}
		}
		if len(normalized) > 0 {
			values.Set("types", strings.Join(normalized, ","))
		}
	}
	setPositiveIntQuery(values, "limit", limit)
	return doOpenAPIQuery[model.SearchResponse](c, opSearchResources, values, nil)
}

func (c *Client) CreateApp(request createAppRequest) (model.App, error) {
	return doOpenAPIQueryField[model.App](c, opCreateApp, nil, request, "app")
}

func (c *Client) ListRuntimes() ([]model.Runtime, error) {
	return doOpenAPI[[]model.Runtime](c, opListRuntimes, nil)
}

func (c *Client) ImportUpload(req importUploadRequest, archiveName string, archiveBytes []byte) (importUploadResponse, error) {
	var response importUploadResponse
	if err := c.doMultipartJSONWithTimeout(opImportUploadApp.Path, req, archiveName, archiveBytes, &response, sourceUploadClientTimeout); err != nil {
		return importUploadResponse{}, err
	}
	return response, nil
}

func (c *Client) InspectUploadTemplate(req importUploadRequest, archiveName string, archiveBytes []byte) (inspectUploadTemplateResponse, error) {
	var response inspectUploadTemplateResponse
	if err := c.doMultipartJSONWithTimeout(opInspectUploadTemplate.Path, req, archiveName, archiveBytes, &response, sourceUploadClientTimeout); err != nil {
		return inspectUploadTemplateResponse{}, err
	}
	return response, nil
}

func (c *Client) doMultipartJSON(relativePath string, requestBody any, archiveName string, archiveBytes []byte, responseBody any) error {
	return c.doMultipartJSONWithFileField(relativePath, requestBody, "archive", archiveName, archiveBytes, responseBody)
}

func (c *Client) doMultipartJSONWithTimeout(relativePath string, requestBody any, archiveName string, archiveBytes []byte, responseBody any, timeout time.Duration) error {
	if timeout <= 0 || c == nil || c.httpClient == nil {
		return c.doMultipartJSON(relativePath, requestBody, archiveName, archiveBytes, responseBody)
	}
	scoped := *c
	httpClient := *c.httpClient
	httpClient.Timeout = timeout
	scoped.httpClient = &httpClient
	return scoped.doMultipartJSON(relativePath, requestBody, archiveName, archiveBytes, responseBody)
}

func (c *Client) doMultipartJSONWithFileField(relativePath string, requestBody any, fileFieldName, fileName string, fileBytes []byte, responseBody any) error {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)

	requestJSON, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}
	if err := writer.WriteField("request", string(requestJSON)); err != nil {
		return fmt.Errorf("write request field: %w", err)
	}
	part, err := writer.CreateFormFile(strings.TrimSpace(fileFieldName), fileName)
	if err != nil {
		return fmt.Errorf("create %s field: %w", strings.TrimSpace(fileFieldName), err)
	}
	if _, err := part.Write(fileBytes); err != nil {
		return fmt.Errorf("write %s field: %w", strings.TrimSpace(fileFieldName), err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("close multipart writer: %w", err)
	}

	httpReq, err := http.NewRequest(http.MethodPost, c.resolveURL(relativePath), &body)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	httpReq.Header.Set("Content-Type", writer.FormDataContentType())

	response, err := c.doWithResponse(httpReq)
	if err != nil {
		return err
	}
	if responseBody == nil {
		return nil
	}
	if err := json.Unmarshal(response.Payload, responseBody); err != nil {
		return &httpResponseError{err: fmt.Errorf("decode response: %w", err), status: response.StatusCode, headers: response.Headers}
	}
	return nil
}

func (c *Client) ImportGitHub(req importGitHubRequest) (importGitHubResponse, error) {
	return doOpenAPI[importGitHubResponse](c, opImportGitHubApp, req)
}

func (c *Client) ImportImage(req importImageRequest) (importImageResponse, error) {
	return doOpenAPI[importImageResponse](c, opImportImageApp, req)
}

func (c *Client) GetOperation(id string) (model.Operation, error) {
	return doOpenAPI[model.Operation](c, opGetOperation, nil, id)
}

func (c *Client) CancelOperation(id, message string) (model.Operation, error) {
	req := map[string]string{}
	if trimmed := strings.TrimSpace(message); trimmed != "" {
		req["message"] = trimmed
	}
	return doOpenAPI[model.Operation](c, opCancelOperation, req, id)
}

func (c *Client) GetOperationDiagnosis(id string) (model.OperationDiagnosis, error) {
	return doOpenAPI[model.OperationDiagnosis](c, opGetOperationDiagnosis, nil, id)
}

func (c *Client) GetOperationEvidence(id string, includePayload bool) ([]model.OperationEvidence, error) {
	q := url.Values{}
	setBoolTrueQuery(q, "include_payload", includePayload)
	return doOpenAPIQuery[[]model.OperationEvidence](c, opGetOperationEvidence, q, nil, id)
}

func (c *Client) GetOperationTimeline(id string, includePayload bool) ([]model.OperationTimelineEntry, error) {
	q := url.Values{}
	setBoolTrueQuery(q, "include_payload", includePayload)
	return doOpenAPIQuery[[]model.OperationTimelineEntry](c, opGetOperationTimeline, q, nil, id)
}

func (c *Client) GetOperationDebugBundleZip(id string) ([]byte, error) {
	return c.doJSONRaw(opGetOperationDebugBundle.Method, opGetOperationDebugBundle.buildURL(queryValues("format", "zip"), id), nil)
}

func (c *Client) GetOperationDebugBundle(id string) (model.OperationDebugBundle, error) {
	return doOpenAPI[model.OperationDebugBundle](c, opGetOperationDebugBundle, nil, id)
}

func (c *Client) TryGetOperationDiagnosis(id string) (*model.OperationDiagnosis, error) {
	return tryOpenAPI[model.OperationDiagnosis](c, opGetOperationDiagnosis, nil, id)
}

func (c *Client) GetApp(id string) (model.App, error) {
	return doOpenAPIQuery[model.App](c, opGetApp, queryValues("include_live_status", "true"), nil, id)
}

func (c *Client) TryGetApp(id string) (*model.App, error) {
	return tryOpenAPI[model.App](c, opGetApp, nil, id)
}

func (c *Client) RestartApp(id string) (restartAppResponse, error) {
	return doOpenAPI[restartAppResponse](c, opRestartApp, nil, id)
}

func (c *Client) ScaleApp(id string, replicas int) (operationResponse, error) {
	return doOpenAPI[operationResponse](c, opScaleApp, map[string]int{"replicas": replicas}, id)
}

func (c *Client) ScaleAppForSpec(id string, replicas int, specHash string, idempotencyKey ...string) (operationResponse, error) {
	key := ""
	hasKey := len(idempotencyKey) > 0
	if hasKey {
		key = idempotencyKey[0]
	}
	return doOpenAPIWithSpecPrecondition[operationResponse](c, opScaleApp, map[string]int{"replicas": replicas}, specHash, key, hasKey, id)
}

func doOpenAPIWithSpecPrecondition[T any](c *Client, op openAPIEndpoint, requestBody any, specHash, idempotencyKey string, includeIdempotencyKey bool, pathArgs ...string) (T, error) {
	var response T
	req, err := c.newJSONRequest(op.Method, op.buildPath(pathArgs...), requestBody)
	if err != nil {
		return response, err
	}
	req.Header.Set("If-Match", `"`+strings.TrimSpace(specHash)+`"`)
	if includeIdempotencyKey {
		req.Header.Set("Idempotency-Key", idempotencyKey)
		req.GetBody = nil
	}
	raw, err := c.do(req)
	if err != nil {
		return response, err
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return response, err
	}
	return response, nil
}

func (c *Client) MigrateApp(id, targetRuntimeID string) (operationResponse, error) {
	return doOpenAPI[operationResponse](c, opMigrateApp, map[string]string{"target_runtime_id": strings.TrimSpace(targetRuntimeID)}, id)
}

func (c *Client) MigrateAppWithOfflineStorage(id, targetRuntimeID, storageClass string) (operationResponse, error) {
	return doOpenAPI[operationResponse](c, opMigrateApp, map[string]any{"target_runtime_id": targetRuntimeID, "offline_storage_class_name": storageClass}, id)
}

func (c *Client) MigrateAppWithOfflineStorageDryRun(id, targetRuntimeID, storageClass string) (model.AppMoveDryRunResponse, error) {
	return doOpenAPI[model.AppMoveDryRunResponse](c, opMigrateApp, map[string]any{"target_runtime_id": targetRuntimeID, "offline_storage_class_name": storageClass, "dry_run": true}, id)
}

func (c *Client) MigrateAppDryRun(id, targetRuntimeID string) (model.AppMoveDryRunResponse, error) {
	return doOpenAPI[model.AppMoveDryRunResponse](c, opMigrateApp, map[string]any{"target_runtime_id": strings.TrimSpace(targetRuntimeID), "dry_run": true}, id)
}

func (c *Client) GetAppDatabaseStatus(id string) (model.ManagedPostgresStatusResponse, error) {
	return doOpenAPI[model.ManagedPostgresStatusResponse](c, opGetAppDatabaseStatus, nil, id)
}

func (c *Client) DeleteApp(id string) (appDeleteResponse, error) {
	return c.deleteApp(id, false)
}

func (c *Client) DeleteAppForce(id string) (appDeleteResponse, error) {
	return c.deleteApp(id, true)
}

func (c *Client) GetAppResourceRecommendation(id string, windowHours, minSamples int) (appResourceRecommendationResponse, error) {
	query := url.Values{}
	setPositiveIntQuery(query, "window_hours", windowHours)
	setPositiveIntQuery(query, "min_samples", minSamples)
	return doOpenAPIEnvelopeQuery[appResourceRecommendationResponse](c, opGetAppResourceRecommendation, query, nil, id)
}

func (c *Client) ApplyAppResourceRecommendation(id string, windowHours, minSamples int) (appResourceRecommendationApplyResponse, error) {
	req := map[string]int{}
	if windowHours > 0 {
		req["window_hours"] = windowHours
	}
	if minSamples > 0 {
		req["min_samples"] = minSamples
	}
	return doOpenAPI[appResourceRecommendationApplyResponse](c, opApplyAppResourceRecommendation, req, id)
}

func (c *Client) deleteApp(id string, force bool) (appDeleteResponse, error) {
	query := url.Values{}
	setBoolTrueQuery(query, "force", force)
	return doOpenAPIQuery[appDeleteResponse](c, opDeleteApp, query, nil, id)
}

func (c *Client) GetAppEnv(id string) (appEnvResponse, error) {
	return doOpenAPI[appEnvResponse](c, opGetAppEnv, nil, id)
}

func (c *Client) PatchAppEnv(id string, set map[string]string, deleted []string) (appEnvResponse, error) {
	req := map[string]any{}
	if len(set) > 0 {
		req["set"] = set
	}
	if len(deleted) > 0 {
		req["delete"] = deleted
	}
	return doOpenAPI[appEnvResponse](c, opPatchAppEnv, req, id)
}

func (c *Client) GetAppFiles(id string) (appFilesResponse, error) {
	return doOpenAPI[appFilesResponse](c, opGetAppFiles, nil, id)
}

func (c *Client) UpsertAppFiles(id string, files []model.AppFile) (appFilesResponse, error) {
	return doOpenAPI[appFilesResponse](c, opUpsertAppFiles, map[string]any{"files": files}, id)
}

func (c *Client) DeleteAppFiles(id string, paths []string) (appFilesResponse, error) {
	query := url.Values{}
	for _, filePath := range paths {
		if filePath = strings.TrimSpace(filePath); filePath != "" {
			query.Add("path", filePath)
		}
	}
	return doOpenAPIQuery[appFilesResponse](c, opDeleteAppFiles, query, nil, id)
}

func (c *Client) ListAppDomains(id string) ([]model.AppDomain, error) {
	return doOpenAPI[[]model.AppDomain](c, opListAppDomains, nil, id)
}

func (c *Client) GetAppDomainAvailability(id, hostname string) (appDomainAvailability, error) {
	return doOpenAPIQuery[appDomainAvailability](c, opGetAppDomainAvailability, queryValues("hostname", hostname), nil, id)
}

func (c *Client) PutAppDomain(id, hostname string, req appDomainMutationRequest) (appDomainPutResponse, error) {
	req.Hostname = strings.TrimSpace(hostname)
	return doOpenAPI[appDomainPutResponse](c, opPutAppDomain, req, id)
}

func (c *Client) VerifyAppDomain(id, hostname string, req appDomainMutationRequest) (appDomainVerifyResponse, error) {
	req.Hostname = strings.TrimSpace(hostname)
	return doOpenAPI[appDomainVerifyResponse](c, opVerifyAppDomain, req, id)
}

func (c *Client) GetAppDomainDiagnosis(id, hostname string) (appDomainDiagnosisResponse, error) {
	return doOpenAPIEnvelopeQuery[appDomainDiagnosisResponse](c, opGetAppDomainDiagnosis, queryValues("hostname", hostname), nil, id)
}

func (c *Client) RepairAppDomain(id, hostname string, req appDomainRepairRequest) (appDomainRepairResponse, error) {
	req.Hostname = strings.TrimSpace(hostname)
	return doOpenAPI[appDomainRepairResponse](c, opRepairAppDomain, req, id)
}

func (c *Client) DeleteAppDomain(id, hostname string) (model.AppDomain, error) {
	return doOpenAPIQuery[model.AppDomain](c, opDeleteAppDomain, queryValues("hostname", hostname), nil, id)
}

func doFilesystemOpenAPI[T any](c *Client, op openAPIEndpoint, query url.Values, body any, pathArgs ...string) (T, error) {
	var response T
	if err := c.doFilesystemJSON(op.Method, op.buildURL(query, pathArgs...), body, &response); err != nil {
		var zero T
		return zero, err
	}
	return response, nil
}

func (c *Client) GetAppFilesystemTree(id, component, requestPath, pod string) (appFilesystemTreeResponse, error) {
	query := queryValues("component", component, "path", requestPath, "pod", pod)
	return doFilesystemOpenAPI[appFilesystemTreeResponse](c, opGetAppFilesystemTree, query, nil, id)
}

func (c *Client) GetAppFilesystemFile(id, component, requestPath, pod string, maxBytes int) (appFilesystemFileResponse, error) {
	query := queryValues("component", component, "path", requestPath, "pod", pod)
	setPositiveIntQuery(query, "max_bytes", maxBytes)
	return doFilesystemOpenAPI[appFilesystemFileResponse](c, opGetAppFilesystemFile, query, nil, id)
}

func (c *Client) PutAppFilesystemFile(id, component, requestPath, content, encoding, pod string, mode int32, mkdirParents bool) (appFilesystemMutationResponse, error) {
	req := map[string]any{
		"path":          strings.TrimSpace(requestPath),
		"content":       content,
		"mkdir_parents": mkdirParents,
	}
	if strings.TrimSpace(encoding) != "" {
		req["encoding"] = strings.TrimSpace(encoding)
	}
	if mode > 0 {
		req["mode"] = mode
	}
	return doFilesystemOpenAPI[appFilesystemMutationResponse](c, opPutAppFilesystemFile, queryValues("component", component, "pod", pod), req, id)
}

func (c *Client) CreateAppFilesystemDirectory(id, component, requestPath, pod string, mode int32, parents bool) (appFilesystemMutationResponse, error) {
	req := map[string]any{
		"path":    strings.TrimSpace(requestPath),
		"parents": parents,
	}
	if mode > 0 {
		req["mode"] = mode
	}
	return doFilesystemOpenAPI[appFilesystemMutationResponse](c, opCreateAppFilesystemDirectory, queryValues("component", component, "pod", pod), req, id)
}

func (c *Client) DeleteAppFilesystemPath(id, component, requestPath, pod string, recursive bool) (appFilesystemMutationResponse, error) {
	query := queryValues("component", component, "path", requestPath, "pod", pod)
	setBoolTrueQuery(query, "recursive", recursive)
	return doFilesystemOpenAPI[appFilesystemMutationResponse](c, opDeleteAppFilesystemPath, query, nil, id)
}

func (c *Client) GetBuildLogs(appID, operationID string, tailLines int) (buildLogsResponse, error) {
	if tailLines <= 0 {
		tailLines = 200
	}
	query := queryValues("operation_id", operationID, "tail_lines", fmt.Sprintf("%d", tailLines))
	return doOpenAPIQuery[buildLogsResponse](c, opGetAppBuildLogs, query, nil, appID)
}

func (c *Client) GetRuntimeLogs(appID string, opts runtimeLogsOptions) (runtimeLogsResponse, error) {
	query := queryValues("component", opts.Component, "pod", opts.Pod)
	setPositiveIntQuery(query, "tail_lines", opts.TailLines)
	setBoolTrueQuery(query, "previous", opts.Previous)
	return doOpenAPIQuery[runtimeLogsResponse](c, opGetAppRuntimeLogs, query, nil, appID)
}

func doJSONValue[T any](c *Client, method, relativePath string, requestBody any) (T, error) {
	var response T
	if err := c.doJSON(method, relativePath, requestBody, &response); err != nil {
		var zero T
		return zero, err
	}
	return response, nil
}

func doJSONValueWithTimeout[T any](c *Client, method, relativePath string, requestBody any, timeout time.Duration) (T, error) {
	var response T
	if err := c.doJSONWithTimeout(method, relativePath, requestBody, &response, timeout); err != nil {
		var zero T
		return zero, err
	}
	return response, nil
}

func (c *Client) doJSON(method, relativePath string, requestBody any, responseBody any) error {
	payload, err := c.doJSONRaw(method, relativePath, requestBody)
	if err != nil {
		return err
	}
	if responseBody == nil {
		return nil
	}
	if err := json.Unmarshal(payload, responseBody); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func (c *Client) doJSONWithTimeout(method, relativePath string, requestBody any, responseBody any, timeout time.Duration) error {
	if timeout <= 0 || c == nil || c.httpClient == nil {
		return c.doJSON(method, relativePath, requestBody, responseBody)
	}
	scoped := *c
	httpClient := *c.httpClient
	httpClient.Timeout = timeout
	scoped.httpClient = &httpClient
	return scoped.doJSON(method, relativePath, requestBody, responseBody)
}

func (c *Client) doJSONRaw(method, relativePath string, requestBody any) ([]byte, error) {
	httpReq, err := c.newJSONRequest(method, relativePath, requestBody)
	if err != nil {
		return nil, err
	}
	return c.do(httpReq)
}

func (c *Client) newJSONRequest(method, relativePath string, requestBody any) (*http.Request, error) {
	var body io.Reader
	if requestBody != nil {
		raw, err := json.Marshal(requestBody)
		if err != nil {
			return nil, fmt.Errorf("marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	httpReq, err := http.NewRequest(method, c.resolveURL(relativePath), body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	if requestBody != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	return httpReq, nil
}

func (c *Client) do(httpReq *http.Request) ([]byte, error) {
	result, err := c.doWithResponse(httpReq)
	if err != nil {
		return nil, err
	}
	return result.Payload, nil
}

func (c *Client) doWithResponse(httpReq *http.Request) (httpPreparedResponse, error) {
	result, err := c.doPrepared(httpReq)
	if err != nil {
		if result.StatusCode != 0 {
			return result, &httpResponseError{err: err, status: result.StatusCode, headers: result.Headers}
		}
		return result, err
	}
	if result.StatusCode < 200 || result.StatusCode >= 300 {
		var apiErr apiError
		if err := json.Unmarshal(result.Payload, &apiErr); err == nil && strings.TrimSpace(apiErr.Error) != "" {
			return result, &apiServerError{StatusCode: result.StatusCode, Response: apiErr, Headers: result.Headers}
		}
		var responseErr error
		if trimmed := strings.TrimSpace(string(result.Payload)); trimmed != "" {
			responseErr = fmt.Errorf("request failed: status=%d body=%s", result.StatusCode, trimmed)
		} else {
			responseErr = fmt.Errorf("request failed: status=%d", result.StatusCode)
		}
		return result, &httpResponseError{err: responseErr, status: result.StatusCode, headers: result.Headers}
	}
	return result, nil
}

func (c *Client) resolveURL(relativePath string) string {
	trimmed := strings.TrimSpace(relativePath)
	if trimmed == "" {
		return c.baseURL
	}
	if parsed, err := url.Parse(trimmed); err == nil && parsed.Scheme != "" && parsed.Host != "" {
		return parsed.String()
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	return c.baseURL + trimmed
}
