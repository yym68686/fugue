package cli

import (
	"net/url"

	backupusagecontract "fugue/internal/backupusage/contract"
	"fugue/internal/model"
)

type backupBackendTestResponse struct {
	Status  string              `json:"status"`
	Message string              `json:"message"`
	Backend model.BackupBackend `json:"backend"`
}

type backupRunEnvelope struct {
	Run       model.BackupRun        `json:"run"`
	Artifacts []model.BackupArtifact `json:"artifacts,omitempty"`
}

type backupListPageInfo struct {
	HasNextPage bool   `json:"has_next_page"`
	Limit       int    `json:"limit"`
	NextCursor  string `json:"next_cursor,omitempty"`
}

type backupRunListPage struct {
	Runs     []model.BackupRun   `json:"runs"`
	PageInfo *backupListPageInfo `json:"page_info"`
}

type backupArtifactListPage struct {
	Artifacts []model.BackupArtifact `json:"artifacts"`
	PageInfo  *backupListPageInfo    `json:"page_info"`
}

type adminBackupStatusResponse struct {
	Policies []model.BackupPolicy      `json:"policies"`
	Runs     []model.BackupRun         `json:"runs"`
	Usage    backupusagecontract.Usage `json:"usage"`
	Posture  []model.BackupPosture     `json:"posture"`
}

type appBackupStatusResponse struct {
	App       model.App              `json:"app"`
	Policies  []model.BackupPolicy   `json:"policies"`
	Artifacts []model.BackupArtifact `json:"artifacts"`
	Posture   []model.BackupPosture  `json:"posture"`
}

func (c *Client) ListBackupBackends() ([]model.BackupBackend, error) {
	return doOpenAPI[[]model.BackupBackend](c, opListBackupBackends, nil)
}

func (c *Client) CreateBackupBackend(req map[string]any) (model.BackupBackend, error) {
	return doOpenAPI[model.BackupBackend](c, opCreateBackupBackend, req)
}

func (c *Client) GetBackupBackend(id string) (model.BackupBackend, error) {
	return doOpenAPI[model.BackupBackend](c, opGetBackupBackend, nil, id)
}

func (c *Client) DeleteBackupBackend(id string) (model.BackupBackend, error) {
	return doOpenAPI[model.BackupBackend](c, opDeleteBackupBackend, nil, id)
}

func (c *Client) TestBackupBackend(id string) (backupBackendTestResponse, error) {
	return doOpenAPI[backupBackendTestResponse](c, opTestBackupBackend, nil, id)
}

func (c *Client) ListBackupPolicies(values url.Values) ([]model.BackupPolicy, error) {
	return doOpenAPIQuery[[]model.BackupPolicy](c, opListBackupPolicies, values, nil)
}

func (c *Client) UpsertBackupPolicy(req map[string]any) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opUpsertBackupPolicy, req)
}

func (c *Client) PatchBackupPolicy(id string, req map[string]any) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opPatchBackupPolicy, req, id)
}

func (c *Client) GetBackupPolicy(id string) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opGetBackupPolicy, nil, id)
}

func (c *Client) ListBackupRuns(values url.Values) ([]model.BackupRun, error) {
	page, err := c.ListBackupRunsPage(values)
	return page.Runs, err
}

func (c *Client) ListBackupRunsPage(values url.Values) (backupRunListPage, error) {
	return doOpenAPIQuery[backupRunListPage](c, opListBackupRuns, values, nil)
}

func (c *Client) CreateBackupRun(req map[string]any) (backupRunEnvelope, error) {
	return doOpenAPI[backupRunEnvelope](c, opCreateBackupRun, req)
}

func (c *Client) GetBackupRun(id string) (backupRunEnvelope, error) {
	return doOpenAPI[backupRunEnvelope](c, opGetBackupRun, nil, id)
}

func (c *Client) ListBackupArtifacts(values url.Values) ([]model.BackupArtifact, error) {
	page, err := c.ListBackupArtifactsPage(values)
	return page.Artifacts, err
}

func (c *Client) ListBackupArtifactsPage(values url.Values) (backupArtifactListPage, error) {
	return doOpenAPIQuery[backupArtifactListPage](c, opListBackupArtifacts, values, nil)
}

func (c *Client) GetBackupArtifact(id string) (model.BackupArtifact, error) {
	return doOpenAPI[model.BackupArtifact](c, opGetBackupArtifact, nil, id)
}

func (c *Client) DeleteBackupArtifact(id string) (model.BackupArtifact, error) {
	return doOpenAPI[model.BackupArtifact](c, opDeleteBackupArtifact, nil, id)
}

func (c *Client) CreateBackupRestorePlan(req map[string]any) (model.BackupRestorePlan, error) {
	return doOpenAPI[model.BackupRestorePlan](c, opCreateBackupRestorePlan, req)
}

func (c *Client) ListBackupRestorePlans() ([]model.BackupRestorePlan, error) {
	return doOpenAPI[[]model.BackupRestorePlan](c, opListBackupRestorePlans, nil)
}

func (c *Client) CreateBackupRestoreRun(req map[string]any) (model.BackupRestoreRun, error) {
	return doOpenAPI[model.BackupRestoreRun](c, opCreateBackupRestoreRun, req)
}

func (c *Client) GetBackupUsage() (backupusagecontract.Usage, error) {
	return doOpenAPI[backupusagecontract.Usage](c, opGetBackupUsage, nil)
}

func (c *Client) GetAdminBackupStatus() (adminBackupStatusResponse, error) {
	return doOpenAPI[adminBackupStatusResponse](c, opGetAdminBackupStatus, nil)
}

func (c *Client) GetAppBackupStatus(appID string) (appBackupStatusResponse, error) {
	return doOpenAPI[appBackupStatusResponse](c, opGetAppBackupStatus, nil, appID)
}

func (c *Client) CreateAppBackupPolicy(appID string, req map[string]any) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opCreateAppBackupPolicy, req, appID)
}

func (c *Client) CreateAppBackupRun(appID string, req map[string]any) (backupRunEnvelope, error) {
	return doOpenAPI[backupRunEnvelope](c, opCreateAppBackupRun, req, appID)
}
