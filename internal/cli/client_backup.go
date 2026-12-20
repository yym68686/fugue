package cli

import (
	backupusagecontract "fugue/internal/backupusage/contract"
	"fugue/internal/model"
	"net/url"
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

func (c *Client) CreateBackupBackend(req map[string]any) (model.BackupBackend, error) {
	return doOpenAPI[model.BackupBackend](c, opCreateBackupBackend, req)
}

func (c *Client) UpsertBackupPolicy(req map[string]any) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opUpsertBackupPolicy, req)
}

func (c *Client) GetBackupPolicy(id string) (model.BackupPolicy, error) {
	return doOpenAPI[model.BackupPolicy](c, opGetBackupPolicy, nil, id)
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

func (c *Client) GetBackupArtifact(id string) (model.BackupArtifact, error) {
	return doOpenAPI[model.BackupArtifact](c, opGetBackupArtifact, nil, id)
}

func (c *Client) CreateBackupRestorePlan(req map[string]any) (model.BackupRestorePlan, error) {
	return doOpenAPI[model.BackupRestorePlan](c, opCreateBackupRestorePlan, req)
}

func (c *Client) ListBackupRestorePlans() ([]model.BackupRestorePlan, error) {
	return doOpenAPI[[]model.BackupRestorePlan](c, opListBackupRestorePlans, nil)
}

func (c *Client) CreateBackupRestoreRun(req map[string]any) (model.BackupRestoreRun, error) {
	return doOpenAPIQueryField[model.BackupRestoreRun](c, opCreateBackupRestoreRun, nil, req, "run")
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
