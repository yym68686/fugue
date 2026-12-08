package cli

import (
	"net/url"
	"time"

	"fugue/internal/model"
)

type clusterNodeFilesystemUsage struct {
	Filesystem     string   `json:"filesystem,omitempty"`
	MountPath      string   `json:"mount_path"`
	SizeBytes      *int64   `json:"size_bytes,omitempty"`
	UsedBytes      *int64   `json:"used_bytes,omitempty"`
	AvailableBytes *int64   `json:"available_bytes,omitempty"`
	UsedPercent    *float64 `json:"used_percent,omitempty"`
}

type clusterNodePathUsage struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

type clusterNodeJournalEntry struct {
	Timestamp *time.Time `json:"timestamp,omitempty"`
	Unit      string     `json:"unit,omitempty"`
	Message   string     `json:"message"`
}

type clusterNodeMetricsDiagnosis struct {
	Status   string   `json:"status"`
	Summary  string   `json:"summary"`
	Evidence []string `json:"evidence"`
	Warnings []string `json:"warnings"`
}

type clusterNodeControlPlaneIncident struct {
	Name                 string         `json:"name,omitempty"`
	Path                 string         `json:"path,omitempty"`
	ArchivePath          string         `json:"archive_path,omitempty"`
	PrimaryFailureSignal string         `json:"primary_failure_signal,omitempty"`
	RootCauseStatus      string         `json:"root_cause_status,omitempty"`
	EvidenceCounts       map[string]int `json:"evidence_counts,omitempty"`
	BaselineFirst        string         `json:"baseline_first,omitempty"`
	BaselineLast         string         `json:"baseline_last,omitempty"`
	SelectedEvidence     []string       `json:"selected_evidence,omitempty"`
	NextChecks           []string       `json:"next_checks,omitempty"`
	DiagnosisText        string         `json:"diagnosis_text,omitempty"`
}

type clusterNodeDiagnosis struct {
	Node                 *model.ClusterNode               `json:"node,omitempty"`
	Summary              string                           `json:"summary"`
	JanitorNamespace     string                           `json:"janitor_namespace,omitempty"`
	JanitorPod           string                           `json:"janitor_pod,omitempty"`
	Filesystems          []clusterNodeFilesystemUsage     `json:"filesystems"`
	HotPaths             []clusterNodePathUsage           `json:"hot_paths"`
	Journal              []clusterNodeJournalEntry        `json:"journal"`
	Events               []model.ClusterEvent             `json:"events"`
	Metrics              *clusterNodeMetricsDiagnosis     `json:"metrics,omitempty"`
	ControlPlaneIncident *clusterNodeControlPlaneIncident `json:"control_plane_incident,omitempty"`
	Warnings             []string                         `json:"warnings"`
}

type appDiagnosis struct {
	Category       string                     `json:"category"`
	Summary        string                     `json:"summary"`
	Hint           string                     `json:"hint,omitempty"`
	Component      string                     `json:"component,omitempty"`
	Namespace      string                     `json:"namespace,omitempty"`
	Selector       string                     `json:"selector,omitempty"`
	ImplicatedNode string                     `json:"implicated_node,omitempty"`
	ImplicatedPod  string                     `json:"implicated_pod,omitempty"`
	LivePods       int                        `json:"live_pods,omitempty"`
	ReadyPods      int                        `json:"ready_pods,omitempty"`
	Evidence       []string                   `json:"evidence"`
	Warnings       []string                   `json:"warnings"`
	Events         []model.ClusterEvent       `json:"events"`
	ImageTracking  *appImageTrackingDiagnosis `json:"image_tracking,omitempty"`
}

func (c *Client) GetClusterNodeDiagnosis(name, scope string) (clusterNodeDiagnosis, error) {
	return doOpenAPIQuery[clusterNodeDiagnosis](c, opGetClusterNodeDiagnosis, url.Values{"scope": {scope}}, nil, name)
}

func (c *Client) GetAppDiagnosis(id, component string) (appDiagnosis, error) {
	return doOpenAPIQuery[appDiagnosis](c, opGetAppDiagnosis, queryValues("component", component), nil, id)
}

func (c *Client) TryGetAppDiagnosis(id, component string) (*appDiagnosis, error) {
	return tryOpenAPI[appDiagnosis](c, opGetAppDiagnosis, queryValues("component", component), id)
}
