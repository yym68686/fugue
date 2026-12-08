package cli

import (
	"strings"

	"fugue/internal/model"
)

type imageCacheInventoryListResponse struct {
	Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
	Manifests []model.ImageCacheManifest      `json:"manifests"`
}

type imageCachePrunePlanTaskResponse struct {
	Plan model.ImageCachePrunePlan `json:"plan"`
	Task model.NodeUpdateTask      `json:"task,omitempty"`
}

type imageRetentionPlanResponse struct {
	Plan  model.DistributedImageRetentionPlan   `json:"plan,omitempty"`
	Plans []model.DistributedImageRetentionPlan `json:"plans"`
}

type createImageCachePrunePlanTaskRequest struct {
	Summary         bool   `json:"summary,omitempty"`
	NodeID          string `json:"node_id,omitempty"`
	ClusterNodeName string `json:"cluster_node_name,omitempty"`
	RuntimeID       string `json:"runtime_id,omitempty"`
	Mode            string `json:"mode,omitempty"`
	AllowDelete     bool   `json:"allow_delete,omitempty"`
	MaxDeleteBytes  int64  `json:"max_delete_bytes,omitempty"`
	DryRun          *bool  `json:"dry_run,omitempty"`
}

func (c *Client) ListImageCacheInventory(nodeID, clusterNodeName, runtimeID string, summary ...bool) ([]model.ImageCacheNodeInventory, []model.ImageCacheManifest, error) {
	q := queryValues("node_id", nodeID, "cluster_node_name", clusterNodeName, "runtime_id", runtimeID)
	setBoolTrueQuery(q, "summary", len(summary) > 0 && summary[0])
	response, err := doOpenAPIQuery[imageCacheInventoryListResponse](c, opAdminListImageCacheInventory, q, nil)
	if err != nil {
		return nil, nil, err
	}
	return response.Nodes, response.Manifests, nil
}

func (c *Client) GetImageCachePrunePlan(nodeID, clusterNodeName, runtimeID, mode string, persist bool, summary ...bool) (model.ImageCachePrunePlan, error) {
	q := queryValues("node_id", nodeID, "cluster_node_name", clusterNodeName, "runtime_id", runtimeID, "mode", mode)
	setBoolTrueQuery(q, "summary", len(summary) > 0 && summary[0])
	setBoolTrueQuery(q, "persist", persist)
	return doOpenAPIQuery[model.ImageCachePrunePlan](c, opAdminGetImageCachePrunePlan, q, nil)
}

func (c *Client) CreateImageCachePrunePlanTask(request createImageCachePrunePlanTaskRequest) (model.ImageCachePrunePlan, model.NodeUpdateTask, error) {
	response, err := doOpenAPI[imageCachePrunePlanTaskResponse](c, opAdminCreateImageCachePrunePlanTask, request)
	if err != nil {
		return model.ImageCachePrunePlan{}, model.NodeUpdateTask{}, err
	}
	return response.Plan, response.Task, nil
}

func (c *Client) GetImageRetentionPlan(appSelector string, all bool) ([]model.DistributedImageRetentionPlan, error) {
	q := queryValues("app", appSelector)
	setBoolTrueQuery(q, "all", all)
	response, err := doOpenAPIQuery[imageRetentionPlanResponse](c, opAdminGetImageRetentionPlan, q, nil)
	if err != nil {
		return nil, err
	}
	if len(response.Plans) == 0 && strings.TrimSpace(response.Plan.AppID) != "" {
		response.Plans = []model.DistributedImageRetentionPlan{response.Plan}
	}
	return response.Plans, nil
}

func (c *Client) ListLocalPVInventories(nodeID, clusterNodeName, runtimeID string) ([]model.LocalPVInventory, error) {
	q := queryValues("node_id", nodeID, "cluster_node_name", clusterNodeName, "runtime_id", runtimeID)
	return doOpenAPIQuery[[]model.LocalPVInventory](c, opAdminListLocalPVInventory, q, nil)
}
