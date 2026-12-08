package cli

import (
	"net/url"

	"fugue/internal/model"
)

type consoleProjectBadge struct {
	Kind  string `json:"kind"`
	Label string `json:"label"`
	Meta  string `json:"meta"`
}

type consoleProjectLifecycle struct {
	Label    string `json:"label"`
	Live     bool   `json:"live"`
	SyncMode string `json:"sync_mode"`
	Tone     string `json:"tone"`
}

type consoleProjectSummary struct {
	AppCount              int                     `json:"app_count"`
	ID                    string                  `json:"id"`
	Lifecycle             consoleProjectLifecycle `json:"lifecycle"`
	Name                  string                  `json:"name"`
	ResourceUsageSnapshot model.ResourceUsage     `json:"resource_usage_snapshot"`
	ServiceBadges         []consoleProjectBadge   `json:"service_badges"`
	ServiceCount          int                     `json:"service_count"`
}

type consoleGalleryResponse struct {
	Projects []consoleProjectSummary `json:"projects"`
}

type consoleProjectDetailResponse struct {
	Apps         []model.App         `json:"apps"`
	ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	Operations   []model.Operation   `json:"operations"`
	Project      *model.Project      `json:"project,omitempty"`
	ProjectID    string              `json:"project_id"`
	ProjectName  string              `json:"project_name"`
}

type appPatchResponse struct {
	App            model.App        `json:"app"`
	AlreadyCurrent bool             `json:"already_current,omitempty"`
	Operation      *model.Operation `json:"operation,omitempty"`
}

func includeLiveStatusQuery(includeLiveStatus bool) url.Values {
	q := url.Values{}
	setBoolTrueQuery(q, "include_live_status", includeLiveStatus)
	return q
}

func (c *Client) GetConsoleGalleryWithLiveStatus(includeLiveStatus bool) (consoleGalleryResponse, error) {
	return doOpenAPIEnvelopeQuery[consoleGalleryResponse](c, opGetConsoleGallery, includeLiveStatusQuery(includeLiveStatus), nil)
}

func (c *Client) GetConsoleProjectWithLiveStatus(id string, includeLiveStatus bool) (consoleProjectDetailResponse, error) {
	return doOpenAPIQuery[consoleProjectDetailResponse](c, opGetConsoleProject, includeLiveStatusQuery(includeLiveStatus), nil, id)
}

func (c *Client) TryGetConsoleProjectWithLiveStatus(id string, includeLiveStatus bool) (*consoleProjectDetailResponse, error) {
	return tryOpenAPI[consoleProjectDetailResponse](c, opGetConsoleProject, includeLiveStatusQuery(includeLiveStatus), id)
}

func (c *Client) StreamConsoleGallery(includeLiveStatus bool, handler func(sseEvent) error) error {
	return c.streamSSE(opStreamConsoleGallery.buildURL(includeLiveStatusQuery(includeLiveStatus)), handler)
}

func (c *Client) SetAppImageMirrorLimit(id string, limit int) (appPatchResponse, error) {
	return doOpenAPI[appPatchResponse](c, opPatchApp, map[string]int{"image_mirror_limit": limit}, id)
}
