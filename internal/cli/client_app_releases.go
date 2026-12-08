package cli

import (
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
)

type appReleaseCreateCLIRequest struct {
	Role             string         `json:"role,omitempty"`
	SourceRef        string         `json:"source_ref,omitempty"`
	ResolvedImageRef string         `json:"resolved_image_ref,omitempty"`
	UpstreamURL      string         `json:"upstream_url,omitempty"`
	RuntimeID        string         `json:"runtime_id,omitempty"`
	DeploymentName   string         `json:"deployment_name,omitempty"`
	ServiceName      string         `json:"service_name,omitempty"`
	Status           string         `json:"status,omitempty"`
	StatusReason     string         `json:"status_reason,omitempty"`
	RollbackTargetID string         `json:"rollback_target_release_id,omitempty"`
	ReleaseMessage   string         `json:"release_message,omitempty"`
	RetentionUntil   *time.Time     `json:"retention_until,omitempty"`
	SpecSnapshot     *model.AppSpec `json:"spec_snapshot,omitempty"`
}

type appReleaseListCLIResponse struct {
	AppID    string                  `json:"app_id"`
	Releases []model.AppRelease      `json:"releases"`
	Traffic  *model.AppTrafficPolicy `json:"traffic,omitempty"`
}

type appReleaseCLIResponse struct {
	AppID   string           `json:"app_id"`
	Release model.AppRelease `json:"release"`
}

type appTrafficPatchCLIRequest struct {
	Mode               string `json:"mode,omitempty"`
	StableReleaseID    string `json:"stable_release_id,omitempty"`
	CandidateReleaseID string `json:"candidate_release_id,omitempty"`
	StableWeight       *int   `json:"stable_weight,omitempty"`
	CandidateWeight    *int   `json:"candidate_weight,omitempty"`
	StickyHeader       string `json:"sticky_header,omitempty"`
	StickyCookie       string `json:"sticky_cookie,omitempty"`
}

type appTrafficCLIResponse struct {
	AppID    string                 `json:"app_id"`
	Traffic  model.AppTrafficPolicy `json:"traffic"`
	Releases []model.AppRelease     `json:"releases,omitempty"`
}

type appReleaseProbeCLIResponse struct {
	AppID   string                        `json:"app_id"`
	Release model.AppRelease              `json:"release"`
	Results []model.AppReleaseProbeResult `json:"results"`
	Status  string                        `json:"status"`
}

type appReleaseGateCLIResponse struct {
	AppID  string                     `json:"app_id"`
	Gate   model.AppReleaseGateResult `json:"gate"`
	Policy model.AppReleaseGatePolicy `json:"policy"`
}

func (c *Client) ListAppReleases(appID string) (appReleaseListCLIResponse, error) {
	return doOpenAPI[appReleaseListCLIResponse](c, opListAppReleases, nil, appID)
}

func (c *Client) CreateAppRelease(appID string, req appReleaseCreateCLIRequest) (appReleaseCLIResponse, error) {
	return doOpenAPI[appReleaseCLIResponse](c, opCreateAppRelease, req, appID)
}

func (c *Client) GetAppTrafficPolicy(appID string) (appTrafficCLIResponse, error) {
	return doOpenAPI[appTrafficCLIResponse](c, opGetAppTrafficPolicy, nil, appID)
}

func (c *Client) PatchAppTrafficPolicy(appID string, req appTrafficPatchCLIRequest) (appTrafficCLIResponse, error) {
	return doOpenAPI[appTrafficCLIResponse](c, opPatchAppTrafficPolicy, req, appID)
}

func (c *Client) ProbeAppRelease(appID, releaseID string, probes []model.AppReleaseProbe) (appReleaseProbeCLIResponse, error) {
	req := struct {
		Probes []model.AppReleaseProbe `json:"probes,omitempty"`
	}{Probes: probes}
	return doOpenAPI[appReleaseProbeCLIResponse](c, opProbeAppRelease, req, appID, releaseID)
}

func (c *Client) EvaluateAppReleaseGate(appID, releaseID string, policy model.AppReleaseGatePolicy) (appReleaseGateCLIResponse, error) {
	req := struct {
		Policy *model.AppReleaseGatePolicy `json:"policy,omitempty"`
	}{Policy: &policy}
	return doOpenAPI[appReleaseGateCLIResponse](c, opEvaluateAppReleaseGate, req, appID, releaseID)
}

func (c *Client) PromoteAppRelease(appID, releaseID string, weight int) (appTrafficCLIResponse, error) {
	req := struct {
		CandidateWeight *int `json:"candidate_weight,omitempty"`
	}{CandidateWeight: &weight}
	return doOpenAPI[appTrafficCLIResponse](c, opPromoteAppRelease, req, appID, releaseID)
}

func (c *Client) AbortAppRelease(appID, releaseID string, markFailed bool, reason string) (appTrafficCLIResponse, error) {
	req := struct {
		MarkFailed bool   `json:"mark_failed,omitempty"`
		Reason     string `json:"reason,omitempty"`
	}{MarkFailed: markFailed, Reason: strings.TrimSpace(reason)}
	return doOpenAPI[appTrafficCLIResponse](c, opAbortAppRelease, req, appID, releaseID)
}

func (c *Client) ListAppReleaseAttempts(appID string) ([]model.ReleaseAttempt, error) {
	return doOpenAPI[[]model.ReleaseAttempt](c, opListAppReleaseAttempts, nil, appID)
}

func (c *Client) GetAppReleaseAttempt(appID, attemptID string) (model.ReleaseAttempt, error) {
	return doOpenAPI[model.ReleaseAttempt](c, opGetAppReleaseAttempt, nil, appID, attemptID)
}

func (c *Client) GetAppReleaseAttemptTimeline(appID, attemptID string) ([]model.ReleaseTimelineEntry, error) {
	return doOpenAPI[[]model.ReleaseTimelineEntry](c, opGetAppReleaseAttemptTimeline, nil, appID, attemptID)
}

func (c *Client) GetAppReleaseAttemptEvidence(appID, attemptID string, includePayload bool) ([]model.OperationEvidence, error) {
	q := url.Values{}
	setBoolTrueQuery(q, "include_payload", includePayload)
	return doOpenAPIQuery[[]model.OperationEvidence](c, opGetAppReleaseAttemptEvidence, q, nil, appID, attemptID)
}

func (c *Client) GetAppReleaseAttemptDebugBundleZip(appID, attemptID string) ([]byte, error) {
	return c.doJSONRaw(opGetAppReleaseAttemptDebugBundle.Method, opGetAppReleaseAttemptDebugBundle.buildURL(queryValues("format", "zip"), appID, attemptID), nil)
}

func (c *Client) GetAppReleaseAttemptDebugBundle(appID, attemptID string) (model.ReleaseDebugBundle, error) {
	return doOpenAPI[model.ReleaseDebugBundle](c, opGetAppReleaseAttemptDebugBundle, nil, appID, attemptID)
}
