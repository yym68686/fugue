package cli

import "time"

type appDiagnosticSession struct {
	ID              string     `json:"id"`
	AppID           string     `json:"app_id"`
	Kind            string     `json:"kind"`
	Status          string     `json:"status"`
	TargetPod       string     `json:"target_pod"`
	TargetContainer string     `json:"target_container"`
	TargetNode      string     `json:"target_node"`
	DurationSeconds int        `json:"duration_seconds"`
	FrequencyHz     int        `json:"frequency_hz"`
	CreatedAt       time.Time  `json:"created_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	FailureReason   string     `json:"failure_reason,omitempty"`
}

type appDiagnosticSessionStartRequest struct {
	Kind            string `json:"kind"`
	DurationSeconds int    `json:"duration_seconds"`
	FrequencyHz     int    `json:"frequency_hz"`
	Pod             string `json:"pod,omitempty"`
	Container       string `json:"container,omitempty"`
}

type appDiagnosticSessionResponse struct {
	Session appDiagnosticSession `json:"session"`
}

type appDiagnosticSessionListResponse struct {
	Sessions []appDiagnosticSession `json:"sessions"`
}

type appDiagnosticSessionCancelResponse struct {
	Session  appDiagnosticSession `json:"session"`
	Canceled bool                 `json:"canceled"`
}

type appDiagnosticReportResponse struct {
	Session appDiagnosticSession `json:"session"`
	Report  map[string]any       `json:"report"`
}

func (c *Client) StartAppDiagnosticSession(appID string, request appDiagnosticSessionStartRequest) (appDiagnosticSessionResponse, error) {
	return doOpenAPI[appDiagnosticSessionResponse](c, opStartAppDiagnosticSession, request, appID)
}

func (c *Client) ListAppDiagnosticSessions(appID string) (appDiagnosticSessionListResponse, error) {
	return doOpenAPIEnvelope[appDiagnosticSessionListResponse](c, opListAppDiagnosticSessions, nil, appID)
}

func (c *Client) GetAppDiagnosticSession(appID, sessionID string) (appDiagnosticSessionResponse, error) {
	return doOpenAPIEnvelope[appDiagnosticSessionResponse](c, opGetAppDiagnosticSession, nil, appID, sessionID)
}

func (c *Client) GetAppDiagnosticReport(appID, sessionID string) (appDiagnosticReportResponse, error) {
	return doOpenAPI[appDiagnosticReportResponse](c, opGetAppDiagnosticReport, nil, appID, sessionID)
}

func (c *Client) CancelAppDiagnosticSession(appID, sessionID string) (appDiagnosticSessionCancelResponse, error) {
	return doOpenAPI[appDiagnosticSessionCancelResponse](c, opCancelAppDiagnosticSession, nil, appID, sessionID)
}
