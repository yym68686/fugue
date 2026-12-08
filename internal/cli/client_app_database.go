package cli

import (
	"net/url"

	"fugue/internal/model"
)

type appDatabaseImportResponse struct {
	App model.App                   `json:"app"`
	Job *model.AppDatabaseImportJob `json:"job,omitempty"`
}

type appDatabaseAccessResponse struct {
	App    model.App                      `json:"app"`
	Grants []model.AppDatabaseAccessGrant `json:"grants"`
}

type appDatabaseAccessGrantCreateResponse struct {
	Grant  model.AppDatabaseAccessGrant `json:"grant"`
	Secret string                       `json:"secret"`
}

type appDatabaseAccessRevokeResponse struct {
	Removed bool `json:"removed"`
}

func (c *Client) ImportAppDatabase(id string, req model.AppDatabaseImportRequest, dumpName string, dumpBytes []byte) (appDatabaseImportResponse, error) {
	var response appDatabaseImportResponse
	if err := c.doMultipartJSONWithFileField(opImportAppDatabase.buildPath(id), req, "dump", dumpName, dumpBytes, &response); err != nil {
		return appDatabaseImportResponse{}, err
	}
	return response, nil
}

func (c *Client) GetAppDatabaseImport(id string) (appDatabaseImportResponse, error) {
	return doOpenAPI[appDatabaseImportResponse](c, opGetAppDatabaseImport, nil, id)
}

func (c *Client) RetryAppDatabaseImport(id string, req model.AppDatabaseImportRetryRequest) (appDatabaseImportResponse, error) {
	return doOpenAPI[appDatabaseImportResponse](c, opRetryAppDatabaseImport, req, id)
}

func (c *Client) ListAppDatabaseAccessGrants(id string) (appDatabaseAccessResponse, error) {
	return doOpenAPI[appDatabaseAccessResponse](c, opListAppDatabaseAccessGrants, nil, id)
}

func (c *Client) CreateAppDatabaseAccessGrant(id string, req model.AppDatabaseAccessGrantCreateRequest) (appDatabaseAccessGrantCreateResponse, error) {
	return doOpenAPI[appDatabaseAccessGrantCreateResponse](c, opCreateAppDatabaseAccessGrant, req, id)
}

func (c *Client) RevokeAppDatabaseAccessGrant(id, grantID string) (appDatabaseAccessRevokeResponse, error) {
	return doOpenAPIEnvelope[appDatabaseAccessRevokeResponse](c, opRevokeAppDatabaseAccessGrant, nil, id, grantID)
}

func (c *Client) AppDatabaseTunnelWebSocketURL(id, grantID, token string) string {
	base := c.resolveURL(opConnectAppDatabaseAccessTunnel.buildURL(queryValues("token", token), id, grantID))
	parsed, err := url.Parse(base)
	if err != nil {
		return base
	}
	switch parsed.Scheme {
	case "http":
		parsed.Scheme = "ws"
	case "https":
		parsed.Scheme = "wss"
	}
	return parsed.String()
}
