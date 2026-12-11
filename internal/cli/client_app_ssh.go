package cli

import "fugue/internal/model"

type appSSHResponse struct {
	App            model.App             `json:"app"`
	SSH            model.AppSSHStatus    `json:"ssh"`
	Endpoint       *model.AppSSHEndpoint `json:"endpoint,omitempty"`
	Operation      *model.Operation      `json:"operation,omitempty"`
	AlreadyCurrent bool                  `json:"already_current,omitempty"`
}

type appSSHDiagnosisCheck struct {
	Name    string `json:"name"`
	Pass    bool   `json:"pass"`
	Message string `json:"message"`
}

type appSSHDiagnosisResponse struct {
	App      model.App              `json:"app"`
	SSH      model.AppSSHStatus     `json:"ssh"`
	Endpoint *model.AppSSHEndpoint  `json:"endpoint,omitempty"`
	Checks   []appSSHDiagnosisCheck `json:"checks"`
}

type patchAppSSHRequest struct {
	Enabled            *bool    `json:"enabled,omitempty"`
	TargetPort         int      `json:"target_port,omitempty"`
	User               string   `json:"user,omitempty"`
	AuthorizedKeyIDs   []string `json:"authorized_key_ids,omitempty"`
	AuthorizedKeys     []string `json:"authorized_keys,omitempty"`
	AllowTCPForwarding bool     `json:"allow_tcp_forwarding,omitempty"`
}

type createSSHKeyRequest struct {
	TenantID  string `json:"tenant_id,omitempty"`
	Label     string `json:"label,omitempty"`
	PublicKey string `json:"public_key"`
}

func (c *Client) ListSSHKeys() ([]model.SSHKey, error) {
	return doOpenAPI[[]model.SSHKey](c, opListSSHKeys, nil)
}

func (c *Client) GetAppSSH(appID string) (appSSHResponse, error) {
	return doOpenAPI[appSSHResponse](c, opGetAppSSH, nil, appID)
}

func (c *Client) PatchAppSSH(appID string, request patchAppSSHRequest) (appSSHResponse, error) {
	return doOpenAPI[appSSHResponse](c, opPatchAppSSH, request, appID)
}
