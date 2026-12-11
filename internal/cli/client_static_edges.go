package cli

import "fugue/internal/model"

type createStaticEdgeRegistrationRequest struct {
	TenantID               string `json:"tenant_id,omitempty"`
	ProjectID              string `json:"project_id"`
	Name                   string `json:"name"`
	EdgeID                 string `json:"edge_id"`
	Transport              string `json:"transport"`
	ManagerURL             string `json:"manager_url,omitempty"`
	CertificateFingerprint string `json:"certificate_fingerprint,omitempty"`
	SigningKeyID           string `json:"signing_key_id"`
	PossessionProofDigest  string `json:"possession_proof_digest"`
}

type updateStaticEdgePossessionProofRequest struct {
	PossessionProofDigest string `json:"possession_proof_digest"`
	SigningKeyID          string `json:"signing_key_id"`
	Ready                 bool   `json:"ready"`
}

func (c *Client) GetStaticEdgeRegistration(id string) (model.StaticEdgeRegistration, error) {
	return doOpenAPI[model.StaticEdgeRegistration](c, opGetStaticEdgeRegistration, nil, id)
}
