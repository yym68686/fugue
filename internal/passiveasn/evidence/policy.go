package evidence

import (
	"bytes"
	"encoding/json"
	"errors"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

var errProducerAuthority = errors.New("passive ASN producer authority invalid")
var errMappingAuthority = errors.New("passive ASN mapping source not trusted")

// MappingPolicy verifies the active producer gate using the caller's trust
// boundary. An authenticated paused gate never requests an input artifact.
func MappingPolicy(gate model.PlatformArtifact, trusted func(model.PlatformArtifact) bool) (platformproducer.Policy, error) {
	policy, err := platformproducer.Decode(gate)
	if err != nil || gate.Status != model.PlatformArtifactStatusValidated || trusted == nil || !trusted(gate) {
		return platformproducer.Policy{}, errProducerAuthority
	}
	if policy.Mode == "paused" {
		return platformproducer.Policy{}, nil
	}
	return policy, nil
}

// MappingClients accepts only the validated input pinned by the authenticated
// gate. It does not grant the caller access to any signing credential.
func MappingClients(policy platformproducer.Policy, source model.PlatformArtifact, trusted func(model.PlatformArtifact) bool) ([]platformconfig.DNSClientPolicy, error) {
	if policy.DNSPolicyArtifactID == "" || source.ID != policy.DNSPolicyArtifactID ||
		source.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || source.ScopeKey != policy.TargetScope ||
		source.ContentHash != policy.DNSPolicyDigest || source.Status != model.PlatformArtifactStatusValidated ||
		trusted == nil || !trusted(source) {
		return nil, errMappingAuthority
	}
	var input platformproducer.ProjectionPolicyInput
	raw, err := json.Marshal(source.Content)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || len(input.Clients) > 8 || platformconfig.ValidateDNSClientPolicies(input.Clients) != nil {
		return nil, errors.New("passive ASN DNS client mappings invalid or out of bounds")
	}
	return input.Clients, nil
}
