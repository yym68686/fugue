package servingidentity

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
)

const ConsumerPolicyAnnotation = "fugue.pro/consumer-identity"

// Operator-managed Pod metadata authorizes component capabilities;
// callers cannot choose their component, node, scope or artifact kinds.
type ConsumerPolicy struct {
	Version       string   `json:"version"`
	Component     string   `json:"component"`
	ScopeKey      string   `json:"scope_key"`
	ArtifactKinds []string `json:"artifact_kinds"`
	AuthorityID   string   `json:"authority_id,omitempty"`
}

func DecodeConsumerPolicy(raw string) (ConsumerPolicy, bool) {
	var policy ConsumerPolicy
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	valid := len(raw) <= 4096 && decoder.Decode(&policy) == nil && decoder.Decode(&struct{}{}) == io.EOF && policy.Version == "v1" && policy.Component != "" && policy.ScopeKey != "" && policy.ScopeKey == strings.ToLower(strings.TrimSpace(policy.ScopeKey)) && len(policy.ArtifactKinds) > 0
	if policy.AuthorityID != "" {
		_, err := platformcontrol.PlatformConsumerID(policy.Component, "validation-node", policy.AuthorityID)
		valid = valid && err == nil && (policy.Component == model.PlatformConsumerComponentEdgeWorker || policy.Component == model.PlatformConsumerComponentEdgeControl || policy.Component == model.PlatformConsumerComponentDNSServer)
	}
	if strings.HasPrefix(policy.ScopeKey, "authority-cell:") {
		valid = valid && policy.AuthorityID != "" && policy.ScopeKey == platformconfig.AuthorityCellScope(policy.AuthorityID)
	}
	if policy.Component == model.PlatformConsumerComponentEdgeControl {
		valid = valid && policy.AuthorityID != "" && (policy.ScopeKey == "global" || policy.ScopeKey == platformconfig.AuthorityCellScope(policy.AuthorityID)) && len(policy.ArtifactKinds) == 1 && policy.ArtifactKinds[0] == model.PlatformArtifactKindEdgeRouteIntent
	}
	return policy, valid
}
