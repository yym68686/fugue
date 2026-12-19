package routeartifact

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"

	"fugue/internal/bundleauth"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
)

// Member carries both the immutable input and the live lane that selected it.
// Cluster Workers verify it locally. The host control endpoint runs the same
// checks without distributing the platform signing keys to standalone nodes.
type Member struct {
	Artifact   model.PlatformArtifact           `json:"artifact"`
	Assignment model.PlatformConsumerAssignment `json:"assignment"`
	Release    model.PlatformArtifactRelease    `json:"release"`
}

type RouteCandidatePayload struct {
	EdgeSelectionGrants []edgetopology.RouteGrant      `json:"edge_selection_grants,omitempty"`
	Schema              string                         `json:"schema_version"`
	Generation          string                         `json:"generation"`
	Routes              []platformconfig.CompiledRoute `json:"routes"`
	CachePolicies       []model.CachePolicy            `json:"cache_policies,omitempty"`
	TLSAllowlist        []model.EdgeTLSAllowlistEntry  `json:"tls_allowlist,omitempty"`
	Policy              platformconfig.PolicySnapshot  `json:"policy"`
	Lineage             platformconfig.Lineage         `json:"lineage"`
}

func VerifyRouteCandidate(route Member, scope, group string, keys bundleauth.Keyring) (payload RouteCandidatePayload, err error) {
	artifact, assignment, release := route.Artifact, route.Assignment, route.Release
	if platformcontrol.ValidateConsumerScope(scope, group) != nil || assignment.ScopeKey != platformcontrol.ConfiguredConsumerScope(scope) {
		return payload, errors.New("edge platform candidate belongs to another configured scope")
	}
	if !slices.Contains([]string{"shadow", "gray", "full"}, assignment.ReleaseChannel) || assignment.ExpectedConsumerSetID == "" || assignment.ReleaseSetID == "" || assignment.ArtifactReleaseID == "" || assignment.GenerationSequence <= 0 || assignment.FencingToken <= 0 || artifact.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || artifact.ScopeKey != assignment.ScopeKey || artifact.GenerationSequence != assignment.GenerationSequence || artifact.ID != assignment.ArtifactID || artifact.Status != model.PlatformArtifactStatusValidated || artifact.ContentHash != assignment.ContentHash || artifact.Generation != assignment.ExpectedGeneration || release.ID != assignment.ArtifactReleaseID || release.ArtifactID != assignment.ReleaseSetID || release.ArtifactKind != model.PlatformArtifactKindReleaseSet || release.ReleaseChannel != assignment.ReleaseChannel || release.Status != model.PlatformArtifactReleaseStatusActive || release.FencingToken != assignment.FencingToken || release.Generation == "" || artifact.Metadata["release_set_generation"] != release.Generation {
		return payload, errors.New("edge platform candidate binding mismatch")
	}
	if !platformsafety.EvaluateArtifactIntegrity(artifact, keys).Pass {
		return payload, errors.New("edge platform candidate signature or digest rejected")
	}
	raw, err := json.Marshal(artifact.Content)
	if err != nil {
		return payload, errors.New("edge platform candidate content invalid")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&payload) != nil || dec.Decode(&struct{}{}) != io.EOF || payload.Schema != platformconfig.SchemaVersion || payload.Generation != artifact.Metadata["intent_generation"] || platformconfig.ValidatePolicySnapshot(payload.Policy) != nil {
		return payload, errors.New("edge platform candidate schema invalid")
	}
	routeIntents := make([]platformconfig.RouteIntent, 0, len(payload.Routes))
	for _, route := range payload.Routes {
		routeIntents = append(routeIntents, route.RouteIntent)
	}
	if platformconfig.ValidateRouteIntents(routeIntents, payload.CachePolicies) != nil {
		return payload, errors.New("edge platform candidate routes invalid")
	}
	policyDigest, err := platformconfig.Digest(payload.Policy)
	if err != nil || payload.Policy.Scope != assignment.ScopeKey || payload.Lineage.IntentGeneration != payload.Generation || payload.Lineage.PolicyGeneration != payload.Policy.Generation || payload.Lineage.PolicyDigest != policyDigest {
		return payload, errors.New("edge platform candidate policy lineage invalid")
	}
	if !GrantsMatchPolicy(payload) {
		return payload, errors.New("edge platform candidate shadow grants differ from signed policy")
	}
	for key, value := range map[string]string{"intent_generation": payload.Lineage.IntentGeneration, "policy_generation": payload.Lineage.PolicyGeneration, "intent_digest": payload.Lineage.IntentDigest, "policy_digest": payload.Lineage.PolicyDigest, "input_snapshot_digest": payload.Lineage.InputSnapshotDigest, "compiler_version": payload.Lineage.CompilerVersion} {
		if value == "" || artifact.Metadata[key] != value {
			return payload, errors.New("edge platform candidate lineage binding mismatch")
		}
	}
	return payload, nil
}

func GrantsMatchPolicy(payload RouteCandidatePayload) bool {
	constraints := payload.Policy.EdgeSelectionConstraints
	if len(constraints) != len(payload.EdgeSelectionGrants) {
		return false
	}
	if len(constraints) == 0 {
		return true
	}
	byHost := make(map[string]platformconfig.EdgeSelectionConstraint, len(constraints))
	for _, constraint := range constraints {
		if _, exists := byHost[constraint.Hostname]; exists {
			return false
		}
		byHost[constraint.Hostname] = constraint
	}
	seen := make(map[string]bool, len(constraints))
	for _, grant := range payload.EdgeSelectionGrants {
		constraint, ok := byHost[grant.Hostname]
		if !ok || seen[grant.Hostname] || grant.OwnerKind != constraint.OwnerKind || grant.TenantID != constraint.TenantID ||
			!slices.Equal(grant.AllowedPoolIDs, constraint.AllowedPoolIDs) ||
			!slices.Equal(grant.RequiredCapabilities, constraint.RequiredCapabilities) ||
			!slices.Equal(grant.AllowedCountries, constraint.AllowedCountries) ||
			grant.MinCandidates != constraint.MinCandidates || grant.MinDistinctCells != constraint.MinDistinctCells ||
			!maps.Equal(grant.MinDistinctDomains, constraint.MinDistinctDomains) || grant.FactMaxAgeSeconds != constraint.FactMaxAgeSeconds ||
			len(grant.RequiredRouteDigestsByCell) == 0 {
			return false
		}
		seen[grant.Hostname] = true
		paths := 0
		for _, route := range payload.Routes {
			if route.Hostname == grant.Hostname {
				if route.TenantID != grant.TenantID || grant.OwnerKind == "platform" && (!platformconfig.PlatformServiceRouteKind(route.Kind) || route.AppID != "") {
					return false
				}
				paths++
			}
		}
		if paths == 0 {
			return false
		}
		for _, digests := range grant.RequiredRouteDigestsByCell {
			if len(digests) != paths || !slices.IsSorted(digests) {
				return false
			}
			for i, digest := range digests {
				decoded, err := hex.DecodeString(strings.TrimPrefix(digest, "sha256:"))
				if err != nil || len(decoded) != 32 || len(digest) != 71 || !strings.HasPrefix(digest, "sha256:") || strings.ToLower(digest) != digest || i > 0 && digests[i-1] == digest {
					return false
				}
			}
		}
	}
	return len(seen) == len(constraints)
}

type TLSCandidatePayload struct {
	Schema       string                                `json:"schema_version"`
	Generation   string                                `json:"generation"`
	Certificates []platformconfig.TLSIntent            `json:"certificates"`
	DomainStates []platformconfig.TLSDomainObservation `json:"domain_states,omitempty"`
	TLSAllowlist []model.EdgeTLSAllowlistEntry         `json:"tls_allowlist,omitempty"`
	Policy       platformconfig.PolicySnapshot         `json:"policy"`
	Lineage      platformconfig.Lineage                `json:"lineage"`
}

func VerifyTLSCandidate(tls, route Member, scope, group string, keys bundleauth.Keyring) (TLSCandidatePayload, error) {
	var payload TLSCandidatePayload
	a, artifact, release := tls.Assignment, tls.Artifact, tls.Release
	if a.ExpectedConsumerSetID == "" || a.GenerationSequence <= 0 || a.FencingToken <= 0 || !slices.Contains([]string{"shadow", "gray", "full"}, a.ReleaseChannel) ||
		a.ArtifactKind != model.PlatformArtifactKindCaddyRouteConfig || artifact.ArtifactKind != a.ArtifactKind || artifact.ID != a.ArtifactID || artifact.ScopeKey != a.ScopeKey ||
		artifact.Generation != a.ExpectedGeneration || artifact.GenerationSequence != a.GenerationSequence || artifact.ContentHash != a.ContentHash || artifact.Status != model.PlatformArtifactStatusValidated ||
		release.ID != a.ArtifactReleaseID || release.ArtifactID != a.ReleaseSetID || release.ArtifactKind != model.PlatformArtifactKindReleaseSet || release.ScopeKey != a.ScopeKey ||
		release.Status != model.PlatformArtifactReleaseStatusActive || release.ReleaseChannel != a.ReleaseChannel || release.FencingToken != a.FencingToken || release.Generation == "" || artifact.Metadata["release_set_generation"] != release.Generation {
		return payload, errors.New("TLS candidate binding mismatch")
	}
	if !platformsafety.EvaluateArtifactIntegrity(artifact, keys).Pass {
		return payload, errors.New("TLS candidate signature or digest rejected")
	}
	routes, err := VerifyRouteCandidate(route, scope, group, keys)
	if err != nil {
		return payload, err
	}
	if route.Assignment.ReleaseSetID != a.ReleaseSetID || route.Assignment.ArtifactReleaseID != a.ArtifactReleaseID || route.Assignment.FencingToken != a.FencingToken || route.Assignment.ScopeKey != a.ScopeKey || route.Release.Generation != release.Generation {
		return payload, errors.New("TLS and route candidates belong to different releases")
	}
	payload, err = DecodeTLSCandidate(artifact)
	if err != nil {
		return payload, err
	}
	policyDigest, err := platformconfig.Digest(payload.Policy)
	if err != nil || payload.Policy.Scope != a.ScopeKey || payload.Lineage.PolicyDigest != policyDigest || !reflect.DeepEqual(payload.Lineage, routes.Lineage) || payload.Generation != routes.Generation {
		return payload, errors.New("TLS candidate policy or route lineage mismatch")
	}
	for key, value := range platformconfig.LineageMetadata(payload.Lineage) {
		if value == "" || artifact.Metadata[key] != value {
			return payload, errors.New("TLS candidate lineage binding mismatch")
		}
	}
	intent := platformconfig.PlatformIntent{TLS: payload.Certificates}
	hosts := map[string]map[string]bool{}
	for _, r := range routes.Routes {
		intent.Routes = append(intent.Routes, r.RouteIntent)
		if hosts[r.Hostname] == nil {
			hosts[r.Hostname] = map[string]bool{}
		}
		hosts[r.Hostname][r.TLSPolicy] = true
	}
	// TLS is selected by SNI hostname, while platform and application paths
	// may share that hostname. The signed hostname reference must match an
	// actual route policy; it does not rewrite the other paths' policies.
	for _, cert := range payload.Certificates {
		if !hosts[cert.Hostname][cert.Policy] {
			return payload, errors.New("TLS certificate reference lacks a matching route policy")
		}
		delete(hosts, cert.Hostname)
	}
	for _, policies := range hosts {
		for policy := range policies {
			if policy != "" {
				return payload, errors.New("route TLS policy has no certificate reference")
			}
		}
	}
	// The signed artifact's original creation time bounds historical events.
	// These events are not renewed or converted to live TLS readiness evidence.
	captured := artifact.CreatedAt
	allowlist, err := platformconfig.CompileTLSDomains(intent, platformconfig.RuntimeSnapshot{CapturedAt: &captured, TLSDomains: payload.DomainStates})
	if err != nil {
		return payload, err
	}
	equal := func(a, b []model.EdgeTLSAllowlistEntry) bool {
		if len(a) == 0 && len(b) == 0 {
			return true
		}
		return reflect.DeepEqual(a, b)
	}
	if !equal(allowlist, payload.TLSAllowlist) || !equal(allowlist, routes.TLSAllowlist) {
		return payload, errors.New("TLS candidate allowlist differs from domain facts or route artifact")
	}
	return payload, nil
}

// DecodeTLSCandidate checks wire shape, not provenance. Only use on a
// member verified locally or by the authenticated selection endpoint.
func DecodeTLSCandidate(artifact model.PlatformArtifact) (TLSCandidatePayload, error) {
	var payload TLSCandidatePayload
	raw, err := json.Marshal(artifact.Content)
	if err != nil {
		return payload, errors.New("TLS candidate content invalid")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&payload) != nil || dec.Decode(&struct{}{}) != io.EOF || payload.Schema != platformconfig.SchemaVersion || payload.Generation != artifact.Metadata["intent_generation"] || platformconfig.ValidatePolicySnapshot(payload.Policy) != nil {
		return payload, errors.New("TLS candidate schema invalid")
	}

	return payload, nil
}

func ReleaseContainsTLS(parent, child model.PlatformArtifact) bool {
	ids, ok := parent.Content["artifact_ids"].([]any)
	kinds, valid := parent.Content["artifact_kinds"].([]any)
	if !ok || !valid || len(ids) != len(kinds) || child.ID == "" || child.ArtifactKind != model.PlatformArtifactKindCaddyRouteConfig {
		return false
	}
	found := false
	for i, id := range ids {
		if id == child.ID {
			if found || kinds[i] != child.ArtifactKind {
				return false
			}
			found = true
		}
	}
	return found
}
