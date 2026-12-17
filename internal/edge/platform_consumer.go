package edge

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/edgetopology"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/routeartifact"
	"fugue/internal/routeproof"
)

type PlatformCandidateStatus struct {
	TrafficRelease   *model.TrafficReleaseBinding `json:"traffic_release,omitempty"`
	State            string                       `json:"state"`
	ArtifactID       string                       `json:"artifact_id,omitempty"`
	Digest           string                       `json:"digest,omitempty"`
	ReleaseSetID     string                       `json:"release_set_id,omitempty"`
	RouteCount       int                          `json:"route_count"`
	RouteIndexDigest string                       `json:"route_index_digest,omitempty"`
	Sequence         int64                        `json:"sequence,omitempty"`
	VerifiedAt       time.Time                    `json:"verified_at,omitempty"`
	ReportedAt       time.Time                    `json:"reported_at,omitempty"`
	LastError        string                       `json:"last_error,omitempty"`
	Execution        *PlatformCandidateExecution  `json:"execution,omitempty"`
}

type edgePlatformCandidate struct {
	ReleaseSet       *model.PlatformArtifact          `json:"release_set,omitempty"`
	TrafficRelease   *model.TrafficReleaseBinding     `json:"traffic_release,omitempty"`
	TLSReadiness     *platformTLSReadinessReceipt     `json:"tls_readiness,omitempty"`
	Artifact         model.PlatformArtifact           `json:"artifact"`
	Assignment       model.PlatformConsumerAssignment `json:"assignment"`
	Release          model.PlatformArtifactRelease    `json:"release"`
	Sequence         int64                            `json:"sequence"`
	VerifiedAt       time.Time                        `json:"verified_at"`
	RouteIndexDigest string                           `json:"route_index_digest"`
	Execution        *PlatformCandidateExecution      `json:"execution,omitempty"`
}

// validatePlatformCandidateIndex probes a detached bundle using the same
// projection and lookup semantics as serving. It never loads Caddy, publishes
// the index, or changes the serving cache, so its evidence remains shadow-only.
func validatePlatformCandidateIndex(artifact model.PlatformArtifact, edgeGroupID string, snapshots ...model.EdgeRouteIntentSnapshot) (string, error) {
	bundle, err := materializePlatformRouteCandidate(artifact, edgeGroupID, snapshots...)
	if err != nil {
		return "", err
	}
	index := buildEdgeRouteIndex(bundle, edgeGroupID, routePublicationMetadata{Candidate: true})
	if err := probePlatformCandidateIndex(bundle, index); err != nil {
		return "", err
	}
	return platformconfig.Digest(bundle)
}

func probePlatformCandidateIndex(bundle model.EdgeRouteBundle, index *edgeRouteIndex) error {
	for _, expected := range bundle.Routes {
		if !model.EdgeRoutePolicyAllowsTraffic(expected.RoutePolicy) {
			continue
		}
		want, err := routeproof.Digest(expected)
		if err != nil {
			return err
		}
		if err = probePlatformCandidateRoute(expected, index, bundle.Version, want); err != nil {
			return err
		}
	}
	return nil
}

func probePlatformCandidateRoute(expected model.EdgeRouteBinding, index *edgeRouteIndex, bundleVersion, wantDigest string) error {
	actual, ok, fallback, version, _ := index.routeForRequest(expected.Hostname, expected.PathPrefix)
	if !ok || version != bundleVersion || (expected.Status == model.EdgeRouteStatusActive && fallback) {
		return errors.New("candidate route index lookup failed")
	}
	got, err := routeproof.Digest(actual)
	if err != nil || wantDigest != got {
		return errors.New("candidate route index behavior mismatch")
	}
	return nil
}

func (s *Service) runPlatformShadowConsumer(ctx context.Context) {
	if s.PlatformTokenFile == "" {
		return
	}
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		s.syncPlatformConsumersOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Service) syncPlatformConsumersOnce(ctx context.Context) {
	servingErr := s.SyncPlatformServingOnce(ctx)
	bundle, _ := s.Bundle()
	if servingErr != nil && ctx.Err() == nil {
		if servingObservationChanged(servingErr) {
			s.Logger.Printf("edge traffic serving convergence pending: %v", servingErr)
		} else {
			s.Logger.Printf("edge traffic serving verification failed: %v", servingErr)
		}
	}
	// A group bundle can predate this physical member. Keep capability
	// observations alive until the API assigns serving to this exact consumer.
	// A restarted reader with an unusable cache can also be the only
	// reader able to stage the next signed candidate. Keep serving ownership
	// and its cursor untouched. An HTTP failure alone never enables shadow.
	status := s.Status()
	expiredReader := servingErr != nil && !status.Healthy && status.MaxStaleExceeded
	if bundle.TrafficRelease == nil || errors.Is(servingErr, platformconsumer.ErrNoServingAssignment) || expiredReader {
		if err := s.SyncPlatformShadowOnce(ctx); err != nil && ctx.Err() == nil {
			s.mu.Lock()
			s.platformCandidate.State = "failed"
			s.platformCandidate.LastError = err.Error()
			s.mu.Unlock()
			s.Logger.Printf("edge platform candidate failed: %v", err)
		}
		if err := s.SyncPlatformTLSShadowOnce(ctx); err != nil && ctx.Err() == nil {
			s.mu.Lock()
			s.platformTLSCandidate.State = "failed"
			s.platformTLSReadiness = nil
			s.platformTLSCandidate.TLSVerified = false
			s.platformTLSCandidate.LastError = err.Error()
			s.mu.Unlock()
			s.Logger.Printf("edge platform TLS candidate failed: %v", err)
		}
	} else {
		s.mu.Lock()
		s.platformCandidate.State, s.platformTLSCandidate.State = "inactive", "inactive"
		s.mu.Unlock()
	}
}

func (s *Service) SyncPlatformShadowOnce(ctx context.Context) error {
	s.platformConsumerMu.Lock()
	defer s.platformConsumerMu.Unlock()
	// A missing/corrupt activation file cannot authorize either A/B worker.
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return errors.New("edge platform reporting activation unavailable")
	}
	if selection.candidate || selection.reporterInactive {
		s.mu.Lock()
		s.platformCandidate.State = "inactive"
		s.platformCandidate.ReportedAt = time.Time{}
		s.mu.Unlock()
		return nil
	}
	if strings.TrimSpace(s.Config.CachePath) == "" {
		return errors.New("edge platform candidate cache path is required")
	}
	client := platformconsumer.Client{BaseURL: s.Config.APIURL, TokenFile: s.PlatformTokenFile, HTTPClient: s.HTTPClient, AuthorityID: platformcontrol.ConsumerAuthorityID(s.Config.EdgeGroupID)}
	id, assignment, artifact, release, err := client.Sync(ctx, model.PlatformConsumerComponentEdgeWorker, s.Config.EdgeID, platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey), model.PlatformArtifactKindEdgeRouteBundle)
	if err != nil {
		return err
	}
	payload, err := s.verifyPlatformRouteCandidate(artifact, assignment, release)
	if err != nil {
		return err
	}
	parent, err := client.ReleaseSet(ctx, id, assignment, release)
	if err != nil {
		return err
	}
	if assignment.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow {
		return errors.New("edge shadow observation requires a shadow assignment")
	}
	projection, err := s.releases.ProjectRelease(parent, artifact, assignment, release, bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs))
	if err != nil {
		return err
	}
	routeIndexDigest, err := validatePlatformCandidateIndex(artifact, s.Config.EdgeGroupID, projection)
	if err != nil {
		return err
	}
	path := s.Config.CachePath + ".platform-shadow.json"
	var prev edgePlatformCandidate
	if b, e := platformconsumer.ReadFile(path, 8<<20); e == nil {
		if json.Unmarshal(b, &prev) != nil || prev.Sequence <= 0 || prev.Sequence == math.MaxInt64 {
			return errors.New("edge platform candidate cursor is corrupt")
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return errors.New("edge platform candidate cursor unavailable")
	}
	if prev.Assignment.FencingToken > assignment.FencingToken || prev.Assignment.GenerationSequence > assignment.GenerationSequence {
		return errors.New("edge platform candidate replay rejected")
	}
	execution, err := s.executePlatformCandidate(ctx, artifact, assignment, routeIndexDigest, projection)
	if err != nil {
		return err
	}
	if err := client.CheckAssignment(ctx, id, assignment); err != nil {
		return err
	}
	c := edgePlatformCandidate{ReleaseSet: &parent, TrafficRelease: projection.TrafficRelease, Artifact: artifact, Assignment: assignment, Release: release, Sequence: max(prev.Sequence+1, time.Now().UnixNano()), VerifiedAt: time.Now().UTC(), RouteIndexDigest: routeIndexDigest, Execution: execution}
	b, err := json.Marshal(c)
	if err != nil {
		return errors.New("encode edge platform candidate failed")
	}
	if err := lkgcache.AtomicWriteFile(path, b, 0600); err != nil {
		return errors.New("persist edge platform candidate failed")
	}
	status := s.Status()
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	// Candidate verification cannot identify the independent applied/LKG
	// member. Keep those facts, their cursor and retention roots in serving.
	h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: id.BoundConsumerID(), Component: id.Component, NodeID: id.NodeID, ArtifactKind: assignment.ArtifactKind, ScopeKey: assignment.ScopeKey, ReleaseSetID: assignment.ReleaseSetID, ExpectedConsumerSetID: assignment.ExpectedConsumerSetID, FencingToken: assignment.FencingToken, ProtocolVersion: model.PlatformConsumerProtocolVersionV1, SchemaVersion: model.PlatformConsumerSchemaVersionV1, Sequence: c.Sequence, IssuedAt: time.Now().UTC(), Nonce: hex.EncodeToString(nonce), GenerationSequence: assignment.GenerationSequence, DesiredGeneration: assignment.ExpectedGeneration, CandidateGeneration: assignment.ExpectedGeneration, ApplyStatus: "staged", ProbeStatus: "shadow_validated"}
	h.CompatibilityCapabilities = []string{platformcontrol.TrafficReleaseCapabilityV1, platformcontrol.CellRoutesCapabilityV1, platformcontrol.PhysicalNetworkBoundedCapabilityV3, platformcontrol.PhysicalNetworkDeliveryCapabilityV4, platformcontrol.PhysicalNetworkFailureAwareCapabilityV5, platformcontrol.PhysicalComparableDeliveryCapabilityV6, platformcontrol.PhysicalPairedContinuityCapabilityV7, platformcontrol.PhysicalDynamicQualityCapabilityV1, platformcontrol.PhysicalOrderCapabilityV1, platformcontrol.PhysicalOrderProjectionCapabilityV1, platformcontrol.BusinessEdgeExplorationCapabilityV1, platformcontrol.BusinessDNSBaselineCapabilityV1, platformcontrol.BusinessUnifiedCapabilityV2, platformcontrol.DNSAvailabilityCapabilityV1}
	h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, platformcontrol.DNSAvailabilityRedundantCapabilityV2, platformcontrol.StaticEdgePolicyCapabilityV1, platformcontrol.PhysicalLastValidCapabilityV8, platformcontrol.SharedCustomHostTLSCapabilityV1, platformcontrol.AppVersionReleaseCapabilityV1)
	h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, platformcontrol.OriginServiceBindingCapabilityV1)
	if strings.TrimSpace(status.CaddyAppliedVersion) == strings.TrimSpace(status.BundleVersion) && strings.TrimSpace(status.CaddyLastError) == "" && s.metricSnapshot().Metrics.CaddyRouteCount > 0 {
		h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, "caddy_apply_probe")
	}
	h.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
	if err != nil {
		return err
	}
	var receipt model.PlatformConsumerHeartbeatResponse
	currentSelection, err := s.selectRouteBundleSource()
	if err != nil || currentSelection != selection {
		return errors.New("edge platform reporting activation changed")
	}
	if err = client.PostJSON(ctx, "/v1/platform-state/consumers/shadow-heartbeat", id.Token, h, &receipt); err != nil {
		return err
	}
	if !receipt.Consumer.IdentityVerified || receipt.Consumer.ConsumerID != h.ConsumerID || receipt.Consumer.Sequence != h.Sequence || receipt.Consumer.ExpectedConsumerSetID != h.ExpectedConsumerSetID || receipt.Consumer.EvidenceHash != h.EvidenceHash {
		return errors.New("edge platform heartbeat receipt mismatch")
	}
	s.mu.Lock()
	s.platformCandidate = PlatformCandidateStatus{TrafficRelease: projection.TrafficRelease, State: "shadow_verified", ArtifactID: assignment.ArtifactID, Digest: assignment.ContentHash, ReleaseSetID: assignment.ReleaseSetID, RouteCount: len(payload.Routes), RouteIndexDigest: routeIndexDigest, Sequence: c.Sequence, VerifiedAt: c.VerifiedAt, ReportedAt: time.Now().UTC(), Execution: execution}
	s.mu.Unlock()
	s.Logger.Printf("edge platform candidate verified; artifact=%s digest=%s routes=%d sequence=%d serving=%s", assignment.ArtifactID, assignment.ContentHash, len(payload.Routes), c.Sequence, status.ServingGeneration)
	return nil
}

type platformRouteCandidatePayload struct {
	EdgeSelectionGrants []edgetopology.RouteGrant      `json:"edge_selection_grants,omitempty"`
	Schema              string                         `json:"schema_version"`
	Generation          string                         `json:"generation"`
	Routes              []platformconfig.CompiledRoute `json:"routes"`
	CachePolicies       []model.CachePolicy            `json:"cache_policies,omitempty"`
	TLSAllowlist        []model.EdgeTLSAllowlistEntry  `json:"tls_allowlist,omitempty"`
	Policy              platformconfig.PolicySnapshot  `json:"policy"`
	Lineage             platformconfig.Lineage         `json:"lineage"`
}

func (s *Service) verifyPlatformRouteCandidate(artifact model.PlatformArtifact, assignment model.PlatformConsumerAssignment, release model.PlatformArtifactRelease) (payload platformRouteCandidatePayload, err error) {
	if platformcontrol.ValidateConsumerScope(s.Config.PlatformScopeKey, s.Config.EdgeGroupID) != nil || assignment.ScopeKey != platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey) {
		return payload, errors.New("edge platform candidate belongs to another configured scope")
	}
	if !slices.Contains([]string{"shadow", "gray", "full"}, assignment.ReleaseChannel) || assignment.ExpectedConsumerSetID == "" || assignment.ReleaseSetID == "" || assignment.ArtifactReleaseID == "" || assignment.GenerationSequence <= 0 || assignment.FencingToken <= 0 || artifact.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || artifact.ScopeKey != assignment.ScopeKey || artifact.GenerationSequence != assignment.GenerationSequence || artifact.ID != assignment.ArtifactID || artifact.Status != model.PlatformArtifactStatusValidated || artifact.ContentHash != assignment.ContentHash || artifact.Generation != assignment.ExpectedGeneration || release.ID != assignment.ArtifactReleaseID || release.ArtifactID != assignment.ReleaseSetID || release.ArtifactKind != model.PlatformArtifactKindReleaseSet || release.ReleaseChannel != assignment.ReleaseChannel || release.Status != model.PlatformArtifactReleaseStatusActive || release.FencingToken != assignment.FencingToken || release.Generation == "" || artifact.Metadata["release_set_generation"] != release.Generation {
		return payload, errors.New("edge platform candidate binding mismatch")
	}
	if !platformsafety.EvaluateArtifactIntegrity(artifact, bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs)).Pass {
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
	if !shadowEdgeGrantsMatchPolicy(payload) {
		return payload, errors.New("edge platform candidate shadow grants differ from signed policy")
	}
	for key, value := range map[string]string{"intent_generation": payload.Lineage.IntentGeneration, "policy_generation": payload.Lineage.PolicyGeneration, "intent_digest": payload.Lineage.IntentDigest, "policy_digest": payload.Lineage.PolicyDigest, "input_snapshot_digest": payload.Lineage.InputSnapshotDigest, "compiler_version": payload.Lineage.CompilerVersion} {
		if value == "" || artifact.Metadata[key] != value {
			return payload, errors.New("edge platform candidate lineage binding mismatch")
		}
	}
	return payload, nil
}

func shadowEdgeGrantsMatchPolicy(payload platformRouteCandidatePayload) bool {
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

func matchesRouteArtifact(b *model.TrafficReleaseBinding, artifact model.PlatformArtifact) bool {
	return b != nil && b.RouteArtifactID == artifact.ID && b.RouteArtifactDigest == artifact.ContentHash &&
		b.RouteArtifactGeneration == artifact.Generation && b.RouteArtifactSequence == artifact.GenerationSequence
}

func materializePlatformRouteCandidate(artifact model.PlatformArtifact, group string, snapshots ...model.EdgeRouteIntentSnapshot) (model.EdgeRouteBundle, error) {
	if len(snapshots) == 0 {
		return routeartifact.MaterializeForGroup(artifact, group)
	}
	if len(snapshots) != 1 {
		return model.EdgeRouteBundle{}, errors.New("ambiguous traffic projection")
	}
	snapshot := snapshots[0]
	if !matchesRouteArtifact(snapshot.TrafficRelease, artifact) {
		return model.EdgeRouteBundle{}, errors.New("traffic projection child differs")
	}
	return routeartifact.MaterializeSnapshotForGroup(snapshot, group)
}
