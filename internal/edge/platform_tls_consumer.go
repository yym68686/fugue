package edge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/routeartifact"
)

// TLS shadow evidence never attests artifact apply or changes serving authority.
type PlatformTLSCandidateStatus struct {
	Readiness        *TLSReadinessStatus `json:"readiness,omitempty"`
	State            string              `json:"state"`
	ArtifactID       string              `json:"artifact_id,omitempty"`
	Digest           string              `json:"digest,omitempty"`
	ReleaseSetID     string              `json:"release_set_id,omitempty"`
	RouteArtifactID  string              `json:"route_artifact_id,omitempty"`
	RouteDigest      string              `json:"route_digest,omitempty"`
	CertificateCount int                 `json:"certificate_count"`
	AllowlistCount   int                 `json:"allowlist_count"`
	Sequence         int64               `json:"sequence,omitempty"`
	VerifiedAt       time.Time           `json:"verified_at,omitempty"`
	ReportedAt       time.Time           `json:"reported_at,omitempty"`
	LastError        string              `json:"last_error,omitempty"`
	Serving          bool                `json:"serving"`
	TLSVerified      bool                `json:"tls_verified"`
}

type platformTLSCandidatePayload = routeartifact.TLSCandidatePayload

func (c edgePlatformCandidate) member() routeartifact.Member {
	return routeartifact.Member{Artifact: c.Artifact, Assignment: c.Assignment, Release: c.Release}
}

func (s *Service) verifyPlatformTLSCandidate(tls, route edgePlatformCandidate) (platformTLSCandidatePayload, error) {
	return routeartifact.VerifyTLSCandidate(tls.member(), route.member(), s.Config.PlatformScopeKey, s.Config.EdgeGroupID, bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs))
}

func (s *Service) SyncPlatformTLSShadowOnce(ctx context.Context) error {
	s.platformConsumerMu.Lock()
	defer s.platformConsumerMu.Unlock()
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return errors.New("TLS reporting activation unavailable")
	}
	if selection.candidate || selection.reporterInactive {
		s.mu.Lock()
		s.platformTLSCandidate.State, s.platformTLSCandidate.ReportedAt = "inactive", time.Time{}
		s.platformTLSReadiness = nil
		s.platformTLSCandidate.TLSVerified = false
		s.mu.Unlock()
		return nil
	}
	if strings.TrimSpace(s.Config.CachePath) == "" {
		return errors.New("TLS candidate cache path is required")
	}
	client := platformconsumer.Client{BaseURL: s.Config.APIURL, TokenFile: s.PlatformTokenFile, HTTPClient: s.HTTPClient, AuthorityID: platformcontrol.ConsumerAuthorityID(s.Config.EdgeGroupID)}
	id, a, artifact, release, err := client.Sync(ctx, model.PlatformConsumerComponentEdgeWorker, s.Config.EdgeID, platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey), model.PlatformArtifactKindCaddyRouteConfig)
	if err != nil {
		return err
	}
	_, ra, route, rr, err := client.Sync(ctx, model.PlatformConsumerComponentEdgeWorker, s.Config.EdgeID, platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey), model.PlatformArtifactKindEdgeRouteBundle)
	if err != nil {
		return err
	}
	c := edgePlatformCandidate{Artifact: artifact, Assignment: a, Release: release}
	if a.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow {
		return errors.New("TLS shadow observation requires a shadow assignment")
	}
	payload, err := s.verifyPlatformTLSCandidate(c, edgePlatformCandidate{Artifact: route, Assignment: ra, Release: rr})
	if err != nil {
		return err
	}
	path := s.Config.CachePath + ".platform-tls-shadow.json"
	var prev edgePlatformCandidate
	if raw, readErr := platformconsumer.ReadFile(path, 8<<20); readErr == nil {
		if json.Unmarshal(raw, &prev) != nil || prev.Sequence <= 0 || prev.Sequence == math.MaxInt64 {
			return errors.New("TLS candidate cursor is corrupt")
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return errors.New("TLS candidate cursor unavailable")
	}
	if prev.Assignment.FencingToken > a.FencingToken || prev.Assignment.GenerationSequence > a.GenerationSequence {
		return errors.New("TLS candidate replay rejected")
	}
	var readiness *platformTLSReadinessReceipt
	if payload.Policy.PublicationRole == platformconfig.PublicationRoleCellRoutes && a.ReleaseChannel == model.PlatformArtifactReleaseChannelShadow {
		// Capability enrollment must precede the first serving publication. The
		// verified pair proves supported configuration, never live certificates.
		parent, err := client.ReleaseSet(ctx, id, ra, rr)
		if err != nil {
			return err
		}
		projection, err := s.releases.ProjectRelease(parent, route, ra, rr, bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs))
		if err != nil {
			return err
		}
		var set platformconfig.ReleaseSet
		raw, _ := json.Marshal(parent.Content)
		if json.Unmarshal(raw, &set) != nil || set.PublicationRole != platformconfig.PublicationRoleCellRoutes || platformconfig.ValidateTrafficCohortProjection(parent, artifact) != nil {
			return errors.New("TLS shadow parent membership invalid")
		}
		member := false
		for i, kind := range set.ArtifactKinds {
			if kind == artifact.ArtifactKind {
				member = set.ArtifactIDs[i] == artifact.ID
			}
		}
		if !member {
			return errors.New("TLS shadow is not a declared parent member")
		}
		c.ReleaseSet, c.TrafficRelease = &parent, projection.TrafficRelease
	} else {
		readiness, err = s.observePlatformTLSReadiness(ctx, c, route, nil, payload, probePlatformTLS)
		if err != nil {
			return err
		}
	}
	c.TLSReadiness = readiness
	if err := client.CheckAssignment(ctx, id, a); err != nil {
		return err
	}
	if err := client.CheckAssignment(ctx, id, ra); err != nil {
		return err
	}
	c.Sequence, c.VerifiedAt = max(prev.Sequence+1, time.Now().UnixNano()), time.Now().UTC()
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if err := lkgcache.AtomicWriteFile(path, raw, 0600); err != nil {
		return errors.New("persist TLS candidate failed")
	}
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	// No independent TLS serving/LKG generation has been established yet.
	h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: id.BoundConsumerID(), Component: id.Component, NodeID: id.NodeID, ArtifactKind: a.ArtifactKind, ScopeKey: a.ScopeKey, ReleaseSetID: a.ReleaseSetID, ExpectedConsumerSetID: a.ExpectedConsumerSetID, FencingToken: a.FencingToken, ProtocolVersion: model.PlatformConsumerProtocolVersionV1, SchemaVersion: model.PlatformConsumerSchemaVersionV1, Sequence: c.Sequence, IssuedAt: c.VerifiedAt, Nonce: hex.EncodeToString(nonce), GenerationSequence: a.GenerationSequence, DesiredGeneration: a.ExpectedGeneration, CandidateGeneration: a.ExpectedGeneration, ApplyStatus: "staged", ProbeStatus: "shadow_validated"}
	h.CompatibilityCapabilities = []string{platformcontrol.TrafficReleaseCapabilityV1, platformcontrol.CellRoutesCapabilityV1, platformcontrol.PhysicalNetworkBoundedCapabilityV3, platformcontrol.PhysicalNetworkDeliveryCapabilityV4, platformcontrol.PhysicalNetworkFailureAwareCapabilityV5, platformcontrol.PhysicalComparableDeliveryCapabilityV6, platformcontrol.PhysicalPairedContinuityCapabilityV7, platformcontrol.PhysicalDynamicQualityCapabilityV1, platformcontrol.PhysicalOrderCapabilityV1, platformcontrol.PhysicalOrderProjectionCapabilityV1, platformcontrol.BusinessEdgeExplorationCapabilityV1, platformcontrol.BusinessDNSBaselineCapabilityV1, platformcontrol.BusinessUnifiedCapabilityV2, platformcontrol.DNSAvailabilityCapabilityV1}
	h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, platformcontrol.DNSAvailabilityRedundantCapabilityV2, platformcontrol.StaticEdgePolicyCapabilityV1, platformcontrol.PhysicalLastValidCapabilityV8, platformcontrol.SharedCustomHostTLSCapabilityV1, platformcontrol.AppVersionReleaseCapabilityV1)
	h.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
	if err != nil {
		return err
	}
	current, err := s.selectRouteBundleSource()
	if err != nil || current != selection {
		return errors.New("TLS reporting activation changed")
	}
	var receipt model.PlatformConsumerHeartbeatResponse
	if err = client.PostJSON(ctx, "/v1/platform-state/consumers/shadow-heartbeat", id.Token, h, &receipt); err != nil {
		return err
	}
	if !receipt.Consumer.IdentityVerified || receipt.Consumer.ConsumerID != h.ConsumerID || receipt.Consumer.Sequence != h.Sequence || receipt.Consumer.ExpectedConsumerSetID != h.ExpectedConsumerSetID || receipt.Consumer.EvidenceHash != h.EvidenceHash {
		return errors.New("TLS heartbeat receipt mismatch")
	}
	s.mu.Lock()
	s.platformTLSReadiness = readiness
	s.platformTLSCandidate = PlatformTLSCandidateStatus{State: "shadow_verified", ArtifactID: a.ArtifactID, Digest: a.ContentHash, ReleaseSetID: a.ReleaseSetID, RouteArtifactID: route.ID, RouteDigest: route.ContentHash, CertificateCount: len(payload.Certificates), AllowlistCount: len(payload.TLSAllowlist), Sequence: c.Sequence, VerifiedAt: c.VerifiedAt, ReportedAt: time.Now().UTC()}
	s.mu.Unlock()
	return nil
}
