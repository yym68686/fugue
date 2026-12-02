package api

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

type passiveASNCheckpoint = checkpoint.State
type passiveASNDNSProof = checkpoint.DNSProof
type passiveFleetSnapshot = checkpoint.FleetSnapshot

// StartPassiveASNSourceRefresh keeps the API's serving inputs available
// independently of the process that runs the durable observation.
func (s *Server) StartPassiveASNSourceRefresh(ctx context.Context) {
	var logf observation.Logger
	if s.log != nil {
		logf = s.log.Printf
	}
	s.passiveASNSources.Run(ctx, logf)
}

// StartBackgroundPassiveASN collects over the authenticated Front path. It
// cannot change placement, publish DNS, or issue business requests.
func (s *Server) StartBackgroundPassiveASN(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	var logf observation.Logger
	if s.log != nil {
		logf = s.log.Printf
	}
	s.passiveASN.Run(ctx, s.store.WithAPIPassiveASNObservation, s.observePassiveASN, logf)
}

func (s *Server) observePassiveASN(ctx context.Context, now time.Time) (observation.Window, error) {
	var logf observation.Logger
	if s.log != nil {
		logf = s.log.Printf
	}
	return (observation.Pass{
		SignedMappings: s.passiveASNSignedMappings,
		Mapping:        s.passiveASNSources.Mapping,
		ListNodes: func(context.Context) ([]model.EdgeNode, error) {
			nodes, _, err := s.store.ListActiveEdgeNodes("")
			return nodes, err
		},
		HeartbeatFresh:   edgeNodeHeartbeatFresh,
		ReadFronts:       s.collectPassiveFronts,
		WriteSamples:     s.store.RecordEdgeAPIPassiveFrontSamples,
		ReadSamples:      s.store.ListPassiveEdgeNetworkSamples,
		UpdateCheckpoint: s.store.UpdateAPIPassiveASNCheckpoint,
		ReadDNS: func(ctx context.Context, node string) (observation.DNSRead, error) {
			read, err := s.readPlatformDNSDecisions(ctx, node, "", "", 16)
			return observation.DNSRead{Snapshot: read.Snapshot, EvaluatedAt: read.EvaluatedAt, PodUID: read.Backend.PodUID, ScopeKey: read.scopeKey}, err
		},
		Log: logf,
	}).Run(ctx, now)
}

func (s *Server) passiveASNSignedMappings(ctx context.Context) ([]platformconfig.DNSClientPolicy, error) {
	gate, _, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow", nil)
	if err != nil || !found {
		return nil, err
	}
	signed := func(a model.PlatformArtifact) bool {
		return a.Status == model.PlatformArtifactStatusValidated && s.store.VerifyPlatformArtifactIntegrity(a) == nil &&
			platformsafety.EvaluateArtifactIntegrity(a, s.bundleKeyring()).Pass
	}
	policy, err := platformproducer.Decode(gate)
	if err != nil || !signed(gate) {
		return nil, errors.New("passive ASN producer authority invalid")
	}
	if policy.DNSPolicyArtifactID == "" || policy.Mode == "paused" {
		return nil, nil
	}
	source, err := s.store.GetPlatformArtifactContext(ctx, policy.DNSPolicyArtifactID)
	if err != nil {
		return nil, err
	}
	if source.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || source.ScopeKey != policy.TargetScope ||
		source.ContentHash != policy.DNSPolicyDigest || !signed(source) {
		return nil, errors.New("passive ASN mapping source not trusted")
	}
	var input platformproducer.ProjectionPolicyInput
	if decodeCompilerArtifactContent(source, &input) != nil || len(input.Clients) > 8 ||
		platformconfig.ValidateDNSClientPolicies(input.Clients) != nil {
		return nil, errors.New("passive ASN DNS client mappings invalid or out of bounds")
	}
	return input.Clients, nil
}
