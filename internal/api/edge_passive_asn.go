package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"fugue/internal/api/internal/passiveobservation"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

type passiveASNCheckpoint = checkpoint.State
type passiveASNDNSProof = checkpoint.DNSProof
type passiveFleetSnapshot = checkpoint.FleetSnapshot

type passiveASNWindow struct {
	passiveobservation.Window
	dnsProofs map[string]passiveASNDNSProof
}

// Default-on observation over the authenticated Front sample path. This
// worker cannot change placement, publish DNS, or issue business requests.
func (s *Server) StartBackgroundPassiveASN(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	var logf passiveobservation.Logger
	if s.log != nil {
		logf = s.log.Printf
	}
	fastCtx, stop := context.WithCancel(ctx)
	var fast sync.WaitGroup
	fast.Go(func() { s.runPassiveForwarding(fastCtx) })
	s.passiveASN.Run(ctx, s.store.WithAPIPassiveASNObservation, s.observePassiveASN, logf)
	stop()
	fast.Wait()
}

func (s *Server) runPassiveForwarding(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var lastWarning time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		pass, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, err := s.store.WithAPIPassiveASNObservation(pass, func() error {
			return s.observePassiveForwarding(pass, time.Now().UTC())
		})
		cancel()
		if err != nil && ctx.Err() == nil && s.log != nil && time.Since(lastWarning) >= time.Minute {
			s.log.Printf("passive forwarding update failed: %v", err)
			lastWarning = time.Now()
		}
	}
}

func (s *Server) observePassiveForwarding(ctx context.Context, at time.Time) error {
	nodes, _, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return err
	}
	if len(nodes) > 32 {
		return errors.New("passive forwarding inventory exceeds observation bound")
	}
	eligible := make([]model.EdgeNode, 0, len(nodes))
	byID := make(map[string]model.EdgeNode, len(nodes))
	for _, node := range nodes {
		if !evidence.EligibleFront(node, at) {
			continue
		}
		if _, exists := byID[node.ID]; exists {
			return errors.New("ambiguous passive forwarding identity")
		}
		byID[node.ID] = node
		eligible = append(eligible, node)
	}
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	fronts := s.collectPassiveFronts(readCtx, eligible)
	cancel()
	obs := checkpoint.Observation{At: at, ForwardSuccess: make(map[string]time.Time)}
	obs.Identities = make(map[string]edgequality.PassiveEdgeIdentity)
	for _, read := range fronts {
		node, found := byID[read.node]
		if !found || read.status != "ready" || read.identity == nil || read.stats == nil {
			continue
		}
		if read.stats.ForwardingFailed() {
			for _, address := range []string{node.PublicIPv4, node.PublicIPv6} {
				if address != "" {
					obs.ForwardingFailures = append(obs.ForwardingFailures, edgequality.PassiveEndpoint{EdgeID: node.ID, GroupID: node.EdgeGroupID, Address: address})
				}
			}
		} else if !read.stats.LastForwardSuccess.IsZero() {
			obs.Identities[node.ID] = edgequality.PassiveEdgeIdentity{GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4, IPv6: node.PublicIPv6}
			obs.ForwardSuccess[node.ID] = read.stats.LastForwardSuccess
		}
	}
	if len(obs.ForwardingFailures)+len(obs.ForwardSuccess) > 0 {
		if _, err := s.store.UpdateAPIPassiveASNCheckpoint(ctx, obs.ApplyForwarding); err != nil {
			return err
		}
	}
	return s.persistPassiveRecovery(ctx, byID, fronts)
}

func (s *Server) observePassiveASN(ctx context.Context, now time.Time) (passiveobservation.Window, error) {
	window := passiveASNWindow{Window: passiveobservation.Window{ObservedAt: now}}
	policies, err := s.passiveASNSignedMappings(ctx)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	bulk, sourceAt, risDigest := s.passiveASN.MappingSnapshot()
	attribution, err := evidence.SelectAttribution(policies, now, bulk, sourceAt)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	rules, mapping := attribution.Rules, attribution.Mapping
	window.Rules, window.DNSNodes, window.BGPSourceAt = rules, len(policies), attribution.BGPSourceAt
	nodes, _, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return passiveobservation.Window{}, err
	}
	if len(nodes) > 32 {
		return passiveobservation.Window{}, errors.New("passive ASN edge inventory exceeds observation bound")
	}
	identities := make(map[string]edgequality.PassiveEdgeIdentity)
	var edgeIDs []string
	var eligible []model.EdgeNode
	for _, node := range nodes {
		if !evidence.EligibleFront(node, now) {
			continue
		}
		if _, exists := identities[node.ID]; exists {
			return passiveobservation.Window{}, errors.New("ambiguous physical edge identity for passive ASN")
		}
		identities[node.ID] = edgequality.PassiveEdgeIdentity{
			GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4, IPv6: node.PublicIPv6, Bundle: node.RouteBundleVersion,
		}
		edgeIDs = append(edgeIDs, node.ID)
		eligible = append(eligible, node)
	}
	fronts := s.collectPassiveFronts(ctx, eligible)
	fleet := make(map[string]passiveobservation.FleetEdge, len(nodes))
	for _, node := range nodes {
		status := "inventory_not_eligible"
		if _, ok := identities[node.ID]; ok {
			status = "front_unavailable"
		}
		fleet[node.ID] = passiveobservation.FleetEdge{ID: node.ID, Status: status}
	}
	var holds []edgequality.PassiveEndpoint
	writeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	for _, read := range fronts {
		id := identities[read.node]
		id.Front = read.identity
		identities[read.node] = id
		// Front reservoirs can still replace samples in the current open
		// bucket. Persist only closed buckets so first-write wins remains valid.
		closed := slices.DeleteFunc(read.samples, func(sample model.EdgeNetworkSample) bool {
			return !sample.ObservedAt.Before(now.Truncate(edgequality.PassiveASNInterval))
		})
		if len(closed) != 0 {
			for chunk := range slices.Chunk(closed, 128) {
				written, err := s.store.RecordEdgeAPIPassiveFrontSamples(writeCtx, chunk)
				if err != nil {
					read.status = "sample_store_unavailable"
					break
				}
				if !written {
					cancel()
					return passiveobservation.Window{}, errors.New("passive ASN sample writer no longer holds ownership")
				}
			}
		}
		fleet[read.node] = passiveobservation.FleetEdge{ID: read.node, Status: read.status, Samples: len(closed), Stats: read.stats}
		if s.log != nil {
			s.log.Printf("passive Front: edge_id=%s status=%s samples=%d", read.node, read.status, len(read.samples))
		}
	}
	cancel()
	successes := make(map[string]time.Time)
	for edge, id := range identities {
		row := fleet[edge]
		if row.Status == "ready" && id.Front != nil && row.Stats != nil && !row.Stats.ForwardingFailed() {
			successes[edge] = row.Stats.LastForwardSuccess
		}
		// Without a selected Front providing feedback, the endpoint may
		// keep serving but must not receive exploratory traffic.
		if row.Status == "ready" && !passiveobservation.ExplorationHold(row.Stats) {
			continue
		}
		for _, address := range []string{id.IPv4, id.IPv6} {
			if address != "" {
				holds = append(holds, edgequality.PassiveEndpoint{EdgeID: edge, GroupID: id.GroupID, Address: address})
			}
		}
	}
	slices.SortFunc(holds, func(a, b edgequality.PassiveEndpoint) int {
		if a.EdgeID != b.EdgeID {
			return strings.Compare(a.EdgeID, b.EdgeID)
		}
		return strings.Compare(a.Address, b.Address)
	})
	var failures []edgequality.PassiveEndpoint
	for _, endpoint := range holds {
		row := fleet[endpoint.EdgeID]
		if row.Status == "ready" && identities[endpoint.EdgeID].Front != nil && row.Stats.ForwardingFailed() {
			failures = append(failures, endpoint)
		}
	}
	sampleReadCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	windows, err := evidence.ReadClosedWindows(sampleReadCtx, now, edgeIDs, s.store.ListPassiveEdgeNetworkSamples)
	cancel()
	if err != nil {
		return passiveobservation.Window{}, err
	}
	window.CappedEdges = windows.CappedEdges
	window.Edges = len(identities)
	// Replay the preceding real window before raw storage prunes it. Never
	// mix widely separated windows or promote its original timestamps.
	classification := evidence.ClassifyClosedWindows(windows, identities, attribution, risDigest, now)
	coverage := classification.CurrentCoverage
	coverage.FleetEstimates = nil
	window.Coverage = coverage
	var result checkpoint.TransitionResult
	// Observe each selected authority even when it received no new sample.
	// Read failure never fails or renews the measurement history.
	s.observePassiveASNDNS(ctx, policies, &window)
	if rules > 0 || mapping == evidence.RISMapping {
		observation := checkpoint.Observation{
			ForwardSuccess: successes,
			At:             now, Windows: windows, Classification: classification, Identities: identities,
			Attribution: attribution, Holds: holds, ForwardingFailures: failures, DNSProofs: window.dnsProofs,
		}
		updated, err := s.store.UpdateAPIPassiveASNCheckpoint(ctx, func(raw []byte) ([]byte, error) {
			next, details, err := observation.Apply(raw)
			result = details
			return next, err
		})
		if err != nil {
			return passiveobservation.Window{}, err
		}
		if !updated {
			return passiveobservation.Window{}, errors.New("passive ASN observation checkpoint busy")
		}
	}
	window.Retained, window.Preferring, window.Saturated = result.Retained, result.Preferring, result.Saturated
	window.DNSWireVerified, window.DNSVerified = result.DNSWireVerified, result.DNSVerified
	for _, rank := range result.Ranks {
		row := fleet[rank.Rank.Edge.EdgeID]
		row.Ranks = append(row.Ranks, rank)
		fleet[row.ID] = row
	}
	for _, row := range fleet {
		window.Fleet = append(window.Fleet, row)
	}
	slices.SortFunc(window.Fleet, func(a, b passiveobservation.FleetEdge) int { return strings.Compare(a.ID, b.ID) })
	if s.log != nil {
		for _, row := range window.Fleet {
			for _, result := range row.Ranks {
				rank := result.Rank
				s.log.Printf("passive fleet: edge_id=%s family=%d tier=%d basis=%s confident_peers=%d estimated_peers=%d comparable_peers=%d evidence_at=%s front=%s closed_samples=%d live_tier=%d live_basis=%s historical_snapshot_at=%s vote_score=%d",
					row.ID, rank.Family, rank.Tier, rank.Basis, rank.ConfidentPeers, rank.EstimatedPeers, rank.ComparablePeers, rank.EvidenceAt.Format(time.RFC3339), row.Status, row.Samples, result.Live.Tier, result.Live.Basis, result.Historical.Format(time.RFC3339), rank.VoteScore)
			}
		}
	}
	if s.log != nil {
		s.log.Printf("passive ASN: mapping_rules=%d bgp_source_at=%s edges=%d capped_edges=%d connections=%d classified=%d rtt=%d classified_rtt=%d reused_bundle_samples=%d retained=%d preferred=%d saturated=%d dns_nodes=%d dns_reads=%d dns_answers=%d ecs=%d ecs_asn_hints=%d dns_verified=%d dns_wire_verified=%d",
			window.Rules, window.BGPSourceAt.Format(time.RFC3339), window.Edges, window.CappedEdges, coverage.Connections, coverage.Classified, coverage.TCPRTT, coverage.ClassifiedRTT,
			coverage.ReusedBundleSamples, window.Retained, window.Preferring, window.Saturated, window.DNSNodes, window.DNSReads, window.DNSAnswers, window.DNSECS, window.DNSASNHints, window.DNSVerified, window.DNSWireVerified)
	}
	return window.Window, nil
}

func (s *Server) passiveASNSignedMappings(ctx context.Context) ([]platformconfig.DNSClientPolicy, error) {
	gate, _, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow", s.store.NewPlatformArtifactReadOnlySessionContext(ctx))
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
	source, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, policy.DNSPolicyArtifactID)
	if err != nil {
		return nil, err
	}
	if source.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || source.ScopeKey != policy.TargetScope ||
		source.ContentHash != policy.DNSPolicyDigest || !signed(source) {
		return nil, errors.New("passive ASN mapping source not trusted")
	}
	if clients, ok := lookupCachedPassiveASNClients(source.ContentHash); ok {
		return clients, nil
	}
	var input platformproducer.ProjectionPolicyInput
	if decodeCompilerArtifactContent(source, &input) != nil || len(input.Clients) > 8 ||
		platformconfig.ValidateDNSClientPolicies(input.Clients) != nil {
		return nil, errors.New("passive ASN DNS client mappings invalid or out of bounds")
	}
	storeCachedPassiveASNClients(source.ContentHash, input.Clients)
	return cloneDNSClientPolicies(input.Clients), nil
}

const passiveASNClientsCacheLimit = 64

var passiveASNClientsCache struct {
	mu      sync.RWMutex
	entries map[string][]platformconfig.DNSClientPolicy
	order   []string
}

func cloneDNSClientPolicies(in []platformconfig.DNSClientPolicy) []platformconfig.DNSClientPolicy {
	if in == nil {
		return nil
	}
	out := slices.Clone(in)
	for i := range out {
		out[i].Rules = slices.Clone(out[i].Rules)
	}
	return out
}

func lookupCachedPassiveASNClients(contentHash string) ([]platformconfig.DNSClientPolicy, bool) {
	key := strings.TrimSpace(contentHash)
	if key == "" {
		return nil, false
	}
	passiveASNClientsCache.mu.RLock()
	cached, ok := passiveASNClientsCache.entries[key]
	passiveASNClientsCache.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return cloneDNSClientPolicies(cached), true
}

func storeCachedPassiveASNClients(contentHash string, clients []platformconfig.DNSClientPolicy) {
	key := strings.TrimSpace(contentHash)
	if key == "" {
		return
	}
	passiveASNClientsCache.mu.Lock()
	defer passiveASNClientsCache.mu.Unlock()
	if passiveASNClientsCache.entries == nil {
		passiveASNClientsCache.entries = make(map[string][]platformconfig.DNSClientPolicy, passiveASNClientsCacheLimit)
	}
	if _, exists := passiveASNClientsCache.entries[key]; exists {
		return
	}
	if len(passiveASNClientsCache.order) >= passiveASNClientsCacheLimit {
		delete(passiveASNClientsCache.entries, passiveASNClientsCache.order[0])
		passiveASNClientsCache.order = passiveASNClientsCache.order[1:]
	}
	passiveASNClientsCache.entries[key] = cloneDNSClientPolicies(clients)
	passiveASNClientsCache.order = append(passiveASNClientsCache.order, key)
}

func (s *Server) observePassiveASNDNS(ctx context.Context, policies []platformconfig.DNSClientPolicy, window *passiveASNWindow) {
	dnsCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	window.dnsProofs = make(map[string]passiveASNDNSProof, len(policies))
	for _, policy := range policies {
		if dnsCtx.Err() != nil {
			break
		}
		nodeCtx, cancel := context.WithTimeout(dnsCtx, 4*time.Second)
		read, err := s.readPlatformDNSDecisions(nodeCtx, policy.NodeID, "", "", 16)
		cancel()
		if err != nil {
			continue
		}
		window.DNSReads++
		observed := backendproof.ObserveDNS(read.Snapshot, read.Backend.PodUID, read.scopeKey, window.ObservedAt, read.EvaluatedAt)
		window.DNSAnswers += observed.Answers
		window.DNSECS += observed.ECS
		window.DNSASNHints += observed.ASNHints
		if observed.Proof.Publication.ArtifactID != "" && observed.Proof.PodUID != "" {
			window.dnsProofs[policy.NodeID] = observed.Proof
		}
	}
}
