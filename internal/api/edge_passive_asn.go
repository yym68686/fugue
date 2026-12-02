package api

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"fugue/internal/api/internal/passiveobservation"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

const passiveASNCheckpointKey = "edge-passive-asn-comparison/v1"

type passiveASNCheckpoint struct {
	CohortExploration bool                                        `json:"cohort_exploration,omitempty"`
	Mapping           string                                      `json:"mapping"`
	Comparisons       map[string]edgequality.PassiveASNComparison `json:"comparisons"`
	Cohorts           []passiveasn.Binding                        `json:"cohorts,omitempty"`
	ObservedAt        time.Time                                   `json:"observed_at,omitempty"`
	DNSProofs         map[string]passiveASNDNSProof               `json:"dns_proofs,omitempty"`
	ExplorationHolds  []edgequality.PassiveEndpoint               `json:"exploration_holds,omitempty"`
	Estimates         map[string]edgequality.PassiveASNComparison `json:"fleet_estimates,omitempty"`
	FleetSnapshots    map[int]passiveFleetSnapshot                `json:"fleet_snapshots,omitempty"`
	FleetLive         map[int][2]passiveFleetSnapshot             `json:"fleet_live_windows,omitempty"`
	FleetBootstrap    map[int]passiveFleetSnapshot                `json:"fleet_bootstrap,omitempty"`
}

type passiveASNDNSProof struct {
	Process, PodUID, ScopeKey string
	Publication               dnsserver.DNSDecisionPublication
	WireVerified              bool
	Verified                  bool // A replayable answer carried a classified client ASN.
}

func (p passiveASNDNSProof) inherit(prior passiveASNDNSProof) passiveASNDNSProof {
	if p.Process != prior.Process || p.PodUID != prior.PodUID || p.ScopeKey != prior.ScopeKey || p.Publication != prior.Publication {
		return p
	}
	p.WireVerified = p.WireVerified || prior.WireVerified || prior.Verified
	p.Verified = p.Verified || prior.Verified
	return p
}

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
	s.passiveASN.Run(ctx, func(run context.Context, observe func() error) (bool, error) {
		return s.store.WithAdvisoryLock(run, passiveASNCheckpointKey, observe)
	}, s.observePassiveASN, logf)
}

func (s *Server) observePassiveASN(ctx context.Context, now time.Time) (passiveobservation.Window, error) {
	window := passiveASNWindow{Window: passiveobservation.Window{ObservedAt: now}}
	policies, err := s.passiveASNSignedMappings(ctx)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	resolver, rules, err := passiveobservation.BuildResolver(policies)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	window.Rules, window.DNSNodes = rules, len(policies)
	mapping, err := platformconfig.Digest(policies)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	useRIS := len(policies) > 0
	for _, policy := range policies {
		useRIS = useRIS && len(policy.Rules) == 0
	}
	const risMapping = "ripe-ris-v1"
	if lookup, sourceAt := s.passiveASN.Mapping(); useRIS && lookup != nil && now.Sub(sourceAt) <= passiveasn.MaxSourceAge {
		resolver, mapping, window.BGPSourceAt = lookup, risMapping, sourceAt
	}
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
		if !node.Healthy || !edgeNodeHeartbeatFresh(node, now) || node.Draining || node.RouteBundleVersion == "" ||
			node.PublicIPv4 == "" && node.PublicIPv6 == "" {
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
				if err := s.store.RecordEdgeNetworkSamples(writeCtx, chunk, time.Time{}); err != nil {
					read.status = "sample_store_unavailable"
					break
				}
			}
		}
		fleet[read.node] = passiveobservation.FleetEdge{ID: read.node, Status: read.status, Samples: len(closed), Stats: read.stats}
		if s.log != nil {
			s.log.Printf("passive Front: edge_id=%s status=%s samples=%d", read.node, read.status, len(read.samples))
		}
	}
	cancel()
	for edge, id := range identities {
		row := fleet[edge]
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
	const perEdge = 1023
	sampleReadCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	complete := now.Truncate(edgequality.PassiveASNInterval)
	previousWindowEnd := complete.Add(-edgequality.PassiveASNWindow)
	capped := make(map[string]bool)
	readWindow := func(end time.Time) ([]model.EdgeNetworkSample, error) {
		batch, err := s.store.ListPassiveEdgeNetworkSamples(sampleReadCtx, edgeIDs, end.Add(-edgequality.PassiveASNWindow), end, perEdge+1)
		if err != nil {
			return nil, err
		}
		counts := make(map[string]int, len(edgeIDs))
		return slices.DeleteFunc(batch, func(sample model.EdgeNetworkSample) bool {
			counts[sample.EdgeID]++
			over := counts[sample.EdgeID] > perEdge
			if over {
				capped[sample.EdgeID] = true
			}
			return over
		}), nil
	}
	samples, err := readWindow(complete)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	prior, err := readWindow(previousWindowEnd)
	if err != nil {
		return passiveobservation.Window{}, err
	}
	cancel()
	window.CappedEdges = len(capped)
	window.Edges = len(identities)
	currentComparisons, coverage := edgequality.ComparePassiveASN(samples, identities, resolver, now)
	// Replay the preceding real window before raw storage prunes it. Never
	// mix widely separated windows or promote its original timestamps.
	historical, priorCoverage := edgequality.ComparePassiveASN(prior, identities, resolver, previousWindowEnd)
	comparisons := append(slices.Clone(historical), currentComparisons...)
	currentEstimates := coverage.FleetEstimates
	estimates := append(slices.Clone(priorCoverage.FleetEstimates), currentEstimates...)
	coverage.FleetEstimates = nil
	window.Coverage = coverage
	var ranks []passiveobservation.FleetStatus
	// Observe each selected authority even when it received no new sample.
	// Read failure never fails or renews the measurement history.
	s.observePassiveASNDNS(ctx, policies, &window)
	if rules > 0 || mapping == risMapping {
		const maxCheckpointBytes = 4 << 20
		updated, err := s.store.UpdateObservationCheckpoint(ctx, passiveASNCheckpointKey, func(raw []byte) ([]byte, error) {
			if len(raw) > maxCheckpointBytes {
				return nil, errors.New("passive ASN checkpoint exceeds bound")
			}
			last := passiveASNCheckpoint{}
			if len(raw) > 0 && json.Unmarshal(raw, &last) != nil {
				return nil, errors.New("passive ASN checkpoint is invalid")
			}
			if mapping == risMapping {
				comparisons = passiveobservation.RevalidateComparisons(comparisons, resolver)
			}
			next, changed, saturated := retainPassiveASN(last, mapping, comparisons)
			provisional, _, _ := retainPassiveASN(passiveASNCheckpoint{Mapping: last.Mapping, Comparisons: last.Estimates}, mapping, estimates)
			next.Estimates = provisional.Comparisons
			var admittedEstimates []edgequality.PassiveASNComparison
			for _, estimate := range next.Estimates {
				if passiveobservation.MatchesMapping(estimate, resolver) {
					admittedEstimates = append(admittedEstimates, estimate)
				}
			}
			window.Saturated = saturated
			admitted := make([]edgequality.PassiveASNComparison, 0, len(next.Comparisons))
			for _, comparison := range next.Comparisons {
				if mapping == risMapping && !passiveobservation.MatchesMapping(comparison, resolver) {
					continue
				}
				window.Retained++
				admitted = append(admitted, comparison)
				if comparison.Preferred != "" {
					window.Preferring++
				}
			}
			next.FleetSnapshots = make(map[int]passiveFleetSnapshot, 2)
			next.FleetLive = make(map[int][2]passiveFleetSnapshot, 2)
			next.FleetBootstrap = make(map[int]passiveFleetSnapshot, 2)
			for _, family := range []int{4, 6} {
				var endpoints []edgequality.PassiveEndpoint
				for edge, id := range identities {
					address := id.IPv4
					if family == 6 {
						address = id.IPv6
					}
					if address != "" {
						endpoints = append(endpoints, edgequality.PassiveEndpoint{EdgeID: edge, GroupID: id.GroupID, Address: address})
					}
				}
				live, effective, snapshot, fallbackAt := selectPassiveFleet(now, family, endpoints, admitted, admittedEstimates,
					previousWindowEnd, historical, priorCoverage.FleetEstimates, last.FleetSnapshots[family], resolver)
				if !snapshot.At.IsZero() {
					next.FleetSnapshots[family] = snapshot
				}
				current := capturePassiveFleet(complete, passiveasn.RankFleet(family, endpoints, currentComparisons), currentComparisons)
				previous := capturePassiveFleet(previousWindowEnd, passiveasn.RankFleet(family, endpoints, historical), historical)
				next.FleetLive[family] = [2]passiveFleetSnapshot{current, previous}
				// A single new live window must not bypass the two-window gate
				// by becoming the observer's diagnostic historical fallback.
				bootstrap := last.FleetBootstrap[family]
				if last.FleetLive == nil {
					bootstrap = last.FleetSnapshots[family]
				}
				if !fleetDefaultUsableSnapshot(bootstrap, family, now, fleetDefaultMaxHistory, resolver).At.IsZero() {
					next.FleetBootstrap[family] = bootstrap
				}
				for i, rank := range effective {
					ranks = append(ranks, passiveobservation.FleetStatus{Rank: rank, Live: live[i], Historical: fallbackAt})
				}
			}
			next.ObservedAt = now
			next.CohortExploration = true
			next.ExplorationHolds = holds
			next.Cohorts = passiveobservation.RetainCohorts(passiveobservation.CollectCohorts(append(samples, prior...), identities, resolver), next.Cohorts, resolver)
			next.DNSProofs = window.dnsProofs
			for node, proof := range next.DNSProofs {
				proof = proof.inherit(last.DNSProofs[node])
				next.DNSProofs[node] = proof
				if proof.WireVerified {
					window.DNSWireVerified++
				}
				if proof.Verified {
					window.DNSVerified++
				}
			}
			changed = changed || !last.ObservedAt.Equal(now)
			if !changed {
				return nil, nil
			}
			encoded, err := json.Marshal(next)
			if len(encoded) > maxCheckpointBytes {
				return nil, errors.New("new passive ASN checkpoint exceeds bound")
			}
			return encoded, err
		})
		if err != nil {
			return passiveobservation.Window{}, err
		}
		if !updated {
			return passiveobservation.Window{}, errors.New("passive ASN observation checkpoint busy")
		}
	}
	for _, rank := range ranks {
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

func retainPassiveASN(last passiveASNCheckpoint, mapping string, comparisons []edgequality.PassiveASNComparison) (passiveASNCheckpoint, bool, int) {
	changed := false
	if last.Mapping != mapping || last.Comparisons == nil {
		last = passiveASNCheckpoint{Mapping: mapping, Comparisons: make(map[string]edgequality.PassiveASNComparison)}
		changed = len(comparisons) > 0
	}
	saturated := 0
	for _, next := range comparisons {
		key := next.Key()
		before, exists := last.Comparisons[key]
		if exists && !next.ObservedAt.After(before.ObservedAt) {
			continue
		}
		if !exists && len(last.Comparisons) >= edgequality.MaxPassiveASNComparisons {
			saturated++
			continue
		}
		last.Comparisons[key], changed = next, true
	}
	return last, changed, saturated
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
		loaded := read.Snapshot.Publication.Loaded
		proof := passiveASNDNSProof{Process: read.Snapshot.ProcessID, PodUID: read.Backend.PodUID, ScopeKey: read.scopeKey}
		if loaded != nil && loaded.ArtifactID != "" && loaded.Digest != "" && loaded.ReleaseSetID != "" &&
			loaded.ReleaseChannel == model.PlatformArtifactReleaseChannelFull && !read.Snapshot.Publication.ServingLKG {
			proof.Publication = *loaded
		}
		for _, receipt := range read.Snapshot.Receipts {
			if receipt.ProcessID != read.Snapshot.ProcessID || receipt.ObservedAt.Before(window.ObservedAt.Add(-10*time.Minute)) ||
				receipt.ObservedAt.After(read.EvaluatedAt) {
				continue
			}
			ecs, hint, valid := dnsserver.DecisionECSCoverage(receipt)
			if valid {
				window.DNSAnswers++
			}
			if ecs {
				window.DNSECS++
			}
			if hint {
				window.DNSASNHints++
			}
			if valid && proof.Publication.ArtifactID != "" && receipt.AnswerPublication != nil &&
				*receipt.AnswerPublication == proof.Publication {
				proof.WireVerified = true
				if ecs {
					for _, record := range receipt.Records {
						if record.PassiveASN != nil && record.PassiveASN.ASN != 0 && record.PassiveASN.ObservationDigest != "" {
							proof.Verified = true
							break
						}
					}
				}
			}
		}
		if proof.Publication.ArtifactID != "" && proof.PodUID != "" {
			window.dnsProofs[policy.NodeID] = proof
		}
	}
}
