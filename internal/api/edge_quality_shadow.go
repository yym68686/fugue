package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/util/validation"
)

func (s *Server) handleGetEdgeQualityShadow(w http.ResponseWriter, r *http.Request) {
	if !mustPrincipal(r).IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "only platform admin can inspect edge quality shadow")
		return
	}
	hostname := normalizeExternalAppDomain(r.PathValue("hostname"))
	trafficClass := normalizeEdgeTrafficClass(r.URL.Query().Get("traffic_class"))
	scope, err := parseEdgeQualityRankScope(r.URL.Query().Get("scope"))
	dnsNodeID := strings.TrimSpace(r.URL.Query().Get("dns_node_id"))
	pathPrefix := r.URL.Query().Get("path_prefix")
	if r.URL.Query().Has("path_prefix") && (pathPrefix == "" || len(pathPrefix) > 2048 || model.NormalizeAppRoutePathPrefix(pathPrefix) != pathPrefix || len(r.URL.Query()["path_prefix"]) != 1) {
		httpx.WriteError(w, http.StatusBadRequest, "one exact normalized path_prefix required")
		return
	}
	if err != nil || hostname == "" || trafficClass == "" || dnsNodeID != "" && len(validation.IsDNS1123Subdomain(dnsNodeID)) != 0 {
		httpx.WriteError(w, http.StatusBadRequest, "hostname, explicit traffic_class and valid scope required")
		return
	}
	if dnsNodeID != "" && !mustPrincipal(r).HasScope("artifact.read") {
		httpx.WriteError(w, http.StatusForbidden, "artifact.read scope required to bind actual DNS evidence")
		return
	}
	requestContext := r.Context()
	if dnsNodeID != "" {
		var err error
		requestContext, err = s.prepareHistoricalQualityContext(requestContext, scope.key(), dnsNodeID+"\x00"+hostname)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
	}
	ctx, cancel := context.WithTimeout(requestContext, 5*time.Second)
	defer cancel()
	receipt, err := s.capturePhysicalQualityPathForDNS(ctx, hostname, pathPrefix, hostname, trafficClass, scope, dnsNodeID, edgequality.DefaultPairedContinuityPolicy(), nil)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	httpx.WriteJSON(w, http.StatusOK, receipt)
}

func (s *Server) capturePhysicalQuality(ctx context.Context, hostname, trafficClass string, scope edgeQualityRankScope, dnsNodeID string, networkPolicy edgequality.Policy) (edgequality.Receipt, error) {
	return s.capturePhysicalQualityWithAnswer(ctx, hostname, trafficClass, scope, dnsNodeID, networkPolicy, nil)
}

func (s *Server) capturePhysicalQualityWithAnswer(ctx context.Context, hostname, trafficClass string, scope edgeQualityRankScope, dnsNodeID string, networkPolicy edgequality.Policy, answer *dnsserver.DNSDecisionReceipt) (edgequality.Receipt, error) {
	return s.capturePhysicalQualityForDNS(ctx, hostname, hostname, trafficClass, scope, dnsNodeID, networkPolicy, answer)
}

func (s *Server) capturePhysicalQualityForDNS(ctx context.Context, hostname, dnsHostname, trafficClass string, scope edgeQualityRankScope, dnsNodeID string, networkPolicy edgequality.Policy, answer *dnsserver.DNSDecisionReceipt) (edgequality.Receipt, error) {
	return s.capturePhysicalQualityPathForDNS(ctx, hostname, "", dnsHostname, trafficClass, scope, dnsNodeID, networkPolicy, answer)
}

type physicalQualityBatchSnapshotKey struct{}

type batchNodeCapacityKey struct {
	edgeID  string
	address string
}

type batchNodeCapacityEntry struct {
	capacity model.EdgeNetworkNodeCapacity
	valid    bool
}

type physicalQualityBatchSnapshot struct {
	nodes        []model.EdgeNode
	quarantine   map[string]model.NodeDeepHealthResult
	hasAdmission bool
	admission    model.EdgeDNSAdmissionIntent
	holds        map[string][]platformproducer.OfflineEdge

	capacityMu     sync.RWMutex
	capacities     map[batchNodeCapacityKey]batchNodeCapacityEntry
	capacityFlight singleflight.Group

	dnsClaimsMu     sync.RWMutex
	dnsClaims       map[string]platformcontrol.PlatformComponentIdentityClaims
	dnsClaimsFlight singleflight.Group

	routePolicyMu     sync.RWMutex
	routePolicies     map[string]model.EdgeRoutePolicy
	routePolicyFlight singleflight.Group

	hostSamplesMu     sync.RWMutex
	hostSamples       map[batchHostSamplesKey]batchHostSamplesEntry
	hostSamplesFlight singleflight.Group
}

type batchHostSamplesKey struct {
	hostname      string
	windowSeconds int
	delivery      bool
}

type batchHostSamplesEntry struct {
	networkSamples []model.EdgeNetworkSample
	clientReports  []model.EdgeClientProbeReport
	witnesses      []model.EdgeNetworkSample
}

func (snap *physicalQualityBatchSnapshot) readRoutePolicy(hostname string, fetch func(string) (model.EdgeRoutePolicy, error)) (model.EdgeRoutePolicy, error) {
	snap.routePolicyMu.RLock()
	policy, ok := snap.routePolicies[hostname]
	snap.routePolicyMu.RUnlock()
	if ok {
		return policy, nil
	}
	val, err, _ := snap.routePolicyFlight.Do(hostname, func() (any, error) {
		snap.routePolicyMu.RLock()
		policy, ok := snap.routePolicies[hostname]
		snap.routePolicyMu.RUnlock()
		if ok {
			return policy, nil
		}
		loaded, err := fetch(hostname)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				snap.routePolicyMu.Lock()
				snap.routePolicies[hostname] = model.EdgeRoutePolicy{}
				snap.routePolicyMu.Unlock()
				return model.EdgeRoutePolicy{}, nil
			}
			return nil, err
		}
		snap.routePolicyMu.Lock()
		snap.routePolicies[hostname] = loaded
		snap.routePolicyMu.Unlock()
		return loaded, nil
	})
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	return val.(model.EdgeRoutePolicy), nil
}

func (snap *physicalQualityBatchSnapshot) readHostSamples(ctx context.Context, key batchHostSamplesKey, fetch func(context.Context) (batchHostSamplesEntry, error)) (batchHostSamplesEntry, error) {
	snap.hostSamplesMu.RLock()
	entry, ok := snap.hostSamples[key]
	snap.hostSamplesMu.RUnlock()
	if ok {
		return entry, nil
	}
	flightKey := key.hostname + "\x00" + strconv.Itoa(key.windowSeconds)
	if key.delivery {
		flightKey += "\x00d"
	}
	val, err, _ := snap.hostSamplesFlight.Do(flightKey, func() (any, error) {
		snap.hostSamplesMu.RLock()
		entry, ok := snap.hostSamples[key]
		snap.hostSamplesMu.RUnlock()
		if ok {
			return entry, nil
		}
		loaded, err := fetch(ctx)
		if err != nil {
			return nil, err
		}
		snap.hostSamplesMu.Lock()
		snap.hostSamples[key] = loaded
		snap.hostSamplesMu.Unlock()
		return loaded, nil
	})
	if err != nil {
		return batchHostSamplesEntry{}, err
	}
	return val.(batchHostSamplesEntry), nil
}

func (snap *physicalQualityBatchSnapshot) readCapacity(ctx context.Context, edgeID, address string, fetch func(context.Context, string, string) (*model.EdgeNetworkNodeCapacity, error)) (*model.EdgeNetworkNodeCapacity, error) {
	key := batchNodeCapacityKey{edgeID: edgeID, address: address}
	now := time.Now().UTC()
	snap.capacityMu.RLock()
	entry, found := snap.capacities[key]
	snap.capacityMu.RUnlock()
	if found {
		if !entry.valid {
			return nil, errors.New("node capacity unavailable in current batch")
		}
		if entry.capacity.ValidUntil.After(now) {
			copied := entry.capacity
			copied.Pressure = append([]string(nil), entry.capacity.Pressure...)
			return &copied, nil
		}
	}
	flightKey := edgeID + "\x00" + address
	val, err, _ := snap.capacityFlight.Do(flightKey, func() (any, error) {
		now := time.Now().UTC()
		snap.capacityMu.RLock()
		entry, found := snap.capacities[key]
		snap.capacityMu.RUnlock()
		if found && entry.valid && entry.capacity.ValidUntil.After(now) {
			return entry.capacity, nil
		}
		capacity, err := fetch(ctx, edgeID, address)
		if err != nil || capacity == nil {
			if ctx.Err() == nil {
				snap.capacityMu.Lock()
				snap.capacities[key] = batchNodeCapacityEntry{valid: false}
				snap.capacityMu.Unlock()
			}
			return nil, err
		}
		stored := *capacity
		stored.Pressure = append([]string(nil), capacity.Pressure...)
		snap.capacityMu.Lock()
		snap.capacities[key] = batchNodeCapacityEntry{capacity: stored, valid: true}
		snap.capacityMu.Unlock()
		return stored, nil
	})
	if err != nil || val == nil {
		return nil, err
	}
	copied := val.(model.EdgeNetworkNodeCapacity)
	copied.Pressure = append([]string(nil), copied.Pressure...)
	return &copied, nil
}

func (snap *physicalQualityBatchSnapshot) readDNSBackendIdentity(ctx context.Context, node string, resolve func(context.Context, string) (platformcontrol.PlatformComponentIdentityClaims, error)) (platformcontrol.PlatformComponentIdentityClaims, error) {
	snap.dnsClaimsMu.RLock()
	claims, ok := snap.dnsClaims[node]
	snap.dnsClaimsMu.RUnlock()
	if ok {
		return claims, nil
	}
	val, err, _ := snap.dnsClaimsFlight.Do(node, func() (any, error) {
		snap.dnsClaimsMu.RLock()
		claims, ok := snap.dnsClaims[node]
		snap.dnsClaimsMu.RUnlock()
		if ok {
			return claims, nil
		}
		resolved, err := resolve(ctx, node)
		if err != nil {
			return nil, err
		}
		snap.dnsClaimsMu.Lock()
		snap.dnsClaims[node] = resolved
		snap.dnsClaimsMu.Unlock()
		return resolved, nil
	})
	if err != nil {
		return platformcontrol.PlatformComponentIdentityClaims{}, err
	}
	return val.(platformcontrol.PlatformComponentIdentityClaims), nil
}

func (snap *physicalQualityBatchSnapshot) evictDNSBackendIdentity(node string) {
	snap.dnsClaimsMu.Lock()
	delete(snap.dnsClaims, node)
	snap.dnsClaimsMu.Unlock()
}

func (s *Server) withPhysicalQualityBatchSnapshot(ctx context.Context, needContinuityAdmission bool) context.Context {
	nodes, _, err := s.store.ListActiveEdgeNodes("")
	if err != nil {
		return ctx
	}
	snap := &physicalQualityBatchSnapshot{
		nodes:         nodes,
		quarantine:    s.activeNodeQuarantineByName(),
		capacities:    make(map[batchNodeCapacityKey]batchNodeCapacityEntry, len(nodes)),
		dnsClaims:     make(map[string]platformcontrol.PlatformComponentIdentityClaims, 4),
		routePolicies: make(map[string]model.EdgeRoutePolicy, 64),
		hostSamples:   make(map[batchHostSamplesKey]batchHostSamplesEntry, 64),
	}
	if needContinuityAdmission {
		intent, holds := s.observeGlobalDNSAdmission(time.Now().UTC())
		snap.admission, snap.holds = intent, indexOfflineHolds(holds)
		snap.hasAdmission = true
	}
	return context.WithValue(ctx, physicalQualityBatchSnapshotKey{}, snap)
}

func (s *Server) capturePhysicalQualityPathForDNS(ctx context.Context, hostname, pathPrefix, dnsHostname, trafficClass string, scope edgeQualityRankScope, dnsNodeID string, networkPolicy edgequality.Policy, answer *dnsserver.DNSDecisionReceipt) (edgequality.Receipt, error) {
	now := time.Now().UTC()
	snapshot := edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: now, Hostname: hostname, PathPrefix: pathPrefix, TrafficClass: trafficClass,
		Scope: scope.key(), Policy: networkPolicy, Candidates: []edgequality.Candidate{}, Observations: []edgequality.Observation{},
		Blockers: []string{"actual_dns_receipt_not_bound"}, Limitations: []string{"dns_resolver_scope_is_not_terminal_path", "common_tcp_cohorts_do_not_cover_every_terminal", "node_capacity_is_not_link_or_application_capacity", "uncertainty_budget_is_not_statistical_confidence"}}
	if dnsHostname != hostname {
		snapshot.DNSHostname = dnsHostname
	}
	batchSnap, _ := ctx.Value(physicalQualityBatchSnapshotKey{}).(*physicalQualityBatchSnapshot)
	var nodes []model.EdgeNode
	if batchSnap != nil {
		nodes = batchSnap.nodes
	} else {
		var err error
		nodes, _, err = s.store.ListActiveEdgeNodes("")
		if err != nil {
			return edgequality.Receipt{}, err
		}
	}
	var policy model.EdgeRoutePolicy
	if batchSnap != nil && batchSnap.routePolicies != nil {
		loaded, loadErr := batchSnap.readRoutePolicy(hostname, s.store.GetEdgeRoutePolicy)
		if loadErr != nil {
			return edgequality.Receipt{}, loadErr
		}
		policy = loaded
	} else if loaded, loadErr := s.store.GetEdgeRoutePolicy(hostname); loadErr == nil {
		policy = loaded
	} else if !errors.Is(loadErr, store.ErrNotFound) {
		return edgequality.Receipt{}, loadErr
	}
	var quarantine map[string]model.NodeDeepHealthResult
	if batchSnap != nil {
		quarantine = batchSnap.quarantine
	} else {
		quarantine = s.activeNodeQuarantineByName()
	}
	var admission model.EdgeDNSAdmissionIntent
	var holds map[string][]platformproducer.OfflineEdge
	if model.IsContinuityPhysicalNetworkPolicy(networkPolicy.Version) {
		if batchSnap != nil && batchSnap.hasAdmission {
			admission, holds = batchSnap.admission, batchSnap.holds
		} else {
			intent, all := s.observeGlobalDNSAdmission(now)
			admission, holds = intent, indexOfflineHolds(all)
		}
	}
	for _, node := range nodes {
		legacy := edgeQualityRankCandidateForNode(node, policy, now, quarantine)
		candidate := edgequality.Candidate{EdgeID: legacy.EdgeID, EdgeGroupID: legacy.EdgeGroupID, HardGates: []string{}}
		if model.IsContinuityPhysicalNetworkPolicy(networkPolicy.Version) {
			intent := dnsAdmissionForNode(node, admission, holds[node.ID])
			s.observeOfflineRecovery(node, intent, holds[node.ID], now)
			if intent.State != "allowed" && intent.State != "not_configured" {
				candidate.ServingBlockedReason = "dns_admission_" + intent.State
			}
		}
		if edgeQualityRankCandidateHardGated(legacy) {
			candidate.HardGates = append(candidate.HardGates, firstNonEmpty(legacy.ExclusionReason, legacy.Reason, edgeQualityRankGateReason(legacy)))
		}
		snapshot.Candidates = append(snapshot.Candidates, candidate)
	}
	isDelivery := edgequality.IsDeliveryNetworkPolicy(networkPolicy.Version)
	var networkSamples []model.EdgeNetworkSample
	var reports []model.EdgeClientProbeReport
	var witnesses []model.EdgeNetworkSample
	var err error
	if batchSnap != nil && batchSnap.hostSamples != nil {
		key := batchHostSamplesKey{hostname: hostname, windowSeconds: snapshot.Policy.WindowSeconds, delivery: isDelivery}
		loaded, loadErr := batchSnap.readHostSamples(ctx, key, func(ctx context.Context) (batchHostSamplesEntry, error) {
			since := now.Add(-time.Duration(snapshot.Policy.WindowSeconds) * time.Second)
			netSamples, err := s.store.ListEdgeNetworkSamples(ctx, hostname, since, edgequality.MaxObservations)
			if err != nil {
				return batchHostSamplesEntry{}, err
			}
			var probeReports []model.EdgeClientProbeReport
			if isDelivery {
				probeReports, err = s.store.ListEdgeClientProbeReports(ctx, hostname, since, 256)
				if err != nil {
					return batchHostSamplesEntry{}, err
				}
			}
			routeWitnesses, err := s.store.ListEdgeNetworkRouteWitnesses(ctx, hostname, since, 256)
			if err != nil {
				return batchHostSamplesEntry{}, err
			}
			return batchHostSamplesEntry{
				networkSamples: netSamples,
				clientReports:  probeReports,
				witnesses:      routeWitnesses,
			}, nil
		})
		if loadErr != nil {
			return edgequality.Receipt{}, loadErr
		}
		networkSamples = loaded.networkSamples
		reports = loaded.clientReports
		witnesses = loaded.witnesses
	} else {
		since := now.Add(-time.Duration(snapshot.Policy.WindowSeconds) * time.Second)
		networkSamples, err = s.store.ListEdgeNetworkSamples(ctx, hostname, since, edgequality.MaxObservations)
		if err != nil {
			return edgequality.Receipt{}, err
		}
		if isDelivery {
			reports, err = s.store.ListEdgeClientProbeReports(ctx, hostname, since, 256)
			if err != nil {
				return edgequality.Receipt{}, err
			}
		}
		witnesses, err = s.store.ListEdgeNetworkRouteWitnesses(ctx, hostname, since, 256)
		if err != nil {
			return edgequality.Receipt{}, err
		}
	}
	for _, sample := range networkSamples {
		if sample.TrafficClass == trafficClass {
			snapshot.NetworkSamples = append(snapshot.NetworkSamples, sample)
		}
	}
	if len(networkSamples) == edgequality.MaxObservations {
		snapshot.Blockers = append(snapshot.Blockers, "network_observation_limit_reached")
	}
	if isDelivery {
		for _, report := range reports {
			if len(report.Plan.Permits) > 0 && report.Plan.Permits[0].TrafficClass == trafficClass {
				snapshot.ClientProbeReports = append(snapshot.ClientProbeReports, report)
			}
		}
		if len(reports) == 256 {
			snapshot.Blockers = append(snapshot.Blockers, "client_probe_report_limit_reached")
		}
	}
	if len(witnesses) == 256 {
		snapshot.Blockers = append(snapshot.Blockers, "route_witness_limit_reached")
	}
	for _, witness := range witnesses {
		if len(snapshot.NetworkSamples) == edgequality.MaxObservations {
			snapshot.Blockers = append(snapshot.Blockers, "network_observation_limit_reached")
			break
		}
		if witness.TrafficClass == trafficClass {
			snapshot.NetworkSamples = append(snapshot.NetworkSamples, witness)
		}
	}
	if !edgequality.IsDeliveryNetworkPolicy(networkPolicy.Version) {
		limitReached := errors.New("shadow observation limit reached")
		visited := 0
		err = s.store.WalkEdgePerformanceSamples(ctx, hostname, now.Add(-time.Duration(snapshot.Policy.WindowSeconds)*time.Second), func(sample model.EdgePerformanceSample) error {
			visited++
			if visited > edgequality.MaxObservations*4 {
				return limitReached
			}
			if normalizeEdgeTrafficClass(sample.TrafficClass) != trafficClass || !edgeQualitySampleMatchesScope(sample, scope) {
				return nil
			}
			if len(snapshot.Observations) >= edgequality.MaxObservations {
				return limitReached
			}
			snapshot.Observations = append(snapshot.Observations, legacyPhysicalEdgeObservation(sample, scope.key()))
			return nil
		})
		if errors.Is(err, limitReached) {
			snapshot.Blockers = append(snapshot.Blockers, "observation_limit_reached")
		} else if err != nil {
			return edgequality.Receipt{}, err
		}
	}
	if dnsNodeID != "" {
		var decisions platformDNSDecisionResponse
		var readErr error
		if answer != nil {
			if answer.NodeID != dnsNodeID || answer.Hostname != dnsHostname {
				return edgequality.Receipt{}, errors.New("physical DNS probe identity differs")
			}
			decisions.Snapshot.Receipts = []dnsserver.DNSDecisionReceipt{*answer}
		} else {
			decisions, readErr = s.readPlatformDNSDecisions(ctx, dnsNodeID, dnsHostname, "", 20)
			if readErr == nil {
				decisions.Snapshot.Receipts = qualityDNSAnswerReceipts(decisions.Snapshot.Receipts, dnsHostname, time.Now().UTC(), time.Duration(snapshot.Policy.EvidenceMaxAgeSeconds)*time.Second)
			}
		}
		if readErr != nil {
			snapshot.Blockers = append(snapshot.Blockers, "actual_dns_backend_unavailable")
		} else if len(decisions.Snapshot.Receipts) != 1 {
			snapshot.Blockers = append(snapshot.Blockers, "actual_dns_receipt_not_retained")
		} else {
			if model.IsContinuityPhysicalNetworkPolicy(networkPolicy.Version) {
				s.captureIndependentQualityProofs(ctx, &snapshot, nodes)
			}
			s.captureQualityCapacity(ctx, &snapshot, decisions.Snapshot.Receipts[0], nodes)
			snapshot.CapturedAt = time.Now().UTC()
			if err := bindPhysicalQualityDNS(&snapshot, decisions.Snapshot.Receipts[0]); err != nil {
				snapshot.Blockers = append(snapshot.Blockers, "actual_dns_evidence_unbound")
			}
			s.bindHistoricalQualityEvidence(ctx, &snapshot, dnsNodeID)
		}
	}
	return edgequality.Capture(snapshot)
}

func qualityDNSAnswerReceipts(receipts []dnsserver.DNSDecisionReceipt, hostname string, now time.Time, age time.Duration) []dnsserver.DNSDecisionReceipt {
	var chosen *dnsserver.DNSDecisionReceipt
	for index := range receipts {
		receipt := &receipts[index]
		if receipt.Hostname != hostname || receipt.QType != 1 {
			continue
		}
		if _, err := dnsserver.QualityEvidenceFromDNSDecision(*receipt, now, age); err != nil {
			continue
		}
		if chosen == nil || receipt.ObservedAt.After(chosen.ObservedAt) {
			chosen = receipt
		}
	}
	if chosen == nil {
		return nil
	}
	return []dnsserver.DNSDecisionReceipt{*chosen}
}

func bindPhysicalQualityDNS(snapshot *edgequality.Snapshot, receipt dnsserver.DNSDecisionReceipt) error {
	evidence, err := dnsserver.QualityEvidenceFromDNSDecision(receipt, snapshot.CapturedAt, time.Duration(snapshot.Policy.EvidenceMaxAgeSeconds)*time.Second)
	if err != nil {
		return err
	}
	if evidence.Hostname != edgequality.DNSHostname(*snapshot) || evidence.Scope != snapshot.Scope {
		return errors.New("actual DNS answer scope differs from shadow")
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	snapshot.ActualDNSReceipt = raw
	bindPhysicalQualityEvidence(snapshot, evidence)
	probes, err := edgequality.ClientProbeObservations(*snapshot)
	if err != nil {
		return err
	}
	if len(snapshot.Observations)+len(probes) > edgequality.MaxObservations {
		return errors.New("client probe observations exceed snapshot bound")
	}
	snapshot.Observations = append(snapshot.Observations, probes...)
	return nil
}

func bindPhysicalQualityEvidence(snapshot *edgequality.Snapshot, evidence dnsserver.QualityAnswerEvidence) {
	if model.IsContinuityPhysicalNetworkPolicy(snapshot.Policy.Version) {
		snapshot.PreviousSelection = model.CloneDNSPhysicalSelection(evidence.PreviousSelection)
		evidence = independentQualityEvidence(*snapshot, evidence)
	}
	snapshot.CurrentEdgeID = evidence.EdgeID
	snapshot.LastSwitchAt = nil
	if evidence.PrimarySince != nil {
		primarySince := *evidence.PrimarySince
		snapshot.LastSwitchAt = &primarySince
	}
	blockers := []string{}
	for _, blocker := range snapshot.Blockers {
		if blocker != "actual_dns_receipt_not_bound" {
			blockers = append(blockers, blocker)
		}
	}
	snapshot.Blockers = blockers
	type witnessKey struct {
		edgeID        string
		bundleVersion string
	}
	type candidateKey struct {
		edgeID      string
		edgeGroupID string
	}
	witnesses := make(map[witnessKey][]int, len(snapshot.Candidates)*2)
	samplesByCandidate := make(map[candidateKey][]int, len(snapshot.Candidates))
	for i := range snapshot.NetworkSamples {
		sample := &snapshot.NetworkSamples[i]
		if sample.ObservedAt.After(snapshot.CapturedAt) {
			continue
		}
		isWitness := sample.Source == "route_tls_witness_v1"
		matchesHostClass := sample.Hostname == snapshot.Hostname && sample.TrafficClass == snapshot.TrafficClass
		if !isWitness && !matchesHostClass {
			continue
		}
		if model.ValidateEdgeNetworkSample(*sample) != nil {
			continue
		}
		if isWitness {
			wk := witnessKey{edgeID: sample.EdgeID, bundleVersion: sample.BundleVersion}
			witnesses[wk] = append(witnesses[wk], i)
		}
		if matchesHostClass {
			ck := candidateKey{edgeID: sample.EdgeID, edgeGroupID: sample.EdgeGroupID}
			samplesByCandidate[ck] = append(samplesByCandidate[ck], i)
		}
	}
	if cap(snapshot.Observations) == 0 {
		est := len(snapshot.NetworkSamples) + len(snapshot.NodeCapacitySamples)
		if est > edgequality.MaxObservations {
			est = edgequality.MaxObservations
		}
		if est > 0 {
			snapshot.Observations = make([]edgequality.Observation, 0, est)
		}
	}
	var matchedProofs [2]dnsserver.QualityRouteProof
	for index := range snapshot.Candidates {
		candidate := &snapshot.Candidates[index]
		proofCount := 0
		for _, proof := range evidence.Proofs {
			if proof.EdgeID == candidate.EdgeID && proof.EdgeGroupID == candidate.EdgeGroupID && proof.Hostname == snapshot.Hostname && (snapshot.PathPrefix == "" || snapshot.PathPrefix == proof.Path) {
				if proofCount < len(matchedProofs) {
					matchedProofs[proofCount] = proof
				}
				proofCount++
				if proofCount > 1 {
					break
				}
			}
		}
		if proofCount != 1 {
			if !slices.Contains(candidate.HardGates, "exact_service_route_proof_not_unique") {
				candidate.HardGates = append(candidate.HardGates, "exact_service_route_proof_not_unique")
			}
			continue
		}
		proof := matchedProofs[0]
		candidate.RouteGeneration = proof.Proof.Digest
		candidate.RouteProofVerified = true
		checkedAt := proof.Proof.CheckedAt
		candidate.ProofObservedAt = &checkedAt
		ck := candidateKey{edgeID: candidate.EdgeID, edgeGroupID: candidate.EdgeGroupID}
		for _, si := range samplesByCandidate[ck] {
			sample := snapshot.NetworkSamples[si]
			if sample.PathPrefix != proof.Path || sample.RouteDigest != proof.Proof.Digest {
				continue
			}
			if sample.Source == "route_tls_witness_v1" {
				if observation, ok := physicalQualityCapacityObservation(sample, snapshot.Scope, snapshot.CapturedAt); ok {
					if len(snapshot.Observations) >= edgequality.MaxObservations {
						snapshot.Blockers = append(snapshot.Blockers, "observation_limit_reached")
						break
					}
					snapshot.Observations = append(snapshot.Observations, observation)
				}
				continue
			}
			witnessID := ""
			if sample.BundleVersion != proof.Proof.Version {
				wk := witnessKey{edgeID: sample.EdgeID, bundleVersion: sample.BundleVersion}
				for _, wi := range witnesses[wk] {
					witness := snapshot.NetworkSamples[wi]
					if model.EdgeNetworkWitnessMatches(sample, witness) && (witnessID == "" || witness.ID < witnessID) {
						witnessID = witness.ID
					}
				}
				if witnessID == "" {
					continue
				}
			}
			if len(snapshot.Observations) >= edgequality.MaxObservations {
				snapshot.Blockers = append(snapshot.Blockers, "observation_limit_reached")
				break
			}
			observation := edgequality.Observation{ID: "network:" + sample.EdgeID + ":" + sample.ID, EdgeID: sample.EdgeID,
				Hostname: sample.Hostname, TrafficClass: sample.TrafficClass, Scope: snapshot.Scope, RouteGeneration: sample.RouteDigest,
				ObservedAt: sample.ObservedAt, RouteWitnessID: witnessID}
			if model.EdgeNetworkServiceSource(sample.Source) {
				observation.ServiceNetworkMS, observation.ServiceSource = sample.ServiceRTTMS, "service_endpoint_tcp"
				if model.IsBoundedPhysicalNetworkPolicy(snapshot.Policy.Version) && sample.ServiceConnectFailed != nil {
					value := 0.0
					if *sample.ServiceConnectFailed {
						value = 1
					}
					observation.ServiceFailureRate = &value
				}
			} else if sample.Source == "public_front_tcp_info_v1" && sample.ClientNetwork != nil && (snapshot.Scope == "global" || snapshot.Scope == sample.ClientNetwork.Scope) {
				observation.ClientNetworkMS, observation.ClientSource = sample.ClientNetwork.RTTMS, "public_tcp_info"
				observation.ClientCohort = sample.ClientNetwork.Scope
				if edgequality.IsDeliveryNetworkPolicy(snapshot.Policy.Version) {
					observation.DownloadBPS, observation.ClientRetransmissionRate = model.EdgeClientDeliveryMetrics(sample.ClientNetwork)
				}
			} else {
				continue
			}
			snapshot.Observations = append(snapshot.Observations, observation)
		}
		for _, sample := range snapshot.NodeCapacitySamples {
			if !physicalCapacityAddressMatches(sample, evidence) {
				continue
			}
			if observation, ok := edgequality.NodeCapacityObservation(*snapshot, *candidate, sample); ok {
				if len(snapshot.Observations) >= edgequality.MaxObservations {
					snapshot.Blockers = append(snapshot.Blockers, "observation_limit_reached")
					break
				}
				snapshot.Observations = append(snapshot.Observations, observation)
			}
		}
	}
}

func physicalQualityCapacityObservation(sample model.EdgeNetworkSample, scope string, now time.Time) (edgequality.Observation, bool) {
	if sample.Source != "route_tls_witness_v1" || sample.RouteWitness == nil || sample.RouteWitness.NodeCapacity == nil || model.ValidateEdgeNetworkSample(sample) != nil {
		return edgequality.Observation{}, false
	}
	capacity := sample.RouteWitness.NodeCapacity
	value, err := model.EdgeNetworkNodeUtilization(capacity)
	if err != nil || capacity.CPUObservedAt.After(now) || capacity.MemoryObservedAt.After(now) {
		return edgequality.Observation{}, false
	}
	return edgequality.Observation{ID: "capacity:" + sample.EdgeID + ":" + sample.ID, EdgeID: sample.EdgeID, Hostname: sample.Hostname, TrafficClass: sample.TrafficClass,
		Scope: scope, RouteGeneration: sample.RouteDigest, ObservedAt: capacity.ObservedAt, RouteWitnessID: sample.ID,
		CapacitySource: capacity.Source, CapacityUtilization: &value}, true
}

func legacyPhysicalEdgeObservation(sample model.EdgePerformanceSample, scope string) edgequality.Observation {
	return edgequality.Observation{ID: sample.ID, EdgeID: strings.TrimSpace(sample.EdgeID), Hostname: sample.Hostname,
		TrafficClass: normalizeEdgeTrafficClass(sample.TrafficClass), Scope: scope, RouteGeneration: sample.RouteGeneration,
		ObservedAt: sample.SampledAt, ClientSource: "legacy_unverified", ServiceSource: "legacy_unverified",
		Diagnostics: map[string]float64{
			"request_count": float64(sample.SampleCount), "http_error_count": float64(sample.ErrorCount),
			"ttfb_ms": float64(sample.TTFBMS), "upstream_ms": float64(sample.UpstreamMS), "total_ms": float64(sample.TotalMS),
			"origin_response_wait_ms": float64(sample.OriginResponseWaitMS), "origin_connect_ms": float64(sample.OriginConnectMS),
			"origin_endpoint_connect_ms": float64(sample.OriginEndpointConnectMS), "origin_total_ms": float64(sample.OriginTotalMS),
			"client_tcp_rtt_ms": sample.ClientTCPRTTMS, "client_tcp_retrans_rate": sample.ClientTCPRetransRate,
			"client_tcp_rto_rate": sample.ClientTCPRTORate, "upload_effective_bps": float64(sample.UploadEffectiveBPS),
			"response_egress_bps": float64(sample.ResponseEgressBPS), "active_requests": float64(sample.ActiveRequests),
			"streaming_request_count": float64(sample.StreamingRequestCount), "client_cancel_count": float64(sample.ClientCancelCount),
		}}
}
