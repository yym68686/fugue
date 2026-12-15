package api

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/api/internal/dynamicquality"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
)

type dynamicQualityJob = dynamicquality.Job
type dynamicQualityService = dynamicquality.Service
type dynamicQualityEntry = dynamicquality.Entry

func dynamicQualityRoutes(projection platformIntentProjectionResponse, policy platformconfig.DNSQueryPolicy) ([]dynamicQualityJob, map[string]string, error) {
	readRoutes := newPlacementRecordRouteReader(projection)
	return dynamicquality.JobsForRoutes(projection.Intent.DNS, projection.RuntimeSnapshot.DNSSelections, projection.Policy, policy,
		func(record platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, error) {
			owners, _, err := readRoutes(record)
			return owners, err
		})
}

// The reader belongs to one frozen projection phase. Only pure route compilation
// is shared between DNS consumers; candidate topology and quality policy still
// participate in each digest. Never retain it across captures or policy changes.
func newDynamicQualityContextReader(projection platformIntentProjectionResponse, jobs []dynamicQualityJob) func(dynamicQualityJob) (string, error) {
	return newDynamicQualityContextReaderWithRouteReader(projection, jobs, newPlacementRecordRouteReader(projection))
}

func newDynamicQualityContextReaderWithRouteReader(projection platformIntentProjectionResponse, jobs []dynamicQualityJob, readRoutes func(platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error)) func(dynamicQualityJob) (string, error) {
	type routeContext struct {
		record platformconfig.DNSIntent
		once   sync.Once
		owners []platformconfig.CompiledRoute
		err    error
	}
	type queryKey struct{ node, hostname string }
	requestedHosts := map[string]bool{}
	requestedQueries := map[queryKey]bool{}
	for _, job := range jobs {
		requestedHosts[job.Route.Hostname] = true
		requestedQueries[queryKey{job.NodeID, job.Route.Hostname}] = true
	}
	routes := map[string]*routeContext{}
	for _, record := range projection.Intent.DNS {
		if requestedHosts[record.Hostname] && routes[record.Hostname] == nil && platformconfig.DNSPlacementOptions(record) != nil {
			routes[record.Hostname] = &routeContext{record: record}
		}
	}
	candidates := map[queryKey][]platformconfig.DNSSelectionCandidate{}
	for _, fact := range projection.RuntimeSnapshot.DNSSelections {
		if fact.Type == "A" && requestedQueries[queryKey{fact.NodeID, fact.Hostname}] {
			candidates[queryKey{fact.NodeID, fact.Hostname}] = fact.Candidates
		}
	}
	return func(job dynamicQualityJob) (string, error) {
		if !requestedQueries[queryKey{job.NodeID, job.Route.Hostname}] {
			return "", fmt.Errorf("dynamic quality query outside captured context")
		}
		var record platformconfig.DNSIntent
		var owners []platformconfig.CompiledRoute
		if route := routes[job.Route.Hostname]; route != nil {
			route.once.Do(func() {
				route.owners, _, route.err = readRoutes(route.record)
			})
			if route.err != nil {
				return "", route.err
			}
			record, owners = route.record, route.owners
		}
		// The owners already bind legacy service identity. Only add the
		// producer's transport assumptions when the source opts into them.
		var paired []dynamicQualityService
		for _, service := range job.EvidenceServices {
			if service.Latency != nil {
				paired = append(paired, service)
			}
		}
		return platformconfig.Digest(struct {
			Record     platformconfig.DNSIntent
			Owners     []platformconfig.CompiledRoute
			Policy     model.PhysicalEdgeQualityPolicy
			Paired     []dynamicQualityService `json:",omitempty"`
			Candidates []platformconfig.DNSSelectionCandidate
		}{record, owners, job.Route.Policy, paired, candidates[queryKey{job.NodeID, job.Route.Hostname}]})
	}
}

func (s *Server) captureDynamicQualityEvidence(ctx context.Context, job dynamicQualityJob, answer dnsserver.DNSDecisionReceipt) (edgequality.Receipt, error) {
	if len(job.EvidenceServices) == 0 {
		return edgequality.Receipt{}, fmt.Errorf("dynamic quality evidence requires a frozen service owner")
	}
	if len(job.EvidenceServices) == 1 {
		service := job.EvidenceServices[0]
		return s.capturePhysicalQualityPathForDNS(ctx, service.Hostname, service.PathPrefix, job.Route.Hostname, service.TrafficClass, edgeQualityRankScope{}, job.NodeID, job.Route.Policy, &answer, service.Latency)
	}
	receipts := make([]edgequality.Receipt, len(job.EvidenceServices))
	errors := make([]error, len(receipts))
	var workers sync.WaitGroup
	for index, service := range job.EvidenceServices {
		workers.Add(1)
		go func(index int, service dynamicQualityService) {
			defer workers.Done()
			receipts[index], errors[index] = s.capturePhysicalQualityPathForDNS(ctx, service.Hostname, service.PathPrefix, job.Route.Hostname, service.TrafficClass, edgeQualityRankScope{}, job.NodeID, job.Route.Policy, &answer, service.Latency)
		}(index, service)
	}
	workers.Wait()
	for _, err := range errors {
		if err != nil {
			return edgequality.Receipt{}, err
		}
	}
	snapshot, err := edgequality.ServiceConsensusSnapshot(job.Route.Hostname, receipts)
	if err != nil {
		return edgequality.Receipt{}, err
	}
	return edgequality.Capture(snapshot)
}

// The observer and the publishing producer can run on different replicas.
// Read one bounded index of report times instead of keeping per-process hints.
func (s *Server) scheduleDynamicQuality(ctx context.Context, jobs []dynamicQualityJob, quality platformconfig.DynamicQualityPolicy) ([]dynamicQualityJob, func()) {
	budget := quality.RefreshQueriesPerCycle
	policy := quality.Policy
	if len(jobs) <= budget || !model.IsContinuityPhysicalNetworkPolicy(policy.Version) {
		return s.dynamicQuality.Reserve(jobs, budget, nil, time.Time{})
	}
	now := time.Now().UTC()
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	recent, err := s.store.LatestClientProbeTimes(readCtx, now.Add(-time.Duration(policy.EvidenceMaxAgeSeconds)*time.Second), now)
	if err != nil {
		if s.log != nil {
			s.log.Printf("dynamic quality probe times unavailable; retaining ordinary rotation: %v", err)
		}
		return s.dynamicQuality.Reserve(jobs, budget, nil, time.Time{})
	}
	return s.dynamicQuality.Reserve(jobs, budget, recent, now)
}

func (s *Server) captureDynamicQuality(ctx context.Context, projection *platformIntentProjectionResponse, policy platformconfig.DNSQueryPolicy) error {
	if policy.DynamicQuality == nil {
		return nil
	}
	jobs, states, err := dynamicQualityRoutes(*projection, policy)
	if err != nil {
		return err
	}
	if len(jobs) > 20000 {
		return fmt.Errorf("dynamic quality query inventory exceeds bound")
	}
	if len(jobs) > 0 && model.IsContinuityPhysicalNetworkPolicy(policy.DynamicQuality.Policy.Version) {
		ctx, err = s.prepareHistoricalQualityContext(ctx, projection.Intent.Scope)
		if err != nil {
			return err
		}
	}
	if err := s.preservePublishedDynamicOrderWithFleet(ctx, projection, jobs, policy.DynamicQuality, states); err != nil {
		return err
	}
	work, release := s.scheduleDynamicQuality(ctx, jobs, *policy.DynamicQuality)
	defer release()
	contextFor := newDynamicQualityContextReader(*projection, work)
	completed, exhausted := s.refreshDynamicQualityBatch(ctx, work, *policy.DynamicQuality, projection.RuntimeSnapshot.DNSConsumers, contextFor)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	byHost := map[string][]dynamicQualityJob{}
	for _, job := range jobs {
		byHost[job.Route.Hostname] = append(byHost[job.Route.Hostname], job)
	}
	// Reuse one route/policy reader across hosts in this cycle: applying a
	// host's DNS answer rules only updates Policy.DNSAnswerRules (not route
	// constraints, traffic constraints, origins, releases, or Intent.Routes).
	// Rebuilding only when Policy.DNSAnswerRules validation needs a fresh
	// snapshot avoids O(H^2) policy normalization and route projector JSON
	// round-trips while still running fresh validation per host.
	readRoutes := newPlacementRecordRouteReader(*projection)
	allContextFor := newDynamicQualityContextReaderWithRouteReader(*projection, jobs, readRoutes)
	for hostname, hostJobs := range byHost {
		selections := map[string]compiledPhysicalDNSSelection{}
		for _, job := range hostJobs {
			digest, digestErr := allContextFor(job)
			selection, attempted, reason := s.dynamicQuality.UsableSelection(job.Key, digest, digestErr, job.Route.Policy, time.Now().UTC())
			if reason != "" {
				states[hostname] = "learning_evidence_unavailable"
				if attempted && s.log != nil {
					s.log.Printf("dynamic quality cached evidence unavailable; hostname=%s dns_node=%s reason=%s", hostname, job.NodeID, reason)
				}
				break
			}
			selections[job.Key] = selection
		}
		state, err := applyDynamicQualityHostWithOptions(projection, policy, hostJobs, selections, time.Now().UTC(), readRoutes, true)
		states[hostname] = state
		if err != nil {
			if s.log != nil {
				s.log.Printf("dynamic quality publication validation failed; hostname=%s error=%v", hostname, err)
			}
		}
	}
	if len(byHost) > 0 {
		if err := finalizeProjectionPolicySnapshot(projection); err != nil {
			return err
		}
	}
	if fleetDefaultHasTargets(policy.DynamicQuality, states) {
		fleet := s.loadFleetDefaultInput(ctx, policy, projection.RuntimeSnapshot.DNSConsumers, time.Now().UTC())
		if err := applyFleetDefaults(projection, policy, states, fleet, time.Now().UTC()); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if projection.RuntimeSnapshot.Facts == nil {
		projection.RuntimeSnapshot.Facts = map[string]any{}
	}
	projection.RuntimeSnapshot.Facts["dynamic_quality_coverage"] = map[string]any{"mode": policy.DynamicQuality.Mode, "query_count": len(jobs), "scheduled_queries": len(work), "refreshed_queries": completed, "capture_budget_exhausted": exhausted, "hostnames": states}
	return nil
}

// A hostname is published as one unit across its DNS nodes. A cached selection
// is still untrusted until applyPhysicalDNSSelections revalidates its receipt.
func applyDynamicQualityHost(projection *platformIntentProjectionResponse, policy platformconfig.DNSQueryPolicy, jobs []dynamicQualityJob, selections map[string]compiledPhysicalDNSSelection, now time.Time) (string, error) {
	return applyDynamicQualityHostWithRouteReader(projection, policy, jobs, selections, now, nil)
}

func applyDynamicQualityHostWithRouteReader(projection *platformIntentProjectionResponse, policy platformconfig.DNSQueryPolicy, jobs []dynamicQualityJob, selections map[string]compiledPhysicalDNSSelection, now time.Time, readRoutes func(platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error)) (string, error) {
	return applyDynamicQualityHostWithOptions(projection, policy, jobs, selections, now, readRoutes, false)
}

func applyDynamicQualityHostWithOptions(projection *platformIntentProjectionResponse, policy platformconfig.DNSQueryPolicy, jobs []dynamicQualityJob, selections map[string]compiledPhysicalDNSSelection, now time.Time, readRoutes func(platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error), deferFinalize bool) (string, error) {
	state := "learning_evidence_unavailable"
	if len(jobs) == 0 {
		return state, fmt.Errorf("dynamic quality hostname has no DNS jobs")
	}
	var qualityErr error
	if len(selections) == len(jobs) {
		individual := policy
		individual.PhysicalRoutes = []platformconfig.PhysicalQualityRoute{jobs[0].Route}
		comparison := ""
		if policy.DynamicQuality != nil {
			comparison = policy.DynamicQuality.Comparison
		}
		qualityErr = applyPhysicalDNSSelectionsWithOptions(projection, individual, selections, now, readRoutes, comparison, deferFinalize)
		if qualityErr == nil {
			state = "measured"
			for _, compiled := range selections {
				if compiled.Selection.QualityState == "learning" {
					state = "learning_current_ready_primary"
				}
				if compiled.Selection.QualityState == "retained" {
					state = "retained_previous_verified_order"
				}
			}
			return state, nil
		}
		state = "learning_publication_validation_failed"
	}
	availability := platformconfig.DNSAvailabilityForHost(&policy, jobs[0].Route.Hostname)
	if availability == nil {
		return state, qualityErr
	}
	// V7 may retain the last verified order under its explicit bound. This is
	// availability routing with its original quality time, never fresh scoring.
	// The compiler and DNS executor still enforce topology and recovery.
	if err := applyDNSAvailabilityBaselineWithOptions(projection, jobs[0].Route.Hostname, availability, deferFinalize); err != nil {
		return state, err
	}
	for _, fact := range projection.RuntimeSnapshot.DNSSelections {
		if fact.Hostname == jobs[0].Route.Hostname && (fact.Reason == "retained_previous_verified_order_quality_unavailable" || fact.RankingVersion == model.DNSFleetDefaultRankingVersion) {
			return "retained_previous_verified_order", nil
		}
	}
	return "availability_only_quality_unavailable", nil
}

// Observation refresh is independent of compiling or publishing the enclosing
// DNS projection. Every stored receipt is still revalidated by its future user.
func (s *Server) refreshDynamicQualityBatch(ctx context.Context, work []dynamicQualityJob, policy platformconfig.DynamicQualityPolicy, consumers []platformconfig.DNSConsumerObservation, contextFor func(dynamicQualityJob) (string, error)) (int, bool) {
	started := time.Now()
	var prefetchTime time.Duration
	captureBudget, cancelBudget := context.WithTimeout(ctx, 30*time.Second)
	defer cancelBudget()
	if len(work) > 0 {
		needContinuity := model.IsContinuityPhysicalNetworkPolicy(policy.Policy.Version)
		if !needContinuity {
			for _, job := range work {
				if model.IsContinuityPhysicalNetworkPolicy(job.Route.Policy.Version) {
					needContinuity = true
					break
				}
			}
		}
		captureBudget = s.withPhysicalQualityBatchSnapshot(captureBudget, needContinuity)
	}
	// Do not spend the entire capture budget prefetching later answers
	// before the first verified pair gets a chance to compile.
	scheduled, due := len(work), 0
	for _, job := range work {
		if job.ProbeDue {
			due++
		}
	}
	var compiled, attemptedDue, compiledDue atomic.Int32
	completed := 0
	prefetch := func(batch []dynamicQualityJob) *physicalDNSBatchPrefetch {
		before := time.Now()
		answers := s.prefetchPhysicalDNSAnswersByNode(captureBudget, batch, consumers, policy.RefreshConcurrency)
		prefetchTime += time.Since(before)
		return answers
	}
	capture := func(batch []dynamicQualityJob, prefetched *physicalDNSBatchPrefetch) {
		completed += dynamicquality.CaptureJobs(captureBudget, batch, policy.RefreshConcurrency, func(ctx context.Context, job dynamicQualityJob) {
			ok := s.captureDynamicQualityJob(ctx, job, consumers, contextFor, prefetched)
			if ok {
				compiled.Add(1)
			}
			if job.ProbeDue {
				attemptedDue.Add(1)
				if ok {
					compiledDue.Add(1)
				}
			}
		})
	}
	processDNSBatches(captureBudget, work, prefetch, capture)
	exhausted := captureBudget.Err() != nil
	if s.log != nil && scheduled > 0 {
		s.log.Printf("dynamic quality capture scheduled=%d attempted=%d compiled=%d probe_due=%d probe_attempted=%d probe_compiled=%d budget_exhausted=%t prefetch_ms=%d elapsed_ms=%d", scheduled, completed, compiled.Load(), due, attemptedDue.Load(), compiledDue.Load(), exhausted, prefetchTime.Milliseconds(), time.Since(started).Milliseconds())
	}
	return completed, exhausted
}

func (s *Server) captureDynamicQualityJob(captureContext context.Context, job dynamicQualityJob, consumers []platformconfig.DNSConsumerObservation, contextFor func(dynamicQualityJob) (string, error), prefetchedAnswers *physicalDNSBatchPrefetch) bool {
	entry := dynamicQualityEntry{Attempted: time.Now().UTC()}
	s.dynamicQuality.Started(job.Key, entry.Attempted)
	contextDigest, contextErr := contextFor(job)
	if contextErr != nil {
		if s.log != nil {
			s.log.Printf("dynamic quality context unavailable; hostname=%s dns_node=%s error=%v", job.Route.Hostname, job.NodeID, contextErr)
		}
		return false
	}
	entry.ContextDigest = contextDigest
	answer, captureErr, prefetched := prefetchedAnswers.lookup(job.Key)
	if !prefetched {
		answer, captureErr = s.observePhysicalDNSAnswer(captureContext, consumers, job.NodeID, job.Route.Hostname)
	}
	if captureErr == nil {
		receipt, readErr := s.captureDynamicQualityEvidence(captureContext, job, answer)
		captureErr = readErr
		if captureErr == nil {
			compiledAt := time.Now().UTC()
			entry.Compiled.Selection, entry.Compiled.ProofFreshUntil, captureErr = compileBoundPhysicalQualitySelectionWithDeadline(receipt, compiledAt)
			if captureErr == nil {
				entry.Compiled.Evidence, captureErr = marshalCanonicalPhysicalEvidence(receipt)
				if captureErr == nil {
					prewarmVerifiedPhysicalSelection(entry.Compiled.Evidence, receipt, entry.Compiled.Selection, entry.Compiled.ProofFreshUntil, compiledAt)
					prewarmReplayablePhysicalHistoryMeta(entry.Compiled.Evidence, job.Route.Hostname, receipt, entry.Compiled.Selection)
				}
			}
		}
	}
	if captureErr != nil {
		entry.Failure = captureErr.Error()
		entry.Compiled = compiledPhysicalDNSSelection{}
		if s.log != nil {
			s.log.Printf("dynamic quality refresh failed; hostname=%s dns_node=%s error=%s", job.Route.Hostname, job.NodeID, entry.Failure)
		}
	}
	s.dynamicQuality.Finished(job.Key, entry, job.Route.Policy, time.Now().UTC())
	return captureErr == nil && entry.Compiled.Selection != nil
}

func (s *Server) preservePublishedDynamicOrder(projection *platformIntentProjectionResponse, jobs []dynamicQualityJob) error {
	return s.preservePublishedDynamicOrderContext(context.Background(), projection, jobs)
}

func (s *Server) preservePublishedDynamicOrderContext(parentCtx context.Context, projection *platformIntentProjectionResponse, jobs []dynamicQualityJob) error {
	return s.preservePublishedDynamicOrderWithFleet(parentCtx, projection, jobs, nil, nil)
}

func (s *Server) preservePublishedDynamicOrderWithFleet(parentCtx context.Context, projection *platformIntentProjectionResponse, jobs []dynamicQualityJob, dynamic *platformconfig.DynamicQualityPolicy, states map[string]string) error {
	ctx, cancel := context.WithTimeout(parentCtx, time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	state, err := s.producedTrafficState(projection.Intent.Scope)
	if err != nil {
		return err
	}
	if state.lkg == nil || !state.hasFull || !state.lkg.ExpiresAt.After(time.Now()) {
		return fmt.Errorf("dynamic quality requires verified full serving baseline")
	}
	baseline, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, state.lkg.ArtifactID)
	if err != nil || baseline.ContentHash != state.lkg.ContentHash || baseline.Generation != state.lkg.Generation || baseline.ScopeKey != projection.Intent.Scope || s.store.VerifyPlatformArtifactIntegrity(baseline) != nil {
		return fmt.Errorf("dynamic quality positive LKG integrity is unproven")
	}
	inputSource, err := s.observeQualityInputSource(baseline)
	if err != nil || s.checkQualityInputSource(ctx, inputSource) != nil {
		return fmt.Errorf("dynamic quality baseline input proof unavailable")
	}
	var set platformconfig.ReleaseSet
	if _, err := platformconfig.ValidateReleaseComposition(baseline); err != nil {
		return err
	}
	raw, _ := verifiedOrMarshalContentJSON(baseline)
	if json.Unmarshal(raw, &set) != nil {
		return fmt.Errorf("invalid dynamic quality baseline")
	}
	var member model.PlatformArtifact
	for index, kind := range set.ArtifactKinds {
		if kind == model.PlatformArtifactKindDNSAnswerBundle {
			member, err = s.store.GetPlatformArtifactReadOnlyContext(ctx, set.ArtifactIDs[index])
			if err != nil {
				return err
			}
		}
	}
	if member.ID == "" || s.store.VerifyPlatformArtifactIntegrity(member) != nil || member.Metadata["release_set_generation"] != baseline.Generation {
		return fmt.Errorf("dynamic quality baseline DNS member invalid")
	}
	for _, key := range []string{"intent_digest", "policy_digest", "compiler_version", "input_snapshot_digest", "intent_generation", "policy_generation"} {
		if baseline.Metadata[key] == "" || member.Metadata[key] != baseline.Metadata[key] {
			return fmt.Errorf("dynamic quality baseline lineage mismatch")
		}
	}
	var payload struct {
		Views []platformconfig.DNSQueryView `json:"query_views"`
	}
	raw, _ = verifiedOrMarshalContentJSON(member)
	if json.Unmarshal(raw, &payload) != nil {
		return fmt.Errorf("dynamic quality baseline query views invalid")
	}
	s.restorePublishedQualityEvidenceContext(ctx, *projection, jobs, baseline, time.Now)
	orders := map[string][]string{}
	epochs := map[string]*time.Time{}
	qualityTimes := map[string]*time.Time{}
	fleetPolicies := map[string]model.DNSAnswerPolicy{}
	for _, view := range payload.Views {
		for _, record := range view.Records {
			key := dynamicQualityFamilyKey(view.NodeID, record.Name, record.Type)
			if record.Type != "A" && record.Type != "AAAA" {
				continue
			}
			if record.AnswerPolicy.PhysicalSelection != nil {
				orders[key] = record.AnswerPolicy.PhysicalSelection.OrderedEdgeIDs
				epochs[key] = record.AnswerPolicy.PhysicalSelection.PrimarySince
				selection := record.AnswerPolicy.PhysicalSelection
				if selection.BusinessAllocation == nil && (selection.QualityState == "measured" || selection.QualityState == "retained") {
					at := selection.CapturedAt
					if selection.QualityObservedAt != nil {
						at = *selection.QualityObservedAt
					}
					qualityTimes[key] = &at
				}
			} else if record.AnswerPolicy.PhysicalOrder != nil {
				orders[key] = record.AnswerPolicy.PhysicalOrder.OrderedEdgeIDs
				epochs[key] = record.AnswerPolicy.PhysicalOrder.PrimarySince
				qualityTimes[key] = record.AnswerPolicy.PhysicalOrder.QualityObservedAt
				if record.AnswerPolicy.RankingVersion == model.DNSFleetDefaultRankingVersion {
					fleetPolicies[key] = record.AnswerPolicy
				}
			}
		}
	}
	covered := map[string]bool{}
	for _, job := range jobs {
		covered[job.Key] = true
	}
	factIndexes := make(map[string]int, len(projection.RuntimeSnapshot.DNSSelections))
	for index, fact := range projection.RuntimeSnapshot.DNSSelections {
		factIndexes[dynamicQualityFamilyKey(fact.NodeID, fact.Hostname, fact.Type)] = index
	}
	fixed := fleetDefaultFixedQueries(projection.Policy.DNSQueryPolicy)
	if !s.qualityInputSourceUnchanged(ctx, inputSource) {
		return fmt.Errorf("dynamic quality baseline input authority changed")
	}
	if err := s.carryPreparedHistoricalQuality(ctx, projection, covered); err != nil {
		return err
	}
	for index, rule := range projection.Policy.DNSAnswerRules {
		key := dynamicQualityFamilyKey(rule.NodeID, rule.Hostname, rule.Type)
		if fixed[key] {
			continue
		}
		fleet, wasFleet := fleetPolicies[key]
		if wasFleet {
			at := fleetDefaultEvidenceAt(fleet.ShadowReason)
			now := time.Now().UTC()
			if dynamic == nil || dynamic.FleetDefault != "active" || !fleetDefaultHostEnabled(dynamic, rule.Hostname) ||
				!fleetDefaultStateEligible(states[rule.Hostname]) && !covered[rule.NodeID+"\x00"+rule.Hostname] ||
				at.IsZero() || at.After(now) || now.Sub(at) > fleetDefaultMaxHistory {
				continue
			}
		}
		if (!covered[rule.NodeID+"\x00"+rule.Hostname] || rule.Type != "A") && !wasFleet || rule.PhysicalOrder == nil {
			continue
		}
		if len(orders[key]) == 0 {
			continue
		}
		factIndex, present := factIndexes[key]
		if !present {
			continue
		}
		fact := &projection.RuntimeSnapshot.DNSSelections[factIndex]
		order := preservedDynamicQualityOrder(orders[key], rule.PhysicalOrder.OrderedEdgeIDs, fact.Candidates)
		if len(order) == 0 {
			return fmt.Errorf("dynamic quality baseline has no currently authorized endpoint")
		}
		projection.Policy.DNSAnswerRules[index].PhysicalOrder = &model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: order}
		if dynamic := projection.Policy.DNSQueryPolicy.DynamicQuality; dynamic != nil && model.IsContinuityPhysicalNetworkPolicy(dynamic.Policy.Version) && qualityTimes[key] != nil {
			at := *qualityTimes[key]
			// This timestamp came from the independently verified positive LKG,
			// not a fresh measurement. Preserve its age even beyond the ordinary
			// unproven predecessor retention window.
			if !at.After(time.Now()) {
				projection.Policy.DNSAnswerRules[index].PhysicalOrder.QualityObservedAt = &at
			}
		}
		if len(order) > 0 && order[0] == orders[key][0] && epochs[key] != nil {
			at := *epochs[key]
			projection.Policy.DNSAnswerRules[index].PhysicalOrder.PrimarySince = &at
		}
		fact.Reason = "physical_quality_learning_preserved_verified_order"
		if wasFleet && order[0] == orders[key][0] {
			fact.RankingVersion, fact.RankingScope, fact.Reason, fact.ShadowReason = fleet.RankingVersion, fleet.RankingScope, fleet.Reason, fleet.ShadowReason
		}
		if err := digestFleetDefaultFact(fact); err != nil {
			return err
		}
	}
	generation, err := platformconfig.PolicySnapshotGeneration(projection.Policy)
	if err != nil {
		return err
	}
	projection.Policy.Generation, projection.RuntimeSnapshot.PolicyGeneration = generation, generation
	return nil
}

func dynamicQualityFamilyKey(node, hostname, family string) string {
	return node + "\x00" + hostname + "\x00" + family
}

func preservedDynamicQualityOrder(previous, bootstrap []string, candidates []platformconfig.DNSSelectionCandidate) []string {
	// Eligibility comes from the current constrained topology, not the older bootstrap order.
	allowed := make(map[string]bool, len(candidates))
	for _, candidate := range candidates {
		allowed[candidate.EdgeID] = true
	}
	order := []string{}
	for _, source := range [][]string{previous, bootstrap} {
		for _, edgeID := range source {
			if allowed[edgeID] {
				order = append(order, edgeID)
				delete(allowed, edgeID)
			}
		}
	}
	return order
}

func (s *Server) restorePublishedQualityEvidenceAt(projection platformIntentProjectionResponse, jobs []dynamicQualityJob, parent model.PlatformArtifact, now func() time.Time) {
	s.restorePublishedQualityEvidenceContext(context.Background(), projection, jobs, parent, now)
}

func (s *Server) restorePublishedQualityEvidenceContext(parentCtx context.Context, projection platformIntentProjectionResponse, jobs []dynamicQualityJob, parent model.PlatformArtifact, now func() time.Time) {
	ctx, cancel := context.WithTimeout(parentCtx, time.Minute)
	defer cancel()
	if ctx.Err() != nil {
		return
	}
	if len(jobs) == 0 || parent.Metadata["intent_generation"] != projection.Intent.Generation {
		return
	}
	source, err := s.observeQualityInputSource(parent)
	if err != nil || s.checkOriginalQualityInputSource(ctx, source) != nil {
		return // Missing historical evidence never clears independent live entries.
	}
	requested := map[string]dynamicQualityJob{}
	for _, job := range jobs {
		requested[job.Key] = job
	}
	needed := func(summary store.CompilerDNSSelectionSummary) bool {
		job, found := requested[summary.NodeID+"\x00"+summary.Hostname]
		if !found {
			return false
		}
		captured, hasCachedCapture := s.dynamicQuality.CachedCapture(job.Key)
		return dynamicQualityRestoreNeeded(summary, job, captured, hasCachedCapture, now())
	}
	var snapshot store.CompilerInputDNSSelections
	p, shared := ctx.Value(historicalQualityPreparationKey{}).(*historicalQualityPreparation)
	if shared {
		snapshot, err = p.input, p.inputErr
	} else {
		snapshot, err = s.store.GetPlatformArtifactQualityInputContext(ctx, parent, needed)
	}
	if err != nil {
		return
	}
	// Refreshes from another capture may replace/clear an entry during the
	// database read. Recheck omissions and use the full verified fallback if
	// any formerly redundant evidence has become useful in the meantime.
	for _, omitted := range snapshot.Omitted {
		if needed(omitted) {
			if shared {
				// Respect the batch byte bound. Missing optional history cannot
				// trigger another complete input read inside a live capture.
				break
			}
			snapshot, err = s.store.GetPlatformArtifactQualityInputContext(ctx, parent, nil)
			if err != nil {
				return
			}
			break
		}
	}
	if snapshot.IntentGeneration != parent.Metadata["intent_generation"] || snapshot.PolicyGeneration != parent.Metadata["policy_generation"] || snapshot.IntentGeneration != projection.Intent.Generation {
		return
	}
	contextFor := newDynamicQualityContextReader(projection, jobs)
	prepared := map[string]dynamicQualityEntry{}
	for _, fact := range snapshot.DNSSelections {
		job, found := requested[fact.NodeID+"\x00"+fact.Hostname]
		if !found || fact.PhysicalSelection == nil || len(fact.PhysicalEvidence) == 0 {
			continue
		}
		if shared {
			captured, hasCachedCapture := s.dynamicQuality.CachedCapture(job.Key)
			summary := store.CompilerDNSSelectionSummary{
				NodeID:       fact.NodeID,
				Hostname:     fact.Hostname,
				Type:         fact.Type,
				HasSelection: true,
				HasEvidence:  true,
				CapturedAt:   fact.PhysicalSelection.CapturedAt,
			}
			if !dynamicQualityRestoreNeeded(summary, job, captured, hasCachedCapture, now()) {
				continue
			}
		}
		matchingCandidates := false
		for _, current := range projection.RuntimeSnapshot.DNSSelections {
			if current.NodeID == fact.NodeID && current.Hostname == fact.Hostname && current.Type == fact.Type {
				matchingCandidates = reflect.DeepEqual(current.Candidates, fact.Candidates)
				break
			}
		}
		if !matchingCandidates {
			continue
		}
		var receipt edgequality.Receipt
		if json.Unmarshal(fact.PhysicalEvidence, &receipt) != nil {
			continue
		}
		if receipt.Snapshot.Hostname != job.EvidenceHostname || edgequality.DNSHostname(receipt.Snapshot) != job.Route.Hostname {
			continue
		}
		expectedPolicy, _ := platformconfig.Digest(job.Route.Policy)
		capturedPolicy, _ := platformconfig.Digest(receipt.Snapshot.Policy)
		if expectedPolicy != capturedPolicy || now().Sub(receipt.Snapshot.CapturedAt) > time.Duration(job.Route.Policy.EvidenceMaxAgeSeconds)*time.Second {
			continue
		}
		compiled, proofFreshUntil, err := compileBoundPhysicalQualitySelectionWithDeadline(receipt, receipt.Snapshot.CapturedAt)
		if err != nil {
			continue
		}
		declared, _ := platformconfig.Digest(fact.PhysicalSelection)
		derived, _ := platformconfig.Digest(compiled)
		if declared != derived {
			continue
		}
		contextDigest, err := contextFor(job)
		if err != nil {
			continue
		}
		prepared[job.Key] = dynamicQualityEntry{ContextDigest: contextDigest,
			Compiled: compiledPhysicalDNSSelection{Selection: compiled, Evidence: fact.PhysicalEvidence, ProofFreshUntil: proofFreshUntil}}
	}
	// Validate all evidence before rechecking the original positive authority.
	// A revoked/changed LKG must not partially install an earlier loop member.
	if !s.qualityInputSourceUnchanged(ctx, source) {
		return
	}
	s.dynamicQuality.Restore(ctx, prepared, requested, now)
}

// These are necessary conditions for the existing replay-and-replacement path:
// a replayed selection has the receipt's captured time, and can replace only
// an older entry. All receipt, topology, policy and context checks still run.
func dynamicQualityRestoreNeeded(summary store.CompilerDNSSelectionSummary, job dynamicQualityJob, cachedCapture time.Time, hasCachedCapture bool, now time.Time) bool {
	if !summary.HasSelection || !summary.HasEvidence {
		return false
	}
	if now.Sub(summary.CapturedAt) > time.Duration(job.Route.Policy.EvidenceMaxAgeSeconds)*time.Second {
		return false
	}
	return !hasCachedCapture || cachedCapture.Before(summary.CapturedAt)
}

// marshalCanonicalPhysicalEvidence emits canonical key-sorted JSON so
// downstream RuntimeSnapshotDigest/canonicalPhysicalEvidence hits its
// canonical-hash cache even when a receipt exceeds the rewritten-byte cap.
func marshalCanonicalPhysicalEvidence(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return canonicalizeJSONBytes(raw)
}
