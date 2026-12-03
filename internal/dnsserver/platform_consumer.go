package dnsserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/cellpublication"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	dns "github.com/miekg/dns"
)

// This is a staged candidate, never a serving LKG or an apply-success receipt.
type PlatformCandidateStatus struct {
	Query             *DNSQueryStatus     `json:"query,omitempty"`
	Readiness         *DNSReadinessStatus `json:"readiness,omitempty"`
	State             string              `json:"state"`
	ArtifactID        string              `json:"artifact_id,omitempty"`
	Digest            string              `json:"digest,omitempty"`
	ReleaseSetID      string              `json:"release_set_id,omitempty"`
	RecordCount       int                 `json:"record_count"`
	Sequence          int64               `json:"sequence,omitempty"`
	VerifiedAt        time.Time           `json:"verified_at,omitempty"`
	ReportedAt        time.Time           `json:"reported_at,omitempty"`
	LastError         string              `json:"last_error,omitempty"`
	ConsumerViewCount int                 `json:"consumer_view_count"`
	ProbeRecordCount  int                 `json:"probe_record_count"`
}

type dnsPlatformCandidate struct {
	Artifact   model.PlatformArtifact           `json:"artifact"`
	Assignment model.PlatformConsumerAssignment `json:"assignment"`
	Release    model.PlatformArtifactRelease    `json:"release"`
	Sequence   int64                            `json:"sequence"`
	VerifiedAt time.Time                        `json:"verified_at"`
}

func (s *Service) platformConsumerClient() platformconsumer.Client {
	return platformconsumer.Client{BaseURL: s.Config.APIURL, TokenFile: s.PlatformTokenFile, HTTPClient: s.HTTPClient, AuthorityID: platformcontrol.ConsumerAuthorityID(s.Config.EdgeGroupID)}
}

func dnsExecutionCapabilities() []string {
	return append([]string{platformcontrol.DNSStaticEdgeCapabilityV1}, dnsPlatformExecutionCapabilities()...)
}

func dnsPlatformExecutionCapabilities() []string {
	return append(dnsLegacyPlatformExecutionCapabilities(), platformcontrol.PhysicalLastValidCapabilityV8,
		platformconfig.DNSManagedHostContinuityCapabilityV1, platformconfig.DNSHostedPathTransitionCapabilityV1, platformcontrol.AppVersionReleaseCapabilityV1)
}

func dnsLegacyPlatformExecutionCapabilities() []string {
	return []string{platformcontrol.TrafficReleaseCapabilityV1, platformcontrol.CellDNSCapabilityV1, platformcontrol.DNSAuthorityTransitionCapabilityV1, platformcontrol.DNSRouteSourcesCapabilityV1, platformcontrol.DNSRetainedRoutesCapabilityV1, platformcontrol.PhysicalNetworkBoundedCapabilityV3, platformcontrol.PhysicalNetworkDeliveryCapabilityV4, platformcontrol.PhysicalNetworkFailureAwareCapabilityV5, platformcontrol.PhysicalComparableDeliveryCapabilityV6, platformcontrol.PhysicalPairedContinuityCapabilityV7, platformcontrol.PhysicalDynamicQualityCapabilityV1, platformcontrol.PhysicalOrderCapabilityV1, platformcontrol.PhysicalOrderProjectionCapabilityV1, platformcontrol.BusinessEdgeExplorationCapabilityV1, platformcontrol.BusinessDNSBaselineCapabilityV1, platformcontrol.BusinessUnifiedCapabilityV2, platformcontrol.DNSAvailabilityCapabilityV1, platformcontrol.DNSAvailabilityRedundantCapabilityV2}
}

const platformDNSConsumerPollInterval = 30 * time.Second

func (s *Service) runPlatformShadowConsumer(ctx context.Context) {
	if s.PlatformTokenFile == "" {
		return
	}
	if worker := s.newDNSRenewalWorker(); worker != nil {
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); s.runDNSRenewal(ctx, worker) }()
		defer func() { cancel(); <-done }()
	}
	// A separate validator owns its probe budget, facts and durable cursors.
	// Slow or rejected serving state cannot prevent a successor dry run.
	if worker := s.newIsolatedDNSShadowValidator(); worker != nil {
		s.isolatedShadowStarted.Store(true)
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); s.runIsolatedDNSShadow(ctx, worker) }()
		defer func() { cancel(); <-done }()
	}
	ticker := time.NewTicker(platformDNSConsumerPollInterval)
	defer ticker.Stop()
	for {
		s.syncPlatformConsumersOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) syncPlatformConsumersOnce(ctx context.Context) {
	servingErr := s.SyncPlatformDNSServingOnce(ctx)
	s.recordDNSSnapshotFailure(servingErr)
	if servingErr != nil && ctx.Err() == nil && s.Config.CachePath != "" {
		message := servingErr.Error()
		for _, secret := range []string{s.Config.EdgeToken, s.Config.BundleSigningKey, s.Config.BundleSigningPreviousKey} {
			if secret != "" {
				message = strings.ReplaceAll(message, secret, "<redacted>")
			}
		}
		if len(message) > 1024 {
			message = message[:1024]
		}
		report, err := json.Marshal(map[string]any{"observed_at": time.Now().UTC(), "node_id": s.Config.DNSNodeID, "error": message, "publication": s.decisionPublication.Load()})
		if err == nil {
			diagnostics := dnsReadinessScheduler{path: s.Config.CachePath + ".consumer-observations.json", logger: s.Logger}
			diagnostics.saveObservation(report)
		}
	}
	// A newly enrolled shadow reader has no serving publication by design.
	// Only the absence of both an assignment and retained state permits this
	// path; serving failures must still preserve and report the current LKG.
	s.mu.Lock()
	initialShadow := errors.Is(servingErr, platformconsumer.ErrNoServingAssignment) && s.platformServing.Load() == nil && !s.platformServingRecoveryFailed
	s.platformServingUnassigned = initialShadow && ctx.Err() == nil
	s.mu.Unlock()
	if initialShadow && ctx.Err() == nil {
		s.mu.Lock()
		s.platformServingError = ""
		s.mu.Unlock()
	} else if errors.Is(servingErr, platformconsumer.ErrDNSBackendNotSelected) && ctx.Err() == nil {
		s.mu.Lock()
		previous := s.platformServingError
		s.platformServingError = servingErr.Error()
		s.platformServingReported = time.Time{}
		s.mu.Unlock()
		if previous != servingErr.Error() {
			s.Logger.Printf("DNS standby backend; serving observation: %v", servingErr)
		}
	} else if servingErr != nil && ctx.Err() == nil {
		s.mu.Lock()
		s.platformServingError = servingErr.Error()
		s.mu.Unlock()
		if errors.Is(servingErr, platformconsumer.ErrAssignmentChanged) || errors.Is(servingErr, errDNSReleaseConverging) {
			s.Logger.Printf("DNS traffic serving convergence pending: %v", servingErr)
		} else {
			s.Logger.Printf("DNS traffic serving sync failed: %v", servingErr)
		}
	}
	// Enrollment locks out ambient DNS even on a fresh disk. A reader with no
	// selected serving assignment and no retained serving state must still
	// verify its signed shadow and advertise capabilities for initial promotion.
	// Keep the authority lock: shadow evidence never becomes serving state.
	if !s.isolatedShadowStarted.Load() && (!s.platformServingBound.Load() || initialShadow) {
		if err := s.SyncPlatformShadowOnce(ctx); err != nil && ctx.Err() == nil {
			s.recordDNSSnapshotFailure(err)
			s.mu.Lock()
			s.platformCandidate.State = "failed"
			if errors.Is(err, platformconsumer.ErrAssignmentChanged) || errors.Is(err, platformconsumer.ErrNoShadowAssignment) {
				s.platformCandidate.State = "awaiting_release"
			}
			s.platformCandidate.LastError = err.Error()
			s.mu.Unlock()
			if errors.Is(err, platformconsumer.ErrAssignmentChanged) || errors.Is(err, platformconsumer.ErrNoShadowAssignment) {
				s.Logger.Printf("DNS candidate convergence pending: %v", err)
			} else {
				s.Logger.Printf("dns platform candidate failed: %v", err)
			}
		}
	}
}

// Snapshot failures use the existing bounded, asynchronous failure journal.
// They are explicitly local executions, never public queries or successful ACKs.
func (s *Service) recordDNSSnapshotFailure(err error) {
	var failure *dnsSnapshotProbeFailure
	if !errors.As(err, &failure) {
		return
	}
	if journal := s.decisionAudit.Load(); journal != nil {
		journal.enqueue(failure.request, failure.response, failure.capture, failure.publication, "snapshot", failure.observedAt, false)
	}
}

// SyncPlatformShadowOnce validates a real assigned artifact and durably stages
// it. The active DNS bundle and its cache are never written by this method.
func (s *Service) SyncPlatformShadowOnce(ctx context.Context) (resultErr error) {
	ctx, finish := startDNSSyncTrace(ctx, s.Logger, "shadow")
	defer func() { finish(resultErr) }()
	s.platformConsumerMu.Lock()
	defer s.platformConsumerMu.Unlock()
	client := s.platformConsumerClient()
	identity, assignment, artifact, release, err := client.Sync(ctx, model.PlatformConsumerComponentDNSServer, s.Config.DNSNodeID, platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey), model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		if errors.Is(err, platformconsumer.ErrNoShadowAssignment) {
			s.shadowDNSRouteSource = nil
		}
		return err
	}
	chosen := &assignment
	candidate := dnsPlatformCandidate{Artifact: artifact, Assignment: assignment, Release: release}
	if s.dnsShadowAlreadyAdvanced(ctx, client, identity, candidate) {
		s.shadowDNSRouteSource = nil
		return errDNSShadowAlreadyAdvanced
	}
	counts, payload, err := s.decodePlatformDNSCandidate(candidate, *chosen)
	if err != nil {
		return err
	}
	var sourcePayload *dnsServingPayload
	if policy, ok := artifact.Content["policy"].(map[string]any); ok && policy["publication_role"] == platformconfig.PublicationRoleCellDNS {
		parent, err := client.ReleaseSet(ctx, identity, assignment, release)
		if err != nil {
			return err
		}
		p, _, err := s.verifyDecodedDNSRelease(parent, candidate, false, payload)
		if err != nil {
			return err
		}
		if len(p.dnsSourceApprovals()) > 0 {
			sourcePayload = &p
		}
	}
	var readiness *dnsReadinessReceipt
	var query *dnsQueryReceipt
	if sourcePayload != nil {
		// The final source read rechecks both the exact shadow assignment and the
		// complete source digest after probes and query evaluation. Do that once;
		// no candidate, receipt or cursor is written before it succeeds.
		evaluate := func(p dnsServingPayload, facts []dnsReadinessFact) error {
			now := time.Now().UTC()
			digest, _ := platformconfig.Digest(p.Plan)
			readiness = &dnsReadinessReceipt{ArtifactID: artifact.ID, ArtifactDigest: artifact.ContentHash, ReleaseSetID: chosen.ReleaseSetID, ExpectedConsumerSetID: chosen.ExpectedConsumerSetID, FencingToken: chosen.FencingToken, NodeID: s.Config.DNSNodeID, Facts: facts, payload: &p, Status: summarizeDNSReadiness(p.Plan, p.Policy.DNSReadiness, facts, digest, now, now)}
			var queryErr error
			query, queryErr = s.evaluatePlatformDNSQueries(candidate, *chosen, readiness)
			return queryErr
		}
		if s.shadowValidationParent != nil {
			err = s.observeShadowDNSRouteSources(ctx, client, identity, candidate, *sourcePayload, dnsNetworkObserver.Probe, evaluate)
		} else {
			_, _, err = s.observeDNSRouteSources(ctx, client, identity, candidate, *sourcePayload, nil, dnsNetworkObserver.Probe, evaluate)
		}
		if err != nil {
			return err
		}
		s.servingDNSProbes.clearQueryBlockers(*chosen)
	} else {
		s.shadowDNSRouteSource = nil
		readiness, err = s.observeDecodedPlatformDNSReadiness(ctx, candidate, *chosen, payload)
		if err != nil {
			return err
		}
		query, err = s.evaluatePlatformDNSQueries(candidate, *chosen, readiness)
		if err != nil {
			return err
		}
		if err = client.CheckAssignment(ctx, identity, assignment); err != nil {
			return err
		}
	}
	// Persist a monotonic cursor before sending it. A lost response consumes the
	// sequence; a restart cannot replay it. Corrupt state is never reset silently.
	cachePath := s.Config.CachePath + ".platform-shadow.json"
	if strings.TrimSpace(s.Config.CachePath) == "" {
		return errors.New("platform candidate cache path is required")
	}
	var previous dnsPlatformCandidate
	if raw, readErr := platformconsumer.ReadFile(cachePath, 8<<20); readErr == nil {
		if json.Unmarshal(raw, &previous) != nil || previous.Sequence <= 0 || previous.Sequence == math.MaxInt64 {
			return errors.New("platform candidate cursor is corrupt")
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return errors.New("platform candidate cursor unavailable")
	}
	candidate.Sequence = max(previous.Sequence+1, time.Now().UnixNano())
	candidate.VerifiedAt = time.Now().UTC()
	raw, err := json.Marshal(candidate)
	if err != nil {
		return errors.New("encode platform candidate failed")
	}
	if err = lkgcache.AtomicWriteFile(cachePath, raw, 0600); err != nil {
		return errors.New("persist platform candidate failed")
	}
	if readiness != nil {
		readiness.Facts = sortedDNSReadinessFacts(readiness.Facts)
		raw, err := json.Marshal(readiness)
		if err != nil {
			return errors.New("encode DNS readiness facts failed")
		}
		if err = lkgcache.AtomicWriteFile(s.Config.CachePath+".platform-dns-readiness.json", raw, 0600); err != nil {
			return errors.New("persist DNS readiness facts failed")
		}
	}
	if query != nil {
		raw, err := json.Marshal(query)
		if err != nil {
			return errors.New("encode DNS query receipt failed")
		}
		if err = lkgcache.AtomicWriteFile(s.Config.CachePath+".platform-query-shadow.json", raw, 0600); err != nil {
			return errors.New("persist DNS query receipt failed")
		}
	}
	status := s.Status()
	if s.shadowValidationParent != nil {
		status = s.shadowValidationParent.Status()
	}
	nonce := make([]byte, 16)
	if _, err = rand.Read(nonce); err != nil {
		return errors.New("platform heartbeat nonce unavailable")
	}
	heartbeat := platformcontrol.PlatformConsumerHeartbeatEnvelope{
		ConsumerID: identity.BoundConsumerID(), Component: identity.Component, NodeID: identity.NodeID,
		ArtifactKind: chosen.ArtifactKind, ScopeKey: chosen.ScopeKey, ReleaseSetID: chosen.ReleaseSetID, ExpectedConsumerSetID: chosen.ExpectedConsumerSetID,
		FencingToken: chosen.FencingToken, ProtocolVersion: model.PlatformConsumerProtocolVersionV1, SchemaVersion: model.PlatformConsumerSchemaVersionV1,
		Sequence: candidate.Sequence, IssuedAt: time.Now().UTC(), Nonce: hex.EncodeToString(nonce), GenerationSequence: chosen.GenerationSequence,
		DesiredGeneration: chosen.ExpectedGeneration, ActualGeneration: status.ServingGeneration, LKGGeneration: status.LKGGeneration,
		ApplyStatus: "staged", ProbeStatus: "shadow_validated", ServingLKG: status.StaleCache, LKGExpired: status.MaxStaleExceeded,
	}
	heartbeat.CompatibilityCapabilities = dnsExecutionCapabilities()
	heartbeat.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(heartbeat)
	if err != nil {
		return errors.New("encode platform heartbeat evidence failed")
	}
	s.mu.Lock()
	s.platformCandidate = PlatformCandidateStatus{State: "shadow_verified", ArtifactID: chosen.ArtifactID, Digest: chosen.ContentHash, ReleaseSetID: chosen.ReleaseSetID, RecordCount: counts.records, ConsumerViewCount: counts.views, ProbeRecordCount: counts.probes, Sequence: candidate.Sequence, VerifiedAt: candidate.VerifiedAt}
	if readiness != nil {
		s.platformCandidate.Readiness = &readiness.Status
	}
	if query != nil {
		s.platformCandidate.Query = &query.Status
	}
	s.mu.Unlock()
	var receipt model.PlatformConsumerHeartbeatResponse
	endpoint := "/v1/platform-state/consumers/trusted-heartbeat"
	if s.shadowValidationParent != nil {
		endpoint = "/v1/platform-state/consumers/shadow-heartbeat"
	}
	if err = client.PostIdentityJSON(ctx, endpoint, identity, heartbeat, &receipt); err != nil {
		return err
	}
	if !receipt.Consumer.IdentityVerified || receipt.Consumer.ConsumerID != heartbeat.ConsumerID || receipt.Consumer.Sequence != heartbeat.Sequence || receipt.Consumer.ExpectedConsumerSetID != chosen.ExpectedConsumerSetID || receipt.Consumer.EvidenceHash != heartbeat.EvidenceHash {
		return errors.New("platform heartbeat receipt mismatch")
	}
	s.mu.Lock()
	s.platformCandidate.ReportedAt = time.Now().UTC()
	s.mu.Unlock()
	s.Logger.Printf("dns platform candidate verified; artifact=%s digest=%s records=%d sequence=%d serving=%s", chosen.ArtifactID, chosen.ContentHash, counts.records, candidate.Sequence, status.ServingGeneration)
	return nil
}

type dnsCandidateCounts struct{ records, views, probes int }

func (s *Service) verifyPlatformDNSCandidate(c dnsPlatformCandidate, a model.PlatformConsumerAssignment) (dnsCandidateCounts, error) {
	counts, _, err := s.decodePlatformDNSCandidate(c, a)
	return counts, err
}

// Reuse only deterministic decoding of the actual content/envelope. The typed
// decoder returns owned containers; trust, membership and time remain fresh.
func (s *Service) decodePlatformDNSCandidate(c dnsPlatformCandidate, a model.PlatformConsumerAssignment) (dnsCandidateCounts, dnsServingPayload, error) {
	if platformcontrol.ValidateConsumerScope(s.Config.PlatformScopeKey, s.Config.EdgeGroupID) != nil || a.ScopeKey != platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey) {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate belongs to another configured scope")
	}
	if !reflect.DeepEqual(a, c.Assignment) || a.ExpectedConsumerSetID == "" ||
		a.FencingToken <= 0 || a.GenerationSequence <= 0 || !slices.Contains([]string{"shadow", "gray", "full"}, a.ReleaseChannel) {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate assignment mismatch")
	}
	artifact := c.Artifact
	if artifact.ID != a.ArtifactID || artifact.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle ||
		artifact.ScopeKey != a.ScopeKey || artifact.Generation != a.ExpectedGeneration ||
		artifact.ContentHash != a.ContentHash || artifact.GenerationSequence != a.GenerationSequence ||
		artifact.Status != model.PlatformArtifactStatusValidated {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate artifact binding mismatch")
	}
	if c.Release.ID != a.ArtifactReleaseID || c.Release.ArtifactID != a.ReleaseSetID ||
		c.Release.ArtifactKind != model.PlatformArtifactKindReleaseSet ||
		artifact.Metadata["release_set_generation"] != c.Release.Generation ||
		c.Release.ReleaseChannel != a.ReleaseChannel ||
		c.Release.FencingToken != a.FencingToken || c.Release.Status != model.PlatformArtifactReleaseStatusActive {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate release binding mismatch")
	}
	if !platformsafety.EvaluateArtifactIntegrity(c.Artifact, bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs)).Pass {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate signature or digest rejected")
	}
	releaseContent, err := s.acquireDNSContent(context.Background())
	if err != nil {
		return dnsCandidateCounts{}, dnsServingPayload{}, err
	}
	decoded, err := platformconfig.DecodeDNSArtifact(artifact)
	releaseContent()
	if err != nil {
		// Preserve the historical policy/plan diagnostics and strict schema
		// error contract. This extra work runs only for rejected content.
		if cause := platformconfig.ValidateDNSCellPlan(artifact); cause != nil {
			return dnsCandidateCounts{}, dnsServingPayload{}, cause
		}
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate schema invalid")
	}
	payload := dnsServingPayload{Schema: decoded.Schema, Generation: decoded.Generation,
		Records: decoded.Records, Views: decoded.ConsumerViews, Plan: decoded.ReadinessPlan,
		Queries: decoded.QueryViews, Policy: decoded.Policy, Lineage: decoded.Lineage,
		CellRoutePublications: decoded.CellRoutePublications, CellDNSSource: decoded.CellDNSSource,
		PreviousTrafficPublication: decoded.PreviousTrafficPublication}
	// The strict decoder above already materialized these exact signed inputs.
	// Recheck their current trust without separately marshaling and decoding the
	// entire DNS artifact for each embedded publication. Pure plan validation
	// still checks their declaration, ordering, lineage and transition binding.
	keys := s.platformDNSKeys()
	for _, publication := range payload.CellRoutePublications {
		if err := cellpublication.VerifyInput(publication, keys); err != nil {
			return dnsCandidateCounts{}, dnsServingPayload{}, err
		}
	}
	if payload.PreviousTrafficPublication != nil {
		if err := cellpublication.VerifyPreviousInput(*payload.PreviousTrafficPublication, keys); err != nil {
			return dnsCandidateCounts{}, dnsServingPayload{}, err
		}
	}
	owners := map[string]bool{}
	consumers := []platformconfig.DNSConsumerIntent{}
	for _, v := range payload.Views {
		if !owners[v.NodeID] {
			consumers = append(consumers, platformconfig.DNSConsumerIntent{NodeID: v.NodeID})
			owners[v.NodeID] = true
		}
	}
	if err := platformconfig.ValidateDNSClientPolicyOwnership(payload.Policy.DNSClientPolicies, consumers); err != nil {
		return dnsCandidateCounts{}, dnsServingPayload{}, err
	}
	if err := validateServingDNSSelectors(payload.Queries); err != nil {
		return dnsCandidateCounts{}, dnsServingPayload{}, err
	}
	active, err := platformconfig.DNSRecordsAt(payload.Records, time.Now().UTC())
	if err != nil {
		return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate expiry invalid")
	}
	counts := dnsCandidateCounts{records: len(active)}
	wireRecords := active
	if len(payload.Views) > 0 {
		wireRecords = nil
		if err := platformconfig.ValidateDNSConsumerViews(payload.Views, payload.Records); err != nil {
			return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS consumer views invalid")
		}
		foundPrimary := false
		for _, view := range payload.Views {
			if view.NodeID != s.Config.DNSNodeID {
				continue
			}
			materialized, viewErr := platformconfig.MaterializeDNSConsumerView(payload.Records, payload.Views, s.Config.DNSNodeID, s.Config.EdgeGroupID, view.Zone, time.Now().UTC())
			if viewErr != nil {
				return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS signed consumer view binding rejected")
			}
			if view.Zone == s.Config.Zone {
				foundPrimary = true
			}
			counts.views++
			counts.probes += len(view.Records)
			// Validate all owned zones with the actual record wire encoder below.
			wireRecords = append(wireRecords, materialized...)
		}
		if !foundPrimary {
			return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS consumer has no assigned primary zone")
		}
	}
	for _, record := range wireRecords {
		if record.Hostname == "" || record.TTL <= 0 || record.TTL > 2147483647 || len(record.Values) == 0 {
			return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate record is incomplete")
		}
		rrs := rrForEdgeDNSRecord(model.EdgeDNSRecord{Name: record.Hostname, Type: record.Type, Values: record.Values, TTL: record.TTL}, record.Hostname)
		if len(rrs) != len(record.Values) {
			return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate record cannot be decoded")
		}
		response := new(dns.Msg)
		response.Answer = rrs
		if _, err := response.Pack(); err != nil {
			return dnsCandidateCounts{}, dnsServingPayload{}, errors.New("DNS candidate record cannot be encoded")
		}
	}
	return counts, payload, nil
}
