package edge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/hostenrollment"
	"fugue/internal/lkgcache"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformconsumer"
	"fugue/internal/platformcontrol"
	"fugue/internal/proxyproto"
	"fugue/internal/routeartifact"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/trafficbinding"
)

type PlatformServingStatus struct {
	State          string                       `json:"state"`
	LastError      string                       `json:"last_error,omitempty"`
	TrafficRelease *model.TrafficReleaseBinding `json:"traffic_release,omitempty"`
	BundleVersion  string                       `json:"bundle_version,omitempty"`
	RouteProbes    int                          `json:"route_probes"`
	TLSProbes      int                          `json:"tls_probes"`
	VerifiedAt     time.Time                    `json:"verified_at,omitempty"`
	ReportedAt     time.Time                    `json:"reported_at,omitempty"`
}

type platformServingReceipt struct {
	Schema        string                `json:"schema"`
	Route         edgePlatformCandidate `json:"route"`
	TLS           edgePlatformCandidate `json:"tls"`
	BundleVersion string                `json:"bundle_version"`
	Probes        []routeprobe.Proof    `json:"route_probes"`
	Sequence      int64                 `json:"sequence"`
	VerifiedAt    time.Time             `json:"verified_at"`
}

// Keep only the facts needed during the signed probe interval. The complete
// signed artifacts remain in the durable receipt, but retaining their decoded
// maps here pins a second route/TLS configuration between observation cycles.
type platformServingEvidence struct {
	RouteAssignment model.PlatformConsumerAssignment
	TLSAssignment   model.PlatformConsumerAssignment
	TLSReadiness    *platformTLSReadinessReceipt
	BundleVersion   string
	Probes          []routeprobe.Proof
	VerifiedAt      time.Time
}

var errServingTrafficReleaseMismatch = errors.New("serving group bundle belongs to another traffic release")
var errServingExecutor = errors.New("traffic artifact is not the healthy applied listener bundle")
var errServingBundleChanged = errors.New("applied serving bundle changed during observation")
var errServingHasScopedHosts = errors.New("global executor proof cannot attest independently selected hosts")

func servingObservationChanged(err error) bool {
	return errors.Is(err, errServingHasScopedHosts) || errors.Is(err, errServingTrafficReleaseMismatch) || errors.Is(err, platformconsumer.ErrAssignmentChanged) || errors.Is(err, errServingBundleChanged)
}

const platformServingBindingRetryAttempts = 3

// Serving observation is deliberately read-only with respect to Group
// Authority, Caddy, and the existing bundle/LKG. Only that execution path applies
// configurations. This observer reports what actually reached the executor.
func (s *Service) SyncPlatformServingOnce(ctx context.Context) error {
	return s.syncPlatformServing(ctx, s.probePlatformServingRoute, s.probeServingTLS)
}

func (s *Service) syncPlatformServing(ctx context.Context, routeProbe platformServingRouteProbe, tlsProbe platformTLSProbe) error {
	var err error
	for attempt := 0; attempt < platformServingBindingRetryAttempts; attempt++ {
		err = s.syncPlatformServingOnce(ctx, routeProbe, tlsProbe)
		if errors.Is(err, errServingHasScopedHosts) || !servingObservationChanged(err) || ctx.Err() != nil || attempt == platformServingBindingRetryAttempts-1 {
			return err
		}
		delay := time.Duration(attempt+1) * 100 * time.Millisecond
		if errors.Is(err, errServingTrafficReleaseMismatch) {
			// Give the independent route loop a chance to apply the publication.
			// This observer must never download or apply serving configuration.
			delay = min(s.syncInterval(), 30*time.Second)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (s *Service) syncPlatformServingOnce(ctx context.Context, routeProbe platformServingRouteProbe, tlsProbe platformTLSProbe) (result error) {
	s.platformConsumerMu.Lock()
	defer s.platformConsumerMu.Unlock()
	observation := servingObservation{StartedAt: time.Now().UTC(), Stage: "selection", Outcome: "ok"}
	defer func() {
		if observation.Cause == "" {
			observation.Request = platformconsumer.RequestFailure(result)
		}
		s.retainServingObservation(observation, result)
	}()
	defer func() {
		if result != nil {
			if ctx.Err() != nil {
				return
			}
			if servingObservationChanged(result) {
				s.mu.Lock()
				s.platformServing.State, s.platformServing.LastError = "awaiting_release", result.Error()
				s.mu.Unlock()
				return
			}
			s.platformServingEvidence = nil
			if ctx.Err() == nil {
				s.mu.Lock()
				s.platformServing.State, s.platformServing.LastError = "failed", result.Error()
				s.mu.Unlock()
			}
		}
	}()
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return err
	}
	bundle, ok := s.Bundle()
	observation.Bundle, observation.Applied = servingIdentityHash(bundle.Version), servingPublication(bundle.TrafficRelease)
	if selection.candidate || selection.reporterInactive || !ok || bundle.TrafficRelease == nil {
		observation.Outcome = "awaiting_release"
		s.mu.Lock()
		s.platformServing = PlatformServingStatus{State: "awaiting_release"}
		s.mu.Unlock()
		return nil
	}
	b := bundle.TrafficRelease
	observation.Stage = "group_binding"
	if err = trafficbinding.ValidateGroup(b, s.Config.EdgeGroupID, true); err != nil {
		return err
	}
	client := platformconsumer.Client{BaseURL: s.Config.APIURL, TokenFile: s.PlatformTokenFile, HTTPClient: s.HTTPClient, AuthorityID: platformcontrol.ConsumerAuthorityID(s.Config.EdgeGroupID)}
	var id platformconsumer.Identity
	var routeCandidate, tlsCandidate edgePlatformCandidate
	var projection model.EdgeRouteIntentSnapshot
	var payload platformTLSCandidatePayload
	if s.hostDiscovery != nil {
		observation.Stage = "host_selection"
		selected := s.probeIdentity()
		receiver := hostenrollment.Receiver{Instance: selected.Instance, Epoch: selected.Epoch, Invocation: selected.Invocation}
		var h platformconsumer.HostObservation
		h, projection, payload, err = client.BeginHostObservation(ctx, s.Config.EdgeID, s.Config.EdgeGroupID, s.Config.EdgeToken, receiver, b)
		if err != nil {
			return err
		}
		observation.Expected = servingPublication(projection.TrafficRelease)
		if h.Binding.ReleaseChannel == model.PlatformArtifactReleaseChannelShadow {
			observation.Stage = "host_shadow"
			if err = s.observeHostShadow(ctx, client, h, selection, projection, payload, tlsProbe); err != nil {
				return err
			}
			observation.Outcome = "awaiting_release"
			return nil
		}
		id = h.Identity
		routeCandidate = edgePlatformCandidate{Artifact: h.Route.Artifact, Assignment: h.Route.Assignment, Release: h.Route.Release, ReleaseSet: &h.Parent, TrafficRelease: b}
		tlsCandidate = edgePlatformCandidate{Artifact: h.TLS.Artifact, Assignment: h.TLS.Assignment, Release: h.TLS.Release}
	} else {
		var a model.PlatformConsumerAssignment
		var artifact model.PlatformArtifact
		var release model.PlatformArtifactRelease
		read := client.NewServingRead(model.PlatformConsumerComponentEdgeWorker, s.Config.EdgeID, platformcontrol.ConfiguredConsumerScope(s.Config.PlatformScopeKey))
		observation.Stage = "route_assignment"
		id, a, artifact, release, err = read.Sync(ctx, model.PlatformArtifactKindEdgeRouteBundle)
		if err != nil {
			return err
		}
		keys := bundleauth.NewKeyring(s.Config.BundleSigningKey, s.Config.BundleSigningKeyID, s.Config.BundleSigningPreviousKey, s.Config.BundleSigningPreviousKeyID, s.Config.BundleRevokedKeyIDs)
		observation.Stage = "release_set"
		parent, err := client.ReleaseSet(ctx, id, a, release)
		if err != nil {
			return err
		}
		observation.Stage = "route_projection"
		projection, err = s.releases.ProjectRelease(parent, artifact, a, release, keys)
		if err != nil {
			return err
		}
		observation.Expected = servingPublication(projection.TrafficRelease)
		observation.Stage = "publication_binding"
		if !reflect.DeepEqual(b, projection.TrafficRelease) {
			// Route synchronization and platform assignment publication are
			// independent loops. The bundle can be replaced after the initial
			// snapshot but before the assignment read completes. Re-read the local
			// applied bundle once before treating that publication race as serving
			// evidence; validatePlatformServingBundle below still rechecks the live
			// Caddy state and durable cache before reporting anything.
			if refreshed, ok := s.Bundle(); ok && reflect.DeepEqual(refreshed.TrafficRelease, projection.TrafficRelease) {
				bundle = refreshed
				b = refreshed.TrafficRelease
				observation.Bundle, observation.Applied = servingIdentityHash(bundle.Version), servingPublication(b)
			} else {
				return fmt.Errorf("%w: bundle_release_set=%s assignment_release_set=%s bundle_route_generation=%s assignment_route_generation=%s bundle_release=%s bundle_channel=%s bundle_fence=%d assignment_release=%s assignment_channel=%s assignment_fence=%d", errServingTrafficReleaseMismatch, b.ReleaseSetID, projection.TrafficRelease.ReleaseSetID, b.RouteArtifactGeneration, projection.TrafficRelease.RouteArtifactGeneration, b.ReleaseID, b.ReleaseChannel, b.FencingToken, projection.TrafficRelease.ReleaseID, projection.TrafficRelease.ReleaseChannel, projection.TrafficRelease.FencingToken)
			}
		}
		observation.Stage = "route_validation"
		if _, err = s.verifyPlatformRouteCandidate(artifact, a, release); err != nil {
			return err
		}
		observation.Stage = "tls_assignment"
		_, ta, tlsArtifact, tr, err := read.Sync(ctx, model.PlatformArtifactKindCaddyRouteConfig)
		if err != nil {
			if errors.Is(err, platformconsumer.ErrNoServingAssignment) {
				// A selected route without its TLS assignment is an incomplete
				// serving release, not a member eligible to resume shadow reporting.
				return errors.New("traffic TLS serving assignment unavailable")
			}
			return err
		}
		observation.Stage = "tls_membership"
		if !routeartifact.ReleaseContainsTLS(parent, tlsArtifact) {
			// Only a fresh assignment read may classify this mismatch as retryable.
			// An unchanged inconsistent parent still fails.
			if err := client.CheckServingAssignment(ctx, id, a); err != nil {
				return err
			}
			return errors.New("TLS serving artifact is not a ReleaseSet member")
		}
		routeCandidate = edgePlatformCandidate{Artifact: artifact, Assignment: a, Release: release, ReleaseSet: &parent, TrafficRelease: b}
		tlsCandidate = edgePlatformCandidate{Artifact: tlsArtifact, Assignment: ta, Release: tr}
		observation.Stage = "tls_validation"
		payload, err = s.verifyPlatformTLSCandidate(tlsCandidate, routeCandidate)
		if err != nil {
			if changed := client.CheckServingAssignments(ctx, id, a, ta); changed != nil {
				return changed
			}
			return err
		}
	}
	a, ta, artifact := routeCandidate.Assignment, tlsCandidate.Assignment, routeCandidate.Artifact
	observation.Stage = "probe_policy"
	policy := payload.Policy.TLSReadiness
	if policy == nil || platformconfig.ValidateReadinessProbePolicy(policy) != nil {
		return errors.New("serving verification requires signed probe policy")
	}
	// Only verified immutable inputs authorize facts. Runtime failures below
	// revoke positive convergence promptly, without changing the executor or LKG.
	defer func() {
		if result == nil {
			return
		}
		observation.Cause = servingErrorClass(result)
		observation.Request = platformconsumer.RequestFailure(result)
		if ctx.Err() != nil || servingObservationChanged(result) {
			return
		}
		if current, exists := s.Bundle(); exists && current.Version != bundle.Version {
			result = errServingBundleChanged
			return
		}
		if reportErr := s.reportPlatformServingFailure(ctx, client, id, bundle, selection, []model.PlatformConsumerAssignment{a, ta}, &observation.Negative); reportErr != nil {
			result = errors.Join(result, reportErr)
		}
	}()
	observation.Stage = "serving_projection"
	verifiedProjection, err := preparePlatformServingProjection(projection, s.Config.EdgeGroupID)
	if err != nil {
		return err
	}
	observation.Stage = "executor_validation"
	if err = s.validatePlatformServingBundle(bundle, verifiedProjection); err != nil {
		return err
	}
	verifiedAt := time.Now().UTC()
	var probes []routeprobe.Proof
	var tlsEvidence *platformTLSReadinessReceipt
	previousEvidence := s.platformServingEvidence // guarded by platformConsumerMu
	reuse := previousEvidence != nil && previousEvidence.BundleVersion == bundle.Version && reflect.DeepEqual(previousEvidence.RouteAssignment, a) && reflect.DeepEqual(previousEvidence.TLSAssignment, ta) && !previousEvidence.VerifiedAt.After(verifiedAt) && verifiedAt.Sub(previousEvidence.VerifiedAt) < time.Duration(policy.ProbeIntervalSeconds)*time.Second
	if reuse {
		summary := summarizePlatformTLSReadiness(previousEvidence.TLSReadiness, bundle.Version, verifiedAt)
		reuse = summary != nil && summary.Probes > 0 && summary.Probes == summary.ReadyProbes && len(previousEvidence.Probes) > 0
		for _, proof := range previousEvidence.Probes {
			reuse = reuse && proof.ValidUntil.After(verifiedAt)
		}
	}
	if reuse {
		probes, tlsEvidence, verifiedAt = previousEvidence.Probes, previousEvidence.TLSReadiness, previousEvidence.VerifiedAt
		observation.Reused = true
		observation.Routes.Total = len(probes)
	} else {
		observation.Stage = "route_probes"
		probes, err = s.observePlatformServingRoutesObserved(ctx, bundle, policy, routeProbe, &observation.Routes)
		if err != nil {
			return err
		}
		observation.Stage = "tls_probes"
		tlsEvidence, err = s.observePlatformTLSReadiness(ctx, tlsCandidate, artifact, &verifiedProjection, payload, tlsProbe)
		if err != nil {
			return err
		}
	}
	observation.Stage = "tls_readiness"
	readinessAt := time.Now().UTC()
	readiness := summarizePlatformTLSReadiness(tlsEvidence, bundle.Version, readinessAt)
	observation.TLS = servingTLSObservation(tlsEvidence, bundle.Version, readinessAt)
	if readiness == nil || readiness.Probes == 0 || readiness.ReadyProbes != readiness.Probes {
		return errors.New("traffic TLS readiness is incomplete")
	}
	observation.Stage = "serving_assignments_recheck"
	if err = client.CheckServingAssignments(ctx, id, a, ta); err != nil {
		return err
	}
	observation.Stage = "activation_recheck"
	currentSelection, err := s.selectRouteBundleSource()
	if err != nil || currentSelection != selection {
		return errors.New("traffic serving activation changed")
	}
	observation.Stage = "executor_recheck"
	if err = s.validatePlatformServingBundle(bundle, verifiedProjection); err != nil {
		return err
	}
	observation.Stage = "receipt_persistence"
	path := s.Config.CachePath + ".platform-serving.json"
	if strings.TrimSpace(s.Config.CachePath) == "" {
		return errors.New("traffic serving receipt path unavailable")
	}
	sequence, err := s.nextPlatformServingSequence()
	if err != nil {
		return err
	}
	tlsCandidate.TLSReadiness = tlsEvidence
	receipt := platformServingReceipt{Schema: "fugue.edge.traffic-serving/v1", Route: routeCandidate, TLS: tlsCandidate, BundleVersion: bundle.Version, Probes: probes, Sequence: sequence, VerifiedAt: verifiedAt}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if err = lkgcache.AtomicWriteFile(path, raw, 0600); err != nil {
		return err
	}
	for _, assigned := range []model.PlatformConsumerAssignment{a, ta} {
		observation.Stage = "report_activation_recheck"
		currentSelection, err := s.selectRouteBundleSource()
		if err != nil || currentSelection != selection {
			return errors.New("traffic serving activation changed before report")
		}
		observation.Stage = "report_executor_recheck"
		if err = s.validatePlatformServingBundle(bundle, verifiedProjection); err != nil {
			return err
		}
		observation.Stage = "report_assignment_recheck"
		if err = client.CheckServingAssignment(ctx, id, assigned); err != nil {
			return err
		}
		observation.Stage = "report_evidence_freshness"
		for _, proof := range probes {
			if !proof.ValidUntil.After(time.Now().UTC()) {
				return errors.New("traffic route evidence expired before report")
			}
		}
		fresh := summarizePlatformTLSReadiness(tlsEvidence, bundle.Version, time.Now().UTC())
		if fresh == nil || fresh.ReadyProbes != fresh.Probes {
			return errors.New("traffic TLS evidence expired before report")
		}
		observation.Stage = "positive_route_report"
		if assigned.ArtifactKind == model.PlatformArtifactKindCaddyRouteConfig {
			observation.Stage = "positive_tls_report"
		}
		if err = s.reportPlatformServingFact(ctx, client, id, assigned, receipt.Sequence, true); err != nil {
			return err
		}
	}
	s.platformServingEvidence = &platformServingEvidence{RouteAssignment: a, TLSAssignment: ta, TLSReadiness: tlsEvidence, BundleVersion: bundle.Version, Probes: probes, VerifiedAt: verifiedAt}
	s.mu.Lock()
	s.platformServing = PlatformServingStatus{State: "serving_verified", TrafficRelease: trafficbinding.Clone(b), BundleVersion: bundle.Version, RouteProbes: len(probes), TLSProbes: readiness.Probes, VerifiedAt: receipt.VerifiedAt, ReportedAt: time.Now().UTC()}
	s.mu.Unlock()
	observation.Stage = "complete"
	return nil
}

// Success and failure facts share a cursor, independent of the positive receipt.
// The previous receipt supplies the migration floor but is never overwritten by
// a failure. The caller holds platformConsumerMu through persistence/reporting.
func (s *Service) nextPlatformServingSequence() (int64, error) {
	if strings.TrimSpace(s.Config.CachePath) == "" {
		return 0, errors.New("traffic serving cursor path unavailable")
	}
	var previous platformServingReceipt
	if raw, err := platformconsumer.ReadFile(s.Config.CachePath+".platform-serving.json", 16<<20); err == nil {
		if json.Unmarshal(raw, &previous) != nil || previous.Sequence <= 0 {
			return 0, errors.New("traffic serving receipt cursor corrupt")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	return advanceObserverSequence(s.Config.CachePath+".platform-serving-cursor.json", previous.Sequence)
}

func advanceObserverSequence(path string, floor int64) (int64, error) {
	var persisted int64
	if raw, err := platformconsumer.ReadFile(path, 1024); err == nil {
		if json.Unmarshal(raw, &persisted) != nil || persisted <= 0 {
			return 0, errors.New("traffic serving cursor corrupt")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	last := max(floor, persisted)
	if last == math.MaxInt64 {
		return 0, errors.New("traffic serving cursor exhausted")
	}
	sequence := max(last+1, time.Now().UnixNano())
	raw, _ := json.Marshal(sequence)
	if err := lkgcache.AtomicWriteFile(path, raw, 0600); err != nil {
		return 0, err
	}
	return sequence, nil
}

func (s *Service) reportPlatformServingFailure(ctx context.Context, client platformconsumer.Client, id platformconsumer.Identity, bundle model.EdgeRouteBundle, selection routeSourceSelection, assignments []model.PlatformConsumerAssignment, observation *servingNegativeObservation) (result error) {
	defer func() {
		observation.Error = servingErrorClass(result)
		observation.Request = platformconsumer.RequestFailure(result)
	}()
	observation.Stage = "activation"
	current := func() error {
		selected, err := s.selectRouteBundleSource()
		actual, ok := s.Bundle()
		if err != nil || selected != selection || selected.candidate || selected.reporterInactive || !ok || actual.Version != bundle.Version || !reflect.DeepEqual(actual.TrafficRelease, bundle.TrafficRelease) {
			return errors.New("traffic failure observation activation or bundle changed")
		}
		return nil
	}
	if err := current(); err != nil {
		return err
	}
	for _, a := range assignments {
		observation.Stage = "assignment"
		if err := client.CheckServingAssignment(ctx, id, a); err != nil {
			return err
		}
	}
	observation.Stage = "cursor"
	sequence, err := s.nextPlatformServingSequence()
	if err != nil {
		return err
	}
	var reports error
	observation.Sequence = sequence
	for _, a := range assignments {
		observation.Stage = "report_activation"
		if err := current(); err != nil {
			return errors.Join(reports, err)
		}
		observation.Stage = "report_assignment"
		if err := client.CheckServingAssignment(ctx, id, a); err != nil {
			return errors.Join(reports, err)
		}
		observation.Stage = "report"
		observation.Attempted++
		err := s.reportPlatformServingFact(ctx, client, id, a, sequence, false)
		if err == nil {
			observation.Accepted++
		}
		reports = errors.Join(reports, err)
	}
	if reports == nil {
		observation.Stage = "complete"
		s.mu.Lock()
		s.platformServing.ReportedAt = time.Now().UTC()
		s.mu.Unlock()
	}
	return reports
}

func (s *Service) reportPlatformServingFact(ctx context.Context, client platformconsumer.Client, id platformconsumer.Identity, assigned model.PlatformConsumerAssignment, sequence int64, positive bool) error {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: id.BoundConsumerID(), Component: id.Component, NodeID: id.NodeID, ArtifactKind: assigned.ArtifactKind, ScopeKey: assigned.ScopeKey, ReleaseSetID: assigned.ReleaseSetID, ExpectedConsumerSetID: assigned.ExpectedConsumerSetID, FencingToken: assigned.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", CompatibilityCapabilities: append(edgeReaderCapabilities(assigned.ArtifactKind), "caddy_apply_probe"), Sequence: sequence, IssuedAt: time.Now().UTC(), Nonce: hex.EncodeToString(nonce), GenerationSequence: assigned.GenerationSequence, DesiredGeneration: assigned.ExpectedGeneration, ApplyStatus: "failed", ProbeStatus: "failed", LastError: "traffic serving apply, cache or readiness verification failed"}
	if positive {
		if s.Config.HostedExecutorAdmission && assigned.ReleaseChannel == "full" && assigned.ScopeKey == "global" && s.Config.CachePath != "" && s.Config.CaddyEnabled && s.PlatformTokenFile != "" {
			h.CompatibilityCapabilities = append(h.CompatibilityCapabilities, routeartifact.HostedPacketKind)
		}
		// The caller has verified this exact signed member, the applied group
		// projection, its durable cache and fresh route/TLS probes. Status LKG
		// is the enclosing group bundle's identity, not this member's generation.
		h.ActualGeneration, h.LKGGeneration = assigned.ExpectedGeneration, assigned.ExpectedGeneration
		h.ApplyStatus, h.ProbeStatus, h.LastError = "applied", "passed", ""
	}
	var err error
	h.EvidenceHash, err = platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
	if err != nil {
		return err
	}
	var accepted model.PlatformConsumerHeartbeatResponse
	if err = client.PostJSON(ctx, "/v1/platform-state/consumers/trusted-heartbeat", id.Token, h, &accepted); err != nil {
		return err
	}
	if !accepted.Consumer.IdentityVerified || accepted.Consumer.ConsumerID != h.ConsumerID || accepted.Consumer.Sequence != h.Sequence || accepted.Consumer.EvidenceHash != h.EvidenceHash || accepted.Consumer.ExpectedConsumerSetID != h.ExpectedConsumerSetID {
		return errors.New("traffic serving receipt acknowledgement mismatch")
	}
	return nil
}

// Reuse only expectations derived from the verified immutable projection during
// one observation. Live bundle, route index and durable cache checks still run
// before each report; no runtime fact is cached across those checks or cycles.
type platformServingProjection struct {
	bundle  model.EdgeRouteBundle
	digests map[string]string
}

func preparePlatformServingProjection(projection model.EdgeRouteIntentSnapshot, group string) (platformServingProjection, error) {
	want, err := routeartifact.MaterializeSnapshotForGroup(projection, group)
	if err != nil {
		return platformServingProjection{}, err
	}
	digests := make(map[string]string, len(want.Routes))
	for _, r := range want.Routes {
		d, err := routeproof.Digest(r)
		if err != nil {
			return platformServingProjection{}, err
		}
		digests[r.Hostname+"\x00"+model.NormalizeAppRoutePathPrefix(r.PathPrefix)] = d
	}
	return platformServingProjection{bundle: want, digests: digests}, nil
}

func (s *Service) validatePlatformServingBundle(expected model.EdgeRouteBundle, projection platformServingProjection) error {
	bundle, ok := s.Bundle()
	// A renewed bundle makes this observation obsolete even when the traffic
	// release is unchanged. Reread and reprobe it; never report the old snapshot
	// as negative evidence against the new executor state.
	if ok && bundle.Version != expected.Version {
		return errServingBundleChanged
	}
	status := s.Status()
	index := s.currentRouteIndex()
	if index != nil && len(index.hosted) != 0 {
		return errServingHasScopedHosts
	}
	if !ok || !status.Healthy || status.StaleCache || status.MaxStaleExceeded || !bundle.ValidUntil.After(time.Now()) || !s.appliedListener(status, bundle.Version) || index == nil || index.publication.Candidate || index.bundleVersion != bundle.Version || !reflect.DeepEqual(bundle.TrafficRelease, projection.bundle.TrafficRelease) {
		return errServingExecutor
	}
	want := projection.bundle
	if len(want.Routes) != len(bundle.Routes) || !reflect.DeepEqual(want.CachePolicies, bundle.CachePolicies) || !reflect.DeepEqual(want.TLSAllowlist, bundle.TLSAllowlist) {
		return errors.New("traffic serving projection differs")
	}
	digests := maps.Clone(projection.digests)
	for _, r := range bundle.Routes {
		key := r.Hostname + "\x00" + model.NormalizeAppRoutePathPrefix(r.PathPrefix)
		d, e := routeproof.Digest(r)
		if e != nil || digests[key] != d {
			return errors.New("traffic serving route differs")
		}
		if model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy) {
			if err := probePlatformCandidateRoute(r, index, bundle.Version, d); err != nil {
				return err
			}
		}
		delete(digests, key)
	}
	if len(digests) != 0 {
		return errors.New("traffic serving route missing")
	}
	raw, err := platformconsumer.ReadFile(s.Config.CachePath, 16<<20)
	if err != nil {
		return errors.New("traffic serving cache unavailable")
	}
	// Compare the current signed bundle directly with its JSON on disk.
	// Decode the full tree only for caches written by older, indented writers.
	var cached struct {
		Version   int             `json:"version"`
		Candidate bool            `json:"candidate"`
		Bundle    json.RawMessage `json:"bundle"`
	}
	if json.Unmarshal(raw, &cached) != nil || cached.Version != cacheFileVersion || cached.Candidate {
		return errors.New("traffic serving cache differs")
	}
	canonical, err := json.Marshal(bundle)
	if err != nil {
		return err
	}
	if !bytes.Equal(cached.Bundle, canonical) {
		var prior model.EdgeRouteBundle
		if json.Unmarshal(cached.Bundle, &prior) != nil {
			return errors.New("traffic serving cache invalid")
		}
		normalized, err := json.Marshal(prior)
		if err != nil || !bytes.Equal(normalized, canonical) {
			return errors.New("traffic serving cache content differs")
		}
	}
	return nil
}

type platformServingRouteProbe func(context.Context, model.EdgeRouteBinding, time.Duration) (routeprobe.Proof, error)

func (s *Service) observePlatformServingRoutes(ctx context.Context, bundle model.EdgeRouteBundle, policy *platformconfig.ReadinessProbePolicy, probe platformServingRouteProbe) ([]routeprobe.Proof, error) {
	return s.observePlatformServingRoutesObserved(ctx, bundle, policy, probe, nil)
}

func (s *Service) observePlatformServingRoutesObserved(ctx context.Context, bundle model.EdgeRouteBundle, policy *platformconfig.ReadinessProbePolicy, probe platformServingRouteProbe, observation *servingProbeObservation) ([]routeprobe.Proof, error) {
	if policy == nil || platformconfig.ValidateReadinessProbePolicy(policy) != nil || len(bundle.Routes) > policy.MaxProbes {
		return nil, errors.New("traffic route probes exceed signed bounds")
	}
	// A single observation has one target, trust root, publication and
	// freshness interval. Do not share nonce evidence between observations.
	type question struct{ host, path, state, digest string }
	type task struct {
		route    model.EdgeRouteBinding
		question question
	}
	tasks := make([]task, 0, len(bundle.Routes))
	seen := make(map[question]bool, len(bundle.Routes))
	for i := range bundle.Routes {
		r := &bundle.Routes[i]
		if !model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy) {
			continue
		}
		digest, err := routeproof.Digest(*r)
		if err != nil {
			return nil, err
		}
		q := question{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix), s.platformServingRouteProofState(*r), digest}
		if !seen[q] {
			seen[q] = true
			tasks = append(tasks, task{*r, q})
		}
	}
	if len(tasks) == 0 {
		return nil, errors.New("traffic route probes empty")
	}
	proofs := make([]routeprobe.Proof, len(tasks))
	errs := make([]error, len(tasks))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for n := 0; n < min(policy.MaxConcurrency, len(tasks)); n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				p, e := probe(ctx, tasks[i].route, time.Duration(policy.ProbeTimeoutSeconds)*time.Second)
				now := time.Now().UTC()
				q := tasks[i].question
				if e == nil && (p.Digest != q.digest || p.Version != bundle.Version || p.EdgeID != s.Config.EdgeID || p.GroupID != s.Config.EdgeGroupID || p.State != q.state || p.CheckedAt.IsZero() || p.CheckedAt.After(now) || !p.ValidUntil.After(now)) {
					e = errors.New("traffic route proof mismatch")
				}
				if e == nil {
					until := p.CheckedAt.Add(time.Duration(policy.FactFreshnessSeconds) * time.Second)
					if until.Before(p.ValidUntil) {
						p.ValidUntil = until
					}
					proofs[i] = p
				}
				errs[i] = e
			}
		}()
	}
	for i := range tasks {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if observation != nil {
		observation.Total = len(tasks)
		for i, err := range errs {
			if err != nil {
				q := tasks[i].question
				observation.failure(q.host+"\x00"+q.path, servingErrorClass(err))
			}
		}
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return proofs, ctx.Err()
}

func (s *Service) platformServingRouteProofState(route model.EdgeRouteBinding) string {
	if s.routeExcluded(route) {
		return routeproof.StateExcluded
	}
	if route.Status != model.EdgeRouteStatusActive {
		return route.Status
	}
	return ""
}

func (s *Service) probePlatformServingRoute(ctx context.Context, route model.EdgeRouteBinding, timeout time.Duration) (routeprobe.Proof, error) {
	return s.probePlatformServingRouteWithRoots(ctx, route, timeout, nil)
}

func (s *Service) probePlatformServingRouteWithRoots(ctx context.Context, route model.EdgeRouteBinding, timeout time.Duration, roots *x509.CertPool) (routeprobe.Proof, error) {
	return s.probeLocalRouteWithRoots(ctx, route, timeout, roots, "", nil)
}

func (s *Service) probeLocalRouteWithRoots(ctx context.Context, route model.EdgeRouteBinding, timeout time.Duration, roots *x509.CertPool, decision string, sample *routeartifact.HostedSample) (routeprobe.Proof, error) {
	address, err := s.servingTLSAddress()
	if err != nil {
		return routeprobe.Proof{}, err
	}
	nonce := make([]byte, 16)
	if _, err = rand.Read(nonce); err != nil {
		return routeprobe.Proof{}, err
	}
	token := hex.EncodeToString(nonce)
	transport := &http.Transport{Proxy: nil, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: route.Hostname, RootCAs: roots}, MaxResponseHeaderBytes: 16 << 10, DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		if s.Config.CaddyProxyProtocolEnabled {
			_ = conn.SetWriteDeadline(time.Now().Add(timeout))
			if _, err = io.WriteString(conn, proxyproto.HeaderV1(conn.LocalAddr(), conn.RemoteAddr())); err != nil {
				conn.Close()
				return nil, err
			}
			_ = conn.SetWriteDeadline(time.Time{})
		}
		return conn, nil
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	u := url.URL{Scheme: "https", Host: route.Hostname, Path: model.NormalizeAppRoutePathPrefix(route.PathPrefix)}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.String(), nil)
	if err != nil {
		return routeprobe.Proof{}, err
	}
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, token)
	if decision != "" {
		req.Header.Set(routeproof.HostedDecisionHeader, decision)
	}
	if state := s.platformServingRouteProofState(route); state != "" {
		req.Header.Set(routeproof.StateHeader, state)
	}
	response, err := client.Do(req)
	if err != nil {
		return routeprobe.Proof{}, errors.New("traffic local HTTPS route probe failed")
	}
	defer response.Body.Close()
	now := time.Now().UTC()
	var proof routeprobe.Proof
	if decision == "" {
		proof, err = routeprobe.ParseResponse(response, token, now)
	} else {
		proof, err = routeprobe.ParseHostedResponse(response, token, decision, now)
	}
	if err != nil {
		return proof, err
	}
	if s.hostDiscovery != nil && response.Header.Get(listenerHeader) != s.probeIdentity().listener(token) {
		return routeprobe.Proof{}, errors.New("host listener identity changed")
	}
	if response.TLS == nil || len(response.TLS.VerifiedChains) == 0 {
		return routeprobe.Proof{}, errors.New("traffic route certificate not verified")
	}
	for _, cert := range response.TLS.VerifiedChains[0] {
		if cert.NotAfter.Before(proof.ValidUntil) {
			proof.ValidUntil = cert.NotAfter
		}
	}
	proof.CheckedAt = now
	if sample != nil {
		sample.Nonce = token
		sample.ObservedAt = now
		sample.ValidUntil = proof.ValidUntil
		sample.RouteDigest = proof.Digest
		sample.State = proof.State
		sample.EdgeID = proof.EdgeID
		sample.GroupID = proof.GroupID
		if sample.Transport == "tls" {
			chain := response.TLS.VerifiedChains[0]
			sum := sha256.Sum256(chain[0].Raw)
			sample.CertificateDigest = "sha256:" + hex.EncodeToString(sum[:])
			sample.CertificateNotBefore = chain[0].NotBefore.UTC()
			sample.ChainValidUntil = chain[0].NotAfter.UTC()
			for _, cert := range chain {
				if cert.NotAfter.Before(sample.ChainValidUntil) {
					sample.ChainValidUntil = cert.NotAfter.UTC()
				}
			}
		}
	}
	return proof, nil
}

// The serving group can predate this physical receiver. Validate both
// candidate members locally before reporting either capability. No applied
// routes, serving evidence, TLS readiness or serving cursor is written.
func (s *Service) observeHostShadow(ctx context.Context, client platformconsumer.Client, h platformconsumer.HostObservation, selection routeSourceSelection, projection model.EdgeRouteIntentSnapshot, payload platformTLSCandidatePayload, probe platformTLSProbe) error {
	if s.Config.CachePath == "" || payload.Policy.TLSReadiness == nil {
		return errors.New("host shadow requires cache and probe policy")
	}
	index, err := validatePlatformCandidateIndex(h.Route.Artifact, s.Config.EdgeGroupID, projection)
	if err != nil {
		return err
	}
	tls := edgePlatformCandidate{Artifact: h.TLS.Artifact, Assignment: h.TLS.Assignment, Release: h.TLS.Release}
	readiness, err := s.observePlatformTLSReadiness(ctx, tls, h.Route.Artifact, nil, payload, probe)
	if err != nil {
		return err
	}
	// As with the cluster shadow, a not-yet-installed certificate cannot
	// supply positive serving evidence. Installed scope is tested separately
	// against the exact gray/full bundle after application.
	if readiness == nil || s.appliedHostIndex(readiness.BundleVersion) == nil {
		return errServingBundleChanged
	}
	seq, err := advanceObserverSequence(s.Config.CachePath+".host-shadow-cursor.json", 0)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	route := edgePlatformCandidate{Assignment: h.Route.Assignment, Sequence: seq, VerifiedAt: now}
	tls.Sequence, tls.VerifiedAt = seq, now
	if err = s.reportShadow(ctx, client, h.Identity, selection, route); err != nil {
		return err
	}
	if err = s.reportShadow(ctx, client, h.Identity, selection, tls); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.platformCandidate = PlatformCandidateStatus{TrafficRelease: h.Binding, State: "shadow_verified", ArtifactID: h.Route.Artifact.ID, Digest: h.Route.Artifact.ContentHash, ReleaseSetID: h.Parent.ID, RouteCount: len(projection.Routes), RouteIndexDigest: index, Sequence: seq, VerifiedAt: now, ReportedAt: time.Now().UTC()}
	s.platformTLSCandidate = PlatformTLSCandidateStatus{State: "shadow_verified", ArtifactID: h.TLS.Artifact.ID, Digest: h.TLS.Artifact.ContentHash, ReleaseSetID: h.Parent.ID, RouteArtifactID: h.Route.Artifact.ID, RouteDigest: h.Route.Artifact.ContentHash, CertificateCount: len(payload.Certificates), AllowlistCount: len(payload.TLSAllowlist), Sequence: seq, VerifiedAt: now, ReportedAt: time.Now().UTC()}
	s.platformServing = PlatformServingStatus{State: "awaiting_release"}
	return nil
}
