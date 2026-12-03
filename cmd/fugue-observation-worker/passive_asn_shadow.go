package main

import (
	"context"
	"io"
	"net/http"
	"net/netip"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/evidence"
)

type passiveShadowStore interface {
	ReadPassiveASNComparisonInputs(context.Context, time.Time) (observationstorage.PassiveASNInputs, evidence.ClosedWindows, bool, error)
	ReadPassiveASNDNSCandidates(context.Context, string) ([]evidence.DNSCandidate, error)
}

type passiveShadowBackends interface {
	ReadFront(context.Context, model.EdgeNode) (backendreader.FrontResult, error)
	ReadDNS(context.Context, string, []evidence.DNSCandidate, time.Time) (backendproof.DNSObservation, error)
}

type passiveShadowResult struct {
	status                                 string
	classification                         string
	frontExpected, frontReady              int
	dnsExpected, dnsReady, dnsWire, dnsASN int
	completedAt                            int64
	referenceAt                            int64
	credentialCheckedAt                    int64
	credentialUsable                       bool
	needsRIS                               bool
}

// The shadow does not receive a checkpoint writer, scheduler lock, API
// credential or source mutation interface. Metrics contain no target IDs.
type passiveASNShadow struct {
	store            passiveShadowStore
	connect          func() passiveShadowBackends
	credentialUsable func() bool
	enrollmentOnly   bool
	latest           atomic.Pointer[passiveShadowResult]
	ris              atomic.Pointer[passiveasn.Index]
}

func newPassiveASNShadow(store passiveShadowStore, namespace, directory, trust string, enrollmentOnly bool) *passiveASNShadow {
	var client *observationdiagnostics.Client
	var backends *backendreader.Reader
	validPaths := filepath.IsAbs(directory) && filepath.Clean(directory) == directory && directory != string(filepath.Separator) &&
		filepath.IsAbs(trust) && filepath.Clean(trust) == trust && trust != string(filepath.Separator)
	return &passiveASNShadow{store: store, enrollmentOnly: enrollmentOnly, credentialUsable: func() bool {
		if !validPaths {
			return false
		}
		_, err := observationdiagnostics.NewClientWithTrust(directory, trust)
		return err == nil
	}, connect: func() passiveShadowBackends {
		if !validPaths {
			return nil
		}
		if client == nil {
			current, err := observationdiagnostics.NewClientWithTrust(directory, trust)
			if err != nil {
				return nil
			}
			reader, err := backendreader.OpenInCluster(namespace, current)
			if err != nil {
				return nil
			}
			client, backends = current, reader
		}
		if client.Ready() != nil {
			return nil
		}
		return backends
	}}
}

func (s *passiveASNShadow) run(ctx context.Context) {
	ticks := time.NewTicker(30 * time.Second)
	defer ticks.Stop()
	refresh := make(chan struct{}, 1)
	if !s.enrollmentOnly {
		go s.refreshRIS(ctx, refresh)
	}
	for ctx.Err() == nil {
		pass, cancel := context.WithTimeout(ctx, 24*time.Second)
		now := time.Now().UTC()
		result := s.collectWithCredentialStatus(pass, now)
		cancel()
		if result.needsRIS {
			select {
			case refresh <- struct{}{}:
			default:
			}
		}
		if ctx.Err() == nil {
			if previous := s.latest.Load(); previous != nil {
				result.completedAt = previous.completedAt
			}
			if result.status == "complete" {
				result.completedAt = time.Now().Unix()
			}
			s.latest.Store(&result)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
		}
	}
}

// Observe local enrollment independently of database grants and backend
// reachability. This supplies no identity, key material or serving authority.
func (s *passiveASNShadow) collectWithCredentialStatus(ctx context.Context, now time.Time) passiveShadowResult {
	checked := s.credentialUsable != nil
	usable := checked && s.credentialUsable()
	result := passiveShadowResult{status: "enrollment_only"}
	if !s.enrollmentOnly {
		result = s.collect(ctx, now)
	}
	if checked {
		result.credentialCheckedAt, result.credentialUsable = now.Unix(), usable
	}
	return result
}

// RIS uses only public bulk downloads. No observed prefix or workload
// identity is sent to RIPE. At most one bounded refresh runs per worker.
func (s *passiveASNShadow) refreshRIS(ctx context.Context, requests <-chan struct{}) {
	var lastAttempt time.Time
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-requests:
		}
		now := time.Now().UTC()
		if now.Sub(lastAttempt) < 15*time.Minute {
			continue
		}
		lastAttempt = now
		fetch, cancel := context.WithTimeout(ctx, 75*time.Second)
		index, err := passiveasn.FetchRIS(fetch, now)
		cancel()
		if err == nil && ctx.Err() == nil {
			if previous := s.ris.Load(); previous == nil || !index.SourceAt.Before(previous.SourceAt) {
				s.ris.Store(index)
			}
		}
	}
}

func (s *passiveASNShadow) collect(ctx context.Context, now time.Time) passiveShadowResult {
	inputs, windows, ready, err := s.store.ReadPassiveASNComparisonInputs(ctx, now)
	if err != nil {
		return passiveShadowResult{status: "input_unavailable"}
	}
	if inputs.Owner != observationstorage.PassiveASNAPIWriter {
		return passiveShadowResult{status: "writer_not_api"}
	}
	if !ready {
		return passiveShadowResult{status: "input_stale"}
	}
	result := passiveShadowResult{status: "empty", classification: "reference_unavailable", dnsExpected: len(inputs.Mappings)}
	observedAt := now
	if inputs.Witness != nil {
		observedAt = inputs.Witness.ObservedAt
		result.referenceAt = observedAt.Unix()
		result.classification = "front_unavailable"
	}
	var fronts []model.EdgeNode
	for _, projected := range inputs.Nodes {
		if node := projected.ObservationNode(); evidence.EligibleFront(node, observedAt) {
			fronts = append(fronts, node)
		}
	}
	result.frontExpected = len(fronts)
	if result.frontExpected == 0 && result.dnsExpected == 0 {
		return result
	}
	backend := s.connect()
	if backend == nil {
		result.status = "transport_unavailable"
		return result
	}
	var frontReady, dnsReady, dnsWire, dnsASN atomic.Int32
	var wg sync.WaitGroup
	budget := make(chan struct{}, 4)
	submit := func(work func()) {
		wg.Go(func() {
			select {
			case <-ctx.Done():
				return
			case budget <- struct{}{}:
			}
			defer func() { <-budget }()
			if ctx.Err() == nil {
				work()
			}
		})
	}
	frontIdentities := make([]edgequality.PassiveFrontIdentity, len(fronts))
	for i, node := range fronts {
		submit(func() {
			read, err := backend.ReadFront(ctx, node)
			if err == nil && read.Status == "ready" {
				frontIdentities[i] = read.Identity
				frontReady.Add(1)
			}
		})
	}
	for _, mapping := range inputs.Mappings {
		submit(func() {
			candidates, err := s.store.ReadPassiveASNDNSCandidates(ctx, mapping.NodeID)
			if err != nil || len(candidates) == 0 {
				return
			}
			proof, err := backend.ReadDNS(ctx, mapping.NodeID, candidates, now)
			if err == nil {
				dnsReady.Add(1)
				if proof.Proof.WireVerified {
					dnsWire.Add(1)
				}
				if proof.Proof.Verified {
					dnsASN.Add(1)
				}
			}
		})
	}
	wg.Wait()
	result.frontReady, result.dnsReady, result.dnsWire, result.dnsASN = int(frontReady.Load()), int(dnsReady.Load()), int(dnsWire.Load()), int(dnsASN.Load())
	result.status = "incomplete"
	if ctx.Err() == nil && result.frontReady == result.frontExpected && result.dnsReady == result.dnsExpected {
		result.status = "complete"
	}
	if ctx.Err() == nil && inputs.Witness != nil && result.frontExpected != 0 && result.frontReady == result.frontExpected {
		identities := make(map[string]edgequality.PassiveEdgeIdentity, len(fronts))
		for i, node := range fronts {
			identities[node.ID] = edgequality.PassiveEdgeIdentity{GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4,
				IPv6: node.PublicIPv6, Bundle: node.RouteBundleVersion, Front: &frontIdentities[i]}
		}
		result.classification, result.needsRIS = comparePassiveASN(inputs, windows, identities, s.ris.Load())
	}
	return result
}

func comparePassiveASN(inputs observationstorage.PassiveASNInputs, windows evidence.ClosedWindows, identities map[string]edgequality.PassiveEdgeIdentity, ris *passiveasn.Index) (status string, refreshRIS bool) {
	want := inputs.Witness
	var lookup func(netip.Prefix) uint32
	var sourceAt time.Time
	var digest string
	if ris != nil {
		lookup, sourceAt, digest = ris.Lookup, ris.SourceAt, ris.Digest
	}
	attribution, err := evidence.SelectAttribution(inputs.Mappings, want.ObservedAt, lookup, sourceAt)
	if err != nil {
		return "mapping_unavailable", false
	}
	if attribution.Mapping != want.Mapping || want.Mapping == evidence.RISMapping && digest != want.RISDigest {
		return "mapping_unaligned", want.Mapping == evidence.RISMapping
	}
	if attribution.PolicyDigest != want.Policy {
		return "mapping_unaligned", false
	}
	got := evidence.ClassifyClosedWindows(windows, identities, attribution, digest, want.ObservedAt).Witness
	if got == nil {
		return "input_unavailable", false
	}
	if got.Input != want.Input {
		return "input_unaligned", false
	}
	if got.Output != want.Output || got.Meaningful != want.Meaningful {
		return "decision_mismatch", false
	}
	if !got.Meaningful {
		return "matched_without_comparison", false
	}
	return "matched", false
}

func (s *passiveASNShadow) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	writePassiveShadowMetrics(w, s.latest.Load())
}

func writePassiveShadowMetrics(w io.Writer, result *passiveShadowResult) {
	if result == nil {
		result = &passiveShadowResult{status: "pending"}
	}
	const statusName = "fugue_passive_asn_shadow_status"
	observability.WriteGaugeMetric(w, statusName, "Result of the last read-only Passive ASN pass.", map[string]string{"status": result.status}, 1)
	observability.WriteGaugeMetric(w, "fugue_passive_asn_shadow_last_complete_timestamp_seconds", "Timestamp of the last complete read-only pass.", nil, float64(result.completedAt))
	classification := result.classification
	if classification == "" {
		classification = "not_compared"
	}
	observability.WriteGaugeMetric(w, "fugue_passive_asn_shadow_classification", "Comparison with the incumbent API's committed closed-window classification.", map[string]string{"status": classification}, 1)
	observability.WriteGaugeMetric(w, "fugue_passive_asn_shadow_reference_timestamp_seconds", "Timestamp of the incumbent observation used for the last shadow attempt.", nil, float64(result.referenceAt))
	var credentialUsable float64
	if result.credentialUsable {
		credentialUsable = 1
	}
	observability.WriteGaugeMetric(w, "fugue_passive_asn_shadow_credential_usable", "A trust-verified local client credential was available at the last check.", nil, credentialUsable)
	observability.WriteGaugeMetric(w, "fugue_passive_asn_shadow_credential_checked_timestamp_seconds", "Timestamp of the last local credential check.", nil, float64(result.credentialCheckedAt))
	const backends = "fugue_passive_asn_shadow_backends"
	observability.WriteMetricHeader(w, backends, "Target counts for the last read-only Passive ASN pass.", "gauge")
	for _, x := range []struct {
		role, state string
		count       int
	}{
		{"front", "expected", result.frontExpected}, {"front", "read", result.frontReady},
		{"dns", "expected", result.dnsExpected}, {"dns", "read", result.dnsReady},
		{"dns", "wire_verified", result.dnsWire}, {"dns", "asn_verified", result.dnsASN},
	} {
		observability.WriteMetricSample(w, backends, map[string]string{"role": x.role, "state": x.state}, float64(x.count))
	}
}
