package main

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/evidence"
)

type passiveShadowStore interface {
	ReadPassiveASNInputs(context.Context) (observationstorage.PassiveASNInputs, bool, error)
	ReadPassiveASNDNSCandidates(context.Context, string) ([]evidence.DNSCandidate, error)
}

type passiveShadowBackends interface {
	ReadFront(context.Context, model.EdgeNode) (backendreader.FrontResult, error)
	ReadDNS(context.Context, string, []evidence.DNSCandidate, time.Time) (backendproof.DNSObservation, error)
}

type passiveShadowResult struct {
	status                                 string
	frontExpected, frontReady              int
	dnsExpected, dnsReady, dnsWire, dnsASN int
	completedAt                            int64
}

// The shadow does not receive a checkpoint writer, scheduler lock, API
// credential or source mutation interface. Metrics contain no target IDs.
type passiveASNShadow struct {
	store   passiveShadowStore
	connect func() passiveShadowBackends
	latest  atomic.Pointer[passiveShadowResult]
}

func newPassiveASNShadow(store passiveShadowStore, namespace, directory string) *passiveASNShadow {
	var client *observationdiagnostics.Client
	var backends *backendreader.Reader
	return &passiveASNShadow{store: store, connect: func() passiveShadowBackends {
		if !filepath.IsAbs(directory) || filepath.Clean(directory) != directory || directory == string(filepath.Separator) {
			return nil
		}
		if client == nil {
			current, err := observationdiagnostics.NewClient(directory)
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
	for ctx.Err() == nil {
		pass, cancel := context.WithTimeout(ctx, 24*time.Second)
		now := time.Now().UTC()
		result := s.collect(pass, now)
		cancel()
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

func (s *passiveASNShadow) collect(ctx context.Context, now time.Time) passiveShadowResult {
	inputs, ready, err := s.store.ReadPassiveASNInputs(ctx)
	if err != nil {
		return passiveShadowResult{status: "input_unavailable"}
	}
	if inputs.Owner != observationstorage.PassiveASNAPIWriter {
		return passiveShadowResult{status: "writer_not_api"}
	}
	if !ready {
		return passiveShadowResult{status: "input_stale"}
	}
	var fronts []model.EdgeNode
	for _, projected := range inputs.Nodes {
		if node := projected.ObservationNode(); evidence.EligibleFront(node, now) {
			fronts = append(fronts, node)
		}
	}
	result := passiveShadowResult{status: "empty", frontExpected: len(fronts), dnsExpected: len(inputs.Mappings)}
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
	for _, node := range fronts {
		submit(func() {
			read, err := backend.ReadFront(ctx, node)
			if err == nil && read.Status == "ready" {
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
	return result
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
