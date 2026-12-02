package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"fugue/internal/dnsobservation/decisions"
	"fugue/internal/frontobservation"
	"fugue/internal/observability"
	"fugue/internal/passiveasn/observation"
	"fugue/internal/passiveasn/workerpg"
)

type passiveASNRuntime struct {
	observer  workerpg.Observer
	closePool func() error
	front     *frontobservation.InCluster
	dns       *decisions.PublicReader
	sources   observation.Sources
	state     observation.State
	standbyMu sync.Mutex
	standby   observation.StandbyInputs
	standbyOK bool
}

func openPassiveASN(ctx context.Context, dsn, namespace string) (*passiveASNRuntime, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, nil
	} // Explicit deployment opt-in.
	observer, closePool, err := workerpg.Open(ctx, dsn)
	if err != nil {
		return nil, err
	}
	front, err := frontobservation.NewInCluster(namespace)
	if err != nil {
		_ = closePool()
		return nil, errors.New("passive ASN Front transport unavailable")
	}
	dns, err := decisions.NewInCluster(namespace)
	if err != nil {
		front.CloseIdleConnections()
		_ = closePool()
		return nil, errors.New("passive ASN DNS transport unavailable")
	}
	return &passiveASNRuntime{observer: observer, closePool: closePool, front: front, dns: dns}, nil
}

func (p *passiveASNRuntime) close() {
	p.front.CloseIdleConnections()
	p.dns.CloseIdleConnections()
	_ = p.closePool()
}

func (p *passiveASNRuntime) register(mux *http.ServeMux, workerCtx context.Context) {
	mux.HandleFunc("GET /passive-asn/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := p.observer.CheckCapabilities(ctx); workerCtx.Err() != nil || err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /passive-asn/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		progress, err := p.observer.Progress(ctx)
		writePassiveASNProgress(w, progress, err)
		p.standbyMu.Lock()
		standby, standbyOK := p.standby, p.standbyOK
		p.standbyMu.Unlock()
		if err == nil && progress.Owner == "api" {
			writePassiveASNStandby(w, standby, standbyOK)
		}
		if err == nil && progress.Owner == "observation-worker" {
			p.state.WriteMetrics(w)
		}
	})
}

func (p *passiveASNRuntime) start(ctx context.Context, logger *log.Logger) []<-chan struct{} {
	sourceDone, observeDone, standbyDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { defer close(sourceDone); p.sources.RunMapping(ctx, logger.Printf) }()
	go func() {
		defer close(standbyDone)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for ctx.Err() == nil {
			run, cancel := context.WithTimeout(ctx, 30*time.Second)
			progress, err := p.observer.Progress(run)
			var result observation.StandbyInputs
			if err == nil && progress.Owner == "api" {
				result, err = p.observer.CheckStandbyInputs(run, observation.Pass{Mapping: p.sources.Mapping, ReadFronts: p.front.Collect}, p.dns, time.Now().UTC())
			}
			cancel()
			p.standbyMu.Lock()
			p.standby, p.standbyOK = result, err == nil && progress.Owner == "api"
			p.standbyMu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	go func() {
		defer close(observeDone)
		p.state.Run(ctx, p.observer.Execute(observation.Pass{
			Mapping:    p.sources.Mapping,
			ReadFronts: p.front.Collect,
			Log:        logger.Printf,
		}, p.dns), logger.Printf)
	}()
	return []<-chan struct{}{sourceDone, observeDone, standbyDone}
}

func writePassiveASNStandby(w io.Writer, s observation.StandbyInputs, ok bool) {
	const prefix = "fugue_edge_passive_asn_standby_"
	valid := ok && !s.ObservedAt.IsZero() && time.Since(s.ObservedAt) <= 2*time.Minute && !s.ObservedAt.After(time.Now())
	flag := func(value bool) float64 {
		if value {
			return 1
		}
		return 0
	}
	observability.WriteGaugeMetric(w, prefix+"input_check_available", "Whether a fresh standby input check completed.", nil, flag(valid))
	if !valid {
		return
	}
	observability.WriteGaugeMetric(w, prefix+"input_check_timestamp_seconds", "Start of the last completed standby input check.", nil, float64(s.ObservedAt.Unix()))
	observability.WriteGaugeMetric(w, prefix+"inventory_available", "Whether the current route inventory was verified.", nil, flag(s.Inventory))
	observability.WriteGaugeMetric(w, prefix+"mappings_available", "Whether the current mapping projection was verified.", nil, flag(s.Mappings))
	observability.WriteGaugeMetric(w, prefix+"mapping_ready", "Whether the required mapping source is ready.", nil, flag(s.MappingReady))
	observability.WriteGaugeMetric(w, prefix+"eligible_fronts", "Number of eligible Fronts in the verified inventory.", nil, float64(s.EligibleFronts))
	observability.WriteGaugeMetric(w, prefix+"ready_fronts", "Number of verified Front input reads.", nil, float64(s.ReadyFronts))
	observability.WriteGaugeMetric(w, prefix+"dns_nodes", "Number of configured DNS observation nodes.", nil, float64(s.DNSNodes))
	observability.WriteGaugeMetric(w, prefix+"ready_dns", "Number of verified DNS input reads.", nil, float64(s.ReadyDNS))
}

func writePassiveASNProgress(w io.Writer, p workerpg.Progress, err error) {
	const available = "fugue_edge_passive_asn_progress_storage_available"
	if err != nil || (p.Owner != "api" && p.Owner != "observation-worker") {
		observability.WriteGaugeMetric(w, available, "Whether durable Passive ASN progress is readable.", nil, 0)
		return
	}
	observability.WriteGaugeMetric(w, available, "Whether durable Passive ASN progress is readable.", nil, 1)
	observability.WriteGaugeMetric(w, "fugue_edge_passive_asn_persisted_writer_owner", "Current durable Passive ASN writer identity.", map[string]string{"owner": p.Owner}, 1)
	if !p.ObservedAt.IsZero() {
		observability.WriteGaugeMetric(w, "fugue_edge_passive_asn_committed_observed_timestamp_seconds", "Last committed Passive ASN observation time, including predecessor progress.", nil, float64(p.ObservedAt.Unix()))
	}
}
