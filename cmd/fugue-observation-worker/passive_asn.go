package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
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
		if err == nil && progress.Owner == "observation-worker" {
			p.state.WriteMetrics(w)
		}
	})
}

func (p *passiveASNRuntime) start(ctx context.Context, logger *log.Logger) []<-chan struct{} {
	sourceDone, observeDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(sourceDone); p.sources.RunMapping(ctx, logger.Printf) }()
	go func() {
		defer close(observeDone)
		p.state.Run(ctx, p.observer.Execute(observation.Pass{
			Mapping:    p.sources.Mapping,
			ReadFronts: p.front.Collect,
			Log:        logger.Printf,
		}, p.dns), logger.Printf)
	}()
	return []<-chan struct{}{sourceDone, observeDone}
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
