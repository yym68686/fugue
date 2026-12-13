package passiveasnwriter

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/observability"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
)

// Scheduler advances one fenced pass at the incumbent cadence. A runtime
// must opt in with narrowly scoped storage and read-only backend transport;
// constructing a Scheduler does not activate it or grant any authority.
type Scheduler struct {
	inputs   Inputs
	connect  func() Backends
	writer   Committer
	fetchRIS func(context.Context, time.Time) (*passiveasn.Index, error)
	ris      atomic.Pointer[passiveasn.Index]
	status   atomic.Pointer[PassStatus]
}

func NewScheduler(inputs Inputs, connect func() Backends, writer Committer) (*Scheduler, error) {
	if inputs == nil || connect == nil || writer == nil {
		return nil, errors.New("Passive ASN writer scheduler is not configured")
	}
	return &Scheduler{inputs: inputs, connect: connect, writer: writer, fetchRIS: passiveasn.FetchRIS}, nil
}

// Run is called once for the lifetime of this scheduler instance. Both loops
// stop with ctx. A restart does not reset any persisted checkpoint.
func (w *Scheduler) Run(ctx context.Context) {
	if writer, ok := w.writer.(forwardingWriter); ok {
		var wg sync.WaitGroup
		wg.Go(func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					w.collectForwarding(ctx, writer)
				}
			}
		})
		defer wg.Wait()
	}
	ticker := time.NewTicker(edgequality.PassiveASNInterval)
	defer ticker.Stop()
	refresh := make(chan struct{}, 1)
	refreshed := make(chan struct{})
	defer func() { <-refreshed }()
	mappingCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		defer close(refreshed)
		w.refreshRIS(mappingCtx, refresh)
	}()
	for ctx.Err() == nil {
		if w.runPass(ctx, time.Now().UTC()) {
			select {
			case refresh <- struct{}{}:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type forwardingWriter interface {
	CommitForwarding(context.Context, checkpoint.Observation) (bool, error)
}

func (w *Scheduler) collectForwarding(parent context.Context, writer forwardingWriter) {
	ctx, cancel := context.WithTimeout(parent, 4*time.Second)
	defer cancel()
	input, ready, err := w.inputs.ReadPassiveASNInputs(ctx)
	if err != nil || !ready || input.Owner != observationstorage.PassiveASNObservationWriter {
		return
	}
	backend := w.connect()
	if backend == nil {
		return
	}
	obs := checkpoint.Observation{At: time.Now().UTC()}
	obs.Identities = make(map[string]edgequality.PassiveEdgeIdentity)
	var wg sync.WaitGroup
	var mu sync.Mutex
	budget := make(chan struct{}, 4)
	for _, item := range input.Nodes {
		node := item.ObservationNode()
		if !evidence.EligibleFront(node, obs.At) {
			continue
		}
		wg.Go(func() {
			select {
			case <-ctx.Done():
				return
			case budget <- struct{}{}:
			}
			defer func() { <-budget }()
			read, err := backend.ReadFront(ctx, node)
			if err != nil || read.Status != "ready" || read.Stats == nil || read.Identity.Backend.PodUID == "" || read.Identity.ProcessStartedAt.IsZero() {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			obs.Identities[node.ID] = edgequality.PassiveEdgeIdentity{GroupID: node.EdgeGroupID, IPv4: node.PublicIPv4, IPv6: node.PublicIPv6, Front: &read.Identity}
			obs.ObserveFront(node.ID, read.Stats)
		})
	}
	wg.Wait()
	if parent.Err() == nil && len(obs.Identities) > 0 {
		writeCtx, stop := context.WithTimeout(parent, time.Second)
		defer stop()
		_, _ = writer.CommitForwarding(writeCtx, obs)
	}
}

func (w *Scheduler) runPass(ctx context.Context, now time.Time) (refresh bool) {
	index := w.ris.Load()
	status, err := runPassWithBackends(ctx, now, w.inputs, w.connect, w.writer, index)
	if err != nil {
		status = PassFailed
	}
	if ctx.Err() != nil {
		return false
	}
	w.status.Store(&status)
	// Do not fetch anything in standby. An active, signed, empty mapping
	// needs RIPE RIS before collection; refresh an existing index in use.
	return status == PassNeedsRIS || index != nil && (status == PassCommitted ||
		status == PassContended || status == PassNoBackend)
}

func (w *Scheduler) refreshRIS(ctx context.Context, requests <-chan struct{}) {
	var next time.Time
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-requests:
		}
		if ctx.Err() != nil {
			return
		}
		now := time.Now().UTC()
		if now.Before(next) {
			continue
		}
		next = now.Add(15 * time.Minute)
		fetch, cancel := context.WithTimeout(ctx, 75*time.Second)
		index, err := w.fetchRIS(fetch, now)
		cancel()
		if previous := w.ris.Load(); err == nil && index != nil && ctx.Err() == nil &&
			(previous == nil || !index.SourceAt.Before(previous.SourceAt)) {
			w.ris.Store(index)
			next = now.Add(6 * time.Hour)
		}
	}
}

// WriteMetrics reports the local outcome separately from the persisted cursor.
func (w *Scheduler) WriteMetrics(out io.Writer, progress Progress, err error) {
	status := PassPending
	if last := w.status.Load(); last != nil {
		status = *last
	}
	writePassiveASNWriterMetrics(out, progress, err, status)
}

func writePassiveASNWriterMetrics(out io.Writer, progress Progress, err error, status PassStatus) {
	observability.WriteGaugeMetric(out, "fugue_passive_asn_writer_status", "Result of the last local writer pass.", map[string]string{"status": string(status)}, 1)
	const source = "fugue_passive_asn_writer_progress_storage_available"
	if err != nil {
		observability.WriteGaugeMetric(out, source, "Whether durable Passive ASN progress could be read.", nil, 0)
		return
	}
	observability.WriteGaugeMetric(out, source, "Whether durable Passive ASN progress could be read.", nil, 1)
	observability.WriteGaugeMetric(out, "fugue_passive_asn_writer_persisted_owner", "Current durable writer identity.", map[string]string{"owner": progress.Owner}, 1)
	var at int64
	if !progress.ObservedAt.IsZero() {
		at = progress.ObservedAt.Unix()
	}
	observability.WriteGaugeMetric(out, "fugue_passive_asn_writer_committed_timestamp_seconds", "Last durably committed Passive ASN observation.", nil, float64(at))
}
