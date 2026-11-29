// Package capturereceipts owns bounded, process-local diagnostic history.
package capturereceipts

import (
	"slices"
	"sync"
	"time"
)

const (
	CaptureLimit      = 24
	DNSFailureLimit   = 8
	TrafficLimit      = 12
	DNSPreflightLimit = 8
	ConsumerLimit     = 24
)

type receipt[T any] interface {
	CloneReceipt() T
}

type sequencedReceipt[T any] interface {
	receipt[T]
	WithSequence(uint64) T
}

type trafficReceipt[T any] interface {
	receipt[T]
	WithObservation(uint64, time.Time) T
}

type retained[T receipt[T]] struct {
	receipts []T
	total    uint64
	evicted  uint64
}

func (r *retained[T]) add(receipt T, limit int) {
	r.total++
	if len(r.receipts) < limit {
		r.receipts = append(r.receipts, receipt)
		return
	}
	copy(r.receipts, r.receipts[1:])
	r.receipts[limit-1] = receipt
	r.evicted++
}

// Ledger retains detached copies of completed receipts. Its zero value starts
// an empty ledger. Receipt types own how their nested values are copied.
type Ledger[Capture receipt[Capture], Traffic trafficReceipt[Traffic], DNSPreflight sequencedReceipt[DNSPreflight], Consumer sequencedReceipt[Consumer]] struct {
	mu                    sync.Mutex
	started               uint64
	captures              retained[Capture]
	agentFailures         retained[Capture]
	dnsFailures           retained[Capture]
	trafficFailures       retained[Traffic]
	dnsPreflightCompleted uint64
	dnsPreflightFailures  retained[DNSPreflight]
	consumerFailures      retained[Consumer]
}

func (l *Ledger[C, T, D, F]) Start() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.started++
	return l.started
}

func (l *Ledger[C, T, D, F]) Finish(receipt C, kind string, failed bool) {
	receipt = receipt.CloneReceipt()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.captures.add(receipt, CaptureLimit)
	if !failed {
		return
	}
	// Successful reads share the main history without consuming a failure budget.
	switch kind {
	case "agent-request":
		l.agentFailures.add(receipt, CaptureLimit)
	case "dns-runtime-facts":
		l.dnsFailures.add(receipt, DNSFailureLimit)
	}
}

func (l *Ledger[C, T, D, F]) RecordTrafficFailure(receipt T) uint64 {
	receipt = receipt.CloneReceipt()
	l.mu.Lock()
	defer l.mu.Unlock()
	sequence := l.trafficFailures.total + 1
	l.trafficFailures.add(receipt.WithObservation(sequence, time.Now().UTC()), TrafficLimit)
	return sequence
}

func (l *Ledger[C, T, D, F]) CompleteDNSPreflight(receipt D, passed bool) {
	if !passed {
		receipt = receipt.CloneReceipt()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dnsPreflightCompleted++
	if passed {
		return
	}
	l.dnsPreflightFailures.add(receipt.WithSequence(l.dnsPreflightCompleted), DNSPreflightLimit)
}

func (l *Ledger[C, T, D, F]) RecordConsumerFailure(receipt F) {
	receipt = receipt.CloneReceipt()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.consumerFailures.add(receipt.WithSequence(l.consumerFailures.total+1), ConsumerLimit)
}

type History[T any] struct {
	Receipts []T
	Total    uint64
	Evicted  uint64
}

func (r *retained[T]) snapshot() History[T] {
	return History[T]{Receipts: slices.Clone(r.receipts), Total: r.total, Evicted: r.evicted}
}

func copyReceipts[T receipt[T]](rows []T) {
	for i, row := range rows {
		rows[i] = row.CloneReceipt()
	}
}

type Snapshot[Capture, Traffic, DNSPreflight, Consumer any] struct {
	Started               uint64
	Captures              History[Capture]
	AgentFailures         History[Capture]
	DNSFailures           History[Capture]
	TrafficFailures       History[Traffic]
	DNSPreflightCompleted uint64
	DNSPreflightFailures  History[DNSPreflight]
	ConsumerFailures      History[Consumer]
}

func (l *Ledger[C, T, D, F]) Snapshot() Snapshot[C, T, D, F] {
	l.mu.Lock()
	state := Snapshot[C, T, D, F]{
		Started:               l.started,
		Captures:              l.captures.snapshot(),
		AgentFailures:         l.agentFailures.snapshot(),
		DNSFailures:           l.dnsFailures.snapshot(),
		TrafficFailures:       l.trafficFailures.snapshot(),
		DNSPreflightCompleted: l.dnsPreflightCompleted,
		DNSPreflightFailures:  l.dnsPreflightFailures.snapshot(),
		ConsumerFailures:      l.consumerFailures.snapshot(),
	}
	l.mu.Unlock()
	copyReceipts(state.Captures.Receipts)
	copyReceipts(state.AgentFailures.Receipts)
	copyReceipts(state.DNSFailures.Receipts)
	copyReceipts(state.TrafficFailures.Receipts)
	copyReceipts(state.DNSPreflightFailures.Receipts)
	copyReceipts(state.ConsumerFailures.Receipts)
	return state
}
