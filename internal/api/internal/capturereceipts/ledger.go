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

type retained[T any] struct {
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

// Ledger retains completed receipts. Callers supply immutable receipt values.
// Its zero value starts an empty ledger.
type Ledger[Capture, Traffic, DNSPreflight, Consumer any] struct {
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

func (l *Ledger[C, T, D, F]) RecordTrafficFailure(receipt T, stamp func(*T, uint64, time.Time)) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	sequence := l.trafficFailures.total + 1
	stamp(&receipt, sequence, time.Now().UTC())
	l.trafficFailures.add(receipt, TrafficLimit)
	return sequence
}

func (l *Ledger[C, T, D, F]) CompleteDNSPreflight(receipt D, passed bool, stamp func(*D, uint64)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dnsPreflightCompleted++
	if passed {
		return
	}
	stamp(&receipt, l.dnsPreflightCompleted)
	l.dnsPreflightFailures.add(receipt, DNSPreflightLimit)
}

func (l *Ledger[C, T, D, F]) RecordConsumerFailure(receipt F, stamp func(*F, uint64)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	stamp(&receipt, l.consumerFailures.total+1)
	l.consumerFailures.add(receipt, ConsumerLimit)
}

type History[T any] struct {
	Receipts []T
	Total    uint64
	Evicted  uint64
}

func (r *retained[T]) snapshot() History[T] {
	return History[T]{Receipts: slices.Clone(r.receipts), Total: r.total, Evicted: r.evicted}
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
	defer l.mu.Unlock()
	return Snapshot[C, T, D, F]{
		Started:               l.started,
		Captures:              l.captures.snapshot(),
		AgentFailures:         l.agentFailures.snapshot(),
		DNSFailures:           l.dnsFailures.snapshot(),
		TrafficFailures:       l.trafficFailures.snapshot(),
		DNSPreflightCompleted: l.dnsPreflightCompleted,
		DNSPreflightFailures:  l.dnsPreflightFailures.snapshot(),
		ConsumerFailures:      l.consumerFailures.snapshot(),
	}
}
