package api

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/platformconfig"
	"github.com/miekg/dns"
)

const physicalDNSBatchChunkSize = 12

// Jobs arrive in hostname order, with all executors for one hostname
// adjacent. End the batch at one journal read per node, retaining this order.
func dnsCaptureBatchSize(work []dynamicQualityJob) int {
	counts := map[string]int{}
	for i, job := range work {
		if counts[job.NodeID] == physicalDNSBatchChunkSize {
			return i
		}
		counts[job.NodeID]++
	}
	return len(work)
}

// Overlap one verified DNS read with the previous chunk's capture. Only
// one capture group owns the worker budget at a time. Join it even when
// cancellation stops the next DNS read, before releasing any reservation.
func processDNSBatches(ctx context.Context, work []dynamicQualityJob,
	prefetch func([]dynamicQualityJob) *physicalDNSBatchPrefetch,
	capture func([]dynamicQualityJob, *physicalDNSBatchPrefetch),
) {
	var active sync.WaitGroup
	for len(work) > 0 && ctx.Err() == nil {
		n := dnsCaptureBatchSize(work)
		batch := work[:n]
		work = work[n:]
		answers := prefetch(batch)
		active.Wait()
		if ctx.Err() != nil {
			return
		}
		active.Go(func() { capture(batch, answers) })
	}
	active.Wait()
}

type physicalDNSExchangeResult struct {
	key      string
	nodeID   string
	hostname string
	queryID  uint16
	rcode    int
	answers  []string
	started  time.Time
	finished time.Time
	err      error
}

func (s *Server) observePhysicalDNSAnswer(ctx context.Context, consumers []platformconfig.DNSConsumerObservation, nodeID, hostname string) (dnsserver.DNSDecisionReceipt, error) {
	address, err := physicalDNSObservationAddress(consumers, nodeID, time.Now().UTC())
	if err != nil {
		return dnsserver.DNSDecisionReceipt{}, err
	}
	client := &dns.Client{Net: "tcp", Timeout: 2 * time.Second}
	read := func(ctx context.Context) (platformDNSDecisionResponse, error) {
		return s.readPlatformDNSDecisions(ctx, nodeID, hostname, "", 20)
	}
	return observePhysicalDNSQuery(ctx, nodeID, hostname, address, client.ExchangeContext, read)
}

func physicalDNSObservationAddress(consumers []platformconfig.DNSConsumerObservation, nodeID string, now time.Time) (string, error) {
	address := ""
	for _, consumer := range consumers {
		if consumer.NodeID != nodeID {
			continue
		}
		if address != "" || len(consumer.A) != 1 || consumer.ObservedAt.After(now) || now.Sub(consumer.ObservedAt) > 2*time.Minute {
			return "", errors.New("physical DNS endpoint observation is ambiguous or stale")
		}
		ip, err := netip.ParseAddr(consumer.A[0])
		if err != nil || !ip.Is4() || !platformconfig.PublicDNSFlattenIP(ip) {
			return "", errors.New("physical DNS endpoint is not a public IPv4 address")
		}
		address = net.JoinHostPort(ip.String(), "53")
	}
	if address == "" {
		return "", errors.New("physical DNS endpoint observation is missing")
	}
	return address, nil
}

func observePhysicalDNSQuery(ctx context.Context, nodeID, hostname, address string, exchange func(context.Context, *dns.Msg, string) (*dns.Msg, time.Duration, error), read func(context.Context) (platformDNSDecisionResponse, error)) (dnsserver.DNSDecisionReceipt, error) {
	ex := exchangePhysicalDNSQuery(ctx, "", nodeID, hostname, address, exchange)
	if ex.err != nil {
		return dnsserver.DNSDecisionReceipt{}, ex.err
	}
	for attempt := 0; attempt < 3; attempt++ {
		observed, err := read(ctx)
		if err != nil {
			return dnsserver.DNSDecisionReceipt{}, err
		}
		for _, receipt := range observed.Snapshot.Receipts {
			if physicalDNSObservationMatches(receipt, nodeID, hostname, ex.queryID, ex.rcode, ex.answers, ex.started, ex.finished) {
				if _, err := dnsserver.ReplayDNSDecision(receipt); err != nil {
					return dnsserver.DNSDecisionReceipt{}, errors.New("physical DNS actual answer does not replay")
				}
				return receipt, nil
			}
		}
		if attempt < 2 {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return dnsserver.DNSDecisionReceipt{}, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return dnsserver.DNSDecisionReceipt{}, errors.New("physical DNS query lacks its matching retained real answer")
}

func exchangePhysicalDNSQuery(ctx context.Context, key, nodeID, hostname, address string, exchange func(context.Context, *dns.Msg, string) (*dns.Msg, time.Duration, error)) physicalDNSExchangeResult {
	query := new(dns.Msg)
	query.SetQuestion(dns.Fqdn(hostname), dns.TypeA)
	query.RecursionDesired = false
	started := time.Now().UTC()
	response, _, err := exchange(ctx, query, address)
	if err != nil || response == nil || !response.Response || !response.Authoritative || response.Truncated || response.Id != query.Id || response.Rcode != dns.RcodeSuccess || !slices.Equal(response.Question, query.Question) || len(response.Answer) == 0 {
		return physicalDNSExchangeResult{key: key, nodeID: nodeID, hostname: hostname, err: errors.New("physical DNS public TCP answer unavailable or invalid")}
	}
	finished := time.Now().UTC()
	answers := make([]string, 0, len(response.Answer))
	for _, record := range response.Answer {
		answers = append(answers, record.String())
	}
	return physicalDNSExchangeResult{
		key:      key,
		nodeID:   nodeID,
		hostname: hostname,
		queryID:  query.Id,
		rcode:    response.Rcode,
		answers:  answers,
		started:  started,
		finished: finished,
	}
}

type physicalDNSBatchPrefetch struct {
	mu      sync.RWMutex
	entries map[string]physicalDNSPrefetchEntry
}

type physicalDNSPrefetchEntry struct {
	receipt dnsserver.DNSDecisionReceipt
	err     error
}

func (p *physicalDNSBatchPrefetch) lookup(key string) (dnsserver.DNSDecisionReceipt, error, bool) {
	if p == nil {
		return dnsserver.DNSDecisionReceipt{}, nil, false
	}
	p.mu.RLock()
	entry, ok := p.entries[key]
	p.mu.RUnlock()
	if !ok {
		return dnsserver.DNSDecisionReceipt{}, nil, false
	}
	return entry.receipt, entry.err, true
}

// prefetchPhysicalDNSAnswersByNode batches TCP DNS probes per node and reads the
// DNS decision journal once per chunk (up to physicalDNSBatchChunkSize queries
// per verified readPlatformDNSDecisions call). Every matched receipt is still
// verified with physicalDNSObservationMatches + ReplayDNSDecision, and any entry
// not matched in the batch read is omitted so the job falls back to the exact
// per-hostname observePhysicalDNSAnswer path.
func (s *Server) prefetchPhysicalDNSAnswersByNode(
	ctx context.Context,
	work []dynamicQualityJob,
	consumers []platformconfig.DNSConsumerObservation,
	concurrency int,
) *physicalDNSBatchPrefetch {
	if len(work) < 2 {
		return nil
	}
	byNode := make(map[string][]dynamicQualityJob)
	nodeOrder := make([]string, 0, 4)
	for _, job := range work {
		if _, exists := byNode[job.NodeID]; !exists {
			nodeOrder = append(nodeOrder, job.NodeID)
		}
		byNode[job.NodeID] = append(byNode[job.NodeID], job)
	}
	if concurrency < 1 {
		concurrency = 1
	}
	client := &dns.Client{Net: "tcp", Timeout: 2 * time.Second}
	readNode := func(ctx context.Context, nodeID string) (platformDNSDecisionResponse, error) {
		return s.readPlatformDNSDecisions(ctx, nodeID, "", "", 20)
	}
	return prefetchPhysicalDNSAnswersWithIO(ctx, nodeOrder, byNode, consumers, concurrency, client.ExchangeContext, readNode)
}

func prefetchPhysicalDNSAnswersWithIO(
	ctx context.Context,
	nodeOrder []string,
	byNode map[string][]dynamicQualityJob,
	consumers []platformconfig.DNSConsumerObservation,
	concurrency int,
	exchange func(context.Context, *dns.Msg, string) (*dns.Msg, time.Duration, error),
	readNode func(context.Context, string) (platformDNSDecisionResponse, error),
) *physicalDNSBatchPrefetch {
	prefetch := &physicalDNSBatchPrefetch{
		entries: make(map[string]physicalDNSPrefetchEntry, 64),
	}
	var nodeWG sync.WaitGroup
	for _, nodeID := range nodeOrder {
		jobs := byNode[nodeID]
		if len(jobs) < 2 {
			continue
		}
		nodeWG.Add(1)
		go func(nodeID string, chunk []dynamicQualityJob) {
			defer nodeWG.Done()
			if ctx.Err() != nil {
				return
			}
			address, addrErr := physicalDNSObservationAddress(consumers, nodeID, time.Now().UTC())
			if addrErr != nil {
				prefetch.mu.Lock()
				for _, job := range chunk {
					prefetch.entries[job.Key] = physicalDNSPrefetchEntry{err: addrErr}
				}
				prefetch.mu.Unlock()
				return
			}
			results := make([]physicalDNSExchangeResult, len(chunk))
			sem := make(chan struct{}, concurrency)
			var exWG sync.WaitGroup
			for i, job := range chunk {
				if ctx.Err() != nil {
					break
				}
				exWG.Add(1)
				go func(i int, job dynamicQualityJob) {
					defer exWG.Done()
					select {
					case sem <- struct{}{}:
						defer func() { <-sem }()
					case <-ctx.Done():
						return
					}
					qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
					results[i] = exchangePhysicalDNSQuery(qCtx, job.Key, job.NodeID, job.Route.Hostname, address, exchange)
					cancel()
				}(i, job)
			}
			exWG.Wait()
			if ctx.Err() != nil {
				return
			}
			pending := make(map[int]physicalDNSExchangeResult, len(chunk))
			for i, res := range results {
				if res.key == "" {
					continue
				}
				if res.err != nil {
					prefetch.mu.Lock()
					prefetch.entries[res.key] = physicalDNSPrefetchEntry{err: res.err}
					prefetch.mu.Unlock()
					continue
				}
				pending[i] = res
			}
			for attempt := 0; attempt < 2 && len(pending) > 0; attempt++ {
				// Brief pause on the first attempt so the DNS server's async
				// decision journal finishes persisting the chunk's responses
				// before we issue the single batch read.
				delay := 40 * time.Millisecond
				if attempt > 0 {
					delay = 120 * time.Millisecond
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				readCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
				observed, err := readNode(readCtx, nodeID)
				cancel()
				if err != nil {
					break
				}
				for idx, ex := range pending {
					for _, receipt := range observed.Snapshot.Receipts {
						if physicalDNSObservationMatches(receipt, ex.nodeID, ex.hostname, ex.queryID, ex.rcode, ex.answers, ex.started, ex.finished) {
							if _, replayErr := dnsserver.ReplayDNSDecision(receipt); replayErr == nil {
								prefetch.mu.Lock()
								prefetch.entries[ex.key] = physicalDNSPrefetchEntry{receipt: receipt}
								prefetch.mu.Unlock()
							} else {
								prefetch.mu.Lock()
								prefetch.entries[ex.key] = physicalDNSPrefetchEntry{err: errors.New("physical DNS actual answer does not replay")}
								prefetch.mu.Unlock()
							}
							delete(pending, idx)
							break
						}
					}
				}

			}
		}(nodeID, jobs)
	}
	nodeWG.Wait()
	return prefetch
}

func physicalDNSObservationMatches(receipt dnsserver.DNSDecisionReceipt, nodeID, hostname string, queryID uint16, rcode int, answers []string, started, finished time.Time) bool {
	return receipt.NodeID == nodeID && receipt.Hostname == hostname && receipt.QueryID == queryID && receipt.QType == dns.TypeA && receipt.Transport == "tcp" && receipt.WriteSucceeded &&
		!receipt.ObservedAt.Before(started.Add(-time.Second)) && !receipt.ObservedAt.After(finished.Add(time.Second)) && receipt.RCode == rcode && slices.Equal(receipt.RRSet, answers)
}
