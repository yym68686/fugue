package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fugue/internal/dnsserver"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPhysicalDNSProbeBindsReplayedRealAnswerAfterJournalDelay(t *testing.T) {
	var receipt dnsserver.DNSDecisionReceipt
	reads := 0
	exchange := func(ctx context.Context, query *dns.Msg, address string) (*dns.Msg, time.Duration, error) {
		now := time.Now().UTC()
		wire := testkit.Must(query.Pack())(t)
		stage := map[string]any{"publication": dnsserver.DNSDecisionPublication{}, "applied_at": now, "max_stale_seconds": 3600, "authorities": []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60}}, "zone": "example.test", "record_name": "app.example.test", "exists": true, "query_at": now, "entries": []map[string]any{{"record": model.EdgeDNSRecord{Name: "app.example.test", Type: "A", Values: []string{"192.0.2.1"}, TTL: 60}}}, "selections": []map[string]any{{"at": now, "entropy": map[string]any{"buckets": []any{}}}}}
		replay, _ := json.Marshal(map[string]any{"version": dnsserver.DNSDecisionSchema, "query": wire, "stages": []any{stage}})
		receipt = dnsserver.DNSDecisionReceipt{Schema: dnsserver.DNSDecisionSchema, NodeID: "dns-a", Hostname: "app.example.test", QueryID: query.Id, QType: dns.TypeA, Transport: "tcp", ObservedAt: now, WriteSucceeded: true, DecisionID: "real-process-1", ProcessID: "real-process", ReplayInput: replay, Authority: []string{}, Additional: []string{}, AnswerPublication: &dnsserver.DNSDecisionPublication{}}
		sign := func() {
			receipt.EvidenceDigest = ""
			raw, _ := json.Marshal(receipt)
			digest := sha256.Sum256(raw)
			receipt.EvidenceDigest = "sha256:" + hex.EncodeToString(digest[:])
		}
		sign()
		result, _ := dnsserver.ReplayDNSDecision(receipt)
		receipt.RRSet, receipt.Records = result.RRSet, result.Records
		sign()
		if result, err := dnsserver.ReplayDNSDecision(receipt); err != nil || !result.Matched {
			t.Fatal("neutral real-answer fixture does not replay", result, err)
		}
		response := new(dns.Msg)
		response.SetReply(query)
		response.Authoritative = true
		for _, raw := range receipt.RRSet {
			record := testkit.Must(dns.NewRR(raw))(t)
			response.Answer = append(response.Answer, record)
		}
		return response, 0, nil
	}
	read := func(context.Context) (platformDNSDecisionResponse, error) {
		reads++
		response := platformDNSDecisionResponse{}
		if reads == 2 {
			response.Snapshot.Receipts = []dnsserver.DNSDecisionReceipt{receipt}
		}
		return response, nil
	}
	actual, err := observePhysicalDNSQuery(context.Background(), "dns-a", "app.example.test", "8.8.4.4:53", exchange, read)
	testkit.Require(t, !(err != nil || actual.DecisionID != receipt.DecisionID || reads != 2), "real answer lost to asynchronous journal persistence", actual.DecisionID, err, reads)
}

func TestPhysicalDNSProbeRequiresFreshUniquePublicConsumer(t *testing.T) {
	now := time.Now().UTC()
	consumer := platformconfig.DNSConsumerObservation{NodeID: "dns-a", ObservedAt: now, A: []string{"8.8.4.4"}}
	if address, err := physicalDNSObservationAddress([]platformconfig.DNSConsumerObservation{consumer}, consumer.NodeID, now); err != nil || address != "8.8.4.4:53" {
		t.Fatal(address, err)
	}
	for _, scenario := range []string{"missing", "duplicate", "multiple", "private", "future", "stale"} {
		t.Run(scenario, func(t *testing.T) {
			values := []platformconfig.DNSConsumerObservation{consumer}
			switch scenario {
			case "missing":
				values = nil
			case "duplicate":
				values = append(values, consumer)
			case "multiple":
				values[0].A = []string{"8.8.4.4", "1.1.1.1"}
			case "private":
				values[0].A = []string{"127.0.0.1"}
			case "future":
				values[0].ObservedAt = now.Add(time.Second)
			case "stale":
				values[0].ObservedAt = now.Add(-3 * time.Minute)
			}
			testkit.WantErr(t, testkit.Err(physicalDNSObservationAddress(values, consumer.NodeID, now)), "untrusted observation became a probe destination")
		})
	}
}

func TestPhysicalDNSObservationBindsExactWireAnswerAndTime(t *testing.T) {
	now := time.Now().UTC()
	base := dnsserver.DNSDecisionReceipt{NodeID: "dns-a", Hostname: "app.example.test", QueryID: 17, QType: dns.TypeA, Transport: "tcp", ObservedAt: now, WriteSucceeded: true, RRSet: []string{"app.example.test.\t60\tIN\tA\t192.0.2.1"}}
	match := func(receipt dnsserver.DNSDecisionReceipt) bool {
		return physicalDNSObservationMatches(receipt, base.NodeID, base.Hostname, base.QueryID, dns.RcodeSuccess, base.RRSet, now, now.Add(time.Second))
	}
	testkit.Require(t, match(base), "exact wire response rejected")
	for _, edit := range []func(*dnsserver.DNSDecisionReceipt){
		func(value *dnsserver.DNSDecisionReceipt) { value.NodeID = "dns-b" },
		func(value *dnsserver.DNSDecisionReceipt) { value.Hostname = "other.example.test" },
		func(value *dnsserver.DNSDecisionReceipt) { value.QueryID++ },
		func(value *dnsserver.DNSDecisionReceipt) { value.QType = dns.TypeAAAA },
		func(value *dnsserver.DNSDecisionReceipt) { value.Transport = "udp" },
		func(value *dnsserver.DNSDecisionReceipt) { value.ObservedAt = now.Add(-time.Minute) },
		func(value *dnsserver.DNSDecisionReceipt) { value.ObservedAt = now.Add(time.Minute) },
		func(value *dnsserver.DNSDecisionReceipt) { value.WriteSucceeded = false },
		func(value *dnsserver.DNSDecisionReceipt) { value.RCode = dns.RcodeServerFailure },
		func(value *dnsserver.DNSDecisionReceipt) {
			value.RRSet = []string{"app.example.test.\t59\tIN\tA\t192.0.2.1"}
		},
	} {
		changed := base
		edit(&changed)
		testkit.Require(t, !match(changed), "unrelated or changed answer accepted", changed)
	}
}

func TestPhysicalDNSProbeRejectsUnreplayableAndUnavailableAnswers(t *testing.T) {
	for _, scenario := range []string{"network", "non_authoritative", "truncated", "wrong_query", "servfail", "journal_error", "no_receipt", "unreplayable", "cancelled"} {
		t.Run(scenario, func(t *testing.T) {
			var receipt dnsserver.DNSDecisionReceipt
			calls, reads := 0, 0
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			exchange := func(ctx context.Context, query *dns.Msg, address string) (*dns.Msg, time.Duration, error) {
				calls++
				testkit.Require(t, !(query.RecursionDesired || len(query.Extra) != 0 || query.Question[0].Qtype != dns.TypeA || address != "8.8.4.4:53"), "query changed scope or destination", query, address)
				response := new(dns.Msg)
				response.SetReply(query)
				response.Authoritative = true
				record, _ := dns.NewRR("app.example.test. 60 IN A 192.0.2.1")
				response.Answer = []dns.RR{record}
				receipt = dnsserver.DNSDecisionReceipt{NodeID: "dns-a", Hostname: "app.example.test", QueryID: query.Id, QType: dns.TypeA, Transport: "tcp", ObservedAt: time.Now().UTC(), WriteSucceeded: true, RRSet: []string{record.String()}}
				switch scenario {
				case "network":
					return nil, 0, errors.New("offline")
				case "non_authoritative":
					response.Authoritative = false
				case "truncated":
					response.Truncated = true
				case "wrong_query":
					response.Id++
				case "servfail":
					response.Rcode = dns.RcodeServerFailure
				}
				return response, 0, nil
			}
			read := func(context.Context) (platformDNSDecisionResponse, error) {
				reads++
				if scenario == "journal_error" {
					return platformDNSDecisionResponse{}, errors.New("unavailable")
				}
				if scenario == "cancelled" {
					cancel()
				}
				out := platformDNSDecisionResponse{}
				if scenario == "unreplayable" {
					out.Snapshot.Receipts = []dnsserver.DNSDecisionReceipt{receipt}
				}
				return out, nil
			}
			if _, err := observePhysicalDNSQuery(ctx, "dns-a", "app.example.test", "8.8.4.4:53", exchange, read); err == nil || calls != 1 || reads > 3 {
				t.Fatal("unsafe answer accepted or unbounded probing", err, calls, reads)
			}
		})
	}
}

func TestPrefetchPhysicalDNSAnswersBatchesMultipleHostnamesIntoSingleRead(t *testing.T) {
	now := time.Now().UTC()
	consumers := []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", ObservedAt: now, A: []string{"8.8.4.4"}}}
	jobs := []dynamicQualityJob{{NodeID: "dns-a", Key: "dns-a\x00one.example.test", Route: platformconfig.PhysicalQualityRoute{Hostname: "one.example.test"}}, {NodeID: "dns-a", Key: "dns-a\x00two.example.test", Route: platformconfig.PhysicalQualityRoute{Hostname: "two.example.test"}}, {NodeID: "dns-a", Key: "dns-a\x00three.example.test", Route: platformconfig.PhysicalQualityRoute{Hostname: "three.example.test"}}}
	var mu sync.Mutex
	var recorded []dnsserver.DNSDecisionReceipt
	exchange := func(ctx context.Context, query *dns.Msg, address string) (*dns.Msg, time.Duration, error) {
		ts := time.Now().UTC()
		hostname := query.Question[0].Name
		if len(hostname) > 0 && hostname[len(hostname)-1] == '.' {
			hostname = hostname[:len(hostname)-1]
		}
		wire := testkit.Must(query.Pack())(t)
		stage := map[string]any{"publication": dnsserver.DNSDecisionPublication{}, "applied_at": ts, "max_stale_seconds": 3600, "authorities": []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"}, TTLSeconds: 60}}, "zone": "example.test", "record_name": hostname, "exists": true, "query_at": ts, "entries": []map[string]any{{"record": model.EdgeDNSRecord{Name: hostname, Type: "A", Values: []string{"192.0.2.1"}, TTL: 60}}}, "selections": []map[string]any{{"at": ts, "entropy": map[string]any{"buckets": []any{}}}}}
		replay, _ := json.Marshal(map[string]any{"version": dnsserver.DNSDecisionSchema, "query": wire, "stages": []any{stage}})
		receipt := dnsserver.DNSDecisionReceipt{Schema: dnsserver.DNSDecisionSchema, NodeID: "dns-a", Hostname: hostname, QueryID: query.Id, QType: dns.TypeA, Transport: "tcp", ObservedAt: ts, WriteSucceeded: true, DecisionID: "batch-" + hostname, ProcessID: "batch-proc", ReplayInput: replay, Authority: []string{}, Additional: []string{}, AnswerPublication: &dnsserver.DNSDecisionPublication{}}
		sign := func() {
			receipt.EvidenceDigest = ""
			raw, _ := json.Marshal(receipt)
			digest := sha256.Sum256(raw)
			receipt.EvidenceDigest = "sha256:" + hex.EncodeToString(digest[:])
		}
		sign()
		result, _ := dnsserver.ReplayDNSDecision(receipt)
		receipt.RRSet, receipt.Records = result.RRSet, result.Records
		sign()
		mu.Lock()
		recorded = append(recorded, receipt)
		mu.Unlock()
		response := new(dns.Msg)
		response.SetReply(query)
		response.Authoritative = true
		for _, raw := range receipt.RRSet {
			record := testkit.Must(dns.NewRR(raw))(t)
			response.Answer = append(response.Answer, record)
		}
		return response, 0, nil
	}
	var reads atomic.Int32
	readNode := func(ctx context.Context, nodeID string) (platformDNSDecisionResponse, error) {
		reads.Add(1)
		mu.Lock()
		defer mu.Unlock()
		var resp platformDNSDecisionResponse
		resp.Snapshot.Receipts = append([]dnsserver.DNSDecisionReceipt(nil), recorded...)
		return resp, nil
	}
	prefetch := prefetchPhysicalDNSAnswersWithIO(context.Background(), []string{"dns-a"}, map[string][]dynamicQualityJob{"dns-a": jobs}, consumers, 2, exchange, readNode)
	testkit.Requiref(t, reads.Load() == 1, "expected 1 batched decision journal read for 3 queries, got %d", reads.Load())
	for _, job := range jobs {
		receipt, err, ok := prefetch.lookup(job.Key)
		testkit.Requiref(t, !(!ok || err != nil || receipt.Hostname != job.Route.Hostname), "expected prefetched receipt for %s, got ok=%v err=%v receipt=%+v", job.Key, ok, err, receipt)
	}
}

func TestCaptureProcessesEarlyDNSPairsBeforePrefetchingLaterQueries(t *testing.T) {
	var jobs []dynamicQualityJob
	for range 64 {
		for _, node := range []string{"dns-a", "dns-b"} {
			jobs = append(jobs, dynamicQualityJob{NodeID: node})
		}
	}
	for i, want := range []int{24, 24, 24, 24, 24, 8} {
		got := dnsCaptureBatchSize(jobs)
		if got != want {
			t.Fatalf("batch %d size = %d, want %d", i, got, want)
		}
		jobs = jobs[got:]
	}
	single := make([]dynamicQualityJob, 128)
	if got := dnsCaptureBatchSize(single); got != physicalDNSBatchChunkSize {
		t.Fatalf("single node read covers %d queries", got)
	}
}

func TestPhysicalDNSCaptureCountsOnlyCompiledEvidence(t *testing.T) {
	var logs bytes.Buffer
	server := &Server{store: newStoreTestDatabase(t, ""), log: log.New(&logs, "", 0)}
	jobs := []dynamicQualityJob{{Key: "a", NodeID: "a", ProbeDue: true}, {Key: "b", NodeID: "b", ProbeDue: true}, {Key: "c", NodeID: "c"}}
	policy := platformconfig.DynamicQualityPolicy{RefreshConcurrency: 2}
	// A context failure and a missing DNS consumer both preclude a proof.
	attempted, exhausted := server.refreshDynamicQualityBatch(context.Background(), jobs, policy, nil, func(job dynamicQualityJob) (string, error) {
		if job.Key == "a" {
			return "", errors.New("context unavailable")
		}
		return "context", nil
	})
	if attempted != 3 || exhausted || !strings.Contains(logs.String(), "scheduled=3 attempted=3 compiled=0 probe_due=2 probe_attempted=2 probe_compiled=0 budget_exhausted=false") {
		t.Fatalf("capture without evidence counted as success: %d, %v, %s", attempted, exhausted, logs.String())
	}
	if strings.Count(logs.String(), "dynamic quality refresh failed;") != 2 || strings.Count(logs.String(), "dynamic quality context unavailable;") != 1 || !strings.Contains(logs.String(), "prefetch_ms=") || !strings.Contains(logs.String(), "elapsed_ms=") {
		t.Fatalf("expected one failure per actual query, got %s", logs.String())
	}
	logs.Reset()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	attempted, exhausted = server.refreshDynamicQualityBatch(ctx, jobs, policy, nil, nil)
	if attempted != 0 || !exhausted || strings.Contains(logs.String(), "failed;") {
		t.Fatalf("cancelled round repeated old failures: %s", logs.String())
	}
}

func TestDNSBatchPrefetchOverlapsOnlyOneCaptureAndJoinsOnCancel(t *testing.T) {
	work := make([]dynamicQualityJob, 3*physicalDNSBatchChunkSize)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	nextStarted := make(chan struct{})
	nextFinished := make(chan struct{})
	first := &physicalDNSBatchPrefetch{}
	var reads, captures atomic.Int32
	prefetch := func(batch []dynamicQualityJob) *physicalDNSBatchPrefetch {
		switch reads.Add(1) {
		case 1:
			return first
		case 2:
			close(nextStarted)
			<-ctx.Done()
			close(nextFinished)
		default:
			t.Error("prefetched past the next chunk")
		}
		return nil
	}
	processDNSBatches(ctx, work, prefetch, func(batch []dynamicQualityJob, answers *physicalDNSBatchPrefetch) {
		if captures.Add(1) != 1 || answers != first || &batch[0] != &work[0] {
			t.Error("wrong batch or answer")
		}
		select {
		case <-nextStarted:
			cancel()
		case <-ctx.Done():
			t.Error("verification blocked the next DNS read")
		}
	})
	select {
	case <-nextFinished:
	default:
		t.Error("returned before the next read stopped")
	}
	if reads.Load() != 2 || captures.Load() != 1 {
		t.Fatalf("reads=%d captures=%d", reads.Load(), captures.Load())
	}
}

func TestDNSBatchMaintainsReceiptOrderAndBoundsLookahead(t *testing.T) {
	work := make([]dynamicQualityJob, 5*physicalDNSBatchChunkSize+1)
	var reads, captured atomic.Int32
	answers := make([]physicalDNSBatchPrefetch, 6)
	prefetch := func(batch []dynamicQualityJob) *physicalDNSBatchPrefetch {
		i := reads.Add(1) - 1
		if i > captured.Load()+1 {
			t.Error("more than one batch prefetched ahead")
		}
		return &answers[i]
	}
	processDNSBatches(context.Background(), work, prefetch, func(batch []dynamicQualityJob, a *physicalDNSBatchPrefetch) {
		i := captured.Load()
		if a != &answers[i] || &batch[0] != &work[i*physicalDNSBatchChunkSize] {
			t.Error("mixed receipts from different chunks")
		}
		captured.Add(1)
	})
	if reads.Load() != 6 || captured.Load() != 6 {
		t.Fatalf("reads=%d captures=%d", reads.Load(), captured.Load())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	processDNSBatches(ctx, work, nil, nil)
	processDNSBatches(context.Background(), nil, nil, nil)
}
