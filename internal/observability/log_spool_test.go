package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func privateLogSpoolDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "spool")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestLogSpoolAcknowledgesDurableFIFOAndReplaysAfterRestart(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	first, second := []byte(`{"line":"first"}`), []byte(`{"line":"second"}`)
	if err := spool.append(first); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(second); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("a second process acquired the single-writer spool")
	}
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}

	spool, err = openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	receipt, payload, err := spool.head()
	if err != nil || !reflect.DeepEqual(payload, first) {
		t.Fatalf("first durable batch: %q %v", payload, err)
	}
	if err := spool.ack("another-batch.batch"); !errors.Is(err, errLogSpoolReceipt) {
		t.Fatalf("wrong receipt advanced journal: %v", err)
	}
	if err := spool.ack(receipt); err != nil {
		t.Fatal(err)
	}
	receipt, payload, err = spool.head()
	if err != nil || !reflect.DeepEqual(payload, second) {
		t.Fatalf("second durable batch: %q %v", payload, err)
	}
	if err := spool.ack(receipt); err != nil {
		t.Fatal(err)
	}
	if receipt, payload, err := spool.head(); err != nil || receipt != "" || payload != nil || len(spool.batch) != 0 || spool.bytes != 0 {
		t.Fatalf("drained spool still contains data: %q %q %v", receipt, payload, err)
	}
}

func TestLogSpoolFullNeverEvictsAndAcknowledgementReleasesExactCapacity(t *testing.T) {
	dir := privateLogSpoolDir(t)
	payload := []byte(`{"ok":true}`)
	frameSize := int64(len(payload) + logSpoolFrameOverhead)
	spool, err := openLogSpool(dir, 2*frameSize)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); !errors.Is(err, errLogSpoolFull) {
		t.Fatalf("full spool did not apply backpressure: %v", err)
	}
	head, _, err := spool.head()
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.ack(head); err != nil {
		t.Fatal(err)
	}
	if err := spool.append(payload); err != nil {
		t.Fatalf("acknowledgement did not release bounded storage: %v", err)
	}
	if len(spool.batch) != 2 {
		t.Fatalf("full spool silently evicted data: %d batches", len(spool.batch))
	}
}

func TestLogSpoolKeepsSourceDataForAmbiguousDownstreamAck(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"line":"retry after process death"}`)
	if err := spool.append(payload); err != nil {
		t.Fatal(err)
	}
	firstReceipt, firstPayload, err := spool.head()
	if err != nil || firstReceipt == "" || string(firstPayload) != string(payload) {
		t.Fatalf("initial send snapshot: %q %q %v", firstReceipt, firstPayload, err)
	}
	// A crash before ack means the remote write may have succeeded. Reopen
	// retains the same batch and receipt, enabling at-least-once replay.
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	spool, err = openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	secondReceipt, secondPayload, err := spool.head()
	if err != nil || secondReceipt != firstReceipt || string(secondPayload) != string(payload) {
		t.Fatalf("ambiguous downstream result lost batch: %q %q %v", secondReceipt, secondPayload, err)
	}
}

func TestLogSpoolRejectsCorruptCommittedBatchAndNonPrivateDirectory(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]byte(`{"line":"protected"}`)); err != nil {
		t.Fatal(err)
	}
	name := spool.batch[0].receipt
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file, []byte("truncated"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("corrupt committed data must block startup, not be silently dropped")
	}
}

func TestLogSpoolRemovesUncommittedScratchAndRejectsSequenceGap(t *testing.T) {
	dir := privateLogSpoolDir(t)
	if err := os.WriteFile(filepath.Join(dir, logSpoolScratch), []byte("uncommitted"), 0600); err != nil {
		t.Fatal(err)
	}
	spool, err := openLogSpool(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, logSpoolScratch)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an uncommitted scratch frame survived recovery", err)
	}
	if err := spool.append([]byte(`{"line":"one"}`)); err != nil {
		t.Fatal(err)
	}
	if err := spool.append([]byte(`{"line":"two"}`)); err != nil {
		t.Fatal(err)
	}
	name := spool.batch[1].receipt
	if err := spool.close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, name), filepath.Join(dir, "00000000000000000004-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.batch")); err != nil {
		t.Fatal(err)
	}
	if _, err := openLogSpool(dir, 256); err == nil {
		t.Fatal("non-contiguous committed journal must fail closed")
	}
}

func TestLogSpoolRejectsInvalidPayloadAndByteBudget(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, logSpoolFrameOverhead+4)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	if err := spool.append([]byte("not JSON")); err == nil {
		t.Fatal("invalid JSON entered the durable queue")
	}
	if err := spool.append([]byte(`{"line":"long"}`)); !errors.Is(err, errLogSpoolFull) {
		t.Fatalf("byte cap was not enforced: %v", err)
	}
	if len(spool.batch) != 0 || spool.bytes != 0 {
		t.Fatal("rejected batch changed the spool frontier")
	}
}

func TestLogSpoolWaitsForAllBackendReceiptsBeforeReleasingBatch(t *testing.T) {
	dir := privateLogSpoolDir(t)
	spool, err := openLogSpool(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	events := []Event{{Source: "fixture-tenant-1", Kind: EventKindLog, Message: "one"},
		{Source: "fixture-tenant-2", Kind: EventKindLog, Message: "two"}}
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	if err := spool.append(raw); err != nil {
		t.Fatal(err)
	}
	first, _, err := spool.head()
	if err != nil || first == "" {
		t.Fatal("missing committed batch", err)
	}
	unavailable := errors.New("backend receipt unavailable")
	for _, outcome := range []error{unavailable, nil} {
		sent, err := spool.deliverOne(t.Context(), func(ctx context.Context, got []Event) error {
			if !reflect.DeepEqual(got, events) || ctx.Err() != nil {
				t.Fatalf("drain changed event order or content: %+v", got)
			}
			return outcome
		})
		if sent != (outcome == nil) || !errors.Is(err, outcome) {
			t.Fatalf("unexpected delivery result: %v %v", sent, err)
		}
		if outcome != nil {
			after, _, err := spool.head()
			if err != nil || after != first {
				t.Fatal("failure released an unacknowledged batch", err)
			}
		}
	}
	if got, _, err := spool.head(); got != "" || err != nil {
		t.Fatalf("confirmed batch stayed in spool: %q %v", got, err)
	}
}

func TestDrainOnlyDoesNotCreateMissingJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing")
	p := NewPipeline(Config{
		KubernetesLogSpoolDrainOnly: true, KubernetesLogSpoolDirectory: path, KubernetesLogSpoolMaxBytes: 8 << 20,
	}, nil)
	if err := p.acquireLogSpool(); err == nil || p.logSpool.Load() != nil {
		t.Fatal("drain-only mode acquired a missing journal")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("drain-only mode created a missing journal: %v", err)
	}
}

func TestLogSpoolFencedCollectorReleasesJournalToSuccessor(t *testing.T) {
	for _, failure := range []string{"successor acquired Lease", "API partition", "renewal conflict", "Lease deleted during renewal"} {
		t.Run(failure, func(t *testing.T) {
			lease := &checkpointLeaseAPI{}
			now := time.Now()
			dir := privateLogSpoolDir(t)
			collector := func() *kubernetesLogCollector {
				p := NewPipeline(Config{KubernetesLogSpoolDirectory: dir, KubernetesLogSpoolMaxBytes: 4096}, nil)
				t.Cleanup(func() { _ = p.releaseLogSpool() })
				return &kubernetesLogCollector{pipeline: p, checkpoint: checkpointStore(t, lease), clock: func() time.Time { return now }}
			}
			old, successor := collector(), collector()
			if _, acquired, err := old.acquireLogCollection(t.Context()); err != nil || !acquired {
				t.Fatal(acquired, err)
			}
			journal := old.pipeline.logSpool.Load()
			if err := journal.append([]byte(`[{"message":"retain"}]`)); err != nil {
				t.Fatal(err)
			}
			receipt, payload, err := journal.head()
			if err != nil || receipt == "" {
				t.Fatal("no recorded batch", err)
			}
			if failure == "API partition" {
				lease.err = errors.New("API unavailable")
				now = now.Add(10 * time.Second)
				if _, _, err := old.acquireLogCollection(t.Context()); err == nil || old.pipeline.logSpool.Load() != journal {
					t.Fatal("transient outage revoked nonexpired ownership", err)
				}
			}
			now = now.Add(61 * time.Second)
			switch failure {
			case "renewal conflict":
				lease.updateErr = apierrors.NewConflict(schema.GroupResource{Resource: "leases"}, "cursor", errors.New("stale renewal"))
			case "Lease deleted during renewal":
				lease.updateErr = apierrors.NewNotFound(schema.GroupResource{Resource: "leases"}, "cursor")
			case "successor acquired Lease":
				if _, acquired, err := successor.acquireLogCollection(t.Context()); !acquired || err == nil {
					t.Fatal("successor should own Lease but not the open journal yet", acquired, err)
				}
			}
			if _, acquired, err := old.acquireLogCollection(t.Context()); acquired || err == nil || old.pipeline.logSpool.Load() != nil {
				t.Fatal("fenced collector still holds the journal", acquired, err)
			}
			lease.err = nil
			lease.updateErr = nil
			if _, acquired, err := successor.acquireLogCollection(t.Context()); err != nil || !acquired {
				t.Fatal("successor could not acquire retained journal", acquired, err)
			}
			if err := journal.ack(receipt); !errors.Is(err, os.ErrClosed) {
				t.Fatal("late predecessor could acknowledge retained journal", err)
			}
			gotReceipt, gotPayload, err := successor.pipeline.logSpool.Load().head()
			if err != nil || gotReceipt != receipt || string(gotPayload) != string(payload) {
				t.Fatal("handoff lost the pending batch", err)
			}
		})
	}
}

func TestNodeLogSpoolReplaysRedactedBatchAfterRestart(t *testing.T) {
	dir := privateLogSpoolDir(t)
	var accepting atomic.Bool
	var attempts atomic.Int64
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if !accepting.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()

	cfg := Config{
		Enabled: true, LokiURL: sink.URL, BatchSize: 1, RetryMaxAttempts: 1,
		KubernetesLogSpoolDirectory: dir, KubernetesLogSpoolMaxBytes: 8 << 20, KubernetesLogSpoolWrite: true,
	}
	// Run only the same workers as Start, with a synthetic CRI source and
	// without in-cluster credentials or any production backend.
	start := func() *Pipeline {
		p := NewPipeline(cfg, nil)
		p.logSpoolWake = make(chan struct{}, 1)
		if cfg.KubernetesLogSpoolWrite {
			p.logSpoolQueue = make(chan queuedEvent, cfg.BatchSize)
		}
		p.ctx, p.cancel = context.WithCancel(t.Context())
		p.running = true
		p.wg.Add(2)
		go p.runBatchExporter()
		go p.runLogSpoolDrain()
		if p.logSpoolQueue != nil {
			p.wg.Add(1)
			go p.runLogSpoolWriter()
		}
		if err := p.acquireLogSpool(); err != nil {
			t.Fatal(err)
		}
		return p
	}
	stop := func(p *Pipeline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := p.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	await := func(pred func() bool) {
		t.Helper()
		timeout := time.NewTimer(5 * time.Second)
		defer timeout.Stop()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for !pred() {
			select {
			case <-tick.C:
			case <-timeout.C:
				t.Fatal("log spool transition did not converge")
			}
		}
	}

	first := start()
	t.Cleanup(func() { stop(first) })
	tracker := &logDeliveryTracker{}
	ts := time.Now()
	if !first.ingestLogLineWithTransport(t.Context(), "fixture/source", "node log",
		map[string]string{"tenant_id": "fixture-tenant", "password": "do-not-store"}, ts, true, nil, tracker.begin("fixture", ts), true) {
		t.Fatal("local record not admitted")
	}
	await(func() bool { return tracker.sourceDelivered("fixture") && attempts.Load() > 0 })
	_, payload, err := first.logSpool.Load().head()
	if err != nil {
		t.Fatal(err)
	}
	var events []Event
	if err := json.Unmarshal(payload, &events); err != nil || len(events) != 1 || events[0].Attributes["password"] != "" ||
		events[0].Attributes["tenant_id"] != "fixture-tenant" || events[0].Message != "node log" {
		t.Fatalf("spool must retain the sanitized event and its tenant (count=%d, error=%v)", len(events), err)
	}
	if first.exported.Load() != 0 || first.logSpoolPersistedLines.Load() != 1 || first.logSpoolConfirmedLines.Load() != 0 {
		t.Fatal("journal admission was reported as downstream delivery")
	}
	stop(first)

	accepting.Store(true)
	cfg.KubernetesLogSpoolWrite = false // rollback still drains durable records
	second := start()
	defer stop(second)
	await(func() bool {
		return second.exported.Load() == 1 && second.logSpoolConfirmedLines.Load() == 1 && second.logSpoolPendingBatches.Load() == 0
	})
	if second.logSpoolPersistedLines.Load() != 0 {
		t.Fatal("replaying a predecessor's batch must not count as a new persist")
	}
}
