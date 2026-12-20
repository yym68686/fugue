package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/edgetransfer"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"fugue/internal/testkit"
)

func TestEventLostGrantCannotPinDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _, _ := fixtureEventPlane(t)
		p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
		if err := p.setReceipts(filepath.Join(t.TempDir(), "receipts")); err != nil {
			t.Fatal(err)
		}
		// A successful Write doesn't prove the proxy consumed the response.
		// Drop it completely, without delivering a cancellation to the handler.
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("POST", "/grant", strings.NewReader(streamRequest)))
		if w.Code != 200 || p.stopAdmission() != 1 {
			t.Fatal("missing reserved request during drain")
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if n := p.stopAdmission(); n != 0 {
			t.Fatalf("lost grant reply pinned %d request(s) during drain", n)
		}
		checkFlowDrained(t, &p.service.flows)
		if p.service.metrics.proxyObservations != 0 {
			t.Fatal("undispatched reservation generated an origin observation")
		}
		rows := testkit.Must(os.ReadFile(p.receipts.path))(t)
		if strings.Count(string(rows), "\n") != 2 || !strings.Contains(string(rows), `"phase":"withdrawn"`) {
			t.Fatalf("expected pending then withdrawn, got %s", rows)
		}
	})
}

func TestEventClaimOwnership(t *testing.T) {
	for _, outcome := range []string{"cancel-before-claim", "revoked", "expired", "drain", "lost-claim-reply", "long-stream"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, _, _ := fixtureEventPlane(t)
				p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
				token, status := p.admit(t.Context(), streamRequest)
				if status != 200 || !relayValidID(token) {
					t.Fatal("reservation must return only a transaction identifier")
				}
				withdraw := token + " withdrawn 0 0"
				switch outcome {
				case "cancel-before-claim":
					if !p.receipt(withdraw) {
						t.Fatal("lost withdrawal before delayed claim")
					}
				case "revoked":
					p.suspendDirect()
				case "expired":
					time.Sleep(offerLifetime)
				case "drain":
					p.stopAdmission()
				case "lost-claim-reply", "long-stream":
					if p.claim(token) == "" {
						t.Fatal("current offer could not be claimed")
					}
					if p.claim(token) != "" {
						t.Fatal("claim replayed")
					}
					time.Sleep(time.Minute)
					synctest.Wait()
					if p.stopAdmission() != 1 {
						t.Fatal("reservation timeout released an owned stream")
					}
					if outcome == "long-stream" {
						if !p.receipt(token+" upload 256 0") || p.receipt(withdraw) || !p.receipt(token+" abort 256 42") {
							t.Fatal("a used grant must require actual transfer counters")
						}
						checkFlowDrained(t, &p.service.flows)
						return
					}
				}
				if p.claim(token) != "" {
					t.Fatal("invalid offer authorized a new dispatch")
				}
				if !p.receipt(withdraw) || !p.receipt(withdraw) || p.stopAdmission() != 0 {
					t.Fatal("withdrawal must settle exactly once")
				}
				checkFlowDrained(t, &p.service.flows)
				if p.service.metrics.proxyObservations != 0 {
					t.Fatal("unused offer counted as an origin attempt")
				}
			})
		})
	}
}

func TestEventDrainCountsWorkerRequestOnce(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	clear(p.pools)
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	var active int
	p.service.proxyBase = roundTripFunc(func(*http.Request) (*http.Response, error) {
		active = p.stopAdmission()
		return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody}, nil
	})
	r := httptest.NewRequest("GET", "/v1/tasks", nil)
	r.Host = "app.example.test"
	r.Header.Set("X-Fugue-Edge-Route-Host", r.Host)
	r.Header.Set("X-Forwarded-For", "192.0.2.1")
	r.Header.Set(edgeClientRemoteAddrHeader, "192.0.2.1:12345")
	r.Header.Set(edgeClientProtocolHeader, "HTTP/2.0")
	w := httptest.NewRecorder()
	p.serveWorker(w, r)
	if left := p.stopAdmission(); w.Code != 204 || active != 1 || left != 0 {
		t.Fatalf("status %d, counted %d during dispatch and %d after completion", w.Code, active, left)
	}
}

func TestEventExpirySettlesBeforeWithdrawalReplay(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	testkit.NoErr(t, p.setReceipts(filepath.Join(t.TempDir(), "receipts")))
	key, code := p.admit(t.Context(), streamRequest)
	if code != http.StatusOK {
		t.Fatal("expected a pending offer")
	}
	// Hold the journal across exactly the point where a lost offer expires.
	// The proxy must not receive a successful replay while the write is pending.
	p.receipts.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.expireOffer(key)
	}()
	deadline := time.Now().Add(2 * time.Second)
	pending := false
	for time.Now().Before(deadline) {
		p.mu.Lock()
		st := p.active[key]
		pending = st != nil && st.canceled
		p.mu.Unlock()
		if pending || st == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !pending || p.stopAdmission() != 1 {
		t.Error("a blocked withdrawal disappeared from the drain observation")
	}
	if p.receiptMu.TryLock() {
		p.receiptMu.Unlock()
		t.Error("a concurrent proxy receipt can overtake expiry")
	}
	p.receipts.mu.Unlock()
	<-done
	if !p.receipt(key+" withdrawn 0 0") || p.stopAdmission() != 0 {
		t.Fatal("a settled cancellation did not replay cleanly")
	}
	checkFlowDrained(t, &p.service.flows)
	raw := testkit.Must(os.ReadFile(p.receipts.path))(t)
	if strings.Count(string(raw), `"phase":"withdrawn"`) != 1 {
		t.Fatal("lost or duplicated terminal receipt")
	}
}

func TestEventUnclaimedWithdrawalSurvivesReceiptFailure(t *testing.T) {
	for _, failure := range []string{"invalid-batch", "disk-full"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, _, _ := fixtureEventPlane(t)
				p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
				testkit.NoErr(t, p.setReceipts(filepath.Join(t.TempDir(), "receipts")))
				key, code := p.admit(t.Context(), streamRequest)
				if code != http.StatusOK {
					t.Fatal("expected a pending offer")
				}
				msg := key + " withdrawn 0 0"
				used := p.receipts.used
				if failure == "invalid-batch" {
					msg += "\nmalformed"
				} else {
					p.receipts.used = journalLimit
				}
				if p.receipt(msg) {
					t.Fatal("acknowledged an invalid or uncommitted receipt")
				}
				p.receipts.used = used
				if p.claim(key) != "" {
					t.Fatal("late claim dispatched a canceled offer")
				}
				if p.receipt(key + " headers 200 0") {
					t.Error("an unclaimed offer accepted an origin observation")
				}
				time.Sleep(offerLifetime)
				synctest.Wait()
				if n := p.stopAdmission(); n != 0 {
					t.Fatalf("lost cancellation pinned %d requests after expiry", n)
				}
				checkFlowDrained(t, &p.service.flows)
				if !p.receipt(key+" withdrawn 0 0") || p.service.metrics.proxyObservations != 0 {
					t.Fatal("replayed cancellation created an origin attempt")
				}
				raw := testkit.Must(os.ReadFile(p.receipts.path))(t)
				if strings.Count(string(raw), "\n") != 2 || strings.Count(string(raw), `"phase":"withdrawn"`) != 1 {
					t.Fatal("expected pending and one durable withdrawal after expiry")
				}
			})
		})
	}
}

func TestEventDurableReceipts(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	dir := filepath.Join(t.TempDir(), "receipts")
	if err := p.setReceipts(dir); err != nil {
		t.Fatal(err)
	}
	key := claimTestStream(t, p)
	read := func() eventUsage {
		t.Helper()
		var u eventUsage
		for _, name := range testkit.Must(filepath.Glob(dir + "/*.wal"))(t) {
			raw := testkit.Must(os.ReadFile(name))(t)
			for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
				checksum, data, ok := strings.Cut(line, " ")
				if !ok || eventHash([]byte(data)) != checksum {
					t.Fatal("corrupt transaction")
				}
				var batch []eventUsage
				if err := json.Unmarshal([]byte(data), &batch); err != nil {
					t.Fatal(err)
				}
				for _, item := range batch {
					if item.Transaction != key || item.Tenant != "t" || item.Release != "release-a" {
						t.Fatalf("unexpected receipt %+v", item)
					}
					if item.Updated.After(u.Updated) {
						u = item
					}
				}
			}
		}
		return u
	}
	if u := read(); u.Phase != "pending" || u.RequestForwarded != 0 {
		t.Fatal(u)
	}
	if !p.receipt(key + " upload 256 0") {
		t.Fatal("upload receipt failed")
	}
	if u := read(); u.Phase != "uploaded" || u.RequestForwarded != 256 {
		t.Fatal(u)
	}
	if err := os.Rename(dir, dir+".unmounted"); err != nil {
		t.Fatal(err)
	}
	if p.receipt(key+" ok 256 1000") || p.service.activeProxyRequests != 1 {
		t.Fatal("lost an uncommitted receipt")
	}
	if _, code := p.admit(t.Context(), streamRequest); code != 503 {
		t.Fatal("admitted without a durable outbox")
	}
	if err := os.Rename(dir+".unmounted", dir); err != nil {
		t.Fatal(err)
	}
	if !p.receipt(key+" headers 200 0") || !p.receipt(key+" ok 256 1000") {
		t.Fatal("unable to settle after storage recovery")
	}
	closed := read()
	if closed.Phase != "ok" || closed.ResponseForwarded != 1000 || closed.HTTPStatus != 200 {
		t.Fatal(closed)
	}
	if !p.receipt(key+" abort 0 0") || read() != closed {
		t.Fatal("a duplicate changed the terminal state")
	}
	checkFlowDrained(t, &p.service.flows)
}

func TestHostMixedFlowBudgets(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	flows := &p.service.flows
	flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	normal := testkit.Must(flows.acquireRequest(t.Context(), "t", flowRequest{bytes: edgeLargeUploadBytes}))(t)
	if flows.activeBytes != edgeLargeUploadBytes+eventBufferBytes {
		t.Fatalf("Worker upload must also reserve the proxy buffer, got %d bytes", flows.activeBytes)
	}
	token := claimTestStream(t, p)
	normal.uploadDone()
	if !p.receipt(token + " upload 256 0") {
		t.Fatal("direct upload completion")
	}
	if flows.activeBytes != edgeFlowWorkingSet+2*eventBufferBytes {
		t.Fatalf("both responses need a proxy buffer, only one needs a Worker, got %d bytes", flows.activeBytes)
	}
	normal.finish()
	if flows.activeBytes != eventBufferBytes {
		t.Fatalf("only the direct response should remain, got %d bytes", flows.activeBytes)
	}
	if !p.receipt(token + " abort 256 0") {
		t.Fatal("cancel")
	}
	checkFlowDrained(t, flows)
}

func TestEventOutboxReplayAckLossAndInterruptedWrite(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	dir := filepath.Join(t.TempDir(), "outbox")
	testkit.NoErr(t, p.setReceipts(dir))
	var mu sync.Mutex
	var received [][]byte
	core := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/edge/transfer-receipts" || r.URL.Query().Get("token") != "node-only" {
			t.Error("unexpected replay target")
			w.WriteHeader(403)
			return
		}
		data, err := io.ReadAll(r.Body)
		var batch edgetransfer.Batch
		if err != nil || json.Unmarshal(data, &batch) != nil || !batch.Valid() || len(batch.Receipts) != 1 || batch.Receipts[0].Phase != "ok" {
			t.Error("invalid replay metadata")
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		received = append(received, data)
		ack := eventHash(data)
		if len(received) == 1 {
			ack = eventHash(nil)
		}
		_ = json.NewEncoder(w).Encode(edgetransfer.Ack{Digest: ack})
	}))
	defer core.Close()
	s.Config.APIURL, s.Config.EdgeToken, s.HTTPClient = core.URL, "node-only", core.Client()
	if s.Config.EdgeGroupID == "" {
		s.Config.EdgeGroupID = "group"
	}
	token := claimTestStream(t, p)
	if !p.receipt(token + " upload 256 0\n" + token + " headers 200 0\n" + token + " ok 256 321") {
		t.Fatal("terminal batch rejected")
	}
	j := p.receipts
	if err := j.deliver(t.Context(), s); !errors.Is(err, errDeferred) || j.used == 0 {
		t.Fatalf("lost acknowledgement discarded segment: %v", err)
	}
	testkit.NoErr(t, p.setReceipts(dir))
	if p.receipts.used != j.used {
		t.Fatal("restart lost outstanding transactions")
	}
	testkit.NoErr(t, p.receipts.deliver(t.Context(), s))
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 || string(received[0]) != string(received[1]) || p.receipts.used != 0 {
		t.Fatal("terminal transaction did not replay identically")
	}
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "batch-crash.wal"), []byte("unfinished"), 0600))
	testkit.NoErr(t, p.setReceipts(dir))
	if err := p.receipts.deliver(t.Context(), s); !errors.Is(err, errReview) {
		t.Fatal("torn segment was acknowledged")
	}
	if _, err := os.Stat(filepath.Join(dir, "batch-crash.wal.review")); err != nil {
		t.Fatal(err)
	}
	p.receipts.used = journalLimit * 3 / 4
	if _, code := p.admit(t.Context(), streamRequest); code != 503 {
		t.Fatal("reserved terminal space consumed by new admission")
	}
	checkFlowDrained(t, &s.flows)
}

func TestEventAdmissionSharesSyncAndRejectsLostCaller(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	dir := filepath.Join(t.TempDir(), "outbox")
	testkit.NoErr(t, p.setReceipts(dir))
	j := p.receipts
	// Suspend only the disk writer. All callers must wait for their own sync.
	j.writing.Lock()
	const n = 96
	results := make(chan error, n)
	for i := range n {
		go func() { results <- j.reserve(eventUsage{Phase: "pending", Transaction: fmt.Sprintf("%032x", i)}) }()
	}
	wait := func(want int) {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			j.queued.Lock()
			got := 0
			if j.pending != nil {
				got = len(j.pending.records)
			}
			j.queued.Unlock()
			if got == want {
				return
			}
			time.Sleep(time.Millisecond)
		}
		j.writing.Unlock()
		t.Fatalf("failed to queue %d writes", want)
	}
	wait(n)
	if len(results) != 0 {
		t.Fatal("unsynced grants returned")
	}
	j.writing.Unlock()
	for range n {
		testkit.NoErr(t, <-results)
	}
	body := testkit.Must(os.ReadFile(j.path))(t)
	if strings.Count(string(body), "\n") != 1 {
		t.Fatal("slow storage amplified admission I/O")
	}
	j.writing.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	code := make(chan int, 1)
	go func() { _, status := p.admit(ctx, streamRequest); code <- status }()
	wait(1)
	if n := p.stopAdmission(); n != 1 {
		t.Errorf("drain counted %d requests while the grant was waiting on disk, want 1", n)
	}
	cancel()
	j.writing.Unlock()
	if <-code != 503 || len(p.active) != 0 || p.stopAdmission() != 0 {
		t.Fatal("lost admission retained a stream")
	}
	checkFlowDrained(t, &p.service.flows)
}

func TestEventProgressCheckpointsBatchAcrossReads(t *testing.T) {
	frames := make(chan string)
	done := make(chan []string, 1)
	go func() { done <- progressBatch("first", frames) }()
	// An unbuffered transfer requires the consumer to stay around for
	// another read. A nonblocking drain alone syncs each frame separately.
	select {
	case frames <- "second":
	case <-done:
		t.Fatal("checkpoint flushed before a second read")
	case <-time.After(time.Second):
		t.Fatal("consumer did not read progress")
	}
	close(frames)
	if got := <-done; len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Fatal(got)
	}
	burst := make(chan string, 80)
	for range cap(burst) {
		burst <- "frame"
	}
	if got := progressBatch("start", burst); len(got) != 64 || len(burst) != 17 {
		t.Fatal("unbounded progress batch")
	}
}
