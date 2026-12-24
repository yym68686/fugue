package edge

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/edgetransfer"
	"fugue/internal/model"
)

func TestPairedResponseCodes(t *testing.T) {
	g, seed, records := testHostFact(t)
	peer := config.EdgeConfig{EdgeID: g.peer, EdgeGroupID: dispatchGroup}
	seed.Canceled, seed.OriginFailed, seed.BufferFailed = false, false, false
	seed.Proxied, seed.Connected, seed.WroteRequest = true, true, true
	seed.ServiceOutcome = "service"
	var batch []hostRequestFact
	for _, code := range []int{99, 200, 499, 500, 599, 600, 763, 999, 1000} {
		f := seed
		f.ID = "sample-" + strconv.Itoa(code)
		f.Status = code
		batch = append(batch, f)
		row := f.fields(g.factsIn.scope.Load(), peer, time.Now())
		if code < 100 || code > 999 {
			if row != nil {
				t.Errorf("accepted non-wire status %d", code)
			}
			continue
		}
		if row == nil {
			t.Errorf("lost status %d", code)
			continue
		}
		if row["status_code"] != code {
			t.Errorf("recorded %v instead of %d", row["status_code"], code)
		}
		if code >= 600 && row["platform_error_class"] != model.PlatformErrorClassEvidenceUnknown {
			t.Errorf("nonstandard status %d attributed to %v", code, row["platform_error_class"])
		}
		if code >= 500 && code <= 599 && row["platform_error_class"] != model.PlatformErrorClassOriginConnectedApp5xx {
			t.Errorf("verified Service response %d lost its attribution", code)
		}
	}
	encoded, err := json.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	stream := new(factSender)
	stream.session.Store(&g.factsIn.session)
	tr := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		g.receiveFacts(w, r)
		return w.Result(), nil
	})
	accepted := stream.deliver(t.Context(), g, tr, encoded, len(batch))
	if accepted != 7 || bytes.Count(records.Bytes(), []byte("\n")) != 7 {
		t.Errorf("got %d accepted, %d logged, want 7 three-digit observations", accepted, bytes.Count(records.Bytes(), []byte("\n")))
	}
}

func TestNonstandardHeaderDoesNotStallReceiptBatch(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	dir := filepath.Join(t.TempDir(), "outbox")
	mustNoErr(t, p.setReceipts(dir))
	var logs bytes.Buffer
	s.Logger.SetOutput(&logs)
	first, second := claimTestStream(t, p), claimTestStream(t, p)
	for _, invalid := range []string{"199 0", "1000 0", "200 1"} {
		if p.receipt(second+" headers 200 0\n"+first+" headers "+invalid) ||
			p.active[second].status != 0 || p.active[first].status != 0 {
			t.Fatalf("invalid header %q partially committed a batch", invalid)
		}
	}
	batch := first + " headers 701 0\n" + second + " headers 200 0\n" +
		first + " upload 256 0\n" + second + " upload 256 0\n" +
		first + " ok 256 8\n" + second + " ok 256 5"
	if !p.receipt(batch) || !p.receipt(batch) {
		t.Fatal("mixed completions or their replay were rejected")
	}
	checkFlowDrained(t, &s.flows)
	if s.metrics.proxyObservations != 2 || s.activeProxyRequests != 0 {
		t.Fatal("the same streams must complete exactly once")
	}
	var rows []map[string]any
	for _, line := range bytes.Split(logs.Bytes(), []byte("\n")) {
		var row map[string]any
		if json.Unmarshal(line, &row) == nil && row["event_type"] == "request_fact" {
			rows = append(rows, row)
		}
	}
	if len(rows) != 2 {
		t.Fatalf("got %d local facts, want 2", len(rows))
	}
	if rows[0]["status_code"] == float64(200) {
		rows[0], rows[1] = rows[1], rows[0]
	}
	if rows[0]["status_code"] != float64(701) || rows[0]["platform_error_class"] != model.PlatformErrorClassEvidenceUnknown ||
		rows[0]["error_type"] != "nonstandard_status" || rows[1]["status_code"] != float64(200) {
		t.Fatal("lost raw response or attributed a nonstandard code to the application")
	}

	// Reopen the WAL and deliver it through the real receiver contract.
	var received []edgetransfer.Receipt
	s.Config.APIURL = "https://example.test"
	s.HTTPClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		data, err := io.ReadAll(r.Body)
		mustNoErr(t, err)
		var b edgetransfer.Batch
		mustNoErr(t, json.Unmarshal(data, &b))
		if !b.Valid() {
			t.Fatal("invalid durable transfer receipt")
		}
		received = append(received, b.Receipts...)
		body, err := json.Marshal(edgetransfer.Ack{Digest: eventHash(data)})
		mustNoErr(t, err)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})}
	mustNoErr(t, p.setReceipts(dir))
	mustNoErr(t, p.receipts.deliver(t.Context(), s))
	if len(received) != 2 || p.receipts.used != 0 {
		t.Fatalf("got %d durable transactions, %d bytes pending", len(received), p.receipts.used)
	}
	for _, item := range received {
		if item.Phase != "ok" || item.RequestForwarded != 256 || item.Tenant != "t" || item.Release != "release-a" {
			t.Fatalf("unexpected transaction %+v", item)
		}
		switch item.Transaction {
		case first:
			if item.HTTPStatus != 0 || item.ResponseForwarded != 8 {
				t.Fatal("unknown status must preserve transferred bytes")
			}
			item.HTTPStatus = 701
			if item.Valid() {
				t.Fatal("nonstandard code entered transfer protocol")
			}
		case second:
			if item.HTTPStatus != 200 || item.ResponseForwarded != 5 {
				t.Fatal("adjacent transaction changed")
			}
		default:
			t.Fatal("unknown transaction")
		}
	}
}
