package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/yaml"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/testkit"
)

// The log collector sees ordinary request facts from the receiving Worker.
type receivedFactLines chan []byte

func (lines receivedFactLines) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"event_type":"request_fact"`)) {
		select {
		case lines <- bytes.Clone(p):
		default:
			return 0, io.ErrShortWrite
		}
	}
	return len(p), nil
}

func (lines receivedFactLines) check(t *testing.T, host, release, method string) {
	t.Helper()
	select {
	case line := <-lines:
		var fields, summary map[string]any
		mustNoErr(t, json.Unmarshal(line, &fields))
		mustNoErr(t, json.Unmarshal([]byte(fields["summary_json"].(string)), &summary))
		if fields["edge_id"] != "worker-b" || fields["edge_group_id"] != dispatchGroup || fields["app_id"] != "app" || fields["tenant_id"] != "tenant" ||
			fields["hostname"] != host || fields["method"] != method || fields["status_code"] != 200.0 || fields["release_id"] != release || fields["release_epoch"] != "" || fields["slot"] != "" {
			t.Fatalf("unbound or misattributed fact: %s", line)
		}
		wantProtocol := "unknown"
		if method == "POST" {
			wantProtocol = "HTTP/2.0"
		}
		if summary["protocol"] != wantProtocol || summary["host_completed_at"] == nil || summary["edge_request_id"] == "" || summary["request_source"] != "external" || summary["path"] != "" || summary["client_ip"] != "" || bytes.Contains(line, []byte("exactly-once")) {
			t.Fatalf("incomplete or overbroad diagnostic projection: %s", line)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("paired receiver did not persist the expected request log")
	}
}

func testHostFact(t *testing.T) (*serviceGateway, hostRequestFact, *bytes.Buffer) {
	t.Helper()
	b := dispatchBundle(t, 1, false, "first", dispatchService)
	var buf bytes.Buffer
	s := NewService(config.EdgeConfig{EdgeID: "receiver", EdgeGroupID: dispatchGroup}, log.New(&buf, "", 0))
	s.recordSyncSuccessWithPublication(b, "", time.Now(), false, dispatchMetadata(b))
	g := &serviceGateway{service: s, peer: "worker-b", projection: &routeProjection{authority: "paired.example.test"}, factsIn: newFactReceiver()}
	idx := s.currentRouteIndex()
	g.factsIn.scope.Store(&factScope{routes: idx})
	r := idx.byHost[dispatchHost][0].route
	o := edgeProxyObservation{StatusCode: 499, Protocol: "HTTP/3.0", Route: edgeRouteWithUpstream(r, r.Upstreams[0]), ReleaseID: "first", BundleVersion: b.Version,
		EdgeRequestID: "generated-id", Method: "POST", RequestBytes: 200, RequestBodyReadBytes: 100, RequestBodyBuffered: true,
		RequestBodyBuffer: time.Minute, BodyReadBlock: time.Minute, FinalReadWait: 58 * time.Second, Duration: time.Minute, MaxReadGap: 2 * time.Second, ClientCanceled: true,
		Path: "/confidential-path", ClientIP: "192.0.2.1", ClientRemoteAddr: "192.0.2.1:1234", UpstreamError: "sensitive-error", RequestID: "client-supplied-id"}
	return g, hostFactFor(o), &buf
}

func TestFactAcknowledgmentIsBoundToContentAndOneReceiver(t *testing.T) {
	g, f, buf := testHostFact(t)
	data := testkit.Must(json.Marshal([]hostRequestFact{f}))(t)
	for _, term := range []string{"confidential-path", "192.0.2.1", "sensitive-error", "client-supplied-id", dispatchService} {
		if bytes.Contains(data, []byte(term)) {
			t.Errorf("private diagnostic contains %s", term)
		}
	}
	var batch string
	calls := 0
	session := g.factsIn.session
	send := &factSender{}
	send.session.Store(&session)
	lost := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Host != g.projection.authority || r.URL.Path != factPath || r.GetBody != nil || r.Header.Get(gatewayProof) != "" {
			t.Fatal("telemetry entered business path")
		}
		if batch == "" {
			batch = r.Header.Get(factBatchHeader)
		} else if r.Header.Get(factBatchHeader) != batch {
			t.Fatal("new identity on retry")
		}
		w := httptest.NewRecorder()
		g.receiveFacts(w, r)
		if w.Code != 204 || w.Header().Get(factAcceptedHeader) != "1" {
			t.Fatalf("receipt %d %v", w.Code, w.Header())
		}
		if calls == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		return w.Result(), nil
	})
	if n := send.deliver(t.Context(), g, lost, data, 1); n != 1 || calls != 2 || bytes.Count(buf.Bytes(), []byte("\n")) != 1 {
		t.Fatalf("lost receipt caused data loss or duplication: accepted=%d attempts=%d log=%s", n, calls, buf.String())
	}
	var row, summary map[string]any
	mustNoErr(t, json.Unmarshal(buf.Bytes(), &row))
	mustNoErr(t, json.Unmarshal([]byte(row["summary_json"].(string)), &summary))
	if summary["final_read_wait_ms"] != 58000.0 || summary["max_read_gap_ms"] != 2000.0 || summary["client_canceled"] != true || summary["protocol"] != "HTTP/3.0" {
		t.Fatalf("incomplete terminal observation: %v", summary)
	}
	receive := func(id string, data []byte, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", factPath, bytes.NewReader(data))
		r.Header.Set(factBatchHeader, id)
		r.Header.Set(factSessionHeader, session)
		r.Header.Set("Content-Type", factMedia)
		w := httptest.NewRecorder()
		g.receiveFacts(w, r)
		if w.Code != want || bytes.Count(buf.Bytes(), []byte("\n")) != 1 {
			t.Fatalf("accepted malformed, stale or reused fact: got %d want %d", w.Code, want)
		}
	}
	receive(batch, append(data, ' '), 409)
	receive("foreign", []byte(`[{"arbitrary_field":1}]`), 400)
	receive("excess", []byte("["+strings.Repeat("{},", factBatchLimit)+"{}]"), 400)
	receive("twoArrays", append(data, '[', ']'), 400)
	receive("oversize", make([]byte, factBodyLimit+1), 413)
	g.denyPeer()
	receive("revoked", data, 503)
	g.factsIn = newFactReceiver()
	receive(batch, data, 403)
}

func TestFactRegistrationAndRollovers(t *testing.T) {
	g, f, _ := testHostFact(t)
	current := g.factsIn.scope.Load().routes
	header := http.Header{}
	header.Set(edgeControlGroupHeader, dispatchGroup)
	header.Set(edgeControlGenerationHeader, current.publication.Generation)
	header.Set(edgeControlPublicationHeader, strconv.FormatUint(current.publication.PublicationSequence, 10))
	header.Set(edgeControlRecoveryEpochHeader, "1")
	res := &http.Response{Header: header}
	g.factsIn = newFactReceiver()
	g.advertiseFacts(httptest.NewRecorder(), res, 0)
	scope := g.factsIn.scope.Load()
	if scope == nil || scope.routes != current {
		t.Fatal("a verified 304 did not restore the diagnostic scope")
	}
	next := dispatchBundle(t, 2, true, "second", dispatchService)
	next.Routes[0].TenantID = "different"
	idx := buildEdgeRouteIndex(next, dispatchGroup, dispatchMetadata(next))
	g.published.Store(&peerPublication{routes: idx})
	header.Set(edgeControlGenerationHeader, idx.publication.Generation)
	header.Set(edgeControlPublicationHeader, "2")
	g.advertiseFacts(httptest.NewRecorder(), res, 0)
	scope = g.factsIn.scope.Load()
	if scope.routes != idx || scope.previous != current {
		t.Fatal("expected only the selected projection and immediate predecessor")
	}
	if route, _, ok := f.binding(scope); !ok || route.TenantID != "tenant" {
		t.Fatal("late completion was reassigned to a new tenant")
	}
	for name, modify := range map[string]func(*hostRequestFact){
		"tenant":       func(f *hostRequestFact) { f.Tenant = "different" },
		"application":  func(f *hostRequestFact) { f.App = "other" },
		"runtime":      func(f *hostRequestFact) { f.Runtime = "wrong" },
		"release":      func(f *hostRequestFact) { f.Release = "wrong" },
		"decision":     func(f *hostRequestFact) { f.Decision = "wrong" },
		"generation":   func(f *hostRequestFact) { f.Generation = "wrong" },
		"hostname":     func(f *hostRequestFact) { f.Host = directHost },
		"prefix":       func(f *hostRequestFact) { f.Prefix = "/wrong" },
		"bundle":       func(f *hostRequestFact) { f.Bundle = next.Version },
		"expired":      func(f *hostRequestFact) { f.Completed = time.Now().Add(-2 * time.Minute) },
		"untrusted id": func(f *hostRequestFact) { f.ID = "one\ntwo" },
	} {
		bad := f
		modify(&bad)
		if bad.fields(scope, config.EdgeConfig{}, time.Now()) != nil {
			t.Errorf("accepted modified %s", name)
		}
	}
}

func TestFactColdStartWaitsForSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, f, logLines := testHostFact(t)
		out := &factSender{pending: make(chan queuedFact, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		link := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			g.receiveFacts(w, r)
			return w.Result(), nil
		})
		go out.run(ctx, g, link)
		out.pending <- queuedFact{data: testkit.Must(json.Marshal(f))(t), completed: f.Completed}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if calls != 0 || logLines.Len() != 0 || out.dropped.Load() != 0 {
			t.Fatalf("cached route before first verified read: calls=%d logged=%d dropped=%d", calls, logLines.Len(), out.dropped.Load())
		}
		out.session.Store(&g.factsIn.session)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if calls != 1 || out.accepted.Load() != 1 || bytes.Count(logLines.Bytes(), []byte("\n")) != 1 {
			t.Fatalf("session restored: calls=%d accepted=%d lines=%d", calls, out.accepted.Load(), bytes.Count(logLines.Bytes(), []byte("\n")))
		}
	})
}

func TestFactColdStartExpiresOnlyOldMeasurements(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, f, _ := testHostFact(t)
		var receiver *serviceGateway
		out := &factSender{pending: make(chan queuedFact, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		link := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			if receiver == nil {
				return nil, errors.New("sent before verified read")
			}
			receiver.receiveFacts(w, r)
			return w.Result(), nil
		})
		go out.run(ctx, g, link)
		// Fill the in-memory batch without a verified peer. A full batch must
		// park instead of spinning, writing, or expanding the channel.
		for i := 0; i < factBatchLimit; i++ {
			f.ID = "old-" + strconv.Itoa(i)
			out.pending <- queuedFact{data: testkit.Must(json.Marshal(f))(t), completed: f.Completed}
		}
		time.Sleep(factLifetime - time.Second)
		f.ID = "fresh"
		f.Completed = time.Now()
		out.pending <- queuedFact{data: testkit.Must(json.Marshal(f))(t), completed: f.Completed}
		out.offer(edgeProxyObservation{})
		synctest.Wait()
		if calls != 0 || len(out.pending) != 1 || out.dropped.Load() != 1 {
			t.Fatalf("cold queue must be bounded: calls=%d depth=%d dropped=%d", calls, len(out.pending), out.dropped.Load())
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if len(out.pending) != 0 || calls != 0 {
			t.Fatal("expired batch blocked the fresh observation")
		}
		// The original one-minute grant expired too. A subsequent read
		// establishes a valid receiver for the same release.
		if g.factsIn.scope.Load().routes.validUntil.After(time.Now()) {
			t.Fatal("expected the old grant to be expired")
		}
		var logLines *bytes.Buffer
		receiver, _, logLines = testHostFact(t)
		out.session.Store(&receiver.factsIn.session)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if calls != 1 || out.accepted.Load() != 1 || !strings.Contains(logLines.String(), "fresh") || strings.Contains(logLines.String(), "old-") {
			t.Fatalf("expected just the fresh observation, calls=%d accepted=%d", calls, out.accepted.Load())
		}
	})
}

func TestFactBurstFitsAdmittedStreams(t *testing.T) {
	// Hold back the sender loop until a whole cohort has closed. The
	// application path cannot wait for the next private TLS round trip.
	sample := edgeFlowResources{
		memoryLimit: 512 << 20, memoryUsed: 32 << 20,
		containerLimit: 512 << 20, containerUsed: 32 << 20,
		nodeTotal: 960 << 20, nodeAvailable: 600 << 20,
	}
	stream := newFactSender(sample)
	const streams = 5000
	for i := range streams {
		stream.offer(edgeProxyObservation{Method: "GET", StatusCode: 200, EdgeRequestID: "finished-" + strconv.Itoa(i)})
	}
	if got := len(stream.pending); got != streams || stream.dropped.Load() != 0 {
		t.Fatalf("lost observations before delivery: queued=%d dropped=%d", got, stream.dropped.Load())
	}
	for i := range streams {
		var f hostRequestFact
		mustNoErr(t, json.Unmarshal((<-stream.pending).data, &f))
		if f.ID != "finished-"+strconv.Itoa(i) {
			t.Fatalf("out-of-order or duplicate observation at %d: %q", i, f.ID)
		}
	}
}

func TestFactQueueBudget(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		limit, used, available int64
		wantBytes              int
	}{
		// Count the sender's in-flight batch even when the receiver is offline.
		{"small host", 64, 8, 512, 4 << 20},
		{"growth above the old queue", 512, 32, 600, 32 << 20},
		{"container pressure", 512, 368, 600, 2 << 20},
		{"node pressure", 512, 32, 92, 2 << 20},
		{"unavailable sample", 0, 0, 0, 2 * factBodyLimit},
		{"unreadable usage", 512, -1, 600, 2 * factBodyLimit},
		{"no spare memory", 128, 125, 128, 2 * factBodyLimit},
		{"receiver receipt window", 8192, 0, 8192, 128 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := edgeFlowResources{
				memoryLimit: tc.limit << 20, memoryUsed: tc.used << 20,
				containerLimit: tc.limit << 20, containerUsed: tc.used << 20,
				nodeTotal: max(960, tc.available) << 20, nodeAvailable: tc.available << 20,
			}
			stream := newFactSender(r)
			if got := (cap(stream.pending) + factBatchLimit) * (factBodyLimit / factBatchLimit); got != tc.wantBytes {
				t.Fatalf("maximum encoded bytes including sending batch = %d, want %d", got, tc.wantBytes)
			}
		})
	}
}

func TestFactBackpressureAndSessionChange(t *testing.T) {
	g, _, _ := testHostFact(t)
	out := &factSender{pending: make(chan queuedFact, 1)}
	out.offer(edgeProxyObservation{})
	out.offer(edgeProxyObservation{})
	if len(out.pending) != 1 || out.dropped.Load() != 1 {
		t.Fatal("full queue blocked or displaced an earlier record")
	}
	session := g.factsIn.session
	out.session.Store(&session)
	attempts := 0
	lost := roundTripFunc(func(*http.Request) (*http.Response, error) {
		attempts++
		next := "new-receiver"
		out.session.Store(&next)
		return nil, errors.New("unconfirmed write")
	})
	if n := out.deliver(context.Background(), g, lost, (<-out.pending).data, 1); n != 0 || attempts != 1 {
		t.Fatalf("unconfirmed record crossed receiver reset: accepted=%d attempts=%d", n, attempts)
	}
}

// A log write alone does not guarantee selection into request_facts. Drive the
// real collector parser and exporter, including the incomplete-row guard.
func TestFactCollectorKeepsOriginalOwnerAndTerminalWait(t *testing.T) {
	g, f, buf := testHostFact(t)
	data := testkit.Must(json.Marshal([]hostRequestFact{f}))(t)
	r := httptest.NewRequest("POST", factPath, bytes.NewReader(data))
	r.Header.Set(factBatchHeader, "measurement")
	r.Header.Set(factSessionHeader, g.factsIn.session)
	r.Header.Set("Content-Type", factMedia)
	w := httptest.NewRecorder()
	g.receiveFacts(w, r)
	if w.Header().Get(factAcceptedHeader) != "1" {
		t.Fatal("request not persisted")
	}
	event, _ := observability.EventFromLogLine("worker", buf.String())
	event.Attributes["pod"] = "receiving-worker"
	var row map[string]any
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if row != nil || !strings.Contains(r.URL.Query().Get("query"), "request_facts") {
			t.Fatalf("unexpected destination %s", r.URL.Query().Get("query"))
		}
		d := json.NewDecoder(r.Body)
		mustNoErr(t, d.Decode(&row))
		if _, err := d.Token(); err != io.EOF {
			t.Fatal("expected a single collected fact")
		}
		return httptest.NewRecorder().Result(), nil
	})}
	exporter := observability.NewClickHouseExporter("http://collector.example.test/observation", client)
	mustNoErr(t, exporter.Export(t.Context(), []observability.Event{event}))
	if row["tenant_id"] != "tenant" || row["app_id"] != "app" || row["edge_id"] != "worker-b" || row["edge_group_id"] != dispatchGroup ||
		row["pod"] != "receiving-worker" || row["status_code"] != 499.0 || row["decision_id"] != f.Decision || row["bundle_version"] != f.Bundle || row["route_generation"] != f.Generation ||
		row["slot"] != "" || row["release_epoch"] != "" || row["request_id"] != f.ID {
		t.Fatalf("lost ownership or bound to the receiver's deployment: %v", row)
	}
	var summary map[string]any
	mustNoErr(t, json.Unmarshal([]byte(row["summary_json"].(string)), &summary))
	if summary["host_completed_at"] == nil || summary["request_body_complete"] != false || summary["final_read_wait_ms"] != 58000.0 || summary["request_source"] != "external" {
		t.Fatalf("collector lost measurements: %v", summary)
	}
}

func TestFactPlatformRoutesAndClassification(t *testing.T) {
	g, f, _ := testHostFact(t)
	scope := g.factsIn.scope.Load()
	routes := scope.routes.byHost[dispatchHost]
	r := &routes[0].route
	r.AppID, r.TenantID, r.RuntimeID = "", "", ""
	r.Upstreams = nil
	f.App, f.Tenant, f.Runtime, f.Release = "", "", "", ""
	f.Canceled = false
	f.Status = 502
	f.OriginFailed = false
	f.BufferFailed = false
	f.Proxied = true
	f.ServiceOutcome = "service"
	f.Connected = true
	f.WroteRequest = true
	f.OriginWrite = 5 * time.Millisecond
	f.OriginFirst = 4 * time.Second
	cfg := config.EdgeConfig{EdgeID: "paired-host", EdgeGroupID: dispatchGroup}
	for _, kind := range []string{model.EdgeRouteKindPlatformDomain, "control-plane-", model.EdgeRouteKindCustomDomain} {
		r.RouteKind = kind
		if row := f.fields(scope, cfg, time.Now()); row != nil {
			t.Fatalf("accepted an unowned %q", kind)
		}
	}
	for _, kind := range []string{model.EdgeRouteKindControlPlaneAPI, model.EdgeRouteKindPlatformRoute} {
		r.RouteKind = kind
		row := f.fields(scope, cfg, time.Now())
		if row["tenant_id"] != "" || row["app_id"] != "" || row["platform_error_class"] != model.PlatformErrorClassOriginConnectedApp5xx {
			t.Fatalf("lost platform route or wrong failure class for %q: %v", kind, row)
		}
		var summary map[string]any
		mustNoErr(t, json.Unmarshal([]byte(row["summary_json"].(string)), &summary))
		if summary["route_kind"] != kind || summary["origin_response_wait_ms"] != 3995.0 {
			t.Fatalf("missing origin diagnostics: %v", summary)
		}
	}
	for _, outcome := range []string{"", "unknown", "admission", "withdrawn", "unexpected"} {
		f.ServiceOutcome = outcome
		if row := f.fields(scope, cfg, time.Now()); row["platform_error_class"] != model.PlatformErrorClassEvidenceUnknown {
			t.Fatalf("unconfirmed %q attributed to an application: %v", outcome, row)
		}
	}
	f.ServiceOutcome = "service"
	f.PeerFallback = true
	if row := f.fields(scope, cfg, time.Now()); row["platform_error_class"] != model.PlatformErrorClassEvidenceUnknown {
		t.Fatalf("attributed a peer error to the origin: %v", row)
	}
}

func TestFactWireContract(t *testing.T) {
	var doc struct {
		Facts struct {
			Request struct {
				Path                                       string
				ContentType                                string
				MaxBytes, MaxRecords                       int
				Status                                     struct{ Minimum, Maximum int }
				StringFields, IntegerFields, BooleanFields []string
			}
		} `json:"x-fugue-edge-peer-request-facts"`
	}
	raw := testkit.Must(os.ReadFile("../../openapi/openapi.yaml"))(t)
	mustNoErr(t, yaml.Unmarshal(raw, &doc))
	request := doc.Facts.Request
	if request.Status.Minimum != 100 || request.Status.Maximum != maxObservedStatus {
		t.Fatalf("wire status range drifted: %+v", request.Status)
	}
	if request.Path != factPath || request.ContentType != factMedia || request.MaxBytes != factBodyLimit || request.MaxRecords != factBatchLimit {
		t.Fatalf("private request envelope drifted: %+v", request)
	}
	data := testkit.Must(json.Marshal(hostRequestFact{}))(t)
	var item map[string]any
	mustNoErr(t, json.Unmarshal(data, &item))
	for name, value := range item {
		var found bool
		switch value.(type) {
		case string:
			found = slices.Contains(request.StringFields, name)
		case float64:
			found = slices.Contains(request.IntegerFields, name)
		case bool:
			found = slices.Contains(request.BooleanFields, name)
		}
		if !found {
			t.Fatalf("field outside the diagnostic contract: %s", name)
		}
	}
	if len(item) != len(request.StringFields)+len(request.IntegerFields)+len(request.BooleanFields) {
		t.Fatal("missing diagnostic fields")
	}
}
