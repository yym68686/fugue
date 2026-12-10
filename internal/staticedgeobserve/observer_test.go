package staticedgeobserve

import (
	"bytes"
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

type capture struct{ r Record }

func (s *capture) Submit(r Record) bool { s.r = r; return true }
func example() Record {
	return Record{NodeID: "edge-a", ProcessID: "process-a", RequestID: ID(), Hop: "ingress", Protocol: "HTTP/2.0", Build: "test", ConfigDigest: "sha256:abc", Correlation: "entry"}
}

func TestReadWaitPreservesBodyAndDoesNotInventRootCause(t *testing.T) {
	sink := &capture{}
	o := New(example(), sink)
	reader, writer := io.Pipe()
	body := o.Body(reader)
	go func() { time.Sleep(30 * time.Millisecond); writer.Write([]byte("synthetic-content")); writer.Close() }()
	data, e := io.ReadAll(body)
	testkit.Require(t, !(e != nil || string(data) != "synthetic-content"), string(data), e)
	body.Close()
	o.Finish(200, false, "")
	r := sink.r
	testkit.Requiref(t, !(r.Validate() != nil || r.Body.Bytes != 17 || r.Body.FirstByteMS == nil || *r.Body.FirstByteMS < 20 || !r.Body.EOF), "bad observation %+v", r)
	f := Explain(r)
	testkit.Require(t, !(f[0].State != "bounded" || f[0].Mechanism != "application_body_read_wait"), f)
	raw, _ := json.Marshal(r)
	testkit.Require(t, !bytes.Contains(raw, data), "payload retained")
}

func TestAbsentBodySentinelIsPreserved(t *testing.T) {
	o := New(example(), nil)
	testkit.Require(t, !(o.Body(nil) != nil || o.Body(http.NoBody) != http.NoBody), "empty request framing changed")
}

func TestBackpressureIsNotMistakenForReadDelay(t *testing.T) {
	o := New(example(), nil)
	r := o.Body(io.NopCloser(strings.NewReader("abcd")))
	buf := make([]byte, 2)
	r.Read(buf)
	time.Sleep(35 * time.Millisecond)
	r.Read(buf)
	o.Finish(200, false, "")
	v, _ := o.Snapshot()
	testkit.Requiref(t, !(v.Body.ReadBlockMS > 15 || v.ElapsedMS < 30), "consumer pause counted as Read wait: %+v", v)
}

func TestExplicitProtocolWaitNeedsCompleteEvidence(t *testing.T) {
	o := New(example(), nil)
	o.AttachProtocol("conn", 1, true, true)
	o.Event("h2_window_wait_begin", 1, 0)
	time.Sleep(time.Millisecond)
	o.Event("h2_window_wait_end", 1, 1)
	r, _ := o.Snapshot()
	testkit.Require(t, !(len(Explain(r)) != 2 || Explain(r)[1].State != "confirmed"), Explain(r))
	r.EventsDropped = 1
	testkit.Require(t, len(Explain(r)) == 1, "claimed protocol attribution despite loss")
}

func TestObservationSaturationDoesNotBlockRead(t *testing.T) {
	s := &AsyncSink{queue: make(chan Record, 1)}
	o := New(example(), s)
	o.Emit()
	start := time.Now()
	for i := 0; i < 1000; i++ {
		o.Emit()
	}
	testkit.Require(t, time.Since(start) <= time.Second, "blocked on full sink")
	r, _ := o.Snapshot()
	testkit.Require(t, r.SnapshotsDropped != 0, "missing loss evidence")
}

func TestCorrelationRejectsSpoofedOrExpiredParent(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	p := Parent{RequestID: ID(), SpanID: ID(), NodeID: "edge", Issued: time.Now().Unix()}
	v, e := SignParent(p, key)
	testkit.Require(t, e == nil, e)
	got, e := VerifyParent(v, key, true, time.Now())
	testkit.Require(t, !(e != nil || got != p), got, e)
	if _, e = VerifyParent(v, key, false, time.Now()); e == nil {
		t.Fatal("untrusted peer accepted")
	}
	if _, e = VerifyParent(v, bytes.Repeat([]byte{8}, 32), true, time.Now()); e == nil {
		t.Fatal("bad MAC accepted")
	}
	if _, e = VerifyParent(v, key, true, time.Now().Add(25*time.Hour)); e == nil {
		t.Fatal("expired parent accepted")
	}
}

func TestCollectorRejectsPayloadAndBoundsResults(t *testing.T) {
	cfg := StoreConfig{NodeID: "edge-a", Directory: t.TempDir(), MaxRecords: 2, QueueSize: 2}
	testkit.NoErr(t, os.Chmod(cfg.Directory, 0700))
	s, e := NewStore(cfg)
	testkit.Require(t, e == nil, e)
	req := httptest.NewRequest(http.MethodPost, "/records", strings.NewReader(`{"body_text":"secret"}`))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	testkit.Require(t, w.Code == 400, w.Code)
	for i := 0; i < 3; i++ {
		o := New(example(), nil)
		o.Finish(200, false, "")
		r, _ := o.Snapshot()
		s.write(r)
	}
	q := Query{Since: time.Now().Add(-time.Hour), Until: time.Now(), Limit: 1}
	out, e := s.Query(q)
	testkit.Require(t, !(e != nil || !out.Truncated || len(out.Records) != 1 || s.evicted.Load() != 1), out, e)
	s.Close()
	reopened, e := NewStore(cfg)
	testkit.Require(t, e == nil, e)
	defer reopened.Close()
	out, e = reopened.Query(q)
	testkit.Require(t, !(e != nil || len(out.Records) != 1), out, e)
}

func TestUnavailableCollectorDoesNotHoldServing(t *testing.T) {
	s, e := NewAsyncSink(t.TempDir()+"/missing.sock", 2)
	testkit.Require(t, e == nil, e)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	o := New(example(), s)
	start := time.Now()
	body := o.Body(io.NopCloser(strings.NewReader("abc")))
	io.ReadAll(body)
	o.Finish(200, false, "")
	testkit.Require(t, time.Since(start) <= time.Second, "collector failure blocked body")
}
