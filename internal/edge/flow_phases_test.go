package edge

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func uploadForTest(t *testing.T, c *edgeFlowControl, r *http.Request) *edgeFlow {
	t.Helper()
	flow, err := c.acquireRequest(t.Context(), "client", requestFlow(r))
	if err != nil {
		t.Fatal(err)
	}
	flow.trackUpload(r)
	return flow
}

func TestGatewayStreamReservationAtFinalHeaders(t *testing.T) {
	const event = "text/event-stream"
	for _, tt := range []struct {
		name, method, contentType string
		proto, status             int
		muxBytes                  int64
		wantWorker                int64
	}{
		{"authenticated event read", "GET", event + "; charset=utf-8", 2, 200, eventBufferBytes, 48 << 10},
		{"empty POST", "POST", event, 2, 200, eventBufferBytes, edgeFlowWorkingSet},
		{"failed response", "GET", event, 2, 503, eventBufferBytes, edgeFlowWorkingSet},
		{"ordinary response", "GET", "application/json", 2, 200, eventBufferBytes, edgeFlowWorkingSet},
		{"dedicated socket", "GET", event, 1, 200, eventBufferBytes, edgeFlowWorkingSet},
		{"standalone worker", "GET", event, 2, 200, 0, edgeFlowWorkingSet},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := &edgeFlowControl{streamBytes: tt.muxBytes}
			c.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
			r := httptest.NewRequest(tt.method, "https://tenant.example.test/events", nil)
			r.Header.Set("Accept", event)
			f := uploadForTest(t, c, r)
			resp := &http.Response{
				Request: r, StatusCode: tt.status, ProtoMajor: tt.proto,
				Header: http.Header{"Content-Type": {tt.contentType}},
			}
			f.confirmGatewayStream(resp)
			if c.activeBytes != edgeStreamBytes+tt.muxBytes || c.dispatching != 1 {
				t.Fatalf("premature release: reserved=%d dispatching=%d", c.activeBytes, c.dispatching)
			}
			f.headers()
			f.headers()
			if c.activeBytes != tt.wantWorker+tt.muxBytes || c.dispatching != 0 {
				t.Fatalf("header accounting: reserved=%d want=%d dispatching=%d", c.activeBytes, tt.wantWorker+tt.muxBytes, c.dispatching)
			}
			f.finish()
			checkFlowDrained(t, c)
		})
	}
}

func TestUploadReleaseTracksFinalReadAndNotResponse(t *testing.T) {
	for _, size := range []int64{11, -1} {
		c := fixedFlowControl(1, 4)
		body := []byte("hello world")
		r, _ := http.NewRequest(http.MethodPost, "https://app.example.test/", bytes.NewReader(body))
		r.ContentLength = size
		r.Header.Set("Accept", "text/event-stream")
		f := uploadForTest(t, c, r)
		if r.GetBody != nil {
			t.Fatal("a buffered POST may not be replayed")
		}
		initial := f.cost
		if initial <= edgeFlowWorkingSet {
			t.Fatal("missing upload reservation")
		}
		f.headers()
		if f.cost != initial {
			t.Fatal("early response released a live upload")
		}
		prefix := make([]byte, len(body)-1)
		if _, err := io.ReadFull(r.Body, prefix); err != nil || f.cost != initial {
			t.Fatal("released before last byte", err)
		}
		more, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(append(prefix, more...), body) {
			t.Fatal("body changed", err)
		}
		if c.activeBytes != edgeFlowWorkingSet || f.cost != edgeFlowWorkingSet || c.uploadReleased != uint64(initial-edgeFlowWorkingSet) {
			t.Fatal("did not return unused upload reservation")
		}
		r.Body.Close()
		f.finish()
		checkFlowDrained(t, c)
	}
}

func TestUploadLengthDoesNotImplyEOF(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte("abc")))
	r.ContentLength = 2
	f := uploadForTest(t, fixedFlowControl(1, 4), r)
	defer f.finish()
	data := make([]byte, 2)
	if _, err := io.ReadFull(r.Body, data); err != nil || string(data) != "ab" {
		t.Fatalf("reading declared length got %q, %v", data, err)
	}
	// The transport must still detect a payload longer than declared.
	if n, err := r.Body.Read(data); n != 1 || err != nil || data[0] != 'c' {
		t.Fatalf("length check hid extra data, got %d bytes, %v", n, err)
	}
}

func TestDelayedTransportReadCannotReleaseAnotherStream(t *testing.T) {
	c := fixedFlowControl(1, 4)
	r := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte("late")))
	f := uploadForTest(t, c, r)
	f.finish()
	next := requireEdgeFlow(t, c, "new")
	if _, err := io.ReadAll(r.Body); err != nil {
		t.Fatal(err)
	}
	if c.activeBytes != next.cost || c.uploadReleased != 0 {
		t.Fatal("retired grant changed the new budget")
	}
	next.finish()
	checkFlowDrained(t, c)
}

func TestSpoolReleasedWhileDownstreamStillOpen(t *testing.T) {
	c := fixedFlowControl(1, 4)
	body := bytes.Repeat([]byte("01234567"), 8192)
	path := t.TempDir()
	m := &edgeRequestBodyBufferManager{path: path, budget: int64(len(body))}
	reserved, err := m.reserve(int64(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(path, "spool")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.Write(body); err != nil {
		t.Fatal(err)
	}
	if _, err = file.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	spool := &edgeBufferedRequestBody{file: file, path: file.Name(), remaining: int64(len(body)), reservation: reserved}
	defer spool.Close()
	req := httptest.NewRequest("POST", "/", spool)
	req.ContentLength = int64(len(body))
	f := uploadForTest(t, c, req)
	if m.usedBytes() != int64(len(body)) {
		t.Fatal("reservation lost before dispatch")
	}
	sent, err := io.ReadAll(req.Body)
	if err != nil || !bytes.Equal(sent, body) {
		t.Fatal("short POST", err)
	}
	if _, err = os.Stat(file.Name()); !os.IsNotExist(err) || m.usedBytes() != 0 || m.active != 0 || c.active != 1 {
		t.Fatal("spool survived upload or flow was released early", err)
	}
	if n, err := req.Body.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatal("transport final length check failed", n, err)
	}
	if err = req.Body.Close(); err != nil {
		t.Fatal(err)
	}
	f.finish()
	checkFlowDrained(t, c)
}

func TestResponseMemoryAndRejectionSnapshot(t *testing.T) {
	c := fixedFlowControl(1, 2)
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Accept", "text/event-stream")
	f := uploadForTest(t, c, req)
	f.headers()
	if c.activeBytes != edgeFlowWorkingSet {
		t.Fatal("SSE headers retained the upload allowance")
	}
	pool := f.responseBuffers(true)
	buf := pool.Get()
	buf[0] = 7
	f.beginDataWrite(1234)
	_, err := c.acquireRequest(t.Context(), "peer", flowRequest{bytes: edgeLargeUploadBytes})
	var snapshot *flowRejection
	if !errors.Is(err, errEdgeBusy) || !errors.As(err, &snapshot) || snapshot.Reason != flowTooLarge || snapshot.Pending != 1234 || snapshot.Copy != edgeEventBufferSize || snapshot.Active != 1 {
		t.Fatal("missing rejection detail", snapshot)
	}
	f.recordWrite(time.Second)
	pool.Put(buf)
	if c.copyBytes.Load() != 0 || c.pendingBytes.Load() != 0 {
		t.Fatal("leaked downstream memory")
	}
	buf = pool.Get()
	if buf[0] != 0 {
		t.Fatal("another stream received prior contents")
	}
	pool.Put(buf)
	f.finish()
	if snapshot.Copy == 0 || snapshot.Pending != 1234 || snapshot.Active != 1 || c.rejections[flowTooLarge] != 1 {
		t.Fatal("historical decision changed after release")
	}
	checkFlowDrained(t, c)
}
