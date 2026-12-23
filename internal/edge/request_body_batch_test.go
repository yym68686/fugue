package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Model independent, fragmented client reads. A slow sender must never own
// a write buffer or progress lock needed by another upload.
type fragmentReader struct {
	io.ReadCloser
	size int
}

func (r fragmentReader) Read(p []byte) (int, error) {
	return r.ReadCloser.Read(p[:min(len(p), r.size)])
}

type interruptedUpload struct {
	reads int
}

func (r *interruptedUpload) Read(p []byte) (int, error) {
	r.reads++
	switch r.reads {
	case 1:
		time.Sleep(200 * time.Millisecond)
		return 0, nil
	case 2:
		time.Sleep(50 * time.Millisecond)
		return copy(p, "a"), nil
	case 3:
		time.Sleep(2 * time.Second)
		return 0, nil
	default:
		time.Sleep(58 * time.Second)
		return 0, context.Canceled
	}
}

func TestIncompleteBufferReportsFinalWaitSeparateFromInterByteGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Service{}
		o := edgeProxyObservation{RequestBodyBuffered: true, RequestBytes: 2}
		got, err := s.copyRequestBodyToBuffer(t.Context(), io.Discard, &interruptedUpload{}, &o, "", time.Now())
		if !errors.Is(err, context.Canceled) || got.BytesRead != 1 || got.BodyReadBlock != 60250*time.Millisecond || got.FinalReadWait != time.Minute || got.MaxReadGap != 250*time.Millisecond {
			t.Fatalf("failed final read must not change the previous byte gap: %+v, %v", got, err)
		}
		o.RequestBodyReadBytes = got.BytesRead
		o.FinalReadWait = got.FinalReadWait
		o.MaxReadGap = got.MaxReadGap
		readSummary := func() map[string]any {
			fields := edgeProxyObservationRequestFactFields(o, s.Config, "")
			var summary map[string]any
			if err := json.Unmarshal([]byte(fields["summary_json"].(string)), &summary); err != nil {
				t.Fatal(err)
			}
			return summary
		}
		if summary := readSummary(); summary["final_read_wait_ms"] != 60000.0 || summary["max_read_gap_ms"] != 250.0 {
			t.Fatalf("missing distinct timings: %v", summary)
		}
		o.RequestBodyReadBytes = o.RequestBytes
		if _, ok := readSummary()["final_read_wait_ms"]; ok {
			t.Fatal("completed upload reported a terminal wait")
		}
		o.RequestBodyReadBytes = 0
		o.RequestBodyBuffered = false
		if _, ok := readSummary()["final_read_wait_ms"]; ok {
			t.Fatal("unbuffered upload reported a terminal wait")
		}
	})
}

type countedSpool struct {
	bytes.Buffer
	writes int
	err    error
}

func (w *countedSpool) Write(p []byte) (int, error) {
	w.writes++
	if w.err != nil {
		return 0, w.err
	}
	return w.Buffer.Write(p)
}

func TestLargeSpoolCombinesFragmentsAndFlushesFinalTail(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcde"), 70001)
	s := &Service{}
	w := &countedSpool{}
	obs := &edgeProxyObservation{RequestBytes: int64(len(data))}
	r := fragmentReader{io.NopCloser(bytes.NewReader(data)), 1024}
	result, err := s.copyRequestBodyToBuffer(context.Background(), w, r, obs, "", time.Now())
	t.Logf("fragmented upload: reads=%d writes=%d bytes=%d", result.ReadCalls, w.writes, result.Written)
	if err != nil || !bytes.Equal(w.Bytes(), data) || result.Written != int64(len(data)) || result.BytesRead != result.Written || result.ReadCalls < 1000 || w.writes > 17 {
		t.Fatalf("copy=%+v writes=%d err=%v", result, w.writes, err)
	}
}

func TestSpoolPreservesReadBoundariesAndWriteFailure(t *testing.T) {
	for _, size := range []int64{0, 4096, edgeLargeUploadBytes, edgeLargeUploadBytes + 1} {
		s := &Service{}
		w := &countedSpool{err: io.ErrClosedPipe}
		r := fragmentReader{io.NopCloser(bytes.NewReader(make([]byte, 1024))), 512}
		result, err := s.copyRequestBodyToBuffer(context.Background(), w, r, &edgeProxyObservation{RequestBytes: size}, "", time.Now())
		var diskFailure *edgeBodyBufferWriteError
		if !errors.As(err, &diskFailure) || result.Written != 0 || w.writes != 1 {
			t.Fatalf("size=%d result=%+v err=%v", size, result, err)
		}
		if size <= edgeLargeUploadBytes && result.BytesRead != 512 {
			t.Fatal("small or unknown upload read ahead")
		}
	}
}

func TestConcurrentFragmentedSpoolsReleaseBudgetBeforeStreamEnds(t *testing.T) {
	const count = 5
	data := bytes.Repeat([]byte("z"), 1024*1024+7)
	var hits atomic.Int32
	ready := make(chan struct{}, count)
	finish := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, data) {
			t.Errorf("origin bytes=%d err=%v", len(body), err)
		}
		ready <- struct{}{}
		<-finish
		w.WriteHeader(204)
	}))
	defer origin.Close()
	cfg := recoveryConfig(t)
	cfg.RequestBodyBufferTotalMaxBytes = 16 << 20
	s, _ := recoveryService(t, cfg, origin.URL)
	handler := s.ProxyHandler()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(finish)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := recoveryRequest(data, "text/event-stream", "application/json")
			r.Body = fragmentReader{r.Body, 1001}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != 204 {
				t.Errorf("proxy status=%d", w.Code)
			}
		}()
	}
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for i := 0; i < count; i++ {
		select {
		case <-ready:
		case <-timer.C:
			t.Fatalf("only %d uploads reached origin", i)
		}
	}
	if hits.Load() != count {
		t.Fatalf("origin attempts=%d", hits.Load())
	}
	recoveryNoReservation(t, s)
}
