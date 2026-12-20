package edge

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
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
