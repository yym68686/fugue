package staticedgeobserve

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestAsyncSinkDrainFlushesQueuedTerminals(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "fugue-sink-")
	testkit.NoErr(t, err)
	defer os.RemoveAll(root)
	path := filepath.Join(root, "sink.sock")
	ln, err := net.Listen("unix", path)
	testkit.NoErr(t, err)
	var mu sync.Mutex
	got := make(map[string]bool)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var v Record
		if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
			http.Error(w, "invalid", 400)
			return
		}
		mu.Lock()
		got[v.RequestID] = v.Finished
		mu.Unlock()
		w.WriteHeader(202)
	})}
	go srv.Serve(ln)
	defer srv.Close()
	sink, err := NewAsyncSink(path, 16)
	testkit.NoErr(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 12; i++ {
		testkit.Require(t, sink.Submit(queryFixture(t, i, time.Now(), 0)), "queue unexpectedly full")
	}
	go sink.Run(ctx)
	drain, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	testkit.NoErr(t, sink.Drain(drain))
	mu.Lock()
	defer mu.Unlock()
	testkit.Require(t, len(got) == 12, "queued terminals lost", len(got))
	for _, finished := range got {
		testkit.Require(t, finished, "terminal changed")
	}
	testkit.Require(t, !sink.Submit(queryFixture(t, 13, time.Now(), 0)), "closed sink accepted more work")
}

func TestAsyncSinkDrainDeadlineDoesNotRequireCollectorResponse(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "fugue-sink-")
	testkit.NoErr(t, err)
	defer os.RemoveAll(root)
	path := filepath.Join(root, "sink.sock")
	ln, err := net.Listen("unix", path)
	testkit.NoErr(t, err)
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})}
	go srv.Serve(ln)
	defer srv.Close()
	defer close(release)
	sink, err := NewAsyncSink(path, 2)
	testkit.NoErr(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sink.Run(ctx)
	sink.Submit(queryFixture(t, 1, time.Now(), 0))
	<-entered
	drain, stop := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer stop()
	testkit.Require(t, sink.Drain(drain) != nil, "blocked sink falsely reported drained")
	cancel()
	select {
	case <-sink.done:
	case <-time.After(time.Second):
		t.Fatal("canceled telemetry worker did not exit")
	}
}
