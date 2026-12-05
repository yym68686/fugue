package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"
)

type pipeRuntimeLogs struct {
	appLogsClient
	opened chan *io.PipeWriter
}

func (c pipeRuntimeLogs) streamPodLogs(ctx context.Context, _, _ string, _ kubeLogOptions) (io.ReadCloser, error) {
	r, w := io.Pipe()
	stop := context.AfterFunc(ctx, func() { r.CloseWithError(ctx.Err()) })
	select {
	case c.opened <- w:
		return &stoppableLogReader{r, stop}, nil
	case <-ctx.Done():
		stop()
		r.Close()
		w.Close()
		return nil, ctx.Err()
	}
}

type stoppableLogReader struct {
	*io.PipeReader
	stop func() bool
}

func (r *stoppableLogReader) Close() error {
	r.stop()
	return r.PipeReader.Close()
}

func awaitLogFollowValue[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for log follower")
		var v T
		return v
	}
}

func logFollowFixture() (logStreamSourceSpec, logFollowKey) {
	source := logStreamSourceSpec{Stream: "runtime", Namespace: "fg-tenant", Pod: "runtime", Container: "app", podUID: "pod-uid", containerID: "cri-id"}
	return source, logFollowKey{discovery: runtimeLogDiscoveryKey{source.Namespace, "app=one"}, appID: "one", sourceID: source.ID(), podUID: source.podUID, container: source.containerID, tail: 100}
}

func TestRuntimeLogFollowSharesPrefixAndOutlivesOneViewer(t *testing.T) {
	var h runtimeLogFollowHub
	source, key := logFollowFixture()
	client := pipeRuntimeLogs{opened: make(chan *io.PipeWriter, 3)}
	start := func() (chan string, chan error, context.CancelFunc) {
		ctx, cancel := context.WithCancel(t.Context())
		lines, end := make(chan string, 8), make(chan error, 1)
		go func() {
			end <- h.follow(ctx, client, key, source, func(line logStreamLine) bool { lines <- line.Line; return true })
		}()
		return lines, end, cancel
	}
	first, firstEnd, quit := start()
	upstream := awaitLogFollowValue(t, client.opened)
	defer upstream.Close()
	if _, err := fmt.Fprintln(upstream, "first line"); err != nil {
		t.Fatal(err)
	}
	if got := awaitLogFollowValue(t, first); got != "first line" {
		t.Fatal(got)
	}
	second, secondEnd, _ := start()
	if got := awaitLogFollowValue(t, second); got != "first line" {
		t.Fatal(got)
	}
	quit()
	if err := awaitLogFollowValue(t, firstEnd); !errors.Is(err, context.Canceled) {
		t.Fatalf("viewer cancellation = %v", err)
	}
	if _, err := fmt.Fprintln(upstream, "after cancellation"); err != nil {
		t.Fatal(err)
	}
	upstream.Close()
	if got := awaitLogFollowValue(t, second); got != "after cancellation" {
		t.Fatal(got)
	}
	if err := awaitLogFollowValue(t, secondEnd); err != nil || len(client.opened) != 0 {
		t.Fatalf("second follower completion = %v, extra upstreams = %d", err, len(client.opened))
	}
}

func TestRuntimeLogFollowNeverSharesDifferentIdentityOrCursor(t *testing.T) {
	tests := map[string]func(*logFollowKey){
		"namespace": func(k *logFollowKey) { k.discovery.namespace = "fg-other" },
		"selector":  func(k *logFollowKey) { k.discovery.selector = "app=other" },
		"app":       func(k *logFollowKey) { k.appID = "other" },
		"pod":       func(k *logFollowKey) { k.podUID = "replaced" },
		"container": func(k *logFollowKey) { k.container = "restarted" },
		"tail":      func(k *logFollowKey) { k.tail++ },
		"cursor":    func(k *logFollowKey) { k.resume.at = time.Unix(1, 0) },
		"missing":   func(k *logFollowKey) { k.container = "" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			var h runtimeLogFollowHub
			source, key := logFollowFixture()
			client := pipeRuntimeLogs{opened: make(chan *io.PipeWriter, 3)}
			end := make(chan error, 2)
			start := func(k logFollowKey) {
				go func() { end <- h.follow(t.Context(), client, k, source, func(logStreamLine) bool { return true }) }()
			}
			start(key)
			first := awaitLogFollowValue(t, client.opened)
			defer first.Close()
			change(&key)
			start(key)
			second := awaitLogFollowValue(t, client.opened)
			second.Close()
			first.Close()
			for range 2 {
				if err := awaitLogFollowValue(t, end); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestRuntimeLogFollowSlowViewerDrainsBeforeResume(t *testing.T) {
	var h runtimeLogFollowHub
	source, key := logFollowFixture()
	client := pipeRuntimeLogs{opened: make(chan *io.PipeWriter, 2)}
	release := make(chan struct{})
	entered := make(chan struct{})
	end := make(chan error, 1)
	var received []string
	go func() {
		end <- h.follow(t.Context(), client, key, source, func(line logStreamLine) bool {
			if len(received) == 0 {
				close(entered)
				select {
				case <-release:
				case <-t.Context().Done():
					return false
				}
			}
			received = append(received, line.Line)
			return true
		})
	}()
	writer := awaitLogFollowValue(t, client.opened)
	defer writer.Close()
	fmt.Fprintln(writer, "0")
	awaitLogFollowValue(t, entered)
	for i := 1; i <= logFollowQueueLines+1; i++ {
		fmt.Fprintln(writer, i)
	}
	// EOF waits until the final record was processed and the slow subscriber
	// was detached; draining before this point could hide backpressure.
	writer.Close()
	until := time.After(5 * time.Second)
	for {
		h.mu.Lock()
		empty := len(h.feeds) == 0
		h.mu.Unlock()
		if empty {
			break
		}
		select {
		case <-until:
			t.Fatal("feed did not close after dropping the slow follower")
		case <-time.After(time.Millisecond):
		}
	}
	close(release)
	if err := awaitLogFollowValue(t, end); !errors.Is(err, errLogFollowerBehind) {
		t.Fatalf("slow follower returned %v", err)
	}
	want := make([]string, logFollowQueueLines+1)
	for i := range want {
		want[i] = fmt.Sprint(i)
	}
	if !slices.Equal(received, want) {
		t.Fatalf("wrong last delivered position before warning: %v", received)
	}
}

func TestRuntimeLogFollowDoesNotJoinWithIncompletePrefix(t *testing.T) {
	var h runtimeLogFollowHub
	source, key := logFollowFixture()
	client := pipeRuntimeLogs{opened: make(chan *io.PipeWriter, 2)}
	end := make(chan error, 2)
	lines := make(chan string, 1)
	go func() {
		end <- h.follow(t.Context(), client, key, source, func(line logStreamLine) bool { lines <- line.Line; return true })
	}()
	first := awaitLogFollowValue(t, client.opened)
	defer first.Close()
	for i := 0; i <= logFollowPrefixLines; i++ {
		fmt.Fprintln(first, i)
		awaitLogFollowValue(t, lines)
	}
	go func() { end <- h.follow(t.Context(), client, key, source, func(logStreamLine) bool { return true }) }()
	second := awaitLogFollowValue(t, client.opened)
	second.Close()
	first.Close()
	for range 2 {
		if err := awaitLogFollowValue(t, end); err != nil {
			t.Fatal(err)
		}
	}
}
