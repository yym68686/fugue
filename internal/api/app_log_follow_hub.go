package api

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"fugue/internal/observability"
)

const (
	logFollowMaxSources     = 64
	logFollowMaxSubscribers = 8
	logFollowPrefixBytes    = 256 << 10
	logFollowPrefixLines    = 128
	logFollowQueueLines     = 16
	logFollowQueueBytes     = 512 << 10
)

var errLogFollowerBehind = errors.New("shared log follower fell behind; resuming from the last delivered cursor")

// Join only when every byte of the requested prefix is still available.
// Different selectors, pod incarnations, tail sizes and cursors never share.
type logFollowKey struct {
	discovery runtimeLogDiscoveryKey
	appID     string
	sourceID  string
	podUID    string
	container string
	tail      int
	resume    logStreamResume
}

type logFollowSubscriber struct {
	pending chan logStreamLine
	bytes   int   // guarded by the hub mutex
	err     error // published by closing pending
}

type logFollowFeed struct {
	key         logFollowKey
	cancel      context.CancelFunc
	prefix      []logStreamLine
	prefixBytes int
	prefixLost  bool
	subs        map[*logFollowSubscriber]struct{}
}

type runtimeLogFollowHub struct {
	mu        sync.Mutex
	feeds     map[logFollowKey]*logFollowFeed
	opened    atomic.Uint64
	joined    atomic.Uint64
	dedicated atomic.Uint64
	slow      atomic.Uint64
}

func (h *runtimeLogFollowHub) writeMetrics(w io.Writer) {
	observability.WriteMetricHeader(w, "fugue_runtime_log_follow_total", "Runtime log upstream sharing decisions and backpressure events.", "counter")
	for _, sample := range []struct {
		outcome string
		count   uint64
	}{
		{"opened_shared", h.opened.Load()},
		{"joined_shared", h.joined.Load()},
		{"opened_dedicated", h.dedicated.Load()},
		{"slow_subscriber", h.slow.Load()},
	} {
		observability.WriteMetricSample(w, "fugue_runtime_log_follow_total", map[string]string{"outcome": sample.outcome}, float64(sample.count))
	}
}

func sameLogIncarnation(a, b logStreamSourceSpec) bool {
	return a.podUID == b.podUID && a.containerID == b.containerID &&
		isTerminalPodPhase(a.Phase) == isTerminalPodPhase(b.Phase)
}

func (h *runtimeLogFollowHub) follow(ctx context.Context, client appLogsClient, key logFollowKey, source logStreamSourceSpec, yield func(logStreamLine) bool) error {
	h.mu.Lock()
	feed := h.feeds[key]
	if key.appID == "" || key.podUID == "" || key.container == "" ||
		(feed == nil && len(h.feeds) >= logFollowMaxSources) ||
		(feed != nil && (feed.prefixLost || len(feed.subs) >= logFollowMaxSubscribers)) {
		h.mu.Unlock()
		h.dedicated.Add(1)
		return readLogSource(ctx, client, source, true, key.tail, key.resume, yield)
	}
	if feed == nil {
		runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		feed = &logFollowFeed{key: key, cancel: cancel, subs: map[*logFollowSubscriber]struct{}{}}
		if h.feeds == nil {
			h.feeds = make(map[logFollowKey]*logFollowFeed)
		}
		h.feeds[key] = feed
		h.opened.Add(1)
		go h.pump(runCtx, client, source, feed)
	} else {
		h.joined.Add(1)
	}
	sub := &logFollowSubscriber{pending: make(chan logStreamLine, logFollowQueueLines)}
	prefix := append([]logStreamLine(nil), feed.prefix...)
	feed.subs[sub] = struct{}{}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(feed.subs, sub)
		if len(feed.subs) == 0 && h.feeds[key] == feed {
			delete(h.feeds, key)
			feed.cancel()
		}
	}()

	for _, line := range prefix {
		line.Source = source
		if !yield(line) {
			return ctx.Err()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case line, ok := <-sub.pending:
			if !ok {
				return sub.err
			}
			h.mu.Lock()
			sub.bytes -= len(line.Line)
			h.mu.Unlock()
			line.Source = source
			if !yield(line) {
				return ctx.Err()
			}
		}
	}
}

func (h *runtimeLogFollowHub) pump(ctx context.Context, client appLogsClient, source logStreamSourceSpec, feed *logFollowFeed) {
	defer feed.cancel()
	err := readLogSource(ctx, client, source, true, feed.key.tail, feed.key.resume, func(line logStreamLine) bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		if !feed.prefixLost {
			if feed.prefixBytes+len(line.Line) > logFollowPrefixBytes || len(feed.prefix) == logFollowPrefixLines {
				feed.prefixLost, feed.prefix = true, nil
			} else {
				feed.prefix = append(feed.prefix, line)
				feed.prefixBytes += len(line.Line)
			}
		}
		for sub := range feed.subs {
			if sub.bytes+len(line.Line) <= logFollowQueueBytes {
				select {
				case sub.pending <- line:
					sub.bytes += len(line.Line)
					continue
				default:
				}
			}
			delete(feed.subs, sub)
			h.slow.Add(1)
			sub.err = errLogFollowerBehind
			close(sub.pending)
		}
		if len(feed.subs) == 0 && h.feeds[feed.key] == feed {
			delete(h.feeds, feed.key)
		}
		return len(feed.subs) != 0
	})
	h.finish(feed, err)
}

func (h *runtimeLogFollowHub) finish(feed *logFollowFeed, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.feeds[feed.key] == feed {
		delete(h.feeds, feed.key)
	}
	for sub := range feed.subs {
		sub.err = err
		close(sub.pending)
		delete(feed.subs, sub)
	}
}
