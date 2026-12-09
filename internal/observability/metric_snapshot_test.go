package observability

import (
	"context"
	"errors"
	"fugue/internal/testkit"
	"io"
	"strings"
	"testing"
	"time"
)

func TestMetricSnapshotScrapeDoesNotWaitForRefresh(t *testing.T) {
	var s MetricSnapshot
	testkit.NoErr(t, s.Refresh(t.Context(), func(_ context.Context, w io.Writer) error { _, e := io.WriteString(w, "sample 1\n"); return e }))
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Refresh(t.Context(), func(_ context.Context, w io.Writer) error {
			close(started)
			<-release
			return errors.New("backend down")
		})
	}()
	<-started
	scraped := make(chan string, 1)
	go func() { var b strings.Builder; s.Write(&b, "test"); scraped <- b.String() }()
	select {
	case b := <-scraped:
		testkit.Require(t, strings.Contains(b, "sample 1"), b)
	case <-time.After(time.Second):
		t.Fatal("scrape blocked on collection")
	}
	close(release)
	<-done
	var b strings.Builder
	s.Write(&b, "test")
	testkit.Require(t, !(!strings.Contains(b.String(), "sample 1") || !strings.Contains(b.String(), `fugue_metrics_snapshot_refresh_failed{component="test"} 1`)), b.String())
}
