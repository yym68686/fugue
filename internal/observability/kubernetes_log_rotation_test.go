package observability

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The source rotates after the first poll. Its last unread record remains
// available in the authenticated node's retained CRI file.
func TestCursorRecoversUnreadRotationTail(t *testing.T) {
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	rotatedName := "0.log." + at.Add(2*time.Second).Format("20060102-150405") + ".gz"
	directory := "/api/v1/nodes/node-a/proxy/logs/pods/ns_pod-a_uid-a/app/"
	var rotated atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces/ns/pods/pod-a/log":
			if rotated.Load() {
				fmt.Fprintf(w, "%s after\n", at.Add(3*time.Second).Format(time.RFC3339Nano))
			} else {
				fmt.Fprintf(w, "%s before\n", at.Format(time.RFC3339Nano))
			}
		case directory:
			fmt.Fprintf(w, "<pre><a href=\"0.log\">0.log</a><a href=\"%s\">%s</a></pre>", rotatedName, rotatedName)
		case directory + "0.log":
			fmt.Fprintf(w, "%s stdout F after\n", at.Add(3*time.Second).Format(time.RFC3339Nano))
		case directory + rotatedName:
			w.Header().Set("Content-Type", "application/octet-stream")
			z := gzip.NewWriter(w)
			fmt.Fprintf(z, "%s stdout F before\n%s stdout F retained\n", at.Format(time.RFC3339Nano), at.Add(time.Second).Format(time.RFC3339Nano))
			testkit.CheckNoErr(t, z.Close())
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL, QPS: 1000, Burst: 1000}))(t)
	p := NewPipeline(Config{Enabled: true, QueueSize: 32, MemoryLimitBytes: 1 << 20, KubernetesLogTailLines: 10, KubernetesLogMaxLinesPerCycle: 10, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod-a", UID: types.UID("uid-a")}, Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "app"}}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", ContainerID: "containerd://container-a", RestartCount: 0}}}}, container: "app"}
	var budget atomic.Int64
	budget.Store(10)
	c.collectCursorTarget(t.Context(), target, &budget)
	rotated.Store(true)
	budget.Store(10)
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Equal(t, p.kubernetesLogLines.Load(), 3, "rotation lost unread retained record: got")
	var messages []string
	for len(p.queue) > 0 {
		var event Event
		mustNoErr(t, json.Unmarshal((<-p.queue).payload, &event))
		messages = append(messages, event.Message)
	}
	testkit.Requiref(t, reflect.DeepEqual(messages, []string{"before", "retained", "after"}), "rotation duplicated or reordered records: %v", messages)
}

func TestRotationEmptyRetainedSourceDoesNotClaimCompleteRecovery(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "", "")
	rotationPoll(t, c, target)
	rotated.Store(true)
	cur := c.cursors[logTargetKey(target)]
	cur.RecoveringRotation = true
	c.cursors[logTargetKey(target)] = cur
	rotationPoll(t, c, target)
	testkit.Require(t, !(c.pipeline.kubernetesLogCursorGaps.Load() != 1 || c.pipeline.sourceObservations[logTargetKey(target)].Outcome != "rotation_gap"), "empty retained source claimed recovery")
}

func TestRotationInventoryChangeCannotReturnMixedFiles(t *testing.T) {
	c, target, _, _ := rotationFixture(t, 10, "", "")
	var listings atomic.Int64
	directory, prefix, ok := rotationLogDirectory(target)
	testkit.Require(t, ok, "fixture identity")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case directory:
			fmt.Fprint(w, "<a href=\"0.log\">current</a><a href=\"0.log.20260101-010101\">retained</a>")
			if listings.Add(1) > 1 {
				fmt.Fprint(w, "<a href=\"0.log.20260101-020202\">new rotation</a>")
			}
		case directory + prefix:
			fmt.Fprint(w, "2026-01-01T00:00:00Z stdout F current\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL, QPS: 1000, Burst: 1000})
	mustNoErr(t, err)
	c.client = client
	reader, err := c.openRotationLogs(t.Context(), target, nil)
	if reader != nil {
		reader.Close()
	}
	testkit.Require(t, !(err == nil || reader != nil), "mixed rotation inventory accepted")
	testkit.Equal(t, logReadErrorClass(err), "rotation_inventory_changed", "inventory change lost its fixed classification")
}

func TestRotationInventoryFailureClasses(t *testing.T) {
	var files strings.Builder
	for i := 0; i < 17; i++ {
		fmt.Fprintf(&files, "<a href=\"0.log.20260101-0000%02d\">retained</a>", i)
	}
	for _, tc := range []struct{ name, input, class string }{
		{"bytes", strings.Repeat("x", (64<<10)+1), "rotation_inventory_limit"},
		{"files", files.String(), "rotation_inventory_limit"},
		{"current_missing", "<a href=\"0.log.20260101-000000\">retained</a>", "rotation_current_missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseRotationLogFiles(strings.NewReader(tc.input), "0.log")
			if got := logReadErrorClass(err); err == nil || got != tc.class {
				t.Fatalf("classification=%q error=%v; want %q", got, err, tc.class)
			}
		})
	}
}

func TestRotationCompressionKeepsTransportErrorsDistinct(t *testing.T) {
	for _, tc := range []struct {
		name, class string
		reader      io.Reader
		cause       error
	}{{"invalid_header", "rotation_compression_invalid", strings.NewReader("invalid gzip header"), gzip.ErrHeader}, {"transport", "deadline", rotationErrorReader{context.DeadlineExceeded}, context.DeadlineExceeded}} {
		t.Run(tc.name, func(t *testing.T) {
			r := &rotationLogReader{
				files:   []rotationLogFile{{"0.log.20260101-000001", "0.log.20260101-000001.gz"}, {"0.log", "0.log"}},
				current: io.NopCloser(strings.NewReader("")),
				get:     func(string) (io.ReadCloser, error) { return io.NopCloser(tc.reader), nil },
			}
			t.Cleanup(func() { r.Close() })
			_, err := r.Read(make([]byte, 1))
			testkit.Requiref(t, !(!errors.Is(err, tc.cause) || logReadErrorClass(err) != tc.class), "classification=%q error=%v; want %q and cause %v", logReadErrorClass(err), err, tc.class, tc.cause)
		})
	}
}

type rotationErrorReader struct{ err error }

func (r rotationErrorReader) Read([]byte) (int, error) { return 0, r.err }

func TestRotationFailureClassesPreserveUnderlyingError(t *testing.T) {
	root := errors.New("private cause")
	err := rotationFailuref("rotation_inventory_changed", "rotation inventory failed: %w", root)
	testkit.Require(t, errors.Is(err, root), "fixed classification discarded the underlying error")
	testkit.Equal(t, logReadErrorClass(err), "rotation_inventory_changed", "unexpected fixed classification")
	testkit.Equal(t, logReadErrorClass(fmt.Errorf("wrapped: %w", err)), "rotation_inventory_changed", "wrapping lost fixed classification")
}

type rotationCloseProbe struct {
	io.Reader
	closes int
}

func (r *rotationCloseProbe) Close() error { r.closes++; return nil }

func TestRotationCloseReleasesUnconsumedCurrentAndRetainedFiles(t *testing.T) {
	current := &rotationCloseProbe{Reader: strings.NewReader("2026-01-01T00:00:01Z stdout F current\n")}
	old := &rotationCloseProbe{Reader: strings.NewReader("2026-01-01T00:00:00Z stdout F old\n")}
	r := &rotationLogReader{files: []rotationLogFile{{"0.log.20260101-010101", "0.log.20260101-010101"}, {"0.log", "0.log"}}, current: current, get: func(string) (io.ReadCloser, error) { return old, nil }, maxLine: 128, partial: map[string]*rotationCRIRecord{}}
	buf := make([]byte, 1)
	if n, err := r.Read(buf); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	r.Close()
	r.Close()
	testkit.Requiref(t, !(current.closes != 1 || old.closes != 1), "source reader leaked or double-closed: current=%d old=%d", current.closes, old.closes)
}

func rotationFixture(t *testing.T, tail int64, retained, current string) (*kubernetesLogCollector, kubernetesLogTarget, *atomic.Bool, *atomic.Bool) {
	t.Helper()
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	expand := func(s string) string {
		for i, token := range []string{"A", "B", "C"} {
			s = strings.ReplaceAll(s, token+" ", at.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano)+" ")
		}
		return s
	}
	retained, current = expand(retained), expand(current)
	name := "0.log." + at.Add(2*time.Second).Format("20060102-150405") + ".gz"
	dir := "/api/v1/nodes/node-a/proxy/logs/pods/ns_pod-a_uid-a/app/"
	rotated, denied := &atomic.Bool{}, &atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces/ns/pods/pod-a/log":
			if rotated.Load() {
				fmt.Fprint(w, strings.ReplaceAll(current, " stdout F ", " "))
			} else {
				fmt.Fprintf(w, "%s before\n", at.Format(time.RFC3339Nano))
			}
		case dir:
			if denied.Load() {
				http.Error(w, "unavailable", http.StatusForbidden)
				return
			}
			fmt.Fprintf(w, "<a href=\"%s\">retained</a><a href=\"0.log\">current</a>", name)
		case dir + "0.log":
			fmt.Fprint(w, current)
		case dir + name:
			z := gzip.NewWriter(w)
			fmt.Fprint(z, retained)
			testkit.CheckNoErr(t, z.Close())
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL, QPS: 1000, Burst: 1000}))(t)
	p := NewPipeline(Config{Enabled: true, QueueSize: 64, MemoryLimitBytes: 1 << 20, KubernetesLogTailLines: tail, KubernetesLogMaxLinesPerCycle: 64, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod-a", UID: types.UID("uid-a")}, Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "app"}}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", ContainerID: "containerd://container-a"}}}}, container: "app"}
	return c, target, rotated, denied
}
func rotationPoll(t *testing.T, c *kubernetesLogCollector, target kubernetesLogTarget) {
	t.Helper()
	var budget atomic.Int64
	budget.Store(64)
	c.collectCursorTarget(t.Context(), target, &budget)
}
func rotationMessages(t *testing.T, p *Pipeline) []string {
	t.Helper()
	var out []string
	for len(p.queue) > 0 {
		var event Event
		mustNoErr(t, json.Unmarshal((<-p.queue).payload, &event))
		out = append(out, event.Message)
	}
	return out
}
func TestRotationReplayResumesBudgetedEqualTimestampOccurrences(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 1, "A stdout F before\nB stdout F same\nB stdout F same\n", "B stdout F same\nC stdout F after\n")
	rotationPoll(t, c, target)
	rotated.Store(true)
	for i := 0; i < 5; i++ {
		rotationPoll(t, c, target)
	}
	if got := rotationMessages(t, c.pipeline); !reflect.DeepEqual(got, []string{"before", "same", "same", "same", "after"}) {
		t.Fatalf("budgeted replay lost/duplicated records: %v", got)
	}
	testkit.Require(t, !(c.cursors[logTargetKey(target)].RecoveringRotation || c.pipeline.kubernetesLogCursorGaps.Load() != 0), "completed replay retained pending state or reported a gap")
}
func TestRotationReadFailurePreservesCursorAndCanRetry(t *testing.T) {
	c, target, rotated, denied := rotationFixture(t, 10, "A stdout F before\nB stdout F retained\n", "C stdout F after\n")
	now := time.Now().UTC()
	c.clock = func() time.Time { return now }
	rotationPoll(t, c, target)
	before := c.cursors[logTargetKey(target)]
	rotated.Store(true)
	denied.Store(true)
	rotationPoll(t, c, target)
	failed := c.cursors[logTargetKey(target)]
	testkit.Requiref(t, !(!failed.Time.Equal(before.Time) || !failed.RecoveringRotation || failed.NextAttempt.IsZero() || c.pipeline.kubernetesLogLines.Load() != 1), "failed replay advanced or dropped retry state: %+v", failed)
	denied.Store(false)
	now = failed.NextAttempt.Add(time.Second)
	rotationPoll(t, c, target)
	if got := rotationMessages(t, c.pipeline); !reflect.DeepEqual(got, []string{"before", "retained", "after"}) {
		t.Fatal(got)
	}
}
func TestRotationMissingRetainedBoundaryIsReported(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "B stdout F retained\n", "C stdout F after\n")
	rotationPoll(t, c, target)
	rotated.Store(true)
	rotationPoll(t, c, target)
	testkit.Require(t, c.pipeline.kubernetesLogCursorGaps.Load() == 1, "retention loss silently declared recovered")
	testkit.Require(t, c.pipeline.sourceObservations[logTargetKey(target)].Outcome == "rotation_gap", "missing gap outcome")
}

func TestRotationGapRetryDoesNotCountTheSameUnreadBoundaryAgain(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "B stdout F retained\n", "C stdout F after\n")
	now := time.Now().UTC()
	c.clock = func() time.Time { return now }
	rotationPoll(t, c, target)
	key := logTargetKey(target)
	before := c.cursors[key].Time
	// Leave the original record admitted, but reserve every ordinary slot so
	// the missing-boundary replay cannot admit its first remaining record.
	c.pipeline.ordinaryQueuedSlots.Store(int64(cap(c.pipeline.queue)))
	rotated.Store(true)
	for i := 0; i < 3; i++ {
		rotationPoll(t, c, target)
		cur := c.cursors[key]
		row := c.pipeline.sourceObservations[key]
		testkit.Requiref(t, !(!cur.Time.Equal(before) || !cur.RecoveringRotation || row.Outcome != "queue_rejected" || row.Lines != 0), "retry moved the cursor or did not exercise admission rejection: cursor=%+v row=%+v", cur, row)
		if got := c.pipeline.kubernetesLogCursorGaps.Load(); got != 1 || row.GapEvents != 1 {
			t.Fatalf("same unread boundary counted again on retry %d: counter=%d source=%d", i, got, row.GapEvents)
		}
		now = cur.NextAttempt.Add(time.Second)
	}
	c.pipeline.ordinaryQueuedSlots.Store(1)
	rotationPoll(t, c, target)
	if got := rotationMessages(t, c.pipeline); !reflect.DeepEqual(got, []string{"before", "retained", "after"}) {
		t.Fatal("retry skipped or duplicated retained records", got)
	}
	row := c.pipeline.sourceObservations[key]
	testkit.Require(t, !(row.GapEvents != 1 || row.GapReason != "rotation_boundary_missing" || !row.GapLowerBound.Equal(before) || c.cursors[key].RecoveringRotation), "recovery lost the known gap or remained pending", row)
}

func TestRotationGapDeduplicationDoesNotHideANewBoundaryOrWiderInterval(t *testing.T) {
	p := NewPipeline(Config{}, nil)
	c := newKubernetesLogCollectorWithClient(p, nil)
	lower := time.Now().UTC().Add(-time.Minute)
	cur := kubernetesLogCursor{Time: lower}
	for i, upper := range []time.Time{lower.Add(time.Second), lower.Add(2 * time.Second), lower.Add(time.Second)} {
		row := logSourceObservation{Identity: "source", Outcome: "queue_rejected"}
		c.observeRotationGap(&cur, &row, lower, upper, "source")
		p.observeLogSource(row)
		if got := p.kubernetesLogCursorGaps.Load(); got != 1 || !cur.Time.Equal(lower) {
			t.Fatalf("retry %d advanced the cursor or repeated a gap: %d", i, got)
		}
	}
	row := p.sourceObservations["source"]
	testkit.Require(t, !(row.GapEvents != 1 || !row.GapUpperBound.Equal(lower.Add(2*time.Second))), "wider gap evidence was erased", row)
	nextLower := lower.Add(3 * time.Second)
	row = logSourceObservation{Identity: "source", Outcome: "rotation_gap"}
	c.observeRotationGap(&cur, &row, nextLower, nextLower.Add(time.Second), "source")
	p.observeLogSource(row)
	if got := p.kubernetesLogCursorGaps.Load(); got != 2 || p.sourceObservations["source"].GapEvents != 2 {
		t.Fatal("new boundary gap was hidden", got)
	}
}

func TestRotationGapWarningRateLimitedAcrossAdvancingBoundaries(t *testing.T) {
	var buf bytes.Buffer
	p := NewPipeline(Config{}, log.New(&buf, "", 0))
	c := newKubernetesLogCollectorWithClient(p, nil)
	now := time.Now().UTC().Truncate(time.Second)
	c.clock = func() time.Time { return now }
	cur := kubernetesLogCursor{Time: now.Add(-time.Minute)}
	var row logSourceObservation
	c.observeRotationGap(&cur, &row, now.Add(-time.Minute), now, "source")
	testkit.Require(t, strings.Count(buf.String(), "cursor boundary") == 1, "initial rotation gap should log once", buf.String())
	now = now.Add(2 * time.Minute)
	c.observeRotationGap(&cur, &row, now.Add(-time.Minute), now, "source")
	testkit.Require(t, p.kubernetesLogCursorGaps.Load() == 2, "gap counter should still increment")
	testkit.Require(t, strings.Count(buf.String(), "cursor boundary") == 1, "repeated rotation gap within repeat interval should be suppressed", buf.String())
	now = now.Add(kubernetesLogWarningRepeatInterval)
	c.observeRotationGap(&cur, &row, now.Add(-time.Minute), now, "source")
	testkit.Require(t, p.kubernetesLogCursorGaps.Load() == 3, "gap counter should continue incrementing")
	testkit.Require(t, strings.Count(buf.String(), "cursor boundary") == 2, "rotation gap past repeat interval should emit reminder", buf.String())
}

func TestRotationDirectoryIgnoresForeignPathsAndRestarts(t *testing.T) {
	body := "<a href=\"0.log\">current</a><a href=\"0.log.20260101-010101.gz\">old</a>" +
		"<a href=\"../0.log.20260101-020202\">escape</a><a href=\"https://example.test/0.log\">remote</a>" +
		"<a href=\"1.log.20260101-010101\">foreign</a><a href=\"0.log.20261399-999999\">bad date</a>" +
		"<a href=\"0.log.20260101-010101\">plain equivalent</a><a href=\"0.log.20260101-010101.tmp\">temporary</a>"
	got, err := parseRotationLogFiles(strings.NewReader(body), "0.log")
	want := []rotationLogFile{{"0.log.20260101-010101", "0.log.20260101-010101"}, {"0.log", "0.log"}}
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(got, want)), got, err)
	testkit.WantErr(t, testkit.Err(parseRotationLogFiles(strings.NewReader(strings.Repeat("x", 65537)), "0.log")), "unbounded directory accepted")
	many := "<a href=\"0.log\">current</a>"
	for i := 0; i < 17; i++ {
		many += fmt.Sprintf("<a href=\"0.log.20260101-0101%02d\">old</a>", i)
	}
	testkit.WantErr(t, testkit.Err(parseRotationLogFiles(strings.NewReader(many), "0.log")), "unbounded inventory accepted")
}
func TestRotationDirectoryUsesExactPodAndPreviousContainer(t *testing.T) {
	_, target, _, _ := rotationFixture(t, 10, "", "")
	target.pod.Status.ContainerStatuses[0].RestartCount = 2
	target.pod.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ContainerID: "containerd://old"}
	target.previous = true
	directory, prefix, ok := rotationLogDirectory(target)
	testkit.Require(t, !(!ok || prefix != "1.log" || directory != "/api/v1/nodes/node-a/proxy/logs/pods/ns_pod-a_uid-a/app/"), directory, prefix, ok)
	target.pod.UID = "../foreign"
	if _, _, ok = rotationLogDirectory(target); ok {
		t.Fatal("path traversal accepted")
	}
}
func rawRotationReader(t *testing.T, old, current string, maxLine int) *rotationLogReader {
	t.Helper()
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	fmt.Fprint(z, old)
	mustNoErr(t, z.Close())
	r := &rotationLogReader{
		files:   []rotationLogFile{{"0.log.20260101-000001", "0.log.20260101-000001.gz"}, {"0.log", "0.log"}},
		current: io.NopCloser(strings.NewReader(current)),
		get:     func(string) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(compressed.Bytes())), nil },
		maxLine: maxLine, partial: map[string]*rotationCRIRecord{},
	}
	t.Cleanup(func() { r.Close() })
	return r
}
func TestRotationCRIFragmentsSurviveFilesAndStreamInterleaving(t *testing.T) {
	at := "2026-01-01T00:00:00Z"
	r := rawRotationReader(t, at+" stdout P hel\r\n"+at+" stderr F note\n", at+" stdout F lo\n", 128)
	got, err := io.ReadAll(r)
	testkit.Requiref(t, !(err != nil || string(got) != at+" hel\rlo\n"+at+" note\n"), "fragment reconstruction: %q %v", got, err)
}
func TestRotationCRIRejectsTruncatedMalformedAndOversizedSources(t *testing.T) {
	at := "2026-01-01T00:00:00Z"
	for name, tc := range map[string]struct{ input, class string }{
		"partial_record":    {at + " stdout P incomplete\n", "record_incomplete"},
		"partial_file":      {at + " stdout F cut", "record_incomplete"},
		"invalid_stream":    {at + " other F message\n", "rotation_cri_record_invalid"},
		"invalid_timestamp": {"yesterday stdout F message\n", "rotation_cri_timestamp_invalid"},
		"large_record":      {at + " stdout F " + strings.Repeat("x", 129) + "\n", "rotation_cri_record_limit"},
	} {
		t.Run(name, func(t *testing.T) {
			r := rawRotationReader(t, "", tc.input, 128)
			if _, err := io.ReadAll(r); err == nil || logReadErrorClass(err) != tc.class {
				t.Fatalf("classification=%q error=%v; want %q", logReadErrorClass(err), err, tc.class)
			}
		})
	}
	r := rawRotationReader(t, "", at+" stdout F bounded\n", 128)
	r.decodedBytes = rotationReadLimit
	if _, err := io.ReadAll(r); err == nil || logReadErrorClass(err) != "rotation_decoded_limit" {
		t.Fatalf("decoded-byte bound classification=%q error=%v", logReadErrorClass(err), err)
	}
	r = rawRotationReader(t, "", at+" stdout F complete\n"+at+" stdout F cut", 128)
	got, err := io.ReadAll(r)
	testkit.Requiref(t, !(!errors.Is(err, errIncompleteKubernetesLogRecord) || string(got) != at+" complete\n"), "safe prefix/truncation lost: %q %v", got, err)
}

func TestRemoteRetainedReadsDistinguishProgressStallAndSchedulerBudget(t *testing.T) {
	for _, mode := range []string{"progress", "stall", "budget", "short", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now().UTC()
				at := start.Add(-time.Minute)
				line := func(n int) string {
					return fmt.Sprintf("%s stdout F item-%d\n", at.Add(time.Duration(n)*time.Second).Format(time.RFC3339Nano), n)
				}
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				delivered := 0
				retry := false
				c, p := streamBackoffCollector(t, func(r *http.Request) io.Reader {
					switch {
					case strings.HasSuffix(r.URL.Path, "/"):
						return strings.NewReader("<a href=\"0.log\">active</a><a href=\"0.log.20260101-010000\">old</a>")
					case strings.HasSuffix(r.URL.Path, "/0.log"):
						return strings.NewReader(line(4))
					case strings.HasSuffix(r.URL.Path, "/0.log.20260101-010000"):
						if retry {
							return strings.NewReader(line(0) + line(1) + line(2) + line(3))
						}
						return logStreamReader(func(b []byte) (int, error) {
							if delivered == 4 {
								return 0, io.EOF
							}
							delay := 2 * time.Second
							if mode == "stall" && delivered == 1 {
								delay = 8 * time.Second
							}
							if mode == "budget" {
								delay = 4 * time.Second
							}
							if mode == "cancel" && delivered == 1 {
								stop()
							}
							select {
							case <-r.Context().Done():
								return 0, r.Context().Err()
							case <-time.After(delay):
								n := copy(b, line(delivered))
								delivered++
								return n, nil
							}
						})
					default:
						t.Fatalf("unexpected stream %s", r.URL.Path)
						return nil
					}
				})
				if mode != "short" {
					p.cfg.KubernetesLogPollInterval = 30 * time.Second
				}
				pod := runningLogPod("retained")
				pod.UID = "retained-uid"
				target := kubernetesLogTarget{pod: pod, container: "app"}
				key := logTargetKey(target)
				c.cursors = map[string]kubernetesLogCursor{key: {Time: at, Boundary: map[[32]byte]int{}, RecoveringRotation: true}}
				collectStreamTarget(c, ctx, target)
				row, cur := p.sourceObservations[key], c.cursors[key]
				elapsed, lines := time.Since(start), p.kubernetesLogLines.Load()
				backedOff := c.nodeRetries["node"].blocksRead(time.Now())
				t.Logf("elapsed=%s lines=%d outcome=%q error=%q nodeBackoff=%t", elapsed, lines, row.Outcome, row.ErrorClass, backedOff)
				switch mode {
				case "progress":
					if elapsed != 8*time.Second || lines != 5 || row.Outcome != "rotation_recovered" || backedOff || !cur.PendingAt.IsZero() {
						t.Fatal("active retained recovery blocked a reachable node or skipped a log")
					}
				case "stall":
					if elapsed != 7*time.Second || lines != 1 || row.ErrorClass != "deadline" || !backedOff {
						t.Fatal("idle timeout must still protect siblings after the last successful read")
					}
				case "budget", "short":
					if elapsed != p.cfg.KubernetesLogPollInterval/3 || lines != 2 || backedOff || row.ErrorClass != "rotation_time_limit" {
						t.Fatal("a progressing source must yield the rest of the cycle without quarantining its siblings")
					}
				case "cancel":
					if elapsed != 2*time.Second || lines != 1 || backedOff || row.Outcome != "canceled" {
						t.Fatal("parent cancellation must stop the read without penalizing the node")
					}
				}
				if mode == "progress" {
					return
				}
				if !cur.RecoveringRotation || cur.PendingAt.IsZero() || !cur.Time.Equal(at.Add(time.Duration(lines-1)*time.Second)) {
					t.Fatal("lost the resume cursor for an unfinished rotation")
				}

				// Retry the same inclusive archive after any source and node
				// delays. Each admitted line must appear exactly once.
				time.Sleep(time.Minute)
				retry = true
				collectStreamTarget(c, t.Context(), target)
				cur = c.cursors[key]
				if cur.RecoveringRotation || !cur.PendingAt.IsZero() || c.nodeRetries["node"].Failures != 0 || len(p.queue) != 5 {
					t.Fatalf("recovery did not converge: pending=%v queued=%d", cur.PendingAt, len(p.queue))
				}
				want := []string{"item-0", "item-1", "item-2", "item-3", "item-4"}
				if got := rotationMessages(t, p); !reflect.DeepEqual(got, want) {
					t.Fatalf("retry skipped or replayed a record: %v", got)
				}
			})
		})
	}
}
