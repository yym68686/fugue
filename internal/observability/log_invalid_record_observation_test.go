package observability

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestInvalidLogRecordKeepsActualReadWithoutPayloadOrCursorChanges(t *testing.T) {
	for _, trial := range []struct{ line, class, gapReason string }{
		{"unable to retrieve container logs for containerd://private-runtime", "runtime_log_unavailable_message", "runtime_log_unavailable"},
		{"private-record", "timestamp_missing", "invalid_log_record"},
		{"private-time private-payload", "timestamp_invalid", "invalid_log_record"},
		{"0001-01-01T00:00:00Z private-payload", "timestamp_zero", "invalid_log_record"},
		{"", "timestamp_missing", "invalid_log_record"},
	} {
		t.Run(trial.class+fmt.Sprint(len(trial.line)), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintln(w, trial.line)
			}))
			defer server.Close()
			client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
			mustNoErr(t, err)
			p := NewPipeline(Config{Enabled: true, QueueSize: 32}, nil)
			c := newKubernetesLogCollectorWithClient(p, client)
			target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}}, container: "app"}
			key := logTargetKey(target)
			before := time.Now().UTC().Add(-time.Minute)
			c.cursors = map[string]kubernetesLogCursor{key: {Time: before}}
			var budget atomic.Int64
			budget.Store(5)
			c.collectCursorTarget(t.Context(), target, &budget)
			value, err := p.DiagnosticSources(t.Context())
			mustNoErr(t, err)
			result := value.(map[string]any)
			row := result["sources"].([]logSourceObservation)[0]
			fact := row.InvalidRecord
			testkit.Requiref(t, !(fact == nil || fact.Class != trial.class || fact.RecordBytes != len(trial.line) || fact.ObservedAt.IsZero() || fact.Read.Phase != "pod_log" || !fact.Read.StreamOpened || !fact.Read.RequestWritten || !fact.Read.FirstResponseByte || fact.Read.BodyBytes == 0), "missing actual rejection/read milestones: %+v", fact)
			testkit.Require(t, !(!c.cursors[key].Time.Equal(before) || !c.cursors[key].SourceUnavailable || row.GapEvents != 1 || budget.Load() != 5 || p.kubernetesLogLines.Load() != 0 || row.Errors != 0), "diagnostics changed cursor, queue, gap or error behavior")
			testkit.Requiref(t, row.GapReason == trial.gapReason, "gap reason %q, want %q", row.GapReason, trial.gapReason)
			p.observeLogSource(logSourceObservation{Identity: key, Outcome: "drained"})
			fact.Class = "changed"
			history := result["gap_history"].(map[string]any)["receipts"].([]logGapObservation)
			testkit.Require(t, !(len(history) != 1 || history[0].InvalidRecord == nil || history[0].InvalidRecord.Class != trial.class), "gap lost rejection evidence or aliases the source projection")
			if history[0].Reason != trial.gapReason {
				t.Fatalf("retained gap reason %q, want %q", history[0].Reason, trial.gapReason)
			}
			history[0].InvalidRecord.Read.Phase = "changed"
			value, _ = p.DiagnosticSources(t.Context())
			history = value.(map[string]any)["gap_history"].(map[string]any)["receipts"].([]logGapObservation)
			testkit.Require(t, history[0].InvalidRecord.Read.Phase == "pod_log", "returned history aliases retained diagnostic state")
			raw, _ := json.Marshal(value)
			testkit.Require(t, !(strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "containerd://")), "invalid record payload escaped into diagnostic state")
		})
	}
}
