package edgecode

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func TestWorkerBusinessSuccessUsesDeclaredPortAndRechecksUID(t *testing.T) {
	var worker corev1.Pod
	worker.Name, worker.UID = "worker", "selected"
	worker.Spec.Containers = []corev1.Container{{Name: "edge", Ports: []corev1.ContainerPort{{Name: "health", ContainerPort: 9312, Protocol: corev1.ProtocolTCP}}}}
	mux := http.NewServeMux()
	mux.HandleFunc("/pods/worker:9312/proxy/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("fugue_edge_last_business_success_timestamp_seconds 1700000000.000000123\n"))
	})
	mux.HandleFunc("/pods/worker", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"metadata":{"uid":"selected"}}`))
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	reader := Reader{Client: server.Client(), BaseURL: server.URL, Namespace: "test"}
	if got := reader.workerBusinessSuccess(t.Context(), "", &worker); !got.Equal(time.Unix(1700000000, 123)) {
		t.Fatalf("missing business request: %v", got)
	}
	worker.UID = "replaced"
	if !reader.workerBusinessSuccess(t.Context(), "", &worker).IsZero() {
		t.Fatal("accepted success from another pod")
	}
}

func TestBusinessSuccessTime(t *testing.T) {
	const prefix = "fugue_edge_last_business_success_timestamp_seconds "
	const sample = prefix + "1700000000.000000123\n"
	now := time.Unix(1700000000, 124).UTC()
	if got := businessSuccessTime([]byte("# HELP "+prefix+"timestamp\n"+sample+"other 1\n"), now); !got.Equal(now.Add(-time.Nanosecond)) {
		t.Fatalf("lost request precision: %v", got)
	}
	for _, raw := range []string{"", sample + sample, prefix + "NaN", prefix + "1700000000.000000125", prefix + "1700000000.123", prefix + "1700000000.000000123 0"} {
		if got := businessSuccessTime([]byte(raw), now); !got.IsZero() {
			t.Errorf("accepted %q as %v", raw, got)
		}
	}
}
