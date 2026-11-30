package releaseguardian

import (
	"testing"
	"time"

	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRegistryRehomeImportPollMatchesExactWorker(t *testing.T) {
	now := time.Now().UTC()
	intent := digest([]byte("fixture intent"))
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod, *productioncontrol.DatabaseImportObservation, *productioncontrol.DatabaseImportPoll)
	}{
		{name: "drained exact worker"},
		{name: "wrong intent", change: func(_ *corev1.Pod, _ *productioncontrol.DatabaseImportObservation, poll *productioncontrol.DatabaseImportPoll) {
			poll.IntentDigest = digest([]byte("prior intent"))
		}},
		{name: "stale poll", change: func(_ *corev1.Pod, _ *productioncontrol.DatabaseImportObservation, poll *productioncontrol.DatabaseImportPoll) {
			poll.PolledAt = now.Add(-21 * time.Second)
		}},
		{name: "pooler or SNAT", change: func(_ *corev1.Pod, _ *productioncontrol.DatabaseImportObservation, poll *productioncontrol.DatabaseImportPoll) {
			poll.ClientIP = "10.44.0.5"
		}},
		{name: "replacement reused IP", change: func(pod *corev1.Pod, _ *productioncontrol.DatabaseImportObservation, _ *productioncontrol.DatabaseImportPoll) {
			pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(now.Add(-time.Second))
		}},
		{name: "running import", change: func(_ *corev1.Pod, q *productioncontrol.DatabaseImportObservation, _ *productioncontrol.DatabaseImportPoll) {
			q.HasRunning = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := corev1.Pod{Status: corev1.PodStatus{
				PodIP: "10.42.1.16",
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "worker", Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-time.Minute))}},
				}},
			}}
			q := productioncontrol.DatabaseImportObservation{
				Resource: productioncontrol.DatabaseImportQueueResource, Owner: "worker", PendingIntent: intent,
				NativeGate: true, WriterFenced: true, DrainFenced: true, ClaimsPaused: true, ObservedAt: now,
			}
			poll := productioncontrol.DatabaseImportPoll{IntentDigest: intent, ClientIP: pod.Status.PodIP, PolledAt: now.Add(-time.Second)}
			if tc.change != nil {
				tc.change(&pod, &q, &poll)
			}
			if err := verifyRegistryRehomeImportPoll(pod, "worker", intent, q, poll, now, now); (err == nil) != (tc.change == nil) {
				t.Fatalf("unexpected poll verification: %v", err)
			}
		})
	}
}
