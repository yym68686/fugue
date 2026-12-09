package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRolloutTimelineDrainSummaryCombinesLogsAndKubernetesEvents(t *testing.T) {
	drain := rolloutTimelineDrainSummary(
		[]map[string]any{
			{
				"timestamp": "2026-07-05T00:00:00Z",
				"pod":       "app-demo-abc",
				"message":   "2026/07/05 00:00:00 fugue_drain_start pod=app-demo-abc namespace=tenant-demo ports=8080 timeout_seconds=600 quiet_period_seconds=2 poll_interval_ms=200",
			},
			{
				"timestamp": "2026-07-05T00:00:03Z",
				"pod":       "app-demo-abc",
				"message":   "2026/07/05 00:00:03 fugue_drain_sample active_connections=2 states=ESTABLISHED=2 waited_ms=3000",
			},
			{
				"timestamp": "2026-07-05T00:00:05Z",
				"pod":       "app-demo-abc",
				"message":   "2026/07/05 00:00:05 fugue_drain_complete reason=idle waited_ms=5000 active_connections=0 max_active_connections=2 observer_errors=0",
			},
		},
		[]map[string]any{
			{
				"timestamp":     "2026-07-05T00:00:01Z",
				"reason":        "Killing",
				"involved_kind": "Pod",
				"involved_name": "app-demo-abc",
			},
			{
				"timestamp":     "2026-07-05T00:00:06Z",
				"reason":        "SuccessfulDelete",
				"message":       "Deleted pod: app-demo-abc",
				"involved_kind": "ReplicaSet",
				"involved_name": "app-demo",
			},
			{
				"timestamp":     "2026-07-05T00:01:00Z",
				"reason":        "timeout",
				"message":       "reason=timeout waited_ms=600000 active_connections=2 max_active_connections=9 observer_errors=0",
				"involved_kind": "Pod",
				"involved_name": "app-demo-def",
			},
		},
	)

	testkit.Requiref(t, len(drain) == 2, "expected two drain records, got %#v", drain)
	first := drain[0]
	testkit.Requiref(t, !(first["pod"] != "app-demo-abc" || first["old_pod_drain_start"] != "2026-07-05T00:00:00Z"), "unexpected first drain record start: %#v", first)
	testkit.Requiref(t, !(first["last_sample"] != "2026-07-05T00:00:03Z" || first["last_sample_active_connections"] != "2"), "unexpected first drain record sample: %#v", first)
	testkit.Requiref(t, !(first["final_reason"] != "idle" || first["waited_ms"] != "5000" || first["max_active_connections"] != "2"), "unexpected first drain final result: %#v", first)
	testkit.Requiref(t, !(first["old_pod_termination_started_at"] != "2026-07-05T00:00:01Z" || first["old_pod_delete_requested_at"] != "2026-07-05T00:00:06Z"), "unexpected termination or delete request: %#v", first)
	testkit.Requiref(t, !(first["old_pod_actual_disappear_time"] != nil || first["old_pod_confirmed_absent_at"] != nil), "Killing or SuccessfulDelete was treated as proof of absence: %#v", first)

	second := drain[1]
	testkit.Requiref(t, !(second["pod"] != "app-demo-def" || second["final_reason"] != "timeout" || second["final_result_source"] != "kubernetes_event"), "unexpected kubernetes event drain final result: %#v", second)
}

type podPresenceFunc func(context.Context, string, string) (bool, error)

func (f podPresenceFunc) podExists(ctx context.Context, ns, pod string) (bool, error) {
	return f(ctx, ns, pod)
}

func TestRolloutTimelineRequiresDirectAbsenceEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exists bool
		err    error
		want   bool
	}{
		{"still terminating", true, nil, false},
		{"not found", false, nil, true},
		{"read failed", false, errors.New("denied"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := map[string]any{"pod": "old-pod", "old_pod_termination_started_at": "2026-07-05T00:00:01Z"}
			confirmRolloutTimelinePodAbsence(context.Background(), podPresenceFunc(func(_ context.Context, ns, name string) (bool, error) {
				testkit.Requiref(t, !(ns != "app-namespace" || name != "old-pod"), "wrong Pod lookup: %s/%s", ns, name)
				return tc.exists, tc.err
			}), "app-namespace", []map[string]any{record})
			_, err := time.Parse(time.RFC3339Nano, timelineField(record, "old_pod_confirmed_absent_at"))
			testkit.Requiref(t, (err == nil) == tc.want, "wrong absence evidence: %#v", record)
		})
	}
}

func TestRolloutTimelineOnlyShowsReleaseFromOwnedOriginResponse(t *testing.T) {
	app := model.App{ID: "app-a", TenantID: "tenant-a"}
	row := map[string]any{"app_id": app.ID, "tenant_id": app.TenantID, "request_id": "request-a", "observed_release_id": "release-old", "bundle_version": "edge-bundle"}
	if got := observedRolloutRequestRelease(app, time.Now(), row); got == nil || got.ReleaseID != "release-old" || got.BundleVersion != "edge-bundle" {
		t.Fatal(got)
	}
	for key, wrong := range map[string]string{"tenant_id": "tenant-b", "app_id": "", "observed_release_id": ""} {
		previous := row[key]
		row[key] = wrong
		if got := observedRolloutRequestRelease(app, time.Now(), row); got != nil {
			t.Fatalf("non-proof field %s returned a release", key)
		}
		row[key] = previous
	}
}
