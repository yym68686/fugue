package offlinerecovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func previewFixture() []platformproducer.OfflineEdge {
	a := platformproducer.OfflineEdge{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "maintenance",
		Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: "recovery.example.test", Path: "/",
			ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5, SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800}}
	b := a
	b.EdgeID, b.PublicIPv4 = "edge-b", "1.1.1.1"
	return []platformproducer.OfflineEdge{a, b}
}

func TestPreviewBindsInputsAndDueOrder(t *testing.T) {
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	holds := previewFixture()
	a, b := platformproducer.OfflineRecoveryKey(holds[0]), platformproducer.OfflineRecoveryKey(holds[1])
	last := map[string]time.Time{a: at.Add(-8 * time.Minute), b: at.Add(-5 * time.Minute)}
	read := func(_ context.Context, key string) (time.Time, error) {
		v, ok := last[key]
		if !ok {
			return time.Time{}, errors.New("missing checkpoint")
		}
		return v, nil
	}
	preview := func(expectedDue int) SchedulePreview {
		t.Helper()
		got, err := PreviewVerifiedRoutes(t.Context(), at, holds, read)
		testkit.Requiref(t, !(err != nil || got.Declarations != 2 || got.Due != expectedDue), "preview = %+v, %v; want 2 declarations, %d due", got, err, expectedDue)
		return got
	}
	first := preview(2)
	last[b] = at.Add(-6 * time.Minute)
	changedLast := preview(2)
	testkit.Requiref(t, !(changedLast.InputDigest == first.InputDigest || changedLast.DueDigest != first.DueDigest), "expected changed input with the same order: %+v / %+v", first, changedLast)
	last[b] = at.Add(-10 * time.Minute)
	reordered := preview(2)
	testkit.Require(t, reordered.DueDigest != first.DueDigest, "different retry order produced the same decision digest")
	last[b] = at.Add(-5*time.Minute + time.Nanosecond)
	preview(1)
	last[b] = time.Time{}
	preview(2)
	delete(last, b)
	if got, err := PreviewVerifiedRoutes(t.Context(), at, holds, read); err == nil || got != (SchedulePreview{}) {
		t.Fatalf("a partial checkpoint read produced evidence: %+v, %v", got, err)
	}
}

func TestPreviewRejectsNonRouteTaskBeforeReading(t *testing.T) {
	holds := previewFixture()
	holds[0].Recovery = nil
	read := func(context.Context, string) (time.Time, error) {
		t.Fatal("non-route declaration should be rejected before checkpoint reads")
		return time.Time{}, nil
	}
	if got, err := PreviewVerifiedRoutes(t.Context(), time.Now(), holds, read); err == nil || got != (SchedulePreview{}) {
		t.Fatalf("unexpected non-route schedule: %+v, %v", got, err)
	}
}
