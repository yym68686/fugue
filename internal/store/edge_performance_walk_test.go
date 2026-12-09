package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestWalkEdgePerformanceSamplesPreservesRowsAndStopsOnError(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	samples := []model.EdgePerformanceSample{
		{ID: "b", Hostname: "one.example.test", EdgeID: "a", EdgeGroupID: "a", SampledAt: now, SampleCount: 3, TTFBMS: 42, ClientTCPRTTMS: 7.5},
		{ID: "a", Hostname: "one.example.test", EdgeID: "b", EdgeGroupID: "a", SampledAt: now, SampleCount: 2},
		{ID: "old", Hostname: "one.example.test", EdgeGroupID: "a", SampledAt: now.Add(-time.Hour)},
		{ID: "future", Hostname: "two.example.test", EdgeGroupID: "a", SampledAt: now.Add(time.Hour)},
	}
	mustNoErr(t, s.RecordEdgePerformanceSamples(samples, time.Time{}))
	for _, host := range []string{"", "One.Example.Test."} {
		want, err := s.ListEdgePerformanceSamples(host, now)
		mustNoErr(t, err)
		var got []model.EdgePerformanceSample
		err = s.WalkEdgePerformanceSamples(context.Background(), host, now, func(sample model.EdgePerformanceSample) error { got = append(got, sample); return nil })
		testkit.Requiref(t, !(err != nil || !reflect.DeepEqual(got, want)), "cursor changed ordered values: got=%+v want=%+v err=%v", got, want, err)
	}
	sentinel := errors.New("consumer stopped")
	calls := 0
	err := s.WalkEdgePerformanceSamples(context.Background(), "", now, func(model.EdgePerformanceSample) error { calls++; return sentinel })
	testkit.Requiref(t, !(!errors.Is(err, sentinel) || calls != 1), "callback failure ignored: calls=%d err=%v", calls, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = s.WalkEdgePerformanceSamples(ctx, "", now, func(model.EdgePerformanceSample) error { t.Fatal("callback after cancellation"); return nil })
	testkit.Requiref(t, errors.Is(err, context.Canceled), "cancellation: %v", err)
}
