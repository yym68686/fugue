package evidence

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReadClosedWindowsCapsEachEdgeAndKeepsIntervalsSeparate(t *testing.T) {
	now := time.Date(2026, time.May, 1, 12, 4, 17, 0, time.UTC)
	ends := []time.Time{now.Truncate(5 * time.Minute), now.Truncate(5 * time.Minute).Add(-30 * time.Minute)}
	edges := []string{"a", "b"}
	calls := 0
	read := func(_ context.Context, got []string, since, end time.Time, limit int) ([]model.EdgeNetworkSample, error) {
		testkit.Require(t, !(calls >= len(ends) || end != ends[calls] || since != ends[calls].Add(-30*time.Minute) ||
			limit != 1024 || !slices.Equal(got, edges)), "unexpected closed window request")
		calls++
		rows := make([]model.EdgeNetworkSample, 1025)
		for i := range 1024 {
			rows[i].EdgeID = "a"
		}
		rows[1024].EdgeID = "b"
		return rows, nil
	}
	out, err := ReadClosedWindows(t.Context(), now, edges, read)
	testkit.Requiref(t, !(err != nil || calls != 2 || out.CurrentEnd != ends[0] || out.PriorEnd != ends[1] ||
		out.CappedEdges != 1 || len(out.Current) != 1024 || len(out.Prior) != 1024 ||
		out.Current[1023].EdgeID != "b" || out.Prior[1023].EdgeID != "b"), "unexpected shared cap or time windows: calls=%d capped=%d err=%v", calls, out.CappedEdges, err)
}

func TestReadClosedWindowsDiscardsPartialResults(t *testing.T) {
	missing := errors.New("fixture is unavailable")
	calls := 0
	out, err := ReadClosedWindows(t.Context(), time.Now(), []string{"a"},
		func(context.Context, []string, time.Time, time.Time, int) ([]model.EdgeNetworkSample, error) {
			calls++
			if calls == 2 {
				return nil, missing
			}
			return []model.EdgeNetworkSample{{EdgeID: "a"}}, nil
		})
	testkit.Require(t, !(!errors.Is(err, missing) || out.Current != nil || out.Prior != nil || !out.CurrentEnd.IsZero() || !out.PriorEnd.IsZero()), "partial evidence survived a failed window read")
}
