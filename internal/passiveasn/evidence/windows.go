package evidence

import (
	"context"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
)

const sampleLimitPerEdge = 1023

type ReadSampleWindow func(context.Context, []string, time.Time, time.Time, int) ([]model.EdgeNetworkSample, error)

type ClosedWindows struct {
	CurrentEnd, PriorEnd time.Time
	Current, Prior       []model.EdgeNetworkSample
	CappedEdges          int
}

// ReadClosedWindows replays the same two non-overlapping closed intervals and
// reads one sentinel row per Edge above the accepted limit. Do not treat a
// partially read pair as comparable evidence.
func ReadClosedWindows(ctx context.Context, now time.Time, edges []string, read ReadSampleWindow) (ClosedWindows, error) {
	current := now.Truncate(edgequality.PassiveASNInterval)
	prior := current.Add(-edgequality.PassiveASNWindow)
	capped := make(map[string]bool)
	load := func(end time.Time) ([]model.EdgeNetworkSample, error) {
		batch, err := read(ctx, edges, end.Add(-edgequality.PassiveASNWindow), end, sampleLimitPerEdge+1)
		if err != nil {
			return nil, err
		}
		counts := make(map[string]int, len(edges))
		return slices.DeleteFunc(batch, func(sample model.EdgeNetworkSample) bool {
			counts[sample.EdgeID]++
			over := counts[sample.EdgeID] > sampleLimitPerEdge
			if over {
				capped[sample.EdgeID] = true
			}
			return over
		}), nil
	}
	samples, err := load(current)
	if err != nil {
		return ClosedWindows{}, err
	}
	history, err := load(prior)
	if err != nil {
		return ClosedWindows{}, err
	}
	return ClosedWindows{CurrentEnd: current, PriorEnd: prior, Current: samples, Prior: history, CappedEdges: len(capped)}, nil
}
