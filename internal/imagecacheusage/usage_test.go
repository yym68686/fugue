package imagecacheusage

import "testing"
import "fugue/internal/testkit"

func TestConservativeUsedPercentCountsReservedBlocksAsUnavailable(t *testing.T) {
	t.Parallel()

	const (
		capacity  = int64(1_000)
		available = int64(100)
		reported  = 70.0
	)
	testkit.Equal(t, ConservativeUsedPercent(reported, capacity, available), 90, "conservative used percent")
}

func TestConservativeUsedPercentNeverLowersReportedValue(t *testing.T) {
	t.Parallel()

	testkit.Equal(t, ConservativeUsedPercent(91, 1_000, 200), 91, "conservative used percent")
}

func TestConservativeUsedPercentRejectsInvalidCapacityEvidence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		capacity  int64
		available int64
	}{
		{name: "missing capacity", capacity: 0, available: 0},
		{name: "negative available", capacity: 1_000, available: -1},
		{name: "available exceeds capacity", capacity: 1_000, available: 1_001},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testkit.Equal(t, ConservativeUsedPercent(42, tt.capacity, tt.available), 42, "conservative used percent")
		})
	}
}
