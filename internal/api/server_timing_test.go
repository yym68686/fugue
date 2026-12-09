package api

import (
	"fmt"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestServerTimingAggregatesRetriesAndBoundsHeaderMetrics(t *testing.T) {
	r := newServerTimingRecorder()
	for i := 0; i < 500; i++ {
		r.Add("billing_inputs", time.Millisecond)
	}
	testkit.Equal(t, r.headerValue(), "billing_inputs;dur=500.0", "retry timings were not aggregated")
	for i := 0; i < 100; i++ {
		r.Add(fmt.Sprintf("stage_%d", i), time.Millisecond)
	}
	testkit.Equal(t, len(strings.Split(r.headerValue(), ",")), 64, "unbounded metric count")
}
