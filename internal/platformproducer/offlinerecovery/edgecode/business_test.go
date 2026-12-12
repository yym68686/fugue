package edgecode

import (
	"testing"
	"time"
)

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
