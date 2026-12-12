package frontnetwork

import "testing"

func TestForwardingFailed(t *testing.T) {
	for _, tc := range []struct {
		stats *PassiveStats
		want  bool
	}{
		{nil, false},
		{&PassiveStats{}, false},
		{&PassiveStats{RecentForwardError: 9}, false},
		{&PassiveStats{RecentForwardError: 10}, true},
		{&PassiveStats{RecentForwardError: 3, RecentForwardOK: 27}, false},
		{&PassiveStats{RecentForwardError: 3, RecentForwardOK: 26}, true},
	} {
		if got := tc.stats.ForwardingFailed(); got != tc.want {
			t.Errorf("ForwardingFailed(%+v) = %v, want %v", tc.stats, got, tc.want)
		}
	}
}
