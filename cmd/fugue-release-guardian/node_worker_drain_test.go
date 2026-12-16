package main

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
)

func TestNodeWorkerDrainCompletionMustMatchExactGrant(t *testing.T) {
	grant := edgegroupfront.WorkerDrainGrant{Serving: edgegroupfront.ActivationState{Generation: 913}, Deadline: time.Unix(10000, 0)}
	valid := strings.Join([]string{"# TYPE fugue_edge_front_worker_drain_capability gauge", "fugue_edge_front_worker_drain_capability 1", "fugue_edge_front_worker_drain_last_generation 913", "fugue_edge_front_worker_drain_last_deadline_seconds 10000", "fugue_edge_front_worker_drain_last_remaining 0", "fugue_edge_front_worker_drain_last_forced 2", "fugue_edge_front_worker_drain_last_completed 1", ""}, "\n")
	if m := parseNodeWorkerDrainMetrics([]byte(valid), grant); !m.completed || m.forced != 2 {
		t.Fatal("exact mounted and completed grant was not recognized")
	}
	for _, bad := range []string{strings.Replace(valid, "generation 913", "generation 912", 1), strings.Replace(valid, "seconds 10000", "seconds 10001", 1), strings.Replace(valid, "remaining 0", "remaining 1", 1), strings.Replace(valid, "completed 1", "completed 0", 1), strings.Replace(valid, "last_forced 2", "last_forced -1", 1), strings.Replace(valid, "last_forced 2", "unrelated 2", 1), valid + "fugue_edge_front_worker_drain_last_forced 3\n", valid + "fugue_edge_front_worker_drain_last_completed 1\n"} {
		if m := parseNodeWorkerDrainMetrics([]byte(bad), grant); m.completed || m.due(grant, grant.Deadline) {
			t.Fatalf("accepted incomplete or foreign grant acknowledgement: %s", bad)
		}
	}
}

func TestRetainedDeadlineNeedsExactOutstandingDrain(t *testing.T) {
	g := edgegroupfront.WorkerDrainGrant{Serving: edgegroupfront.ActivationState{Generation: 17}, Deadline: time.Unix(600, 0), HealthyAt: time.Unix(0, 0)}
	const prefix = "fugue_edge_front_worker_drain_"
	pending := prefix + strings.Join([]string{"capability 1", "last_generation 17", "last_deadline_seconds 600", "last_remaining 5", "last_forced 0", "last_completed 0"}, "\n"+prefix) + "\n"
	m := parseNodeWorkerDrainMetrics([]byte(pending), g)
	if m.completed || m.remaining != 5 || m.due(g, g.Deadline.Add(-time.Nanosecond)) || !m.due(g, g.Deadline) {
		t.Fatalf("unexpected retained deadline decision: %+v", m)
	}
	for name, sample := range map[string]string{
		"natural":          pending + prefix + "natural 1\n",
		"mode invalid":     pending + prefix + "natural 0\n",
		"duplicate":        pending + prefix + "last_forced 0\n",
		"other activation": strings.Replace(pending, "generation 17", "generation 16", 1),
		"other deadline":   strings.Replace(pending, "seconds 600", "seconds 599", 1),
		"no capability":    strings.Replace(pending, "capability", "ignored", 1),
		"missing forced":   strings.Replace(pending, "last_forced", "ignored", 1),
		"quiet":            strings.Replace(pending, "remaining 5", "remaining 0", 1),
		"already closing":  strings.Replace(pending, "forced 0", "forced 3", 1),
		"contradictory":    strings.Replace(pending, "completed 0", "completed 1", 1),
	} {
		got := parseNodeWorkerDrainMetrics([]byte(sample), g)
		if got.completed || got.due(g, g.Deadline.Add(time.Hour)) {
			t.Errorf("%s authorized an unexpected action: %+v", name, got)
		}
	}
}
