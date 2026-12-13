package dynamicquality

import (
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestProbeRefreshFollowsTheMeasuredServiceAcrossDNSConsumers(t *testing.T) {
	var state State
	now := time.Date(2026, 1, 1, 10, 15, 10, 0, time.UTC)
	policy := model.PhysicalEdgeQualityPolicy{Version: model.PhysicalLastValidPolicyVersion, BucketSeconds: 300, EvidenceMaxAgeSeconds: 600}
	var jobs []Job
	for i := 0; i < 452; i++ {
		host := fmt.Sprintf("alias-%03d.example.test", i)
		for _, node := range []string{"a", "b"} {
			job := Job{Key: node + "." + host, NodeID: node, Route: platformconfig.PhysicalQualityRoute{Hostname: host, Policy: policy},
				EvidenceServices: []Service{{Hostname: fmt.Sprintf("app-%03d.example.test", i)}}}
			jobs = append(jobs, job)
		}
	}
	last := jobs[len(jobs)-2:]
	for _, job := range last {
		// The latest report was already read while its bucket was still open.
		state.Started(job.Key, now.Add(-15*time.Second))
	}
	host := last[0].EvidenceServices[0].Hostname
	recent := map[string]time.Time{host: now.Add(-20 * time.Second)}
	assertPair := func(work []Job, want bool) {
		t.Helper()
		if len(work) != 128 || work[0].Key != jobs[0].Key || work[1].Key != jobs[1].Key {
			t.Fatal("ordinary rotation or capture budget lost")
		}
		got := 0
		for _, job := range work[:56] {
			if job.Route.Hostname == last[0].Route.Hostname {
				if !job.ProbeDue {
					t.Fatal("measured consumer not marked for this capture")
				}
				got++
			}
		}
		if want && got != 2 || !want && got != 0 {
			t.Fatalf("early consumers = %d, want pair = %t", got, want)
		}
	}
	assertPair(state.Schedule(jobs, 128), false)
	assertPair(state.ScheduleWithProbes(jobs, 128, recent, now), true)
	for _, job := range last {
		state.Started(job.Key, now)
	}
	assertPair(state.ScheduleWithProbes(jobs, 128, recent, now.Add(time.Second)), false)
	recent[host] = now.Add(time.Second)
	assertPair(state.ScheduleWithProbes(jobs, 128, recent, now.Add(2*time.Second)), true)
	assertPair(state.ScheduleWithProbes(jobs, 128, recent, now), false)
	assertPair(state.ScheduleWithProbes(jobs, 128, recent, now.Add(11*time.Minute)), false)
}

func TestContinuouslyMeasuredHostsDoNotStarveQuietHosts(t *testing.T) {
	var state State
	policy := model.PhysicalEdgeQualityPolicy{Version: model.PhysicalPairedContinuityPolicyVersion, BucketSeconds: 300, EvidenceMaxAgeSeconds: 600}
	var jobs []Job
	for i := 0; i < 24; i++ {
		host := fmt.Sprintf("app-%02d.example.test", i)
		jobs = append(jobs, Job{Key: host, EvidenceHostname: host, Route: platformconfig.PhysicalQualityRoute{Hostname: host, Policy: policy}})
	}
	seen := map[string]bool{}
	for round := 0; round < 6; round++ {
		now := time.Unix(1700000000+int64(round)*60, 0).UTC()
		recent := map[string]time.Time{}
		for _, job := range jobs[12:] {
			recent[job.Key] = now
		}
		for _, job := range state.ScheduleWithProbes(jobs, 8, recent, now) {
			seen[job.Key] = true
			state.Started(job.Key, now)
		}
	}
	if len(seen) != len(jobs) {
		t.Fatalf("only %d/%d queries got time", len(seen), len(jobs))
	}
}
