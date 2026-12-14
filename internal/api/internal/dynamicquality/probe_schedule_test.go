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

func TestOverlappingBatchesReserveWholeHostsUntilReleased(t *testing.T) {
	var state State
	var jobs []Job
	for _, host := range []string{"a.test", "b.test", "c.test"} {
		for _, node := range []string{"one", "two"} {
			jobs = append(jobs, Job{Key: node + "." + host, NodeID: node, Route: platformconfig.PhysicalQualityRoute{Hostname: host}})
		}
	}
	var now time.Time
	first, release := state.Reserve(jobs, 3, nil, now)
	if len(first) != 3 {
		t.Fatal(first)
	}
	state.Started(first[0].Key, time.Unix(100, 0))
	second, done := state.Reserve(jobs, 3, nil, now)
	defer done()
	if len(second) != 2 || second[0].Route.Hostname != "c.test" || second[1].Route.Hostname != "c.test" {
		t.Fatal("overlap", second)
	}
	empty, cancel := state.Reserve(jobs, 4, nil, now)
	cancel()
	if len(empty) != 0 {
		t.Fatal("reserved hosts repeated", empty)
	}
	release()
	next, free := state.Reserve(jobs, 4, nil, now)
	defer free()
	if len(next) != 4 || next[0].Key != jobs[1].Key || len(state.Attempts()) != 1 {
		t.Fatal("unstarted work lost priority", next, state.Attempts())
	}
	release()
	if len(state.Schedule(jobs, 6)) != 0 {
		t.Fatal("duplicate release freed a newer batch")
	}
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

func TestConcurrentRefreshesDivideFleetWithoutRenewingUnstartedQueries(t *testing.T) {
	var state State
	jobs := make([]Job, 0, 904)
	for i := 0; i < 452; i++ {
		host := fmt.Sprintf("app-%03d.test", i)
		for _, node := range []string{"a", "b"} {
			jobs = append(jobs, Job{Key: node + "." + host, NodeID: node, Route: platformconfig.PhysicalQualityRoute{Hostname: host}})
		}
	}
	type batch struct {
		jobs    []Job
		release func()
	}
	ready := make(chan batch, 2)
	for range 2 {
		go func() {
			work, release := state.Reserve(jobs, 128, nil, time.Time{})
			ready <- batch{work, release}
		}()
	}
	seen := map[string]bool{}
	for range 2 {
		b := <-ready
		defer b.release()
		if len(b.jobs) != 128 {
			t.Fatalf("expected 128 jobs, got %d", len(b.jobs))
		}
		for i, job := range b.jobs {
			if seen[job.Key] || job.Route.Hostname != b.jobs[i^1].Route.Hostname {
				t.Fatal("duplicate or split pair", job)
			}
			seen[job.Key] = true
			if i < 56 {
				state.Started(job.Key, time.Unix(100, 0))
			}
		}
	}
	if len(state.Attempts()) != 112 {
		t.Fatal("reservation counted as work")
	}
}
