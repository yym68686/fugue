package dynamicquality

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestDynamicCaptureBudgetDoesNotWaitForEveryQueuedDomain(t *testing.T) {
	jobs := make([]Job, 128)
	ctx, cancel := context.WithCancel(context.Background())
	var started atomic.Int32
	ready := make(chan struct{})
	go func() {
		<-ready
		cancel()
	}()
	completed := CaptureJobs(ctx, jobs, 2, func(captureContext context.Context, job Job) {
		if deadline, ok := captureContext.Deadline(); !ok || time.Until(deadline) > 8*time.Second {
			t.Error("per-query capture deadline missing")
		}
		if started.Add(1) == 2 {
			close(ready)
		}
		<-captureContext.Done()
	})
	testkit.Require(t, !(completed != 2 || started.Load() != 2), "expired capture budget started additional domain work", completed, started.Load())
	testkit.Equal(t, CaptureJobs(ctx, jobs, 8, func(context.Context, Job) { t.Error("cancelled budget ran another probe") }), 0)
}

func TestDynamicQualityRefreshRotatesEvenWithoutTraffic(t *testing.T) {
	state := State{}
	jobs := []Job{}
	for index := 0; index < 13; index++ {
		jobs = append(jobs, Job{Key: fmt.Sprintf("query-%02d", index)})
	}
	seen := map[string]int{}
	now := time.Now()
	for round := 0; round < 4; round++ {
		for _, job := range state.Schedule(jobs, 4) {
			seen[job.Key]++
			state.Started(job.Key, now.Add(time.Duration(round)*time.Minute))
		}
	}
	testkit.Require(t, len(seen) == 13, "quiet domains were permanently starved", seen)
	state.Schedule(jobs[:2], 1)
	testkit.Require(t, len(state.entries) == 2, "removed domain state leaked")
}

func TestDynamicQualityRefreshPairsConsumersWithinEvidenceWindow(t *testing.T) {
	state := State{}
	jobs := []Job{}
	for _, node := range []string{"dns-a", "dns-b"} {
		for index := 0; index < 130; index++ {
			hostname := fmt.Sprintf("service-%03d.example.test", index)
			jobs = append(jobs, Job{NodeID: node, Key: node + "\x00" + hostname, Route: platformconfig.PhysicalQualityRoute{Hostname: hostname}})
		}
	}
	seen := map[string]bool{}
	now := time.Now().UTC()
	for round := 0; round < 3; round++ {
		captured := map[string]int{}
		at := now.Add(time.Duration(round) * 11 * time.Minute)
		for _, job := range state.Schedule(jobs, 128) {
			captured[job.Route.Hostname]++
			state.Started(job.Key, at)
		}
		for hostname, count := range captured {
			testkit.Requiref(t, count == 2, "hostname evidence requires another publication cycle: %s has %d consumers", hostname, count)
			seen[hostname] = true
		}
	}
	testkit.Requiref(t, len(seen) == 130, "domain rotation skipped %d hosts", 130-len(seen))
}

func TestDynamicQualityRefreshResumesPartiallyCapturedHost(t *testing.T) {
	state := State{}
	jobs := []Job{{Key: "a-first", Route: platformconfig.PhysicalQualityRoute{Hostname: "first.example.test"}}, {Key: "a-second", Route: platformconfig.PhysicalQualityRoute{Hostname: "second.example.test"}}, {Key: "b-first", Route: platformconfig.PhysicalQualityRoute{Hostname: "first.example.test"}}, {Key: "b-second", Route: platformconfig.PhysicalQualityRoute{Hostname: "second.example.test"}}}
	now := time.Now().UTC()
	first := state.Schedule(jobs, 1)
	state.Started(first[0].Key, now)
	second := state.Schedule(jobs, 1)
	testkit.Require(t, !(first[0].Key != "a-first" || second[0].Key != "b-first"), "partial host was skipped or its completed query repeated", first, second)
}

func TestDynamicCaptureUnstartedQueriesKeepPriorityAfterBudgetExhaustion(t *testing.T) {
	state := State{}
	now := time.Now().UTC()
	jobs := []Job{{Key: "first"}, {Key: "second"}, {Key: "third"}}
	selected := state.Schedule(jobs, 3)
	state.Started(selected[0].Key, now)
	next := state.Schedule(jobs, 2)
	testkit.Require(t, !(len(next) != 2 || next[0].Key != "second" || next[1].Key != "third"), "unstarted domains were delayed as if actually probed", next)
}

func TestDynamicQualityRefreshFailureRetainsValidCachedSelection(t *testing.T) {
	now := time.Now().UTC()
	compiled := CompiledSelection{Selection: &model.DNSPhysicalSelection{CapturedAt: now.Add(-time.Minute)}, Evidence: json.RawMessage(`{"receipt":"original"}`)}
	state := State{entries: map[string]Entry{"job": {ContextDigest: "same", Compiled: compiled}}}
	policy := model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}
	for _, elapsed := range []time.Duration{0, 30 * time.Second, time.Minute} {
		at := now.Add(elapsed)
		state.Started("job", at)
		state.Finished("job", Entry{Attempted: at, ContextDigest: "same", Failure: "probe timeout"}, policy, at)
		got := state.entries["job"]
		testkit.Requiref(t, !(!reflect.DeepEqual(got.Compiled, compiled) || got.Failure != "probe timeout" || !got.Attempted.Equal(at)), "refresh changed evidence or lost the failed attempt: %+v", got)
	}
	expired := now.Add(time.Minute + time.Nanosecond)
	state.Finished("job", Entry{Attempted: expired, ContextDigest: "same", Failure: "probe timeout"}, policy, expired)
	if got := state.entries["job"]; got.Compiled.Selection != nil || len(got.Compiled.Evidence) != 0 {
		t.Fatal("repeated refresh failures extended the original evidence expiry", got)
	}
}

func TestDynamicQualityRefreshFailureDropsChangedOrExpiredSelection(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name string
		ctx  string
		at   time.Time
	}{
		{name: "context changed", ctx: "new", at: now.Add(-time.Minute)},
		{name: "context missing", at: now.Add(-time.Minute)},
		{name: "evidence expired", ctx: "same", at: now.Add(-3 * time.Minute)},
		{name: "evidence in future", ctx: "same", at: now.Add(time.Nanosecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := State{entries: map[string]Entry{"job": {ContextDigest: "same", Compiled: CompiledSelection{Selection: &model.DNSPhysicalSelection{CapturedAt: tc.at}}}}}
			state.Finished("job", Entry{Attempted: now, ContextDigest: tc.ctx, Failure: "probe timeout"}, model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}, now)
			got := state.entries["job"]
			if got.Compiled.Selection != nil {
				t.Fatalf("invalid cached evidence survived %s: %+v", tc.name, got)
			}
		})
	}
}

func TestDynamicQualitySuccessfulRefreshReplacesRetainedEvidence(t *testing.T) {
	now := time.Now().UTC()
	state := State{entries: map[string]Entry{"job": {ContextDigest: "same", Failure: "probe timeout", Compiled: CompiledSelection{Selection: &model.DNSPhysicalSelection{CapturedAt: now.Add(-time.Minute)}}}}}
	entry := Entry{Attempted: now, ContextDigest: "same", Compiled: CompiledSelection{Selection: &model.DNSPhysicalSelection{CapturedAt: now}, Evidence: json.RawMessage(`{"receipt":"new"}`)}}
	state.Finished("job", entry, model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}, now)
	testkit.Require(t, reflect.DeepEqual(state.entries["job"], entry), "successful refresh retained old evidence or failure", state.entries["job"])
}

func TestLateRefreshCannotReplaceNewerAttemptOrRestoredEvidence(t *testing.T) {
	now := time.Unix(2000000, 0).UTC()
	policy := model.PhysicalEdgeQualityPolicy{EvidenceMaxAgeSeconds: 120}
	read := func(at time.Time) Entry {
		return Entry{Attempted: at, ContextDigest: "route", Compiled: CompiledSelection{Selection: &model.DNSPhysicalSelection{CapturedAt: at}}}
	}
	for _, tc := range []string{"success", "failure", "restored"} {
		t.Run(tc, func(t *testing.T) {
			var state State
			first := read(now.Add(-time.Second))
			state.Started("a", first.Attempted)
			if tc == "restored" {
				state.Restore(t.Context(), map[string]Entry{"a": read(now)}, map[string]Job{"a": {Route: platformconfig.PhysicalQualityRoute{Policy: policy}}}, func() time.Time { return now })
			} else {
				state.Started("a", now)
				state.Finished("a", read(now), policy, now)
			}
			if tc == "failure" {
				first.Compiled = CompiledSelection{}
				first.Failure = "timeout"
				first.ContextDigest = "obsolete"
			}
			state.Finished("a", first, policy, now)
			got, _, why := state.UsableSelection("a", "route", nil, policy, now)
			if why != "" || got.Selection == nil || !got.Selection.CapturedAt.Equal(now) {
				t.Fatal("late refresh replaced newer evidence", why, got.Selection)
			}
		})
	}
}
