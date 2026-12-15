// Package dynamicquality owns the API's transient DNS quality observations.
// Cached evidence never grants publication authority.
package dynamicquality

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

type Job struct {
	// ProbeDue belongs to this scheduling pass, never to a route or a proof.
	ProbeDue          bool `json:"-"`
	NodeID            string
	Route             platformconfig.PhysicalQualityRoute
	Key               string
	EvidenceHostname  string
	EvidenceHostnames []string
	EvidenceServices  []Service
}

type Service struct {
	Latency                            *edgequality.LatencyComparison `json:",omitempty"`
	Hostname, PathPrefix, TrafficClass string
}

func ServiceForRoute(route platformconfig.CompiledRoute) Service {
	service := Service{Hostname: route.Hostname, PathPrefix: route.PathPrefix, TrafficClass: "dynamic_api"}
	if service.PathPrefix == "" {
		service.PathPrefix = "/"
	}
	if route.Streaming != nil && *route.Streaming {
		service.TrafficClass = "streaming"
	}
	return service
}

func (service Service) Key() string {
	return edgequality.ServiceEvidenceKey(edgequality.Snapshot{Hostname: service.Hostname, PathPrefix: service.PathPrefix, TrafficClass: service.TrafficClass})
}

type CompiledSelection struct {
	Selection *model.DNSPhysicalSelection
	Evidence  json.RawMessage
	// Cache eligibility only; the publisher still revalidates Evidence.
	ProofFreshUntil time.Time
}

func (value CompiledSelection) clone() CompiledSelection {
	value.Selection = model.CloneDNSPhysicalSelection(value.Selection)
	value.Evidence = slices.Clone(value.Evidence)
	return value
}

type Entry struct {
	Attempted     time.Time
	ContextDigest string
	Compiled      CompiledSelection
	Failure       string
}

// State is ready to use at its zero value. An entry's heavy evidence is
// immutable after insertion; only publication reads take a detached copy.
type State struct {
	mu       sync.Mutex
	entries  map[string]Entry
	plans    map[string]*Plan
	reserved map[string]bool
}

type Attempt struct {
	At      time.Time
	Failure string
}

func (state *State) Attempt(key string) Attempt {
	entry := state.lookup(key)
	return Attempt{At: entry.Attempted, Failure: entry.Failure}
}

// Attempts returns only attempt times, without copying evidence bodies.
func (state *State) Attempts() map[string]time.Time {
	state.mu.Lock()
	defer state.mu.Unlock()
	times := make(map[string]time.Time, len(state.entries))
	for key, entry := range state.entries {
		times[key] = entry.Attempted
	}
	return times
}

func (state *State) CachedCapture(key string) (time.Time, bool) {
	entry := state.lookup(key)
	if entry.Compiled.Selection == nil {
		return time.Time{}, false
	}
	return entry.Compiled.Selection.CapturedAt, true
}

func (state *State) lookup(key string) Entry {
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.entries[key]
}

func (state *State) UsableSelection(key, contextDigest string, contextErr error, policy model.PhysicalEdgeQualityPolicy, now time.Time) (selection CompiledSelection, attempted bool, reason string) {
	entry := state.lookup(key)
	reason = unavailable(entry, contextDigest, contextErr, policy, now)
	if reason == "" {
		selection = entry.Compiled.clone()
	}
	return selection, !entry.Attempted.IsZero(), reason
}

func (state *State) Schedule(jobs []Job, budget int) []Job {
	return state.ScheduleWithProbes(jobs, budget, nil, time.Time{})
}

// networkSustained scores completed UTC buckets. The first capture after a
// boundary matters even when the last round arrived just before it.
func probeDue(job Job, recent map[string]time.Time, attempted, now time.Time) bool {
	p := job.Route.Policy
	if len(recent) == 0 || !model.IsContinuityPhysicalNetworkPolicy(p.Version) || p.BucketSeconds <= 0 {
		return false
	}
	at := recent[job.EvidenceHostname]
	for _, service := range job.EvidenceServices {
		if ts := recent[service.Hostname]; ts.After(at) {
			at = ts
		}
	}
	if at.IsZero() || at.After(now) || now.Sub(at) > time.Duration(p.EvidenceMaxAgeSeconds)*time.Second {
		return false
	}
	return attempted.Before(at) || attempted.Unix()/int64(p.BucketSeconds) < now.Unix()/int64(p.BucketSeconds)
}

func (state *State) ScheduleWithProbes(jobs []Job, budget int, recent map[string]time.Time, now time.Time) []Job {
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.schedule(jobs, budget, recent, now)
}

func (job Job) owner() string {
	if job.Route.Hostname != "" {
		return job.Route.Hostname
	}
	return job.Key
}

// Reserve keeps concurrent projection and pending-publication work disjoint
// before the first DNS exchange. Only Started advances the rotation clock.
func (state *State) Reserve(jobs []Job, budget int, recent map[string]time.Time, now time.Time) ([]Job, func()) {
	state.mu.Lock()
	defer state.mu.Unlock()
	work := state.schedule(jobs, budget, recent, now)
	if state.reserved == nil {
		state.reserved = map[string]bool{}
	}
	for _, job := range work {
		state.reserved[job.owner()] = true
	}
	return work, sync.OnceFunc(func() {
		state.mu.Lock()
		defer state.mu.Unlock()
		for _, job := range work {
			delete(state.reserved, job.owner())
		}
	})
}

func (state *State) schedule(jobs []Job, budget int, recent map[string]time.Time, now time.Time) []Job {
	active := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		active[job.Key] = true
	}
	for key := range state.entries {
		if !active[key] {
			delete(state.entries, key)
		}
	}
	groups := map[string][]Job{}
	oldest := map[string]time.Time{}
	for _, job := range jobs {
		hostname := job.owner()
		if state.reserved[hostname] {
			continue
		}
		attempted := state.entries[job.Key].Attempted
		if previous, exists := oldest[hostname]; !exists || attempted.Before(previous) {
			oldest[hostname] = attempted
		}
		groups[hostname] = append(groups[hostname], job)
	}
	hostnames := make([]string, 0, len(groups))
	for hostname := range groups {
		hostnames = append(hostnames, hostname)
	}
	sort.Slice(hostnames, func(left, right int) bool {
		if oldest[hostnames[left]].Equal(oldest[hostnames[right]]) {
			return hostnames[left] < hostnames[right]
		}
		return oldest[hostnames[left]].Before(oldest[hostnames[right]])
	})
	// Move whole DNS consumer groups together. Reserve at least half the
	// budget for ordinary rotation and start the oldest group first, even
	// when the capture deadline repeatedly cuts the batch short.
	ordered := make([]Job, 0, len(jobs))
	priority := make([]Job, 0)
	for index, hostname := range hostnames {
		group := groups[hostname]
		sort.SliceStable(group, func(left, right int) bool {
			return state.entries[group[left].Key].Attempted.Before(state.entries[group[right].Key].Attempted)
		})
		due := probeDue(group[0], recent, oldest[hostname], now)
		for i := range group {
			group[i].ProbeDue = due
		}
		if due && index > 0 && len(priority)+len(group) <= budget/2 {
			priority = append(priority, group...)
			continue
		}
		ordered = append(ordered, group...)
	}
	if len(priority) > 0 {
		ordered = slices.Insert(ordered, len(groups[hostnames[0]]), priority...)
	}
	if len(ordered) > budget {
		ordered = ordered[:budget]
	}
	return ordered
}

func (state *State) Started(key string, now time.Time) {
	state.mu.Lock()
	defer state.mu.Unlock()
	entry := state.entries[key]
	if now.Before(entry.Attempted) {
		return
	}
	entry.Attempted = now
	entry.Failure = ""
	state.put(key, entry)
}

// Finished retains same-context evidence after a failed refresh only until its
// original expiry. The publisher still revalidates the complete receipt.
func (state *State) Finished(key string, entry Entry, policy model.PhysicalEdgeQualityPolicy, now time.Time) {
	entry.Compiled = entry.Compiled.clone()
	state.mu.Lock()
	defer state.mu.Unlock()
	previous := state.entries[key]
	if entry.Attempted.Before(previous.Attempted) {
		return
	}
	// A verified restore may have completed while this observation was
	// running. Keep its original lease, and only within its own context.
	old, next := previous.Compiled.Selection, entry.Compiled.Selection
	failed := entry.Failure != "" && next == nil
	older := old != nil && next != nil && old.CapturedAt.After(next.CapturedAt)
	if (failed || older) && entry.ContextDigest != "" && unavailable(previous, entry.ContextDigest, nil, policy, now) == "" {
		entry.Compiled = previous.Compiled
	}
	state.put(key, entry)
}

// Restore installs a batch only after the caller revalidates its source. It
// preserves intervening fresher measurements and never renews an old receipt.
func (state *State) Restore(ctx context.Context, prepared map[string]Entry, requested map[string]Job, now func() time.Time) {
	owned := make(map[string]Entry, len(prepared))
	for key, entry := range prepared {
		if ctx.Err() != nil {
			return
		}
		entry.Compiled = entry.Compiled.clone()
		owned[key] = entry
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	installAt := now()
	if ctx.Err() != nil {
		return
	}
	for key, restored := range owned {
		job, found := requested[key]
		if !found || unavailable(restored, restored.ContextDigest, nil, job.Route.Policy, installAt) != "" {
			continue
		}
		entry := state.entries[key]
		if entry.Compiled.Selection == nil || entry.Compiled.Selection.CapturedAt.Before(restored.Compiled.Selection.CapturedAt) {
			entry.ContextDigest, entry.Compiled = restored.ContextDigest, restored.Compiled
			state.put(key, entry)
		}
	}
}

func (state *State) put(key string, entry Entry) {
	if state.entries == nil {
		state.entries = map[string]Entry{}
	}
	state.entries[key] = entry
}

func unavailable(entry Entry, contextDigest string, contextErr error, policy model.PhysicalEdgeQualityPolicy, now time.Time) string {
	if contextErr != nil {
		return "configuration_context_unavailable"
	}
	if entry.ContextDigest != contextDigest {
		return "configuration_context_changed"
	}
	if entry.Compiled.Selection == nil {
		return "selection_not_compiled"
	}
	if entry.Compiled.Selection.CapturedAt.After(now) {
		return "selection_evidence_in_future"
	}
	if now.Sub(entry.Compiled.Selection.CapturedAt) > time.Duration(policy.EvidenceMaxAgeSeconds)*time.Second {
		return "selection_evidence_expired"
	}
	// A selection can age more slowly than the route/TLS proof in its receipt.
	if !entry.Compiled.ProofFreshUntil.IsZero() && now.After(entry.Compiled.ProofFreshUntil) {
		return "network_evidence_unavailable"
	}
	return ""
}

func CaptureJobs(ctx context.Context, work []Job, concurrency int, capture func(context.Context, Job)) int {
	queue := make(chan Job, len(work))
	for _, job := range work {
		queue <- job
	}
	close(queue)
	var workers sync.WaitGroup
	completed := make(chan struct{}, len(work))
	for index := 0; index < concurrency; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range queue {
				if ctx.Err() != nil {
					return
				}
				captureContext, cancel := context.WithTimeout(ctx, 8*time.Second)
				capture(captureContext, job)
				cancel()
				completed <- struct{}{}
			}
		}()
	}
	workers.Wait()
	return len(completed)
}
