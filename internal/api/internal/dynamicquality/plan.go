package dynamicquality

import (
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

const maxPlanBytes = 8 << 20
const maxPlanCount = 8

// Plan is a detached, bounded observation work list. It retains no compiler
// snapshot, receipt body, or cached authorization decision.
type Plan struct {
	binding    string
	capturedAt time.Time
	expiresAt  time.Time
	jobs       []Job
	contexts   map[string]string
	consumers  []platformconfig.DNSConsumerObservation
	bytes      int
}

func cloneJob(job Job) Job {
	job.EvidenceHostnames = slices.Clone(job.EvidenceHostnames)
	job.EvidenceServices = slices.Clone(job.EvidenceServices)
	if original := job.Route.BusinessExploration; original != nil {
		copy := model.CloneBusinessEdgeExplorationPolicy(*original)
		job.Route.BusinessExploration = &copy
	}
	return job
}

func cloneConsumers(consumers []platformconfig.DNSConsumerObservation) []platformconfig.DNSConsumerObservation {
	copy := slices.Clone(consumers)
	for i := range copy {
		copy[i].A = slices.Clone(copy[i].A)
		copy[i].AAAA = slices.Clone(copy[i].AAAA)
	}
	return copy
}

func (plan *Plan) Jobs() []Job {
	jobs := make([]Job, len(plan.jobs))
	for i, job := range plan.jobs {
		jobs[i] = cloneJob(job)
	}
	return jobs
}

func (plan *Plan) JobCount() int                { return len(plan.jobs) }
func (plan *Plan) ContextFor(key string) string { return plan.contexts[key] }
func (plan *Plan) ExpiresAt() time.Time         { return plan.expiresAt }
func (plan *Plan) Consumers() []platformconfig.DNSConsumerObservation {
	return cloneConsumers(plan.consumers)
}

func (state *State) RememberPlan(scope, binding string, captured, now time.Time, evidenceMaxAge time.Duration, jobs []Job, consumers []platformconfig.DNSConsumerObservation, contextFor func(Job) (string, error)) {
	expires := captured.Add(evidenceMaxAge)
	if len(jobs) == 0 || len(jobs) > 20000 || captured.After(now) || !expires.After(now) {
		return
	}
	plan := &Plan{binding: binding, capturedAt: captured, expiresAt: expires,
		jobs: make([]Job, 0, len(jobs)), contexts: map[string]string{}, bytes: 512}
	for _, job := range jobs {
		contextDigest, err := contextFor(job)
		if err == nil {
			plan.contexts[job.Key] = contextDigest
		}
		plan.bytes += 512 + len(job.Key) + len(job.NodeID) + len(job.EvidenceHostname) + len(job.Route.Hostname) + len(contextDigest)
		for _, host := range job.EvidenceHostnames {
			plan.bytes += 16 + len(host)
		}
		for _, service := range job.EvidenceServices {
			plan.bytes += 48 + len(service.Hostname) + len(service.PathPrefix) + len(service.TrafficClass)
		}
		if plan.bytes > maxPlanBytes {
			return
		}
		plan.jobs = append(plan.jobs, cloneJob(job))
	}
	for _, consumer := range consumers {
		plan.bytes += 256 + len(consumer.NodeID) + len(consumer.EdgeGroupID)
		for _, address := range consumer.A {
			plan.bytes += 16 + len(address)
		}
		for _, address := range consumer.AAAA {
			plan.bytes += 16 + len(address)
		}
		if plan.bytes > maxPlanBytes {
			return
		}
	}
	plan.consumers = cloneConsumers(consumers)
	state.remember(scope, plan, now)
}

func (state *State) remember(scope string, plan *Plan, now time.Time) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.plans == nil {
		state.plans = map[string]*Plan{}
	}
	delete(state.plans, scope)
	for {
		size := plan.bytes
		oldest := ""
		var oldestAt time.Time
		found := false
		for key, previous := range state.plans {
			if !previous.expiresAt.After(now) {
				delete(state.plans, key)
				continue
			}
			size += previous.bytes
			if !found || previous.capturedAt.Before(oldestAt) || previous.capturedAt.Equal(oldestAt) && key < oldest {
				oldest = key
				oldestAt = previous.capturedAt
				found = true
			}
		}
		if size <= maxPlanBytes && len(state.plans) < maxPlanCount {
			break
		}
		delete(state.plans, oldest)
	}
	state.plans[scope] = plan
}

func (state *State) PendingPlan(scope, binding string, now time.Time) *Plan {
	state.mu.Lock()
	defer state.mu.Unlock()
	plan := state.plans[scope]
	if plan == nil || plan.binding != binding || plan.capturedAt.After(now) || !plan.expiresAt.After(now) {
		return nil
	}
	return plan
}
