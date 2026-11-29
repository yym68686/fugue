package producerobservation

import (
	"context"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

const Schema = "fugue.producer.runtime-observation/v1"

// These are process-local function lifetimes, not business success, database
// commits, durable ticket counts or an assertion that every replica enrolled.
type Calls struct {
	Started  uint64 `json:"started"`
	Returned uint64 `json:"returned"`
	Active   uint64 `json:"active"`
}

type Scope struct {
	Scope    string `json:"scope"`
	Workers  Calls  `json:"workers"`
	NewInput Calls  `json:"new_input_boundary_calls"`
}

type activeWorker struct {
	ID        string
	Scope     string
	StartedAt time.Time
	Context   context.Context
}

type Runtime struct {
	mu         sync.Mutex
	bootID     string
	startedAt  time.Time
	incomplete bool
	managers   Calls
	workers    Calls
	newInput   Calls
	scopes     map[string]*Scope
	active     map[string]activeWorker
}

func New() *Runtime {
	return &Runtime{bootID: model.NewID("producer-boot"), startedAt: time.Now().UTC(), scopes: map[string]*Scope{}, active: map[string]activeWorker{}}
}

func (r *Runtime) BootID() string { return r.bootID }

func (r *Runtime) start(c *Calls) {
	if c.Started == math.MaxUint64 || c.Active == math.MaxUint64 {
		r.incomplete = true
		return
	}
	c.Started++
	c.Active++
}

func (r *Runtime) returned(c *Calls) {
	if c.Returned == math.MaxUint64 || c.Active == 0 {
		r.incomplete = true
		return
	}
	c.Returned++
	c.Active--
}

func (r *Runtime) scope(key string) *Scope {
	if value := r.scopes[key]; value != nil {
		return value
	}
	valid := key == platformproducer.Scope
	if !valid && strings.HasPrefix(key, platformproducer.Scope+":") {
		canonical, err := platformproducer.PolicyScopeForTarget(platformconfig.AuthorityCellScope(strings.TrimPrefix(key, platformproducer.Scope+":")))
		valid = err == nil && canonical == key
	}
	// Overflow never stops business work or evicts an earlier scope to suggest
	// a complete roster. A subsequent zero remains explicitly incomplete.
	if !valid || len(key) > 256 || len(r.scopes) >= 32 {
		r.incomplete = true
		return nil
	}
	value := &Scope{Scope: key}
	r.scopes[key] = value
	return value
}

func (r *Runtime) Manager() func() {
	r.mu.Lock()
	r.start(&r.managers)
	r.mu.Unlock()
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.returned(&r.managers)
	})
}

func (r *Runtime) Worker(ctx context.Context, scope string) func() {
	r.mu.Lock()
	r.start(&r.workers)
	scoped := r.scope(scope)
	if scoped != nil {
		r.start(&scoped.Workers)
	}
	id := model.NewID("producer-worker")
	if len(r.active) < 128 && ctx != nil && scoped != nil {
		r.active[id] = activeWorker{ID: id, Scope: scope, StartedAt: time.Now().UTC(), Context: ctx}
	} else {
		r.incomplete = true
	}
	r.mu.Unlock()
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.active, id)
		r.returned(&r.workers)
		if scoped != nil {
			r.returned(&scoped.Workers)
		}
	})
}

func (r *Runtime) Input(scope string) func() {
	r.mu.Lock()
	r.start(&r.newInput)
	scoped := r.scope(scope)
	if scoped != nil {
		r.start(&scoped.NewInput)
	}
	r.mu.Unlock()
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.returned(&r.newInput)
		if scoped != nil {
			r.returned(&scoped.NewInput)
		}
	})
}

type Worker struct {
	ID               string    `json:"id"`
	Scope            string    `json:"scope"`
	StartedAt        time.Time `json:"started_at"`
	CancellationSeen bool      `json:"context_canceled"`
}

type Participant struct {
	ID            string   `json:"id"`
	Scopes        []string `json:"scopes"`
	LocalAttempts int      `json:"local_attempts"`
	Closing       bool     `json:"closing"`
	Closed        bool     `json:"closed"`
}

type Observation struct {
	SchemaVersion         string       `json:"schema_version"`
	ObservedAt            time.Time    `json:"observed_at"`
	BootID                string       `json:"boot_id"`
	StartedAt             time.Time    `json:"started_at"`
	PID                   int          `json:"pid"`
	TrackingComplete      bool         `json:"tracking_complete"`
	ProducerStarted       bool         `json:"producer_started"`
	Managers              Calls        `json:"managers"`
	Workers               Calls        `json:"workers"`
	NewInput              Calls        `json:"new_input_boundary_calls"`
	Scopes                []Scope      `json:"scopes"`
	ActiveWorkers         []Worker     `json:"active_workers"`
	Participant           *Participant `json:"participant,omitempty"`
	AdmissionInstalled    bool         `json:"admission_installed"`
	InputDeferralProtocol string       `json:"input_deferral_protocol"`
	FleetCoverageProven   bool         `json:"fleet_coverage_proven"`
}

// Snapshot takes a detached view of the process's observer state. The
// participant callback holds the same lock order as the enrollment adapter.
func (r *Runtime) Snapshot(started, admissionInstalled bool, participant func() *Participant) Observation {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := Observation{SchemaVersion: Schema, ObservedAt: time.Now().UTC(), BootID: r.bootID, StartedAt: r.startedAt, PID: os.Getpid(), TrackingComplete: !r.incomplete, ProducerStarted: started, Managers: r.managers, Workers: r.workers, NewInput: r.newInput, Scopes: []Scope{}, ActiveWorkers: []Worker{}, AdmissionInstalled: admissionInstalled, InputDeferralProtocol: platformproducer.InputDeferralSchema}
	for _, scoped := range r.scopes {
		out.Scopes = append(out.Scopes, *scoped)
	}
	slices.SortFunc(out.Scopes, func(a, b Scope) int { return strings.Compare(a.Scope, b.Scope) })
	for _, worker := range r.active {
		out.ActiveWorkers = append(out.ActiveWorkers, Worker{ID: worker.ID, Scope: worker.Scope, StartedAt: worker.StartedAt, CancellationSeen: worker.Context.Err() != nil})
	}
	slices.SortFunc(out.ActiveWorkers, func(a, b Worker) int { return strings.Compare(a.ID, b.ID) })
	if participant != nil {
		out.Participant = participant()
		if out.Participant != nil && out.Participant.ID != r.bootID {
			out.TrackingComplete = false
		}
	}
	return out
}
