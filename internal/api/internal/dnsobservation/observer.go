package dnsobservation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/platformconfig"
)

type ReadPolicy func() (model.PlatformArtifact, bool, error)
type WithLock func(context.Context, func() error) (bool, error)

// Observer accounts for the read-only compatibility monitor of signed DNS
// ranking policy. The zero value can be used immediately.
type Observer struct {
	mu                      sync.Mutex
	runs, failures, skipped int64
	lastSuccess             time.Time
	mode                    string
}

func (o *Observer) Run(ctx context.Context, lock WithLock, read ReadPolicy, report func(error)) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		err := o.poll(ctx, lock, read)
		if err != nil && ctx.Err() == nil {
			report(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (o *Observer) poll(ctx context.Context, lock WithLock, read ReadPolicy) error {
	acquired, err := lock(ctx, func() error { return o.Observe(ctx, read) })
	o.mu.Lock()
	defer o.mu.Unlock()
	if !acquired {
		o.skipped++
		return err
	}
	o.runs++
	if err != nil {
		o.failures++
	} else {
		o.lastSuccess = time.Now().UTC()
	}
	return err
}

func (o *Observer) Observe(ctx context.Context, read ReadPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a, found, err := read()
	if err != nil || !found {
		return errors.New("verified DNS observation policy unavailable")
	}
	policy, err := decodePolicy(a)
	if err != nil || policy.Generation != a.Generation || policy.Scope != a.ScopeKey || platformconfig.ValidatePolicySnapshot(policy) != nil || policy.DNSQueryPolicy == nil || platformconfig.ValidateDNSQueryPolicy(policy.DNSQueryPolicy) != nil {
		return errors.New("verified DNS observation policy invalid")
	}
	o.mu.Lock()
	o.mode = "retired"
	o.mu.Unlock()
	if policy.DNSQueryPolicy.RankingMode != "disabled" && policy.DNSQueryPolicy.OrderedProjection == nil {
		return errors.New("legacy DNS ranking retired; serving configuration requires ordered projection")
	}
	return nil
}

func decodePolicy(artifact model.PlatformArtifact) (platformconfig.PolicySnapshot, error) {
	var policy platformconfig.PolicySnapshot
	raw, err := json.Marshal(artifact.Content)
	if err != nil {
		return policy, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&policy)
	return policy, err
}

func (o *Observer) WriteMetrics(w io.Writer) {
	o.mu.Lock()
	runs, failed, skipped, last, mode := o.runs, o.failures, o.skipped, o.lastSuccess, o.mode
	o.mu.Unlock()
	observability.WriteCounterMetric(w, "fugue_dns_observation_runs_total", "DNS observation controller runs.", nil, float64(runs))
	observability.WriteCounterMetric(w, "fugue_dns_observation_errors_total", "DNS observation controller failures preserving previous facts.", nil, float64(failed))
	observability.WriteCounterMetric(w, "fugue_dns_observation_skipped_total", "DNS observation controller lock skips.", nil, float64(skipped))
	observability.WriteGaugeMetric(w, "fugue_dns_observation_policy_mode", "Last verified DNS observation ranking mode.", map[string]string{"mode": mode}, 1)
	if !last.IsZero() {
		observability.WriteGaugeMetric(w, "fugue_dns_observation_last_success_timestamp_seconds", "Last successful observation refresh.", nil, float64(last.Unix()))
	}
}
