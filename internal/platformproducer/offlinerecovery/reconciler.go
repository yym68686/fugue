// Package offlinerecovery schedules bounded Edge recovery work. Artifact trust,
// checkpoint write authorization, and probes are supplied by the owner; this
// package does not hold credentials or publish platform artifacts.
package offlinerecovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/routeprobe"
)

type Election func(context.Context, func(context.Context, func() error) error) (bool, error)

// Mutations must be tied to the session provided by Election. Losing that
// session must reject a write rather than silently acquiring a new session.
type Checkpoints interface {
	ReadObservationCheckpoint(context.Context, string) ([]byte, error)
	UpdateObservationCheckpoint(context.Context, string, func([]byte) ([]byte, error)) (bool, error)
}

type ProbeResult struct {
	CodeDetail string
	CodePlan   *model.EdgeCodeRecoveryPlan
	Evidence   *platformproducer.CapacityRecoveryEvidence
	ValidUntil time.Time
	Reason     string
}

type Reconciler struct {
	ActivePolicy        func(context.Context) (model.PlatformArtifact, bool, error)
	Artifact            func(context.Context, string) (model.PlatformArtifact, error)
	VerifyArtifact      func(model.PlatformArtifact) bool
	StaticIntent        func(context.Context, string, string) (platformproducer.StaticIntentInput, error)
	EdgeNode            func(context.Context, string) (model.EdgeNode, error)
	RouteServingCapable func(model.EdgeNode, time.Time) bool
	ReadCode            func(context.Context, platformproducer.OfflineEdge, model.EdgeNode) (platformproducer.CapacityCodeIdentity, error)
	ClassifyCodeFailure func(error) ProbeResult
	ProbeRoute          func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error)
	ProbeCapacity       func(context.Context, platformproducer.OfflineEdge, []platformproducer.OfflineEdge) ProbeResult
	ExternalCapacity    bool
	Checkpoints         Checkpoints
	Log                 *log.Logger
}

var errActivationChanged = errors.New("route activation changed during a probe")
var errUnconfigured = errors.New("offline recovery dependencies are not configured")

// Recovery I/O has its own lifetime, election and budget. A slow or unreachable
// member never holds the global configuration producer's publication lock.
func (r Reconciler) Run(ctx context.Context, elect Election) {
	if elect == nil {
		if r.Log != nil {
			r.Log.Print(errUnconfigured)
		}
		return
	}
	for ctx.Err() == nil {
		_, err := elect(ctx, func(ctx context.Context, checkSession func() error) error {
			for ctx.Err() == nil {
				if err := checkSession(); err != nil {
					return err
				}
				if err := r.reconcileActive(ctx); err != nil && r.Log != nil {
					r.Log.Printf("offline Edge recovery unavailable; retaining holds: %v", err)
				}
				if !platformproducer.WaitForPoll(ctx, 30*time.Second) {
					break
				}
			}
			return nil
		})
		if err != nil && ctx.Err() == nil && r.Log != nil {
			r.Log.Printf("offline Edge recovery election unavailable: %v", err)
		}
		if !platformproducer.WaitForPoll(ctx, 30*time.Second) {
			return
		}
	}
}

func (r Reconciler) reconcileActive(ctx context.Context) error {
	if r.ActivePolicy == nil || r.VerifyArtifact == nil {
		return errUnconfigured
	}
	artifact, found, err := r.ActivePolicy(ctx)
	if err != nil || !found {
		return err
	}
	policy, err := platformproducer.Decode(artifact)
	if err != nil || artifact.Status != model.PlatformArtifactStatusValidated || !r.VerifyArtifact(artifact) {
		return errors.New("signed recovery scheduling policy unavailable")
	}
	if policy.Mode == "paused" {
		return nil
	}
	return r.Reconcile(ctx, policy)
}

func ReadObservation(ctx context.Context, read func(context.Context, string) ([]byte, error), hold platformproducer.OfflineEdge) (platformproducer.OfflineRecoveryObservation, error) {
	raw, err := read(ctx, platformproducer.OfflineRecoveryKey(hold))
	if err != nil {
		return platformproducer.OfflineRecoveryObservation{}, err
	}
	return decodeObservation(raw)
}

func decodeObservation(raw []byte) (platformproducer.OfflineRecoveryObservation, error) {
	var o platformproducer.OfflineRecoveryObservation
	if len(raw) > 4096 || len(raw) > 0 && json.Unmarshal(raw, &o) != nil {
		return o, fmt.Errorf("recovery observation invalid")
	}
	return o, nil
}

// A re-enrolled Worker or a pinned release must prove its exact activation
// before a route-only check can admit it. Capacity rounds already bind code.
func RequiresRouteCode(hold platformproducer.OfflineEdge) bool {
	return hold.Recovery != nil && hold.Recovery.Capacity == nil && (hold.WorkerEnrollment != nil || hold.Recovery.WorkerTarget != nil)
}

// Only the independent recovery worker schedules probes. Preview/inventory requests only
// read checkpoints. Claiming before I/O bounds retries across process restarts.
func (r Reconciler) Reconcile(ctx context.Context, policy platformproducer.Policy) error {
	input, holds, err := r.loadRecoveryInputs(ctx, policy)
	if err != nil {
		return err
	}
	if input == nil {
		return nil
	}
	return r.reconcileHolds(ctx, holds, input.OfflineEdges)
}

func (r Reconciler) loadRecoveryInputs(ctx context.Context, policy platformproducer.Policy) (*platformproducer.ProjectionPolicyInput, []platformproducer.OfflineEdge, error) {
	if policy.TargetScope != "global" || policy.DNSPolicyArtifactID == "" {
		return nil, nil, nil
	}
	if r.Artifact == nil || r.VerifyArtifact == nil {
		return nil, nil, errUnconfigured
	}
	source, err := r.Artifact(ctx, policy.DNSPolicyArtifactID)
	if err != nil {
		return nil, nil, err
	}
	if source.ContentHash != policy.DNSPolicyDigest || source.Status != model.PlatformArtifactStatusValidated || !r.VerifyArtifact(source) {
		return nil, nil, fmt.Errorf("recovery input not trusted")
	}
	if source.Content["offline_edges"] == nil {
		return nil, nil, nil
	}
	if r.StaticIntent == nil {
		return nil, nil, errUnconfigured
	}
	static, err := r.StaticIntent(ctx, policy.StaticIntentArtifactID, policy.StaticIntentDigest)
	if err != nil {
		return nil, nil, err
	}
	input, err := platformproducer.DecodeProjectionPolicy(source, static.Consumers, policy.HostedZoneTemplates)
	if err != nil {
		return nil, nil, err
	}
	holds, err := authorizedHolds(input.OfflineEdges, static.Routes, r.ExternalCapacity)
	return &input, holds, err
}

// ReconcileVerifiedRoutes applies a route-only projection whose signature and
// current release identity have already been checked by the caller.
func (r Reconciler) ReconcileVerifiedRoutes(ctx context.Context, holds []platformproducer.OfflineEdge) error {
	if err := validateRouteOnlyHolds(holds); err != nil {
		return err
	}
	return r.reconcileHolds(ctx, holds, nil)
}

func validateRouteOnlyHolds(holds []platformproducer.OfflineEdge) error {
	if err := platformproducer.ValidateOfflineEdges(holds); err != nil {
		return err
	}
	for _, hold := range holds {
		if hold.Recovery == nil || !hold.Recovery.PassiveSince.IsZero() || hold.Recovery.Capacity != nil {
			return errors.New("verified route projection contains a non-route recovery task")
		}
	}
	return nil
}

func authorizedHolds(holds []platformproducer.OfflineEdge, routes []model.PlatformRoute, externalCapacity bool) ([]platformproducer.OfflineEdge, error) {
	var enabled []platformproducer.OfflineEdge
	for _, hold := range holds {
		if hold.Recovery == nil || !hold.Recovery.PassiveSince.IsZero() || hold.Recovery.Capacity != nil && externalCapacity {
			continue
		}
		authorized := false
		for _, route := range routes {
			if route.Hostname == hold.Recovery.Hostname && route.Status != model.EdgeRouteStatusDisabled && model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy) && (hold.Recovery.Capacity == nil || hold.Recovery.Capacity.TrafficClass == "streaming") {
				authorized = true
				break
			}
		}
		if !authorized {
			return nil, fmt.Errorf("recovery probe is not an enabled pinned static route")
		}
		enabled = append(enabled, hold)
	}
	return enabled, nil
}

type recoveryTask struct {
	hold        platformproducer.OfflineEdge
	observation platformproducer.OfflineRecoveryObservation
}

func sortRecoveryTasks(tasks []recoveryTask) {
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].observation.LastAttempt.Before(tasks[j].observation.LastAttempt) })
}

func recoveryDue(task recoveryTask, at time.Time) bool {
	return task.observation.LastAttempt.IsZero() ||
		at.Sub(task.observation.LastAttempt) >= time.Duration(task.hold.Recovery.ProbeIntervalSeconds)*time.Second
}

func (r Reconciler) reconcileHolds(ctx context.Context, holds, capacityReferences []platformproducer.OfflineEdge) error {
	if r.Checkpoints == nil {
		return errUnconfigured
	}
	tasks := []recoveryTask{}
	for _, hold := range holds {
		if hold.Recovery.Capacity != nil && r.ProbeCapacity == nil ||
			hold.Recovery.Capacity == nil && (r.EdgeNode == nil || r.RouteServingCapable == nil) ||
			RequiresRouteCode(hold) && (r.ReadCode == nil || r.ClassifyCodeFailure == nil) {
			return errUnconfigured
		}
		o, err := ReadObservation(ctx, r.Checkpoints.ReadObservationCheckpoint, hold)
		if err != nil {
			if r.Log != nil {
				r.Log.Printf("offline recovery checkpoint unavailable edge_id=%s; retaining hold: %v", hold.EdgeID, err)
			}
			continue
		}
		tasks = append(tasks, recoveryTask{hold, o})
	}
	sortRecoveryTasks(tasks)
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	attempts := 0
	for _, task := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		hold := task.hold
		now := time.Now().UTC()
		claimed := false
		previous := task.observation
		if !recoveryDue(task, now) {
			continue
		}
		key := platformproducer.OfflineRecoveryKey(hold)
		locked, err := r.Checkpoints.UpdateObservationCheckpoint(ctx, key, func(raw []byte) ([]byte, error) {
			current, err := decodeObservation(raw)
			if err != nil {
				return nil, err
			}
			if !recoveryDue(recoveryTask{hold, current}, now) {
				return nil, nil
			}
			previous = current
			current.LastAttempt = now
			claimed = true
			return json.Marshal(current)
		})
		if err != nil {
			return err
		}
		if !locked || !claimed {
			continue
		}
		probe := r.ProbeRoute
		if probe == nil {
			probe = routeprobe.Probe
		}
		passed := false
		var validUntil time.Time
		var capacity *platformproducer.CapacityRecoveryEvidence
		var routeCode *platformproducer.CapacityCodeIdentity
		result, codeDetail := "", ""
		var codePlan *model.EdgeCodeRecoveryPlan
		observedAt := time.Time{}
		if hold.Recovery.Capacity != nil {
			outcome := r.ProbeCapacity(ctx, hold, capacityReferences)
			capacity, result, validUntil = outcome.Evidence, outcome.Reason, outcome.ValidUntil
			codeDetail, codePlan = outcome.CodeDetail, outcome.CodePlan
			passed = capacity != nil && result == "capacity_verified"
			if capacity != nil {
				observedAt = capacity.CheckedAt
			}
		} else if node, nodeErr := r.EdgeNode(ctx, hold.EdgeID); nodeErr == nil && node.EdgeGroupID == hold.EdgeGroupID && node.PublicIPv4 == hold.PublicIPv4 && r.RouteServingCapable(node, now) && !node.Draining {
			var before platformproducer.CapacityCodeIdentity
			var codeErr error
			if RequiresRouteCode(hold) {
				before, codeErr = r.ReadCode(ctx, hold, node)
			}
			if codeErr == nil {
				proof, probeErr := probe(ctx, hold.Recovery.Hostname, hold.Recovery.Path, hold.PublicIPv4, "", time.Duration(hold.Recovery.ProbeTimeoutSeconds)*time.Second)
				checked := time.Now().UTC()
				passed = probeErr == nil && proof.EdgeID == hold.EdgeID && proof.GroupID == hold.EdgeGroupID && proof.State == "" && !proof.CheckedAt.Before(now) && !proof.CheckedAt.After(checked) && proof.ValidUntil.After(checked)
				validUntil = proof.ValidUntil
				if passed && RequiresRouteCode(hold) {
					var after platformproducer.CapacityCodeIdentity
					after, codeErr = r.ReadCode(ctx, hold, node)
					if codeErr == nil && before != after {
						codeErr = errActivationChanged
					}
					if codeErr == nil {
						routeCode, result = &after, "route_code_verified"
					}
				}
			}
			if codeErr != nil {
				passed = false
				failure := ProbeResult{Reason: "code_identity_conflict", CodeDetail: "observation_changed"}
				if codeErr != errActivationChanged {
					failure = r.ClassifyCodeFailure(codeErr)
				}
				result, codeDetail, codePlan = failure.Reason, failure.CodeDetail, failure.CodePlan
			}
		}
		completionCtx, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_, err = r.Checkpoints.UpdateObservationCheckpoint(completionCtx, key, func(raw []byte) ([]byte, error) {
			var current platformproducer.OfflineRecoveryObservation
			if json.Unmarshal(raw, &current) != nil || !current.LastAttempt.Equal(now) {
				return nil, fmt.Errorf("recovery attempt superseded")
			}
			if observedAt.IsZero() {
				observedAt = time.Now().UTC()
			}
			if RequiresRouteCode(hold) && (previous.RouteCode == nil || routeCode == nil || *previous.RouteCode != *routeCode) {
				// Do not count successes from a different activation, or a
				// pre-upgrade route-only checkpoint without code evidence.
				previous = platformproducer.OfflineRecoveryObservation{}
			}
			observed := previous.RecordCapacity(hold, observedAt, passed, validUntil, capacity, result)
			observed.CodeDetail, observed.CodePlan = codeDetail, codePlan
			observed.RouteCode = routeCode
			return json.Marshal(observed)
		})
		finish()
		if err != nil {
			return err
		}
		attempts++
		if attempts >= 2 || hold.Recovery.Capacity != nil {
			break
		}
	}
	return nil
}
