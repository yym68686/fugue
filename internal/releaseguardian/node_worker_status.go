package releaseguardian

import (
	"context"
	"errors"
	"time"

	"fugue/internal/edgegroupfront"
)

// NodeWorkerStatus describes durable checkpoints, not the current traffic
// selection. In particular, no result yet does not mean no cutover occurred.
type NodeWorkerStatus struct {
	JournalDigest  string                            `json:"journal_digest"`
	Phase          string                            `json:"phase"`
	Journal        *edgegroupfront.NodeWorkerJournal `json:"journal,omitempty"`
	Plan           *NodeWorkerPlan                   `json:"plan,omitempty"`
	Result         *NodeWorkerResult                 `json:"result,omitempty"`
	FrontDrain     *NodeWorkerFrontDrain             `json:"front_drain,omitempty"`
	RetainedOnNode bool                              `json:"retained_on_node,omitempty"`
}

// ReadNodeWorkerStatus uses the exact live fence or immutable archive, not
// the latest node selection. It performs no reconciles or live probes.
func (store *AuthorityStore) ReadNodeWorkerStatus(ctx context.Context, group, digest string) (NodeWorkerStatus, error) {
	status := NodeWorkerStatus{JournalDigest: digest, Phase: "not_found"}
	if !groupPattern.MatchString(group) || !digestPattern.MatchString(digest) {
		return status, errors.New("invalid node Worker operation identity")
	}
	fence, present, err := store.LoadNodeWorker(ctx, group)
	if err != nil {
		return status, err
	}
	j := fence.Journal
	planBinding := fence.PlanDigest
	if present && j.Digest == digest {
		status.Phase = "claimed"
	} else {
		archive, err := store.readNodeWorkerRecordObject(ctx, group, NodeWorkerArchiveName(digest),
			"node-worker-archive", "journal.json", true, &j)
		if err != nil || archive == nil {
			return status, err
		}
		sealed, err := j.Seal()
		if err != nil || sealed.Digest != digest || j.Digest != digest || j.Recipient.Group != group {
			return status, errors.New("node Worker archive binds another transaction")
		}
		planBinding = ""
		high, low := archive.Labels[nodeWorkerArchivePlanLabelHigh], archive.Labels[nodeWorkerArchivePlanLabelLow]
		if high != "" || low != "" {
			planBinding = "sha256:" + high + low
			if len(high) != 32 || len(low) != 32 || !digestPattern.MatchString(planBinding) {
				return status, errors.New("archived node Worker has an invalid plan binding")
			}
		}
		status.Phase = "archived"
	}
	status.Journal = &j
	plan, found, err := store.RequireNodeWorkerPlan(ctx, NodeWorkerFence{Journal: j, PlanDigest: planBinding})
	if err != nil {
		return status, err
	}
	if found {
		status.Plan = &plan
	}
	result, found, err := store.ReadNodeWorkerResult(ctx, j)
	if err != nil || !found {
		if status.Phase == "archived" && err == nil {
			err = errors.New("archived node Worker has no exact result")
		}
		return status, err
	}
	status.Result = &result
	drain, found, err := store.ReadNodeWorkerFrontDrain(ctx, j, result)
	if err == nil && found {
		status.FrontDrain = &drain
	} else if err == nil && status.Phase == "archived" && result.DrainStart != nil && plan.ProbeProtocol == NodeWorkerProbeIndependent {
		// Archiving the selection does not establish a quiet connection drain.
		// Keep the existing pending status for clients until the real receipt.
		if _, err = store.retainedGuard(ctx, j); err == nil {
			status.Phase = "claimed"
			status.RetainedOnNode = true
		}
	}
	return status, err
}

// NodeWorkerFrontDrain records the exact Front metrics, not proof of an
// individual connection's close or authorization to retire the old Worker.
type NodeWorkerFrontDrain struct {
	Schema        string    `json:"schema"`
	JournalDigest string    `json:"journal_digest"`
	FrontUID      string    `json:"front_uid"`
	Generation    uint64    `json:"generation"`
	Deadline      time.Time `json:"deadline"`
	ObservedAt    time.Time `json:"observed_at"`
	Forced        uint64    `json:"forced_connections"`
}

const nodeWorkerFrontDrainSchema = "edge-node-worker-front-drain/v1"

func (d NodeWorkerFrontDrain) matches(j edgegroupfront.NodeWorkerJournal, r NodeWorkerResult) bool {
	return r.matches(j) && r.Outcome == "verified" && r.DrainStart != nil &&
		d.Schema == nodeWorkerFrontDrainSchema && d.JournalDigest == j.Digest && d.FrontUID == j.Recipient.PodUID &&
		d.Generation == r.Activation.Generation && d.Deadline.Equal(r.DrainStart.Add(edgegroupfront.WorkerDrainLimit)) &&
		!d.ObservedAt.Before(*r.DrainStart) && (d.Forced == 0 || !d.ObservedAt.Before(d.Deadline))
}

func (store *AuthorityStore) ReadNodeWorkerFrontDrain(ctx context.Context, j edgegroupfront.NodeWorkerJournal, r NodeWorkerResult) (NodeWorkerFrontDrain, bool, error) {
	var d NodeWorkerFrontDrain
	found, err := store.readNodeWorkerRecord(ctx, j.Recipient.Group, nodeWorkerInputName("front-drained", j.Digest),
		"node-worker-front-drain", "drain.json", true, &d)
	if err == nil && found && !d.matches(j, r) {
		return d, false, errors.New("Front drain receipt binds another transaction")
	}
	return d, found, err
}

// RecordNodeWorkerFrontDrain is called under the mutation lease after proving
// the same live Front and observing zero remaining connections. The first
// exact receipt survives retries and is never replaced with a newer time.
func (store *AuthorityStore) RecordNodeWorkerFrontDrain(ctx context.Context, fence NodeWorkerFence, grant edgegroupfront.WorkerDrainGrant, forced uint64, observed time.Time) error {
	j := fence.Journal
	if err := store.requireNodeWorkerFence(ctx, fence); err != nil {
		return err
	}
	return store.recordFrontDrain(ctx, j, grant, forced, observed)
}

func (store *AuthorityStore) recordFrontDrain(ctx context.Context, j edgegroupfront.NodeWorkerJournal, grant edgegroupfront.WorkerDrainGrant, forced uint64, observed time.Time) error {
	r, found, err := store.ReadNodeWorkerResult(ctx, j)
	if err != nil || !found {
		return errors.Join(errors.New("Front drain lacks its cutover checkpoint"), err)
	}
	d := NodeWorkerFrontDrain{
		Schema: nodeWorkerFrontDrainSchema, JournalDigest: j.Digest, FrontUID: grant.FrontUID,
		Generation: grant.Serving.Generation, Deadline: grant.Deadline, ObservedAt: observed.UTC(), Forced: forced,
	}
	if !d.matches(j, r) || grant.Serving != r.Activation || grant.Previous != j.Expected ||
		!grant.Start.Equal(*r.DrainStart) || observed.Before(grant.HealthyAt) {
		return errors.New("Front drain observation does not bind the exact cutover")
	}
	if prior, found, err := store.ReadNodeWorkerFrontDrain(ctx, j, r); err != nil || found {
		if found && prior.Forced != d.Forced {
			return errors.New("Front drain forced count differs from its durable receipt")
		}
		return err
	}
	return store.createImmutable(ctx, nodeWorkerInputName("front-drained", j.Digest), j.Recipient.Group,
		"node-worker-front-drain", "drain.json", d)
}

// ValidateSubmission checks a historical readback with the same journal, plan,
// result and drain validators as the live store. A missing checkpoint cannot
// prove that a cutover did or did not occur.
func (s NodeWorkerStatus) ValidateSubmission(commit, declaration string) error {
	if commit == "" || !ValidNodeWorkerSubmission(commit, declaration) {
		return errors.New("invalid independent Worker submission")
	}
	if s.Phase == "not_found" {
		if s != (NodeWorkerStatus{Phase: "not_found"}) {
			return errors.New("absent Worker submission has unexpected checkpoints")
		}
		return nil
	}
	if s.Journal == nil {
		return errors.New("missing Worker handoff journal")
	}
	j, err := s.Journal.Seal()
	if err != nil || j.Digest != s.JournalDigest || j.Digest != s.Journal.Digest {
		return errors.New("inconsistent Worker handoff journal")
	}
	switch s.Phase {
	case "reserved":
		if s.Plan != nil || s.Result != nil || s.FrontDrain != nil || s.RetainedOnNode {
			return errors.New("reservation cannot attest to Worker selection")
		}
		return nil
	case "claimed", "archived":
		if s.Plan == nil || !s.Plan.matches(j) || s.Plan.SourceCommit != commit || s.Plan.DeclarationDigest != declaration || s.Plan.ProbeProtocol != NodeWorkerProbeIndependent {
			return errors.New("Worker plan does not bind the declared independent submission")
		}
	default:
		return errors.New("unknown Worker handoff phase")
	}
	if s.Result == nil {
		if s.Phase == "archived" || s.FrontDrain != nil || s.RetainedOnNode {
			return errors.New("missing Worker handoff result")
		}
		return nil
	}
	if !s.Result.matches(j) {
		return errors.New("Worker result does not match the selected journal")
	}
	if w := s.Result.Witness; w != nil {
		if err := w.validateConnections(j, s.Result.Activation); err != nil {
			return err
		}
	}
	if s.FrontDrain != nil && !s.FrontDrain.matches(j, *s.Result) {
		return errors.New("Worker drain belongs to a different handoff")
	}
	if s.RetainedOnNode && (s.Phase != "claimed" || s.Result.DrainStart == nil || s.FrontDrain != nil) {
		return errors.New("inconsistent retained Worker checkpoint")
	}
	return nil
}
