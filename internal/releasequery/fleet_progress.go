package releasequery

import (
	_ "embed"
	"encoding/json"
	"errors"
	"time"
)

// This version is immutable for replay. A new wire policy needs an explicit
// version before it can change the interpretation of a historical observation.
//
//go:embed edge_v1.json
var edgeContract []byte

var edgeV1 struct {
	VerifiedAltSvc    int
	Announcement      string
	DrainSeconds      int
	FrontDrainSeconds int
	WitnessSeconds    int
}

func init() {
	if err := json.Unmarshal(edgeContract, &edgeV1); err != nil {
		panic(err)
	}
}

// FleetFrontDrain is a historical deadline for one isolated Front. Expiry permits a
// fresh fenced revalidation. It does not prove that the old Pod was evicted.
type FleetFrontDrain struct {
	Pin             string    `json:"pin"`
	Start           time.Time `json:"start"`
	Deadline        time.Time `json:"deadline"`
	SessionsAtStart uint64    `json:"sessionsAtStart"`
	State           string    `json:"state"`
}

func (d *FleetFrontDrain) bind(observedAt string) error {
	if !fleetDigest.MatchString(d.Pin) || d.Start.IsZero() || d.Deadline.Sub(d.Start) !=
		time.Duration(edgeV1.FrontDrainSeconds)*time.Second || d.SessionsAtStart == 0 {
		return errors.New("invalid Front retirement window")
	}
	d.State = "unknown"
	// Earlier inventories have no observation time. Do not use changedAt,
	// job completion or the local wall clock in its place.
	if observedAt == "" {
		return nil
	}
	observed, err := time.Parse(time.RFC3339Nano, observedAt)
	if err != nil || observed.Before(d.Start.Truncate(time.Second)) {
		return errors.New("Front retirement observation predates its cutover")
	}
	if observed.Before(d.Deadline) {
		d.State = "draining"
	} else {
		d.State = "deadline_elapsed_revalidation_required"
	}
	return nil
}

// SampleAt is when the Front counters were read. Deadline is relative to the
// verified cutover, never to journal creation, job start or the reader's clock.
func (d *FleetDrain) progress() string {
	switch {
	case d.Completed != nil && *d.Completed:
		return "waiting_archive"
	case d.Remaining != nil && *d.Remaining == 0:
		return "waiting_quiet_window"
	case d.Natural:
		return "natural_retention"
	case d.Deadline == nil || d.SampleAt == nil || d.SampleAt.Before(*d.HealthyAt):
		return "unknown"
	case d.SampleAt.Before(*d.Deadline):
		return "draining"
	case d.SampleAt.Sub(*d.HealthyAt) > time.Duration(edgeV1.WitnessSeconds)*time.Second:
		return "waiting_health_proof"
	case d.Forced != nil && *d.Forced > 0:
		return "closing_previous"
	default:
		return "waiting_front"
	}
}

func (n *FleetNode) describeProgress() {
	n.Traffic, n.Reclamation = "unverified", "unverified"
	retained := n.Retained != nil || n.Drain == "retained"
	if retained {
		n.Reclamation = "retained"
	}
	switch {
	case n.Phase != "" && n.Phase != "verified" && n.Reason != "external_pending":
		n.FirstUnmet = "action_receipt"
		n.ContinueWhen = "resolve the original dispatch before any new write"
	case n.FrontDrain != nil && (n.Reason == "front_draining" || n.Reason == "front_deadline_reached"):
		n.FirstUnmet = "previous_front_connections"
		switch n.FrontDrain.State {
		case "draining":
			n.ContinueWhen = "wait until the isolated Front deadline, then revalidate the exact Pod, live routes and session inventory"
		case "deadline_elapsed_revalidation_required":
			n.ContinueWhen = "revalidate process identity, session age, route health and UID/resourceVersion before eviction"
		default:
			n.ContinueWhen = "obtain a timestamped sample for this Front before evaluating its deadline"
		}
	case n.Reason != "verified" && n.Reason != "worker_retained":
		n.FirstUnmet = n.Reason
	case retained || n.Reason == "worker_retained":
		n.FirstUnmet = "connection_drain"
		n.Next = "wait_for_guardian_archive"
		n.ContinueWhen = "Guardian must archive the matching Front and activation drain receipt, no redeploy"
		if n.Retained != nil {
			switch n.Retained.State {
			case "waiting_archive":
				n.FirstUnmet = "guardian_archive"
			case "waiting_health_proof":
				n.FirstUnmet = "serving_health_proof"
				n.ContinueWhen = "Guardian needs a fresh proof for this serving Worker before forced closure"
			}
		}
	case n.Drain == "complete":
		n.FirstUnmet = "predecessor_reclamation"
		n.ContinueWhen = "verify the exact idle slot retirement separately from the drain receipt"
	default:
		n.FirstUnmet = "traffic"
		n.ContinueWhen = "verify business requests separately from the public probe"
	}
}
