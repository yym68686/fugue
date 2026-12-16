package releasequery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"time"
)

// FleetReport is a historical observation. The policy engine can outlive
// the push that activated it, as can individual node actions and probes.
type FleetReport struct {
	EngineRevision string      `json:"engineRevision"`
	Generation     int64       `json:"generation"`
	Source         string      `json:"source"`
	JobStartedAt   string      `json:"jobStartedAt,omitempty"`
	JobCompletedAt string      `json:"jobCompletedAt,omitempty"`
	Nodes          []FleetNode `json:"nodes"`
}

// FleetDrain is the Front snapshot for one retained predecessor. Since is
// the journal creation time. Only a matching Guardian receipt confirms
// archival. Missing counters must never render as zero remaining connections.
type FleetDrain struct {
	Journal    string    `json:"journal"`
	Generation uint64    `json:"generation"`
	Since      time.Time `json:"since"`
	Remaining  *uint64   `json:"remaining"`
	Forced     *uint64   `json:"forced"`
	Completed  *bool     `json:"completed"`
}

// Earlier v1 reports read last_remaining without checking the active
// generation. Keep the journal, but expose no counters from that sample.
func (d *FleetDrain) bind(activation uint64) error {
	if d.Generation == 0 || d.Generation != activation || !fleetDigest.MatchString(d.Journal) || d.Since.IsZero() {
		return errors.New("retained Worker journal does not match the selection")
	}
	if d.Forced == nil && d.Completed == nil {
		d.Remaining = nil
		return nil
	}
	if d.Remaining == nil || d.Forced == nil || d.Completed == nil {
		return errors.New("incomplete retained Worker drain")
	}
	if *d.Completed && *d.Remaining != 0 {
		return errors.New("completed Worker drain has remaining connections")
	}
	return nil
}

type FleetNode struct {
	Node               string      `json:"node"`
	NodeUID            string      `json:"nodeUID"`
	Group              string      `json:"group"`
	Reason             string      `json:"reason"`
	Detail             string      `json:"detail,omitempty"`
	Next               string      `json:"next"`
	ChangedAt          string      `json:"changedAt"`
	Activation         uint64      `json:"activation,omitempty"`
	WorkerRevision     string      `json:"workerRevision,omitempty"`
	IdleSlot           string      `json:"idleSlot,omitempty"`
	IdleWorkerRevision string      `json:"idleWorkerRevision,omitempty"`
	Retained           *FleetDrain `json:"retained,omitempty"`
	WitnessAt          string      `json:"witnessAt,omitempty"`
	PublicProbe        string      `json:"publicProbe"`
	AltSvc             string      `json:"altSvc,omitempty"`
	Action             string      `json:"action,omitempty"`
	ReviewOnly         bool        `json:"reviewOnly,omitempty"`
	OriginalRun        string      `json:"originalRun,omitempty"`
	Phase              string      `json:"phase,omitempty"`
	ActionObservedAt   string      `json:"actionObservedAt,omitempty"`
}

type fleetBinding struct {
	Run, RunAttempt, Commit string
}
type fleetAttempt struct {
	fleetBinding
	Review                                   *fleetBinding
	Action, Input, Phase, ObservedAt, Detail string
	Component, Plan, Execution               string
}

type fleetDispatch struct {
	Key        struct{ Node, NodeUID, Group string }
	Attempt    *fleetAttempt
	ReviewOnly bool
}

type fleetRow struct {
	Node, NodeUID, Group, Reason, Detail, Next, ChangedAt, Selection string
	Activation                                                       uint64
	Versions                                                         map[string]struct{ Revision, Digest string }
	Witness                                                          *struct{ At, Proof, Body, AltSvc string }
	Guard                                                            *FleetDrain
	IdleSlot                                                         *struct {
		Slot    string
		Present bool
		Version *struct{ Revision, Digest string }
	}
}

type fleetState struct {
	Schema, Commit, EngineDigest, PolicyDigest string
	Generation                                 int64
	Nodes                                      map[string]fleetRow
	Attempts                                   map[string]fleetAttempt
}

var fleetCode = regexp.MustCompile(`^[a-z][a-z0-9_]{0,95}$`)
var fleetDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var bodyDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func readFleetFile(dir, name string, dst any) error {
	f, err := os.Open(filepath.Join(dir, name+".json"))
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (2<<20)+1))
	if err != nil || len(raw) > 2<<20 {
		return errors.New("invalid fleet evidence size")
	}
	return json.Unmarshal(raw, dst)
}

// A selector can finish in the independent follow-up job. Never fall back
// to the pre-dispatch snapshot when a later outcome is malformed.
func (repo ActionsRepo) fleetReport(ctx context.Context, run actionsRun, id, dir string) (*FleetReport, string) {
	kind, started, completed := "", "", ""
	for _, job := range run.Jobs {
		if job.Conclusion == "skipped" {
			continue
		}
		if job.Name == "edge_fleet_finish" {
			kind = "finish"
		} else if job.Name == "edge_fleet" && kind == "" {
			kind = "result"
		} else {
			continue
		}
		started, completed = job.StartedAt, job.CompletedAt
	}
	if kind == "" {
		return nil, ""
	}
	name := fmt.Sprintf("edge-fleet-%s-%s-%d", kind, id, run.Attempt)
	path := filepath.Join(dir, "fleet")
	if repo.command(ctx, "download", id, "--name", name, "--dir", path).Run() != nil {
		return nil, "missing " + name + ", no public result established for this attempt"
	}
	from, _ := time.Parse(time.RFC3339Nano, started)
	until, _ := time.Parse(time.RFC3339Nano, completed)
	report, err := readFleet(path, fleetBinding{id, strconv.Itoa(run.Attempt), run.HeadSHA}, from, until)
	if err != nil {
		return nil, "cannot verify " + name + ", " + err.Error()
	}
	return report, ""
}

func readFleet(dir string, run fleetBinding, from, until time.Time) (*FleetReport, error) {
	var s fleetState
	stage := "result"
	err := readFleetFile(dir, stage, &s)
	if errors.Is(err, os.ErrNotExist) {
		stage = "observations"
		err = readFleetFile(dir, stage, &s)
	}
	if err != nil || s.Schema != "fugue.edge-fleet-status/v1" || s.Generation <= 0 || !revisionSHA.MatchString(s.Commit) ||
		!fleetDigest.MatchString(s.EngineDigest) || !fleetDigest.MatchString(s.PolicyDigest) || s.Nodes == nil || s.Attempts == nil {
		return nil, errors.New("invalid fleet status")
	}
	var dispatch fleetDispatch
	err = readFleetFile(dir, "dispatch", &dispatch)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("invalid fleet dispatch")
	}
	out := &FleetReport{EngineRevision: s.Commit, Generation: s.Generation, Source: stage}
	if !from.IsZero() && !until.Before(from) {
		out.JobStartedAt, out.JobCompletedAt = from.Format(time.RFC3339Nano), until.Format(time.RFC3339Nano)
	}
	if err == nil {
		key := dispatch.Key
		row, ok := s.Nodes[key.NodeUID]
		if !ok || key.Node != row.Node || key.Group != row.Group {
			return nil, errors.New("dispatch belongs to a different node")
		}
	}
	for uid, row := range s.Nodes {
		if uid == "" || uid != row.NodeUID || row.Node == "" || !fleetCode.MatchString(row.Reason) || !fleetCode.MatchString(row.Next) {
			return nil, errors.New("incomplete fleet node identity or decision")
		}
		if _, err := time.Parse(time.RFC3339Nano, row.ChangedAt); err != nil {
			return nil, errors.New("invalid fleet state timestamp")
		}
		n := FleetNode{Node: row.Node, NodeUID: uid, Group: row.Group, Reason: row.Reason, Detail: row.Detail, Next: row.Next, ChangedAt: row.ChangedAt, Activation: row.Activation, PublicProbe: "unverified"}
		if worker, ok := row.Versions["worker"]; ok {
			if !revisionSHA.MatchString(worker.Revision) || !fleetDigest.MatchString(worker.Digest) {
				return nil, errors.New("invalid selected Worker")
			}
			n.WorkerRevision = worker.Revision
		}
		if g := row.Guard; g != nil {
			if err := g.bind(row.Activation); err != nil {
				return nil, err
			}
			n.Retained = g
		}
		if slot := row.IdleSlot; slot != nil && slot.Present {
			if (slot.Slot != "a" && slot.Slot != "b") || slot.Version == nil ||
				!revisionSHA.MatchString(slot.Version.Revision) || !fleetDigest.MatchString(slot.Version.Digest) {
				return nil, errors.New("invalid idle Worker identity")
			}
			n.IdleSlot, n.IdleWorkerRevision = slot.Slot, slot.Version.Revision
		}
		if w := row.Witness; w != nil {
			at, err := time.Parse(time.RFC3339Nano, w.At)
			if err != nil || row.Activation == 0 || n.WorkerRevision == "" || !fleetDigest.MatchString(row.Selection) ||
				!fleetDigest.MatchString(w.Proof) || !bodyDigest.MatchString(w.Body) {
				return nil, errors.New("invalid fleet witness")
			}
			n.WitnessAt, n.AltSvc = w.At, w.AltSvc
			n.PublicProbe = "historical"
			if !from.IsZero() && !until.Before(from) && !at.Before(from) && !at.After(until) {
				n.PublicProbe = "observed_in_job"
			}
		}
		if row.Reason == "verified" && (n.WitnessAt == "" || n.AltSvc != `h3=":443"; ma=60` || n.Next != "observe") {
			return nil, errors.New("verified fleet node lacks public discovery evidence")
		}
		if uid == dispatch.Key.NodeUID && dispatch.Attempt != nil {
			if err := n.bindAction(dispatch, s.Attempts[uid], stage, run); err != nil {
				return nil, err
			}
		}
		out.Nodes = append(out.Nodes, n)
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].NodeUID < out.Nodes[j].NodeUID })
	return out, nil
}

// Legacy dispatch records lack an attempt binding. Preserve their node
// observations without attributing a write to this run.
func (n *FleetNode) bindAction(d fleetDispatch, actual fleetAttempt, stage string, run fleetBinding) error {
	planned := d.Attempt
	actor := planned.fleetBinding
	if d.ReviewOnly != (planned.Review != nil) {
		return errors.New("inconsistent fleet review identity")
	}
	if d.ReviewOnly {
		if planned.Action != "select_front" && planned.Action != "follow_probe" {
			return errors.New("only a selector transition can be reviewed")
		}
		original, err := strconv.ParseUint(planned.Run, 10, 64)
		if err != nil || original == 0 || strconv.FormatUint(original, 10) != planned.Run || !revisionSHA.MatchString(planned.Commit) || actor == run {
			return errors.New("missing original selector dispatch")
		}
		actor = *planned.Review
		n.ReviewOnly, n.OriginalRun = true, planned.Run
	}
	if actor != run || !fleetCode.MatchString(planned.Action) || planned.Input == "" {
		return errors.New("dispatch does not match this revision and attempt")
	}
	n.Action, n.Phase = planned.Action, "planned"
	if stage == "observations" {
		return nil
	}
	if actual.fleetBinding != planned.fleetBinding || planned.Input != actual.Input || actual.Action != planned.Action ||
		actual.Component != planned.Component || actual.Plan != planned.Plan || actual.Execution != planned.Execution ||
		d.ReviewOnly != (actual.Review != nil) || (actual.Review != nil && *actual.Review != run) || !fleetCode.MatchString(actual.Phase) {
		return errors.New("fleet result belongs to a different dispatch")
	}
	if actual.Phase == "verified" || actual.ObservedAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, actual.ObservedAt); err != nil {
			return errors.New("invalid fleet action observation time")
		}
	}
	if n.Detail == "" && actual.Phase == "blocked" {
		n.Detail = actual.Detail
	}
	n.Phase, n.ActionObservedAt = actual.Phase, actual.ObservedAt
	return nil
}
