package releasequery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	SelectedUID     string             `json:"selectedUID,omitempty"`
	ReadyUIDs       []string           `json:"readyUIDs,omitempty"`
	SelectionReason string             `json:"selectionReason,omitempty"`
	StopReason      string             `json:"stopReason,omitempty"`
	ElapsedSeconds  *int               `json:"elapsedSeconds,omitempty"`
	Extra           *FleetReport       `json:"extra,omitempty"`
	EngineDigest    string             `json:"engineDigest,omitempty"`
	PolicyDigest    string             `json:"policyDigest,omitempty"`
	EngineRevision  string             `json:"engineRevision,omitempty"`
	Generation      int64              `json:"generation,omitempty"`
	Source          string             `json:"source"`
	Superseded      *FleetSupersession `json:"superseded,omitempty"`
	JobStartedAt    string             `json:"jobStartedAt,omitempty"`
	JobCompletedAt  string             `json:"jobCompletedAt,omitempty"`
	Nodes           []FleetNode        `json:"nodes"`
}

// A newer main can stop either planning step before it reads the cluster.
// The zero writes in that receipt apply only to the named step.
type FleetSupersession struct {
	Step          string   `json:"step"`
	ChangedInputs []string `json:"changedInputs"`
	Writes        int      `json:"writes"`
	Next          string   `json:"next"`
}

// FleetDrain is the Front snapshot for one retained predecessor. Since is
// the journal creation time. Only a matching Guardian receipt confirms
// archival. Missing counters must never render as zero remaining connections.
type FleetDrain struct {
	State      string     `json:"state"`
	Natural    bool       `json:"natural,omitempty"`
	Start      *time.Time `json:"start,omitempty"`
	Deadline   *time.Time `json:"deadline,omitempty"`
	HealthyAt  *time.Time `json:"healthyAt,omitempty"`
	SampleAt   *time.Time `json:"sampleAt,omitempty"`
	Journal    string     `json:"journal"`
	Generation uint64     `json:"generation"`
	Since      time.Time  `json:"since"`
	Remaining  *uint64    `json:"remaining"`
	Forced     *uint64    `json:"forced"`
	Completed  *bool      `json:"completed"`
}

// Earlier v1 reports read last_remaining without checking the active
// generation. Keep the journal, but expose no counters from that sample.
func (d *FleetDrain) bind(activation uint64) error {
	if d.Generation == 0 || d.Generation != activation || !fleetDigest.MatchString(d.Journal) || d.Since.IsZero() {
		return errors.New("retained Worker journal does not match the selection")
	}
	if d.Start != nil || d.Deadline != nil || d.HealthyAt != nil {
		if d.Natural || d.Start == nil || d.Deadline == nil || d.HealthyAt == nil ||
			d.Start.Before(d.Since) || d.HealthyAt.Before(*d.Start) ||
			d.Deadline.Sub(*d.Start) != time.Duration(edgeV1.DrainSeconds)*time.Second {
			return errors.New("inconsistent Worker drain timeline")
		}
	}
	if d.Forced == nil && d.Completed == nil {
		d.Remaining = nil // unbound legacy sample
	} else {
		if d.Remaining == nil || d.Forced == nil || d.Completed == nil {
			return errors.New("incomplete retained Worker drain")
		}
		if *d.Completed && *d.Remaining != 0 || d.Natural && *d.Forced > 0 {
			return errors.New("inconsistent Worker drain counters")
		}
	}
	d.State = d.progress()
	return nil
}

type FleetStep struct {
	Action     string `json:"action"`
	Input      string `json:"input"`
	ObservedAt string `json:"observedAt"`
}

type FleetNode struct {
	Previous *FleetStep `json:"previous,omitempty"`

	ObservedAt         string           `json:"observedAt,omitempty"`
	FirstUnmet         string           `json:"firstUnmet"`
	RequiredProofs     []string         `json:"requiredProofs,omitempty"`
	AffectedRuntime    string           `json:"affectedRuntime,omitempty"`
	Reclamation        string           `json:"reclamation"`
	ContinueWhen       string           `json:"continueWhen,omitempty"`
	Traffic            string           `json:"traffic"`
	Drain              string           `json:"drain,omitempty"`
	Journal            string           `json:"journal,omitempty"`
	Handoff            *Explanation     `json:"handoff,omitempty"`
	GuardianReadback   *Explanation     `json:"guardianReadback,omitempty"`
	Features           map[string]int   `json:"observedFeatures,omitempty"`
	Node               string           `json:"node"`
	NodeUID            string           `json:"nodeUID"`
	Group              string           `json:"group"`
	Reason             string           `json:"reason"`
	Detail             string           `json:"detail,omitempty"`
	Next               string           `json:"next"`
	ChangedAt          string           `json:"changedAt"`
	Activation         uint64           `json:"activation,omitempty"`
	WorkerDigest       string           `json:"workerDigest,omitempty"`
	WorkerRevision     string           `json:"workerRevision,omitempty"`
	IdleSlot           string           `json:"idleSlot,omitempty"`
	IdleWorkerRevision string           `json:"idleWorkerRevision,omitempty"`
	Retained           *FleetDrain      `json:"retained,omitempty"`
	FrontDrain         *FleetFrontDrain `json:"frontDrain,omitempty"`
	WitnessAt          string           `json:"witnessAt,omitempty"`
	PublicProbe        string           `json:"publicProbe"`
	AltSvc             string           `json:"altSvc,omitempty"`
	Action             string           `json:"action,omitempty"`
	ReviewOnly         bool             `json:"reviewOnly,omitempty"`
	OriginalRun        string           `json:"originalRun,omitempty"`
	Phase              string           `json:"phase,omitempty"`
	ActionObservedAt   string           `json:"actionObservedAt,omitempty"`
}

type fleetBinding struct {
	Run, RunAttempt, Commit string
}
type fleetAttempt struct {
	fleetBinding
	Review                                   *fleetBinding
	Action, Input, Phase, ObservedAt, Detail string
	Component, Plan, Execution               string
	Journal, Drain                           string
}

type fleetKey struct{ Node, NodeUID, Group string }
type fleetCandidate struct {
	fleetKey
	Next string
}

type fleetDispatch struct {
	Independent *fleetCandidate
	StateUID    string
	Previous    *struct {
		Key fleetKey
		FleetStep
	}
	Key        fleetKey
	Attempt    *fleetAttempt
	ReviewOnly bool
}

type fleetRow struct {
	RequiredProofs                                                   []string
	AffectedRuntime                                                  string
	ObservedAt                                                       string
	ObservedFeatures                                                 map[string]int
	Node, NodeUID, Group, Reason, Detail, Next, ChangedAt, Selection string
	Activation                                                       uint64
	Versions                                                         map[string]struct{ Revision, Digest string }
	Witness                                                          *struct{ At, Proof, Body, AltSvc string }
	Guard                                                            *FleetDrain
	FrontDrain                                                       *FleetFrontDrain `json:"frontDrain"`
	IdleSlot                                                         *struct {
		Slot    string
		Present bool
		Version *struct{ Revision, Digest string }
	}
}

type fleetState struct {
	Schema, Commit, EngineDigest, PolicyDigest string
	Generation                                 int64
	DesiredFeatures                            map[string]int
	Nodes                                      map[string]fleetRow
	Attempts                                   map[string]fleetAttempt
}

var fleetCode = regexp.MustCompile(`^[a-z][a-z0-9_]{0,95}$`)
var fleetDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var bodyDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func readEvidenceFile(dir, name string, dst any) error {
	f, err := os.Open(filepath.Join(dir, name+".json"))
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (2<<20)+1))
	if err != nil || len(raw) > 2<<20 {
		return errors.New("invalid release evidence size")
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
	if kind == "finish" && report.Superseded != nil {
		return nil, "cannot verify " + name + ", a selector finish cannot be superseded during planning"
	}
	for _, job := range run.Jobs {
		if job.Name != "edge_fleet_extra" || job.Conclusion == "skipped" {
			continue
		}
		extraName := fmt.Sprintf("edge-fleet-extra-%s-%d", id, run.Attempt)
		extraPath := filepath.Join(dir, "fleet-extra")
		if kind != "result" || repo.command(ctx, "download", id, "--name", extraName, "--dir", extraPath).Run() != nil {
			return report, "missing or conflicting " + extraName
		}
		start, _ := time.Parse(time.RFC3339Nano, job.StartedAt)
		end, _ := time.Parse(time.RFC3339Nano, job.CompletedAt)
		extra, err := readExtraTurn(path, extraPath, report, fleetBinding{id, strconv.Itoa(run.Attempt), run.HeadSHA}, start, end)
		if err != nil {
			return report, "cannot verify " + extraName + ", " + err.Error()
		}
		report.Extra = extra
	}
	return report, ""
}

// A separate job is an independent observation, never a successor receipt for the first node.
func readExtraTurn(parent, dir string, first *FleetReport, run fleetBinding, from, until time.Time) (*FleetReport, error) {
	if first.Superseded != nil {
		return nil, errors.New("superseded primary turn")
	}
	var ticket struct {
		fleetBinding
		Owner, StateUID, ResourceVersion string
		Target                           fleetCandidate
	}
	if _, err := os.Stat(filepath.Join(parent, "continuation", "budget.json")); err == nil {
		parent = filepath.Join(parent, "continuation")
	}
	err := readEvidenceFile(parent, "budget", &ticket)
	target := ticket.Target
	if err != nil || ticket.fleetBinding != run || ticket.StateUID == "" || ticket.ResourceVersion == "" || target.NodeUID == ticket.Owner ||
		(target.Next != "release_worker" && target.Next != "grant_listener_egress") {
		return nil, errors.New("missing independent Fleet target")
	}
	verified, eligible := false, false
	for _, n := range first.Nodes {
		if n.NodeUID == ticket.Owner && n.Phase == "verified" && !n.ReviewOnly {
			verified = true
		}
		if target == (fleetCandidate{fleetKey{n.Node, n.NodeUID, n.Group}, n.Next}) {
			eligible = true
		}
	}
	if !verified || !eligible || first.SelectedUID != ticket.Owner {
		return nil, errors.New("extra turn lacks a verified primary action")
	}
	skipped, err := readSupersession(dir, run.Commit, "extra-plan")
	if err != nil {
		return nil, err
	}
	if skipped != nil {
		return &FleetReport{Source: "superseded", Superseded: skipped, Nodes: []FleetNode{}}, nil
	}
	var stop struct{ Reason, ObservedAt string }
	if err := readEvidenceFile(dir, "stop", &stop); !errors.Is(err, os.ErrNotExist) {
		files, listErr := os.ReadDir(dir)
		_, timeErr := time.Parse(time.RFC3339Nano, stop.ObservedAt)
		if err != nil || listErr != nil || len(files) != 1 || timeErr != nil ||
			(stop.Reason != "predecessor_changed" && stop.Reason != "eligibility_changed") {
			return nil, errors.New("invalid stop evidence")
		}
		return &FleetReport{Source: "stopped", StopReason: stop.Reason, Nodes: []FleetNode{}}, nil
	}
	extra, d, err := readFleetStep(dir, run, from, until)
	if err != nil {
		return nil, err
	}
	if first.Generation != extra.Generation || first.EngineRevision != extra.EngineRevision ||
		first.EngineDigest != extra.EngineDigest || first.PolicyDigest != extra.PolicyDigest ||
		d.Previous != nil || d.ReviewOnly || d.StateUID != ticket.StateUID || d.Key != target.fleetKey ||
		d.Independent == nil || *d.Independent != target || d.Attempt == nil || d.Attempt.Action != target.Next {
		return nil, errors.New("extra dispatch differs from the verified parent")
	}
	return extra, nil
}

func readSupersession(dir, commit, step string) (*FleetSupersession, error) {
	var record struct {
		Schema, Commit string
		ChangedInputs  []string
		Writes         *int
	}
	err := readEvidenceFile(dir, "superseded", &record)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || record.Schema != "fugue.edge-fleet-superseded/v1" || !revisionSHA.MatchString(commit) || record.Commit != commit {
		return nil, errors.New("invalid superseded Fleet plan")
	}
	if record.Writes == nil || *record.Writes != 0 || len(record.ChangedInputs) == 0 {
		return nil, errors.New("expected changed Fleet inputs and an explicit zero write count")
	}
	for _, input := range record.ChangedInputs {
		if !fs.ValidPath(input) || input == "." {
			return nil, errors.New("invalid superseded Fleet input")
		}
	}
	// Each planner starts in a fresh directory. A dispatch or observation
	// alongside this receipt contradicts an exit before observation.
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		return nil, errors.New("superseded Fleet plan conflicts with other step evidence")
	}
	return &FleetSupersession{Step: step, ChangedInputs: record.ChangedInputs, Writes: *record.Writes, Next: "check_current_main"}, nil
}

func readFleet(dir string, run fleetBinding, from, until time.Time) (*FleetReport, error) {
	skipped, err := readSupersession(dir, run.Commit, "plan")
	if err != nil {
		return nil, err
	}
	if skipped != nil {
		return &FleetReport{Source: "superseded", Superseded: skipped, Nodes: []FleetNode{}}, nil
	}
	report, first, err := readFleetStep(dir, run, from, until)
	if err != nil {
		return nil, err
	}
	if first.Previous != nil || first.Independent != nil {
		return nil, errors.New("unexpected predecessor on first dispatch")
	}
	nextDir := filepath.Join(dir, "continuation")
	skipped, err = readSupersession(nextDir, run.Commit, "continue-plan")
	if err != nil {
		return nil, err
	}
	if skipped != nil {
		if _, err := report.verifiedPredecessor(first); err != nil {
			return nil, err
		}
		report.Superseded = skipped
		return report, nil
	}
	if _, err := os.Stat(filepath.Join(nextDir, "dispatch.json")); errors.Is(err, os.ErrNotExist) {
		// A blocked preparation archives the failure before there is any
		// dispatch. Never represent an incomplete second plan as a write.
		if _, err := os.Stat(filepath.Join(nextDir, "result.json")); errors.Is(err, os.ErrNotExist) {
			return report, nil
		}
	}
	next, second, err := readFleetStep(nextDir, run, from, until)
	if err != nil {
		return nil, err
	}
	if second.Independent != nil || report.EngineRevision != next.EngineRevision ||
		report.EngineDigest != next.EngineDigest || report.PolicyDigest != next.PolicyDigest ||
		report.Generation != next.Generation {
		return nil, errors.New("Fleet continuation belongs to another policy or engine")
	}
	previous, err := report.verifiedPredecessor(first)
	if err != nil {
		return nil, err
	}
	if second.Attempt == nil || second.Previous == nil || first.Key != second.Key ||
		first.StateUID != second.StateUID || second.Previous.Key != first.Key ||
		second.Previous.FleetStep != previous ||
		!fleetFollowup(previous.Action, second.Attempt.Action) || !fleetDigest.MatchString(second.Attempt.Input) {
		return nil, errors.New("incomplete or mismatched Fleet continuation, check the second plan before retrying")
	}
	for i := range next.Nodes {
		if next.Nodes[i].NodeUID == first.Key.NodeUID {
			next.Nodes[i].Previous = &previous
			return next, nil
		}
	}
	return nil, errors.New("Fleet continuation lost the physical node")
}

func fleetFollowup(first, next string) bool {
	switch first {
	case "release_worker":
		return next == "grant_listener_egress"
	case "release_listener", "grant_listener_egress":
		return next == "handoff_worker"
	}
	return false
}

func (report *FleetReport) verifiedPredecessor(first fleetDispatch) (FleetStep, error) {
	if first.Attempt == nil || first.StateUID == "" || first.ReviewOnly ||
		(!fleetDigest.MatchString(first.Attempt.Input) && !bodyDigest.MatchString(first.Attempt.Input)) {
		return FleetStep{}, errors.New("Fleet continuation lacks a bound first dispatch")
	}
	for _, n := range report.Nodes {
		if n.NodeUID == first.Key.NodeUID && n.Phase == "verified" &&
			(n.Action == "release_listener" || n.Action == "grant_listener_egress" || n.Action == "release_worker") {
			return FleetStep{n.Action, first.Attempt.Input, n.ActionObservedAt}, nil
		}
	}
	return FleetStep{}, errors.New("Fleet continuation lacks the verified predecessor")
}

func readFleetStep(dir string, run fleetBinding, from, until time.Time) (*FleetReport, fleetDispatch, error) {
	var dispatch fleetDispatch
	var s fleetState
	stage := "result"
	err := readEvidenceFile(dir, stage, &s)
	if errors.Is(err, os.ErrNotExist) {
		stage = "observations"
		err = readEvidenceFile(dir, stage, &s)
	}
	if err != nil || s.Schema != "fugue.edge-fleet-status/v1" || s.Generation <= 0 || !revisionSHA.MatchString(s.Commit) ||
		!fleetDigest.MatchString(s.EngineDigest) || !fleetDigest.MatchString(s.PolicyDigest) || s.Nodes == nil || s.Attempts == nil {
		return nil, dispatch, errors.New("invalid fleet status")
	}
	err = readEvidenceFile(dir, "dispatch", &dispatch)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, dispatch, errors.New("invalid fleet dispatch")
	}
	out := &FleetReport{EngineRevision: s.Commit, EngineDigest: s.EngineDigest, PolicyDigest: s.PolicyDigest,
		Generation: s.Generation, Source: stage}
	var selection struct {
		Selected, Reason string
		Ready            []string
	}
	if err := readEvidenceFile(dir, "schedule", &selection); !errors.Is(err, os.ErrNotExist) {
		if err != nil || !fleetCode.MatchString(selection.Reason) || dispatch.Attempt != nil && selection.Selected != dispatch.Key.NodeUID {
			return nil, dispatch, errors.New("invalid scheduling decision")
		}
		seen := make(map[string]bool)
		for _, uid := range selection.Ready {
			if uid == "" || seen[uid] || s.Nodes[uid].NodeUID != uid {
				return nil, dispatch, errors.New("ambiguous Fleet candidate")
			}
			seen[uid] = true
		}
		if selection.Selected == "" && (len(seen) > 0 || selection.Reason != "no_action") ||
			selection.Selected != "" && !seen[selection.Selected] {
			return nil, dispatch, errors.New("selected node is outside the Fleet candidates")
		}
		out.SelectionReason, out.SelectedUID, out.ReadyUIDs = selection.Reason, selection.Selected, selection.Ready
	}
	var budget struct {
		Reason, Owner, ObservedAt string
		ElapsedSeconds            *int
	}
	if err := readEvidenceFile(dir, "budget", &budget); !errors.Is(err, os.ErrNotExist) {
		_, timeErr := time.Parse(time.RFC3339Nano, budget.ObservedAt)
		if err != nil || timeErr != nil || budget.Owner != dispatch.Key.NodeUID || !fleetCode.MatchString(budget.Reason) || budget.ElapsedSeconds == nil {
			return nil, dispatch, errors.New("invalid Fleet budget evidence")
		}
		out.StopReason, out.ElapsedSeconds = budget.Reason, budget.ElapsedSeconds
	}
	if !from.IsZero() && !until.Before(from) {
		out.JobStartedAt, out.JobCompletedAt = from.Format(time.RFC3339Nano), until.Format(time.RFC3339Nano)
	}
	if s.DesiredFeatures != nil && s.DesiredFeatures["verifiedAltSvc"] != edgeV1.VerifiedAltSvc {
		return nil, dispatch, errors.New("unknown Fleet discovery contract")
	}
	if err == nil {
		key := dispatch.Key
		row, ok := s.Nodes[key.NodeUID]
		if !ok || key.Node != row.Node || key.Group != row.Group {
			return nil, dispatch, errors.New("dispatch belongs to a different node")
		}
	}
	for uid, row := range s.Nodes {
		if uid == "" || uid != row.NodeUID || row.Node == "" || !fleetCode.MatchString(row.Reason) || !fleetCode.MatchString(row.Next) {
			return nil, dispatch, errors.New("incomplete fleet node identity or decision")
		}
		if _, err := time.Parse(time.RFC3339Nano, row.ChangedAt); err != nil {
			return nil, dispatch, errors.New("invalid fleet state timestamp")
		}
		n := FleetNode{Node: row.Node, NodeUID: uid, Group: row.Group, Reason: row.Reason, Detail: row.Detail, Next: row.Next, ChangedAt: row.ChangedAt, Activation: row.Activation, PublicProbe: "unverified"}
		if row.ObservedAt != "" {
			if _, err := time.Parse(time.RFC3339Nano, row.ObservedAt); err != nil {
				return nil, dispatch, errors.New("invalid observation timestamp")
			}
			n.ObservedAt = row.ObservedAt
		}
		n.Features = row.ObservedFeatures
		if row.FrontDrain != nil {
			if err := row.FrontDrain.bind(row.ObservedAt); err != nil {
				return nil, dispatch, err
			}
			n.FrontDrain = row.FrontDrain
		}
		for _, code := range append([]string{row.AffectedRuntime}, row.RequiredProofs...) {
			if code != "" && !fleetCode.MatchString(code) {
				return nil, dispatch, errors.New("invalid planner evidence code")
			}
		}
		n.RequiredProofs, n.AffectedRuntime = row.RequiredProofs, row.AffectedRuntime
		if worker, ok := row.Versions["worker"]; ok {
			if !revisionSHA.MatchString(worker.Revision) || !fleetDigest.MatchString(worker.Digest) {
				return nil, dispatch, errors.New("invalid selected Worker")
			}
			n.WorkerRevision, n.WorkerDigest = worker.Revision, worker.Digest
		}
		if g := row.Guard; g != nil {
			if err := g.bind(row.Activation); err != nil {
				return nil, dispatch, err
			}
			n.Retained = g
		}
		if slot := row.IdleSlot; slot != nil && slot.Present {
			if (slot.Slot != "a" && slot.Slot != "b") || slot.Version == nil ||
				!revisionSHA.MatchString(slot.Version.Revision) || !fleetDigest.MatchString(slot.Version.Digest) {
				return nil, dispatch, errors.New("invalid idle Worker identity")
			}
			n.IdleSlot, n.IdleWorkerRevision = slot.Slot, slot.Version.Revision
		}
		if w := row.Witness; w != nil {
			at, err := time.Parse(time.RFC3339Nano, w.At)
			if err != nil || row.Activation == 0 || n.WorkerRevision == "" || !fleetDigest.MatchString(row.Selection) ||
				!fleetDigest.MatchString(w.Proof) || !bodyDigest.MatchString(w.Body) {
				return nil, dispatch, errors.New("invalid fleet witness")
			}
			n.WitnessAt, n.AltSvc = w.At, w.AltSvc
			n.PublicProbe = "historical"
			if !from.IsZero() && !until.Before(from) && !at.Before(from) && !at.After(until) {
				n.PublicProbe = "observed_in_job"
			}
		}
		if row.Reason == "verified" && (n.WitnessAt == "" || n.AltSvc != edgeV1.Announcement || n.Next != "observe") {
			return nil, dispatch, errors.New("verified fleet node lacks public discovery evidence")
		}
		if uid == dispatch.Key.NodeUID && dispatch.Attempt != nil {
			if err := n.bindAction(dispatch, s.Attempts[uid], stage, run); err != nil {
				return nil, dispatch, err
			}
		}
		if n.Action == "handoff_worker" && n.Phase == "verified" {
			if err := n.readWorkerEvidence(dir, s.Attempts[uid]); err != nil {
				return nil, dispatch, err
			}
		}
		n.describeProgress()
		out.Nodes = append(out.Nodes, n)
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].NodeUID < out.Nodes[j].NodeUID })
	return out, dispatch, nil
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
	if actual.Action == "handoff_worker" && actual.Phase == "verified" {
		if !fleetDigest.MatchString(actual.Journal) || (actual.Drain != "complete" && actual.Drain != "retained") {
			return errors.New("missing bound Worker outcome")
		}
		if n.Retained != nil && n.Retained.Journal != actual.Journal {
			return errors.New("different retained Worker journal")
		}
		n.Drain, n.Journal = actual.Drain, actual.Journal
	}
	n.Phase, n.ActionObservedAt = actual.Phase, actual.ObservedAt
	return nil
}
