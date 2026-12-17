package releasequery

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFleetSample(t *testing.T, dir, name string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, name+".json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestFleetReadsNodeObservationWithoutBorrowingPastAction(t *testing.T) {
	d := t.TempDir()
	from := time.Date(2026, 1, 2, 1, 0, 0, 0, time.UTC)
	at := from.Add(-time.Minute).Format(time.RFC3339)
	until := from.Add(time.Minute)
	digest := "sha256:" + strings.Repeat("f", 64)
	worker := strings.Repeat("a", 40)
	engine := strings.Repeat("b", 40)
	run := fleetBinding{"15", "2", strings.Repeat("c", 40)}
	witness := map[string]any{"at": at, "body": strings.Repeat("d", 64), "proof": digest, "altSvc": `h3=":443"; ma=60`}
	row := map[string]any{"nodeUID": "2", "node": "edge-b", "group": "west", "reason": "verified", "next": "observe", "changedAt": at, "activation": 9, "selection": digest,
		"versions": map[string]any{"worker": map[string]string{"revision": worker, "digest": digest}}, "witness": witness}
	failed := map[string]any{"nodeUID": "1", "node": "edge-a", "group": "west", "reason": "observation_failed", "next": "check_evidence", "changedAt": at, "detail": "incomplete endpoint inventory"}
	nodes := map[string]any{"1": failed, "2": row}
	state := map[string]any{"schema": "fugue.edge-fleet-status/v1", "generation": 3, "commit": engine, "engineDigest": digest, "policyDigest": digest, "nodes": nodes,
		"attempts": map[string]any{"1": map[string]any{"phase": "verified", "run": "12", "action": "release_listener"}}}
	read := func() (*FleetReport, error) {
		writeFleetSample(t, d, "observations", state)
		return readFleet(d, run, from, until)
	}
	out, err := read()
	if err != nil {
		t.Fatal(err)
	}
	if out.EngineRevision != engine || out.Source != "observations" || len(out.Nodes) != 2 {
		t.Fatalf("unexpected observation %+v", out)
	}
	a, b := out.Nodes[0], out.Nodes[1]
	if a.Phase != "" || a.Reason != "observation_failed" || a.Detail == "" || a.Next != "check_evidence" || a.PublicProbe != "unverified" {
		t.Fatalf("old successful write hid this attempt's failure %+v", a)
	}
	if b.PublicProbe != "historical" || b.WorkerRevision != worker || b.Activation != 9 {
		t.Fatalf("prior public probe was promoted to a new measurement %+v", b)
	}
	witness["at"] = from.Format(time.RFC3339)
	out, err = read()
	if err != nil || out.Nodes[1].PublicProbe != "observed_in_job" {
		t.Fatalf("missing in-job observation %v %+v", err, out)
	}
	for k, v := range map[string]string{"proof": "", "body": "truncated", "altSvc": "invalid", "at": "unknown"} {
		original := witness[k]
		witness[k] = v
		if _, err := read(); err == nil {
			t.Errorf("accepted invalid %s in a verified sample", k)
		}
		witness[k] = original
	}
	failed["nodeUID"] = "other"
	if _, err := read(); err == nil {
		t.Fatal("accepted observation for another physical node")
	}
	failed["nodeUID"] = "1"
	writeFleetSample(t, d, "result", map[string]any{})
	if _, err := read(); err == nil {
		t.Fatal("malformed result fell back to the successful pre-dispatch observation")
	}
}

func TestFleetDispatchBindsRunAndPreservesUnconfirmedStage(t *testing.T) {
	run := fleetBinding{"42", "2", strings.Repeat("a", 40)}
	p := fleetAttempt{fleetBinding: run, Action: "grant_listener_egress", Input: "sha256:" + strings.Repeat("b", 64)}
	dispatch := fleetDispatch{Attempt: &p}
	actual := p
	actual.Phase = "verified"
	actual.ObservedAt = "2026-01-02T00:01:00Z"
	var n FleetNode
	if err := n.bindAction(dispatch, fleetAttempt{}, "observations", run); err != nil || n.Phase != "planned" {
		t.Fatalf("missing result misreported %+v %v", n, err)
	}
	if err := n.bindAction(dispatch, actual, "result", run); err != nil || n.Phase != "verified" || n.Action != p.Action {
		t.Fatalf("unreadable action %+v %v", n, err)
	}
	for name, change := range map[string]func(*fleetAttempt){
		"earlier attempt":    func(a *fleetAttempt) { a.RunAttempt = "1" },
		"different input":    func(a *fleetAttempt) { a.Input = "other" },
		"different revision": func(a *fleetAttempt) { a.Commit = strings.Repeat("d", 40) },
		"other action":       func(a *fleetAttempt) { a.Action = "release_listener" },
		"missing timestamp":  func(a *fleetAttempt) { a.ObservedAt = "" },
		"other run":          func(a *fleetAttempt) { a.Run = "43" },
	} {
		changed := actual
		change(&changed)
		if err := n.bindAction(dispatch, changed, "result", run); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	review := fleetBinding{"43", "1", strings.Repeat("c", 40)}
	dispatch.ReviewOnly = true
	p.Review = &review
	if err := n.bindAction(dispatch, actual, "result", review); err == nil {
		t.Fatal("a network grant cannot be a selector review")
	}
	p.Action, actual.Action = "select_front", "select_front"
	if err := n.bindAction(dispatch, actual, "result", review); err == nil {
		t.Fatal("old success was attributed to review")
	}
	actual.Review = &review
	if err := n.bindAction(dispatch, actual, "result", review); err != nil {
		t.Fatal(err)
	}
	if !n.ReviewOnly || n.OriginalRun != run.Run {
		t.Fatal("attributed an earlier write to the read-only check")
	}
	if err := n.bindAction(dispatch, actual, "result", run); err == nil {
		t.Fatal("review run was ignored")
	}
}

func TestRetainedWorkerCountersAreBoundToTheSelection(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	selected := strings.Repeat("a", 40)
	idle := strings.Repeat("b", 40)
	digest := "sha256:" + strings.Repeat("c", 64)
	guard := map[string]any{"journal": digest, "generation": 7, "since": now.Add(-time.Hour), "remaining": 1, "forced": 0, "completed": false}
	slot := map[string]any{"slot": "b", "present": true, "version": map[string]string{"revision": idle, "digest": digest}}
	row := map[string]any{"nodeUID": "uid", "node": "edge-a", "group": "west", "reason": "worker_retained", "next": "wait_for_guardian_archive",
		"changedAt": now, "activation": 7, "selection": digest, "guard": guard, "idleSlot": slot,
		"versions": map[string]any{"worker": map[string]any{"revision": selected, "digest": digest}}}
	read := func() (*FleetReport, error) {
		writeFleetSample(t, dir, "observations", map[string]any{"schema": "fugue.edge-fleet-status/v1", "generation": 1, "engineDigest": digest,
			"policyDigest": digest, "commit": selected, "nodes": map[string]any{"uid": row}, "attempts": map[string]any{}})
		return readFleet(dir, fleetBinding{"11", "1", selected}, now, now.Add(time.Minute))
	}
	out, err := read()
	if err != nil {
		t.Fatal(err)
	}
	n := out.Nodes[0]
	if n.WorkerRevision != selected || n.IdleWorkerRevision != idle || n.IdleSlot != "b" || n.Retained == nil || *n.Retained.Remaining != 1 || *n.Retained.Forced != 0 || *n.Retained.Completed {
		t.Fatalf("confused installation, selection or retained drain: %+v", n)
	}
	if out.JobStartedAt == "" || out.JobCompletedAt == "" || n.WitnessAt != "" {
		t.Fatal("a job window must not become the timestamp of a public sample")
	}
	for k, v := range map[string]any{"generation": 8, "journal": "bad", "remaining": nil, "forced": nil, "completed": true, "since": nil} {
		prior := guard[k]
		guard[k] = v
		if _, err := read(); err == nil {
			t.Errorf("accepted inconsistent %s in drain evidence", k)
		}
		guard[k] = prior
	}
	guard["completed"], guard["remaining"] = true, 0
	out, err = read()
	if err != nil || out.Nodes[0].Next != "wait_for_guardian_archive" || *out.Nodes[0].Retained.Remaining != 0 {
		t.Fatalf("zero remaining connections cannot replace archival: %v %+v", err, out)
	}
	// The old reporter could read a previous activation's count or no count
	// at all. Neither observation proves completion for this journal.
	delete(guard, "forced")
	delete(guard, "completed")
	for _, remaining := range []any{nil, 0, 2} {
		guard["remaining"] = remaining
		out, err = read()
		if err != nil {
			t.Fatal(err)
		}
		g := out.Nodes[0].Retained
		if g == nil || g.Journal != digest || g.Remaining != nil || g.Forced != nil || g.Completed != nil {
			t.Fatalf("exposed unbound drain counters for %v: %+v", remaining, g)
		}
	}
	guard["generation"] = 8
	if _, err := read(); err == nil {
		t.Fatal("accepted a historical guard for another activation")
	}
	delete(row, "guard")
	delete(row, "idleSlot")
	out, err = read()
	if err != nil || out.Nodes[0].Retained != nil || out.Nodes[0].IdleWorkerRevision != "" {
		t.Fatalf("missing evidence was filled from a previous sample: %v %+v", err, out)
	}
}

func TestFleetDrainProgressDoesNotGrantRetirement(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	deadline := start.Add(10 * time.Minute)
	remaining, forced, done := uint64(6), uint64(0), false
	healthy, sample := start, deadline.Add(-time.Second)
	g := FleetDrain{Journal: "sha256:" + strings.Repeat("1", 64), Generation: 8, Since: start.Add(-time.Minute),
		Start: &start, Deadline: &deadline, HealthyAt: &healthy, SampleAt: &sample, Remaining: &remaining, Forced: &forced, Completed: &done}
	check := func(state, block string) {
		t.Helper()
		if err := g.bind(8); err != nil {
			t.Fatal(err)
		}
		n := FleetNode{Reason: "worker_retained", Retained: &g}
		n.describeProgress()
		if g.State != state || n.FirstUnmet != block || n.Traffic != "unverified" || n.Reclamation != "retained" || n.Next != "wait_for_guardian_archive" {
			t.Fatalf("expected %s / %s, got %+v %+v", state, block, g, n)
		}
	}
	check("draining", "connection_drain")
	sample = deadline
	check("waiting_health_proof", "serving_health_proof")
	healthy = deadline.Add(-30 * time.Second)
	check("waiting_front", "connection_drain")
	sample = deadline.Add(time.Nanosecond)
	check("waiting_health_proof", "serving_health_proof")
	healthy = deadline
	forced = 1
	check("closing_previous", "connection_drain")
	remaining = 0
	check("waiting_quiet_window", "connection_drain")
	done = true
	check("waiting_archive", "guardian_archive")
	deadline = deadline.Add(time.Second)
	if err := g.bind(8); err == nil {
		t.Fatal("accepted deadline shifted from exact cutover")
	}
}

func TestFleetVerifiedFeaturesDoNotEraseHandoff(t *testing.T) {
	run := fleetBinding{"42", "3", strings.Repeat("a", 40)}
	planned := fleetAttempt{fleetBinding: run, Action: "handoff_worker", Input: "sha256:" + strings.Repeat("b", 64)}
	actual := planned
	actual.Drain, actual.Journal = "retained", "sha256:"+strings.Repeat("c", 64)
	actual.Phase, actual.ObservedAt = "verified", "2026-01-02T00:01:00Z"
	n := FleetNode{Reason: "verified", Next: "observe"}
	d := fleetDispatch{Attempt: &planned}
	if err := n.bindAction(d, actual, "result", run); err != nil {
		t.Fatal(err)
	}
	n.describeProgress()
	if n.Phase != "verified" || n.FirstUnmet != "connection_drain" || n.Journal != actual.Journal || n.Drain != "retained" || n.Traffic != "unverified" || n.Handoff != nil {
		t.Fatalf("reported action cannot invent a Guardian receipt %+v", n)
	}
	n.Retained = &FleetDrain{Journal: planned.Input}
	if err := n.bindAction(d, actual, "result", run); err == nil {
		t.Fatal("mixed two separate journals")
	}
}

func TestFleetHistoryNeverBorrowsAnotherAttempt(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
case "$*" in
    "run view 41 "*|"run view 42 "*)
        n=3
        case "$*" in *"--attempt 1 "*) n=1;; *"--attempt 2 "*) n=2;; esac
        echo '{"attempt":'"${OVERRIDE:-$n}"',"headSha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","jobs":[]}'
        ;;
    *) exit 1;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	repo := ActionsRepo("example/project")
	q := RunQuery{Run: "41", History: true, FleetOnly: true}
	reports, err := repo.Reports(t.Context(), q)
	if err != nil || len(reports) != 3 {
		t.Fatalf("history %v %v", reports, err)
	}
	for i, r := range reports {
		if r.Attempt != i+1 || r.Fleet != nil || len(r.Gaps) == 0 {
			t.Fatalf("lost gap %+v", r)
		}
	}
	reports, err = repo.Reports(t.Context(), RunQuery{Runs: []string{"42", "41"}, FleetOnly: true})
	if err != nil || len(reports) != 2 || reports[0].Run != "42" || reports[1].Run != "41" {
		t.Fatalf("lost ordered runs %v, %v", reports, err)
	}
	for _, ids := range [][]string{{"41", "41"}, {"-1"}, {"0"}, {"001"}, {"run"}, make([]string, 21)} {
		if _, err := repo.Reports(t.Context(), RunQuery{Runs: ids, FleetOnly: true}); err == nil {
			t.Fatalf("invalid run selection %q", ids)
		}
	}
	q.Attempt, q.History = 1, false
	t.Setenv("OVERRIDE", "3")
	if _, err := repo.Reports(t.Context(), q); err == nil {
		t.Fatal("wrong attempt was accepted")
	}
}

func TestFleetFrontDrainReportsTheDeadlineWithoutGrantingEviction(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	pin := "sha256:" + strings.Repeat("d", 64)
	commit := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	row := map[string]any{
		"node": "edge-one", "nodeUID": "node-uid-one", "group": "edge-group",
		"reason": "front_draining", "next": "wait_for_front_idle",
		"changedAt": start.Format(time.RFC3339Nano), "observedAt": start.Add(5 * time.Minute).Format(time.RFC3339Nano),
		"frontDrain": map[string]any{
			"pin": pin, "start": start.Format(time.RFC3339Nano),
			"deadline":        start.Add(10 * time.Minute).Format(time.RFC3339Nano),
			"sessionsAtStart": uint64(3), "scope": map[string]any{"podUID": "old-front"},
		},
	}
	dir := t.TempDir()
	run := fleetBinding{"42", "1", commit}
	read := func() (*FleetReport, error) {
		return readFleet(dir, run, time.Time{}, time.Time{})
	}
	write := func() {
		t.Helper()
		writeFleetSample(t, dir, "observations", map[string]any{
			"schema": "fugue.edge-fleet-status/v1", "generation": int64(8),
			"engineDigest": digest, "policyDigest": digest, "commit": commit,
			"nodes": map[string]any{"node-uid-one": row}, "attempts": map[string]any{},
		})
	}
	write()
	report, err := read()
	if err != nil {
		t.Fatal(err)
	}
	n := report.Nodes[0]
	if n.FrontDrain == nil || n.FrontDrain.State != "draining" || n.FrontDrain.SessionsAtStart != 3 ||
		n.FirstUnmet != "previous_front_connections" || !strings.Contains(n.ContinueWhen, "wait until the isolated Front deadline") {
		t.Fatalf("lost the historical Front drain or overstated its result: %+v", n)
	}

	row["observedAt"] = start.Add(10 * time.Minute).Format(time.RFC3339Nano)
	write()
	report, err = read()
	if err != nil {
		t.Fatal(err)
	}
	n = report.Nodes[0]
	if n.FrontDrain.State != "deadline_elapsed_revalidation_required" ||
		!strings.Contains(n.ContinueWhen, "UID/resourceVersion") || n.Reclamation != "unverified" || n.Traffic != "unverified" {
		t.Fatalf("expiry became an eviction or traffic receipt: %+v", n)
	}

	delete(row, "observedAt")
	write()
	report, err = read()
	if err != nil || report.Nodes[0].FrontDrain.State != "unknown" {
		t.Fatalf("missing observation must not imply permission to evict: %v %+v", err, report)
	}
	row["frontDrain"].(map[string]any)["deadline"] = start.Add(9 * time.Minute).Format(time.RFC3339Nano)
	write()
	if _, err = read(); err == nil {
		t.Fatal("accepted a deadline that disagrees with the versioned contract")
	}
}

func TestSupersededFleetPlanRequiresAnExclusiveNoWriteReceipt(t *testing.T) {
	run := fleetBinding{"7", "2", strings.Repeat("a", 40)}
	read := func(dir string) (*FleetReport, error) {
		return readFleet(dir, run, time.Time{}, time.Time{})
	}
	sample := func() map[string]any {
		return map[string]any{"schema": "fugue.edge-fleet-superseded/v1", "commit": run.Commit,
			"writes": 0, "changedInputs": []string{"scripts/policy.py"}}
	}
	dir := t.TempDir()
	writeFleetSample(t, dir, "superseded", sample())
	report, err := read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if report.Superseded == nil || report.Superseded.Step != "plan" || report.Superseded.Writes != 0 ||
		report.Source != "superseded" || len(report.Nodes) != 0 || report.Generation != 0 {
		t.Fatalf("expected a planning exit without node or policy evidence, got %+v", report)
	}
	for _, tc := range []struct {
		name, field string
		value       any
	}{
		{"another revision", "commit", strings.Repeat("b", 40)},
		{"unknown format", "schema", "other/v1"},
		{"no input change", "changedInputs", []string{}},
		{"invalid input", "changedInputs", []string{"../file"}},
		{"missing write count", "writes", nil},
		{"reported writes", "writes", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			r := sample()
			if tc.value == nil {
				delete(r, tc.field)
			} else {
				r[tc.field] = tc.value
			}
			writeFleetSample(t, dir, "superseded", r)
			if _, err := read(dir); err == nil {
				t.Fatal("accepted an unbound no-write receipt")
			}
		})
	}
	for _, other := range []string{"observations", "dispatch", "result"} {
		dir := t.TempDir()
		writeFleetSample(t, dir, "superseded", sample())
		writeFleetSample(t, dir, other, map[string]any{})
		if _, err := read(dir); err == nil {
			t.Errorf("superseded plan hid conflicting %s evidence", other)
		}
	}
}

func TestWorkerPreparationCannotTurnIntoSelection(t *testing.T) {
	if !fleetFollowup("release_worker", "grant_listener_egress") {
		t.Fatal("verified idle Worker cannot prepare listener egress")
	}
	for _, action := range []string{"handoff_worker", "release_worker", "select_front", "retire_front"} {
		if fleetFollowup("release_worker", action) {
			t.Fatalf("idle preparation claimed %s", action)
		}
	}
	if fleetFollowup("grant_listener_egress", "grant_listener_egress") {
		t.Fatal("accepted replay of a grant")
	}
}

func TestFleetContinuationRequiresAnExactFirstReceipt(t *testing.T) {
	dir := t.TempDir()
	next := filepath.Join(dir, "continuation")
	if err := os.Mkdir(next, 0700); err != nil {
		t.Fatal(err)
	}
	commit := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	key := fleetKey{"node", "uid", "group"}
	binding := fleetBinding{"7", "2", commit}
	at := "2026-01-02T03:04:05Z"
	row := fleetRow{Node: key.Node, NodeUID: key.NodeUID, Group: key.Group, Reason: "worker_ready", Next: "handoff_worker", ChangedAt: at}
	first := fleetAttempt{fleetBinding: binding, Action: "grant_listener_egress", Input: digest, Phase: "verified", ObservedAt: at}
	state := fleetState{Schema: "fugue.edge-fleet-status/v1", Commit: commit, Generation: 2, EngineDigest: digest,
		PolicyDigest: digest, Nodes: map[string]fleetRow{key.NodeUID: row}, Attempts: map[string]fleetAttempt{key.NodeUID: first}}
	writeFleetSample(t, dir, "result", state)
	writeFleetSample(t, next, "superseded", map[string]any{
		"schema": "fugue.edge-fleet-superseded/v1", "commit": commit,
		"writes": 0, "changedInputs": []string{"scripts/policy.py"},
	})
	if _, err := readFleet(dir, binding, time.Time{}, time.Time{}); err == nil {
		t.Fatal("accepted a superseded continuation with no original dispatch")
	}
	writeFleetSample(t, dir, "dispatch", fleetDispatch{Key: key, StateUID: "fleet", Attempt: &first})
	stopped, err := readFleet(dir, binding, time.Time{}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if stopped.Superseded == nil || stopped.Superseded.Step != "continue-plan" ||
		stopped.Source != "result" || len(stopped.Nodes) != 1 ||
		stopped.Nodes[0].Phase != "verified" || stopped.Nodes[0].Action != first.Action {
		t.Fatalf("the second planning exit erased the verified first dispatch: %+v", stopped)
	}
	if err := os.Remove(filepath.Join(next, "superseded.json")); err != nil {
		t.Fatal(err)
	}
	previous := map[string]any{"key": key, "action": first.Action, "input": first.Input, "observedAt": at}
	second := fleetAttempt{fleetBinding: binding, Action: "handoff_worker", Input: "sha256:" + strings.Repeat("c", 64)}
	dispatch := map[string]any{"key": key, "previous": previous, "stateUID": "fleet", "attempt": second}
	read := func() (*FleetReport, error) {
		writeFleetSample(t, next, "observations", state)
		writeFleetSample(t, next, "dispatch", dispatch)
		return readFleet(dir, binding, time.Time{}, time.Time{})
	}
	report, err := read()
	if err != nil {
		t.Fatal(err)
	}
	n := report.Nodes[0]
	if n.Previous == nil || n.Previous.Input != first.Input || n.Phase != "planned" || n.FirstUnmet != "action_receipt" {
		t.Fatalf("second plan inherited an unverified outcome: %+v", n)
	}
	for key, value := range previous {
		previous[key] = "wrong"
		if _, err := read(); err == nil {
			t.Errorf("accepted mismatched predecessor %s", key)
		}
		previous[key] = value
	}
	dispatch["stateUID"] = "replacement"
	if _, err := read(); err == nil {
		t.Error("accepted replaced Fleet state")
	}
	dispatch["stateUID"] = "fleet"
	state.PolicyDigest = "sha256:" + strings.Repeat("f", 64)
	if _, err := read(); err == nil {
		t.Error("accepted changed policy with the same generation")
	}
}

func TestIndependentTurnRequiresVerifiedParentAndBoundSecondNode(t *testing.T) {
	parent, dir := t.TempDir(), t.TempDir()
	run := fleetBinding{"7", "2", strings.Repeat("a", 40)}
	digest := "sha256:" + strings.Repeat("b", 64)
	at := "2026-01-02T03:04:05Z"
	key := fleetKey{"second", "uid-2", "west"}
	target := fleetCandidate{key, "release_worker"}
	first := &FleetReport{SelectedUID: "uid-1", Generation: 3, EngineRevision: run.Commit, EngineDigest: digest, PolicyDigest: digest,
		Nodes: []FleetNode{{NodeUID: "uid-1", Phase: "verified"}, {Node: key.Node, NodeUID: key.NodeUID, Group: key.Group, Next: target.Next}}}
	ticket := map[string]any{"run": run.Run, "runAttempt": run.RunAttempt, "commit": run.Commit, "owner": "uid-1", "stateUID": "fleet",
		"resourceVersion": "87", "target": target, "reason": "yield_to_other_node", "elapsedSeconds": 12, "observedAt": at}
	attempt := fleetAttempt{fleetBinding: run, Action: target.Next, Input: digest, Phase: "verified", ObservedAt: at}
	state := fleetState{Schema: "fugue.edge-fleet-status/v1", Commit: run.Commit, Generation: 3, EngineDigest: digest, PolicyDigest: digest,
		Nodes:    map[string]fleetRow{key.NodeUID: {Node: key.Node, NodeUID: key.NodeUID, Group: key.Group, Reason: "worker_ready", Next: "handoff_worker", ChangedAt: at}},
		Attempts: map[string]fleetAttempt{key.NodeUID: attempt}}
	dispatch := fleetDispatch{StateUID: "fleet", Key: key, Independent: &target, Attempt: &attempt}
	writeFleetSample(t, dir, "schedule", map[string]any{"selected": key.NodeUID, "ready": []string{key.NodeUID}, "reason": "independent_turn"})
	writeFleetSample(t, dir, "budget", map[string]any{"owner": key.NodeUID, "reason": "turn_limit", "observedAt": at, "elapsedSeconds": 19})
	read := func() (*FleetReport, error) {
		writeFleetSample(t, parent, "budget", ticket)
		writeFleetSample(t, dir, "result", state)
		writeFleetSample(t, dir, "dispatch", dispatch)
		return readExtraTurn(parent, dir, first, run, time.Time{}, time.Time{})
	}
	out, err := read()
	if err != nil || out.StopReason != "turn_limit" || out.SelectedUID != key.NodeUID || out.Nodes[0].Phase != "verified" || *out.ElapsedSeconds != 19 {
		t.Fatalf("lost independent result: %+v %v", out, err)
	}
	first.Nodes[1].Next = "handoff_worker"
	if _, err = read(); err == nil {
		t.Error("accepted a different action than the eligible idle slot")
	}
	first.Nodes[1].Next = target.Next
	first.Nodes[0].Phase = "blocked"
	if _, err = read(); err == nil {
		t.Error("borrowed an unconfirmed parent")
	}
	first.Nodes[0].Phase = "verified"
	dispatch.Independent = nil
	if _, err = read(); err == nil {
		t.Error("accepted a dispatch without the explicit second target")
	}
	dispatch.Independent = &target
	ticket["runAttempt"] = "1"
	if _, err = read(); err == nil {
		t.Error("accepted a ticket from another attempt")
	}
}
