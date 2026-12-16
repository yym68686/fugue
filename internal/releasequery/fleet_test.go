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
