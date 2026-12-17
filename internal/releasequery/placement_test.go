package releasequery

import (
	"strings"
	"testing"
)

func TestPlacementEvidenceBindsEveryTargetAndPreservesBlockedProgress(t *testing.T) {
	run := Overview{Run: "91", Attempt: 2, Revision: strings.Repeat("c", 40)}
	prev := "sha256:" + strings.Repeat("1", 64)
	op := "sha256:" + strings.Repeat("b", 64)
	changed := "sha256:" + strings.Repeat("a", 64)
	stamp := "2026-01-02T03:04:05Z"
	yes, no := true, false
	target := PlacementTarget{Node: "edge-01", NodeUID: "u1", Group: "west", Machine: "m1", Updater: "a1",
		App: &yes, Builds: &no, DNS: &yes, Lightweight: &yes, FromLightweight: &no, ExpectedRevision: prev}
	other := target
	other.Node, other.NodeUID, other.Machine, other.Updater = "edge-02", "u2", "m2", "a2"
	plan := placementPlan{Generation: 3, Mode: "apply", Operation: op, IntentDigest: op, Targets: []PlacementTarget{target, other}}
	pending := PlacementResult{Target: other, ObservedAt: stamp, Status: "not_started", Write: "none", LastConfirmed: "declared",
		FirstUnmet: "preflight", Next: "wait_for_predecessor"}
	saved := PlacementResult{Target: target, ObservedAt: stamp, Status: "saved", Write: "confirmed", PolicyRevision: changed, Baseline: op,
		LastConfirmed: "policy_saved", FirstUnmet: "inventory", Next: "observe_saved_revision", AttemptedAt: stamp, SavedAt: stamp}
	report := PlacementReport{Schema: "fugue.edge-placement-result/v1", Run: run.Run, Attempt: run.Attempt, Commit: run.Revision,
		Mode: plan.Mode, Generation: plan.Generation, Operation: op, IntentDigest: op, Nodes: []PlacementResult{saved, pending}}
	if err := report.validate(run, plan); err != nil {
		t.Fatal(err)
	}
	unknown := saved
	unknown.Status, unknown.Write, unknown.SavedAt, unknown.PolicyRevision = "unknown", "unknown", "", prev
	unknown.LastConfirmed, unknown.FirstUnmet, unknown.Next = "predecessor", "write_receipt", "inspect_original_write"
	if err := unknown.validate("apply"); err != nil {
		t.Fatal(err)
	}
	verified := saved
	verified.Status, verified.LastConfirmed, verified.FirstUnmet, verified.Next = "verified", "continuity", "", "none"
	verified.Witness, verified.DNS, verified.Routes = op, "verified", "verified"
	report.Nodes[0] = verified
	if err := report.validate(run, plan); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*PlacementReport){
		"other attempt":            func(p *PlacementReport) { p.Attempt++ },
		"foreign commit":           func(p *PlacementReport) { p.Commit = strings.Repeat("d", 40) },
		"wrong operation":          func(p *PlacementReport) { p.Operation = changed },
		"missing target":           func(p *PlacementReport) { p.Nodes = p.Nodes[:1] },
		"different physical owner": func(p *PlacementReport) { p.Nodes[0].Target.NodeUID = "u3" },
		"missing write receipt":    func(p *PlacementReport) { p.Nodes[0].SavedAt = "" },
		"unsettled":                func(p *PlacementReport) { p.Nodes[0].Write = "unknown" },
		"replayed revision":        func(p *PlacementReport) { p.Nodes[0].PolicyRevision = prev },
		"missing DNS":              func(p *PlacementReport) { p.Nodes[0].DNS = "unknown" },
		"missing route":            func(p *PlacementReport) { p.Nodes[0].Routes = "" },
		"changed process":          func(p *PlacementReport) { p.Nodes[0].Witness = prev },
		"false unstarted":          func(p *PlacementReport) { p.Nodes[1].Baseline = op },
	} {
		t.Run(name, func(t *testing.T) {
			copyReport := report
			copyReport.Nodes = append([]PlacementResult{}, report.Nodes...)
			mutate(&copyReport)
			if err := copyReport.validate(run, plan); err == nil {
				t.Fatal("incompatible evidence accepted")
			}
		})
	}
	verified.Write, verified.AttemptedAt, verified.SavedAt = "observed", "", ""
	if err := verified.validate("resume"); err != nil {
		t.Fatal(err)
	}
	if err := verified.validate("apply"); err == nil {
		t.Fatal("original write invented from a read")
	}
	verified.Write, verified.Baseline, verified.LastConfirmed = "none", "", "public_routes"
	verified.Target.FromLightweight, verified.Target.ExpectedRevision = &yes, ""
	if err := verified.validate("verify"); err != nil {
		t.Fatal(err)
	}
	verified.Baseline = op
	if err := verified.validate("verify"); err == nil {
		t.Fatal("read-only verification claimed continuity")
	}
}

func TestMissingPlacementEvidenceDoesNotInferFromFleet(t *testing.T) {
	r, gap := ActionsRepo("example/project").placementReport(t.Context(), t.TempDir(), Overview{Fleet: &FleetReport{}}, nil)
	if r != nil || !strings.Contains(gap, "no per-node") {
		t.Fatalf("legacy evidence: %v, %q", r, gap)
	}
}
