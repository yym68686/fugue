//go:build !windows

package releasequery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"fugue/internal/releaseguardian"
)

// The Actions transcript has no independent authority to attest to selection.
// Only the bound Guardian readback is evidence. Neither a successful job nor a
// missing response is sufficient to classify a handoff.
func (repo ActionsRepo) explainHandoff(ctx context.Context, run actionsRun, id, dir, suffix string) (Explanation, error) {
	name := "fugue-node-worker-handoff" + suffix
	if err := repo.command(ctx, "download", id, "--name", name, "--dir", dir).Run(); err != nil {
		return Explanation{}, fmt.Errorf("cannot read handoff evidence %s: %w", name, err)
	}
	f, err := os.Open(filepath.Join(dir, "node-worker"+suffix+".json"))
	if err != nil {
		return Explanation{}, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
	if err != nil || len(raw) > 1<<20 {
		return Explanation{}, errors.New("invalid or oversized handoff evidence")
	}
	return readHandoff(raw, run.HeadSHA)
}

func readHandoff(raw []byte, revision string) (Explanation, error) {
	var report struct {
		Schema      string                            `json:"schema"`
		Commit      string                            `json:"source_commit"`
		Declaration string                            `json:"declaration_digest"`
		Protocol    string                            `json:"evidence_protocol"`
		Submitted   string                            `json:"submitted_journal_digest"`
		Guardian    *releaseguardian.NodeWorkerStatus `json:"guardian"`
	}
	if json.Unmarshal(raw, &report) != nil || report.Schema != "fugue.node-worker-handoff-evidence/v2" ||
		report.Commit != revision || !releaseguardian.ValidNodeWorkerSubmission(revision, report.Declaration) ||
		report.Protocol != releaseguardian.NodeWorkerProbeIndependent {
		return Explanation{}, errors.New("invalid independent Worker handoff or revision")
	}
	s := report.Guardian
	if s == nil {
		return Explanation{}, errors.New("no Guardian readback for the selected Worker handoff")
	}
	if err := s.ValidateSubmission(revision, report.Declaration); err != nil {
		return Explanation{}, err
	}
	if report.Submitted != "" && report.Submitted != s.JournalDigest {
		return Explanation{}, errors.New("readback is for a different Worker journal")
	}
	return handoffProgress(*s, revision)
}

func handoffProgress(s releaseguardian.NodeWorkerStatus, revision string) (Explanation, error) {
	v := Explanation{EvidenceSource: "github_actions_node_worker_handoff", Attempt: Attempt{
		Component: "node-worker-handoff", Revision: revision, Outcome: s.Phase, CommitState: "unknown", RecordDigest: s.JournalDigest,
	}}
	a := &v.Attempt
	if j := s.Journal; j != nil {
		a.Group = j.Recipient.Group
		a.Predecessor = j.Expected.WorkerSourceCommit
		a.ObservedAt = j.CreatedAt.Format(time.RFC3339Nano)
	}
	claim := Stage{"claim", "unverified", "read the existing Guardian submission before considering another handoff"}
	if s.Plan != nil {
		digest, err := s.Plan.Digest()
		if err != nil {
			return Explanation{}, err
		}
		a.PlanDigest = digest
		claim = Stage{"claim", "confirmed", "independent plan bound to this revision, declaration and sealed journal"}
	} else if s.Phase == "reserved" {
		claim.State = "waiting"
	}
	selection := Stage{"consumer_selection", "unverified", "check the existing operation for a witnessed selection"}
	drain := Stage{"connection_drain", "unverified", "check the drain receipt for this Front and generation"}
	if r := s.Result; r != nil {
		a.Outcome = r.Outcome
		v.ObservedRevision = r.Activation.WorkerSourceCommit
		switch r.Outcome {
		case "verified":
			a.CommitState = "committed"
			a.ObservedAt = r.Witness.ObservedAt.Format(time.RFC3339Nano)
			selection = Stage{"consumer_selection", "confirmed", "Guardian witnessed the pinned Worker activation and independent canary"}
			if s.FrontDrain != nil {
				a.ObservedAt = s.FrontDrain.ObservedAt.Format(time.RFC3339Nano)
				drain = Stage{"connection_drain", "confirmed", fmt.Sprintf("Front recorded %d forced connections", s.FrontDrain.Forced)}
			} else if r.DrainStart != nil {
				drain = Stage{"connection_drain", "waiting", "drain started, check for a later Front receipt and preserve the predecessor"}
			}
		case "reverted":
			a.ObservedAt = r.Activation.UpdatedAt.Format(time.RFC3339Nano)
			a.CommitState = "restored"
			selection = Stage{"consumer_selection", "blocked", "Guardian recorded rollback to the previous Worker"}
		case "expired_without_cutover":
			a.ObservedAt = "" // No expiry observation time in this receipt.
			a.CommitState = "not_committed"
			selection = Stage{"consumer_selection", "blocked", "the claim expired before activation"}
		}
	}
	v.Stages = []Stage{{"intent", "confirmed", "independent handoff declaration recorded for this revision"}, claim, selection, drain,
		{"traffic", "unverified", "verify business requests for the selected Worker revision separately from canary requests"}}
	v.describeProgress()
	return v, nil
}
