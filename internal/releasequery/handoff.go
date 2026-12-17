//go:build !windows

package releasequery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian"
	"k8s.io/client-go/kubernetes"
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
	v, err := handoffProgress(*s, revision)
	v.Attempt.DeclarationDigest = report.Declaration
	return v, err
}

func handoffProgress(s releaseguardian.NodeWorkerStatus, revision string) (Explanation, error) {
	v := Explanation{EvidenceSource: "github_actions_node_worker_handoff", Attempt: Attempt{
		Component: "node-worker-handoff", Revision: revision, Outcome: s.Phase, CommitState: "unknown", RecordDigest: s.JournalDigest,
	}}
	a := &v.Attempt
	if j := s.Journal; j != nil {
		v.nodeUID, v.node = j.NodeUID, j.Recipient.Node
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
		if r.DrainStart != nil {
			v.DrainStart = r.DrainStart.UTC().Format(time.RFC3339Nano)
			v.DrainDeadline = r.DrainStart.Add(edgegroupfront.WorkerDrainLimit).UTC().Format(time.RFC3339Nano)
		}
		a.Outcome = r.Outcome
		v.ObservedRevision = r.Activation.WorkerSourceCommit
		v.workerDigest = r.Activation.WorkerImageDigest
		v.ObservedGeneration = r.Activation.Generation
		var err error
		if v.handoffResult, err = json.Marshal(r); err != nil {
			return Explanation{}, err
		}
		if s.FrontDrain != nil {
			if v.handoffDrain, err = json.Marshal(s.FrontDrain); err != nil {
				return Explanation{}, err
			}
		}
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

// A Fleet job stores the same sealed evidence as an independent handoff.
// A recovered dispatch may have no original submitter transcript. Preserve
// its reported phase without inventing a verified Guardian readback.
func (n *FleetNode) readWorkerEvidence(dir string, a fleetAttempt) error {
	var raw json.RawMessage
	err := readEvidenceFile(dir, "guardian", &raw)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	v, err := readHandoff(raw, a.Commit)
	if err != nil {
		return err
	}
	if v.Attempt.DeclarationDigest != a.Input || v.Attempt.RecordDigest != a.Journal ||
		v.Attempt.Group != n.Group || v.nodeUID != n.NodeUID || v.node != n.Node ||
		v.ObservedGeneration != n.Activation || v.ObservedRevision != n.WorkerRevision || v.workerDigest != n.WorkerDigest ||
		v.Attempt.CommitState != "committed" {
		return errors.New("Guardian handoff does not match Fleet dispatch and selection")
	}
	// A later status lookup may already see a receipt absent at submission.
	if v.handoffDrain != nil && n.Drain != "complete" {
		return errors.New("Fleet drain regressed after the Guardian receipt")
	}
	if g := n.Retained; g != nil && g.Start != nil {
		observed, err := time.Parse(time.RFC3339Nano, v.DrainStart)
		if err != nil || !observed.Equal(*g.Start) {
			return errors.New("different Guardian cutover in drain projection")
		}
	}
	n.Handoff = &v
	return nil
}

// ReadGuardian uses only a caller-supplied client and the recorded submission.
// There is no search for a substitute if this exact operation is missing.
func (v Explanation) ReadGuardian(ctx context.Context, client kubernetes.Interface, namespace string) (Explanation, error) {
	a := v.Attempt
	if v.EvidenceSource != "github_actions_node_worker_handoff" || a.Group == "" || a.RecordDigest == "" || a.DeclarationDigest == "" {
		return Explanation{}, errors.New("the run did not retain a bound Worker journal")
	}
	store, err := releaseguardian.NewAuthorityStore(client, namespace)
	if err != nil {
		return Explanation{}, err
	}
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	status, err := store.ReadNodeWorkerSubmissionStatus(readCtx, a.Group, a.Revision, a.DeclarationDigest)
	if err != nil {
		return Explanation{}, err
	}
	return v.GuardianReadback(status)
}

// GuardianReadback checks a later lookup against the original Actions
// submission. It never replaces the historical observation.
func (v Explanation) GuardianReadback(status releaseguardian.NodeWorkerStatus) (Explanation, error) {
	a := v.Attempt
	if v.EvidenceSource != "github_actions_node_worker_handoff" || a.Group == "" || a.RecordDigest == "" ||
		status.Journal == nil || status.JournalDigest != a.RecordDigest || status.Journal.Recipient.Group != a.Group {
		return Explanation{}, errors.New("Guardian readback does not identify the recorded Worker journal")
	}
	if err := status.ValidateSubmission(a.Revision, a.DeclarationDigest); err != nil {
		return Explanation{}, err
	}
	current, err := handoffProgress(status, a.Revision)
	if err != nil {
		return Explanation{}, err
	}
	if a.PlanDigest != "" && a.PlanDigest != current.Attempt.PlanDigest {
		return Explanation{}, errors.New("Guardian plan differs from the recorded submission")
	}
	if v.handoffResult != nil && !bytes.Equal(v.handoffResult, current.handoffResult) {
		return Explanation{}, errors.New("Guardian result differs from its recorded terminal outcome")
	}
	if v.handoffDrain != nil && !bytes.Equal(v.handoffDrain, current.handoffDrain) {
		return Explanation{}, errors.New("Guardian drain differs from its recorded receipt")
	}
	current.Attempt.DeclarationDigest = a.DeclarationDigest
	current.EvidenceSource = "guardian_submission_readback"
	return current, nil
}
