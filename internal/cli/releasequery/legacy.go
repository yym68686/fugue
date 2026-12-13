//go:build !windows

package releasequery

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"fugue/internal/releaseguardian"
)

// Earlier runs retained a serving status and the immutable execution bundle,
// but only the submitter's error bound the failed candidate to its receipt.
// A log alone cannot establish either the candidate or a committed change.
func (repo ActionsRepo) explainLegacy(ctx context.Context, run actionsRun, id, dir, name string, raw []byte, view Explanation) Explanation {
	var s releaseguardian.ReleaseStatus
	if json.Unmarshal(raw, &s) != nil || s.Validate(time.Now().UTC()) != nil || s.Component != view.Attempt.Component {
		return view
	}
	if err := json.Unmarshal(raw, &view.Status); err != nil {
		return view
	}
	view.Attempt.Group = s.Group
	if s.State != releaseguardian.StateStable || s.CurrentRecordDigest != s.LastSuccessfulLKG || s.TargetRecordDigest != s.CurrentRecordDigest {
		return view
	}
	var job int64
	for _, j := range run.Jobs {
		if j.Conclusion == "failure" && strings.HasPrefix(j.Name, "deploy_") && strings.Contains(j.Name, " ("+s.Component+", ") {
			if job != 0 {
				return view
			}
			job = j.DatabaseID
		}
	}
	if job <= 0 {
		return view
	}
	execution := filepath.Join(dir, "execution")
	if repo.command(ctx, "download", id, "--name", name, "--dir", execution).Run() != nil {
		return view
	}
	files := make(map[string][]byte)
	for _, file := range []string{"release-plan.json", "execution-plan.json", "artifact-receipt.json", "forward.json", "lkg.json"} {
		raw, err := os.ReadFile(filepath.Join(execution, file))
		if err != nil || len(raw) > 4<<20 {
			return view
		}
		files[file] = bytes.TrimSpace(raw)
	}
	b, err := releaseguardian.DecodeExecutionBundle(files, s.Key())
	if err != nil || b.Plan.HeadSHA != run.HeadSHA || !b.Prepared.LKG.Present {
		return view
	}
	candidate, err := b.ReleaseRecord(s.Key(), s.CurrentRecordDigest)
	if err != nil {
		return view
	}
	view.Attempt.IntentGeneration = b.Release.IntentGeneration
	view.Attempt.PlanDigest = b.Prepared.PlanDigest
	view.Attempt.Predecessor = b.Prepared.LKG.ConfigSHA
	log, err := boundedOutput(repo.command(ctx, "view", id, "--job", strconv.FormatInt(job, 10), "--log-failed"))
	if err != nil {
		return view
	}
	return legacyFailure(view, candidate.RecordDigest, log)
}

var legacyRejection = regexp.MustCompile(`(?m) declarative-release: Guardian release restored its LKG; candidate (sha256:[a-f0-9]{64}) failed \((sha256:[a-f0-9]{64})\): (forward-apply-rejected-before-commit: [^\r\n]{1,512})\r?$`)

func legacyFailure(view Explanation, digest string, log []byte) Explanation {
	matches := legacyRejection.FindAllSubmatch(log, 2)
	if len(matches) != 1 || string(matches[0][1]) != digest {
		return view
	}
	view.Attempt.RecordDigest, view.Attempt.Receipt = digest, string(matches[0][2])
	view.Attempt.Outcome, view.Attempt.CommitState = "rejected", "not_committed"
	view.Attempt.Reason = string(matches[0][3])
	view.Attempt.Next = releaseguardian.BlockedNext(view.Attempt.Reason)
	view.ObservedRevision = view.Attempt.Predecessor
	return view
}
