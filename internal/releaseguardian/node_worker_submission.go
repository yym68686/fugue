package releaseguardian

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"fugue/internal/edgegroupfront"
)

// NodeWorkerSubmission is reserved only after Guardian validates the exact
// predecessor under the group lease. Repeating the release never creates a
// different journal, even if the response was lost before traffic changed.
type NodeWorkerSubmission struct {
	SourceCommit      string                           `json:"source_commit"`
	DeclarationDigest string                           `json:"declaration_digest"`
	Journal           edgegroupfront.NodeWorkerJournal `json:"journal"`
}

func nodeWorkerSubmissionName(group, commit string) string {
	sum := sha256.Sum256([]byte(group + "\n" + commit))
	return fmt.Sprintf("fugue-node-worker-submit-%x", sum[:16])
}

func (store *AuthorityStore) ReadNodeWorkerSubmission(ctx context.Context, group, commit, declaration string) (NodeWorkerSubmission, bool, error) {
	var sub NodeWorkerSubmission
	if !groupPattern.MatchString(group) || commit == "" || !ValidNodeWorkerSubmission(commit, declaration) {
		return sub, false, errors.New("invalid node Worker submission identity")
	}
	found, err := store.readNodeWorkerRecord(ctx, group, nodeWorkerSubmissionName(group, commit), "node-worker-submission", "submission.json", true, &sub)
	if err != nil || !found {
		return sub, false, err
	}
	sealed, err := sub.Journal.Seal()
	if err != nil || sealed.Digest != sub.Journal.Digest || sub.SourceCommit != commit ||
		sub.DeclarationDigest != declaration || sub.Journal.Recipient.Group != group {
		return NodeWorkerSubmission{}, false, errors.Join(errors.New("release submission conflicts with an existing operation"), err)
	}
	return sub, true, nil
}

func (store *AuthorityStore) ReserveNodeWorkerSubmission(ctx context.Context, j edgegroupfront.NodeWorkerJournal, commit, declaration string) error {
	sealed, err := j.Seal()
	if err != nil || sealed.Digest != j.Digest || !groupPattern.MatchString(j.Recipient.Group) ||
		commit == "" || !ValidNodeWorkerSubmission(commit, declaration) {
		return errors.Join(errors.New("invalid node Worker submission reservation"), err)
	}
	if err := store.requireIdleNode(ctx, j); err != nil {
		return err
	}
	return store.createImmutable(ctx, nodeWorkerSubmissionName(j.Recipient.Group, commit), j.Recipient.Group,
		"node-worker-submission", "submission.json", NodeWorkerSubmission{SourceCommit: commit, DeclarationDigest: declaration, Journal: j})
}

func (store *AuthorityStore) ReadNodeWorkerSubmissionStatus(ctx context.Context, group, commit, declaration string) (NodeWorkerStatus, error) {
	sub, found, err := store.ReadNodeWorkerSubmission(ctx, group, commit, declaration)
	if err != nil || !found {
		return NodeWorkerStatus{Phase: "not_found"}, err
	}
	status, err := store.ReadNodeWorkerStatus(ctx, group, sub.Journal.Digest)
	if err != nil {
		return status, err
	}
	if status.Journal == nil {
		// Reserving before claiming protects retries across process loss.
		// A reservation alone has no mutation or probing authority.
		status.Journal, status.Phase = &sub.Journal, "reserved"
	} else if status.Plan == nil || status.Plan.SourceCommit != commit ||
		status.Plan.DeclarationDigest != declaration || status.Plan.ProbeProtocol != NodeWorkerProbeIndependent {
		return status, errors.New("readback did not match the exact independent node Worker submission")
	}
	return status, nil
}
