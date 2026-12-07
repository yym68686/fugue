package releaseguardian

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"

	"fugue/internal/edgegroupfront"
)

// NodeWorkerPlan records what this journal can affect. It is not a DNS
// membership decision: having no required peer mutation does not prove any
// peer unreachable, evacuated, or available for failover.
type NodeWorkerPlan struct {
	Schema            string                `json:"schema"`
	JournalDigest     string                `json:"journal_digest"`
	SourceCommit      string                `json:"source_commit,omitempty"`
	DeclarationDigest string                `json:"declaration_digest,omitempty"`
	Scope             string                `json:"scope"`
	TransportDigest   string                `json:"transport_digest"`
	Retirement        *NodeWorkerRetirement `json:"retirement,omitempty"`
	ProbeProtocol     string                `json:"probe_protocol,omitempty"`
}

type NodeWorkerRetirement struct {
	DaemonSet    string `json:"daemon_set"`
	DaemonSetUID string `json:"daemon_set_uid"`
	Generation   int64  `json:"generation"`
}

const (
	NodeWorkerPlanSchema       = "edge-node-worker-plan/v1"
	NodeWorkerScopeLocal       = "node_local_keep_predecessor"
	NodeWorkerScopeShared      = "node_local_with_shared_retirement_controller"
	NodeWorkerProbeIndependent = "independent_canary_v1"
	nodeWorkerPlanRecordKind   = "node-worker-plan"
)

var nodeWorkerSourceCommit = regexp.MustCompile(`^[0-9a-f]{40}$`)

func ValidNodeWorkerSubmission(commit, declaration string) bool {
	return commit == "" && declaration == "" || nodeWorkerSourceCommit.MatchString(commit) && digestPattern.MatchString(declaration)
}

func (p NodeWorkerPlan) matches(j edgegroupfront.NodeWorkerJournal) bool {
	if p.Schema != NodeWorkerPlanSchema || p.JournalDigest != j.Digest || !digestPattern.MatchString(p.TransportDigest) ||
		!ValidNodeWorkerSubmission(p.SourceCommit, p.DeclarationDigest) {
		return false
	}
	if p.ProbeProtocol != "" && (p.ProbeProtocol != NodeWorkerProbeIndependent ||
		p.SourceCommit == "" || !j.FixedTransport || j.ProbeServiceUID == "" ||
		p.Retirement != nil || p.Scope != NodeWorkerScopeLocal) {
		return false
	}
	if p.Retirement == nil {
		return p.Scope == NodeWorkerScopeLocal
	}
	return p.Scope == NodeWorkerScopeShared && !j.OverlapPredecessor && j.ProbeServiceUID != "" &&
		p.Retirement.DaemonSet != "" && p.Retirement.DaemonSetUID != "" && p.Retirement.Generation > 0
}

func (p NodeWorkerPlan) Digest() (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), nil
}

func (store *AuthorityStore) RequireNodeWorkerPlan(ctx context.Context, fence NodeWorkerFence) (NodeWorkerPlan, bool, error) {
	if fence.PlanDigest == "" {
		return NodeWorkerPlan{}, false, nil // legacy claims never acquire plan authority
	}
	p, found, err := store.ReadNodeWorkerPlan(ctx, fence.Journal)
	if err != nil {
		return p, found, err
	}
	digest, err := p.Digest()
	if err != nil || !found || digest != fence.PlanDigest {
		return p, false, errors.Join(errors.New("node Worker claim no longer has its exact mutation plan"), err)
	}
	return p, true, nil
}

// CreateNodeWorkerPlan precedes ClaimNodeWorker under the same group lease.
// An orphan plan does not allow the prober or reconciler to arm: both require
// the exact live group fence. A repeated digest cannot change plan contents.
func (store *AuthorityStore) CreateNodeWorkerPlan(ctx context.Context, j edgegroupfront.NodeWorkerJournal, plan NodeWorkerPlan) error {
	if !groupPattern.MatchString(j.Recipient.Group) || !digestPattern.MatchString(j.Digest) || !plan.matches(j) {
		return errors.New("invalid node Worker mutation plan")
	}
	return store.createImmutable(ctx, nodeWorkerInputName("plan", j.Digest), j.Recipient.Group, nodeWorkerPlanRecordKind, "plan.json", plan)
}

func (store *AuthorityStore) ReadNodeWorkerPlan(ctx context.Context, j edgegroupfront.NodeWorkerJournal) (NodeWorkerPlan, bool, error) {
	var p NodeWorkerPlan
	found, err := store.readNodeWorkerRecord(ctx, j.Recipient.Group, nodeWorkerInputName("plan", j.Digest), nodeWorkerPlanRecordKind, "plan.json", true, &p)
	if err == nil && found && !p.matches(j) {
		return p, false, errors.New("node Worker plan binds another journal or mutation scope")
	}
	return p, found, err
}
