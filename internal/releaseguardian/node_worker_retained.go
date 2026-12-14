package releaseguardian

import (
	"context"
	"errors"
	"time"

	"fugue/internal/edgegroupfront"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// The group owns mutations. After a verified independent cutover the old
// sockets belong to a single node. This record grants observation only.
// Its key prevents slot reuse and its content binds the immutable archive.
const retainedDrainKind = "node-worker-retained"

type RetainedDrain struct {
	Journal edgegroupfront.NodeWorkerJournal
	Result  NodeWorkerResult
	Grant   edgegroupfront.WorkerDrainGrant
	receipt *NodeWorkerFrontDrain
	uid     types.UID
	rv      string
}

func (store *AuthorityStore) requireIdleNode(ctx context.Context, j edgegroupfront.NodeWorkerJournal) error {
	name := NodeWorkerRetainedName(j.Recipient.Group, j.Recipient.Node)
	_, err := store.client.CoreV1().ConfigMaps(store.namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return errors.Join(errors.New("node still retains the previous Worker"), err)
}

// RetainNodeWorker is called under the group lease after both ingresses have
// been verified. Install and read back the node guard before normal archive,
// index, projection cleanup and CAS release. A restart can repeat each step.
func (store *AuthorityStore) RetainNodeWorker(ctx context.Context, fence NodeWorkerFence) error {
	if err := store.requireNodeWorkerFence(ctx, fence); err != nil {
		return err
	}
	j := fence.Journal
	plan, ok, err := store.RequireNodeWorkerPlan(ctx, fence)
	if err != nil || !ok || plan.ProbeProtocol != NodeWorkerProbeIndependent {
		return errors.Join(errors.New("only an independent retained Worker may release its group"), err)
	}
	result, found, err := store.ReadNodeWorkerResult(ctx, j)
	if err != nil || !found {
		return errors.Join(errors.New("missing verified cutover"), err)
	}
	if _, err := store.retainedGrant(ctx, j, result); err != nil {
		return err
	}
	group := j.Recipient.Group
	name := NodeWorkerRetainedName(group, j.Recipient.Node)
	if err := store.createImmutable(ctx, name, group, retainedDrainKind, "journal.json", j); err != nil {
		return err
	}
	if _, err := store.retainedGuard(ctx, j); err != nil {
		return err
	}
	return store.FinalizeNodeWorker(ctx, fence)
}

func (store *AuthorityStore) retainedGuard(ctx context.Context, j edgegroupfront.NodeWorkerJournal) (RetainedDrain, error) {
	var stored edgegroupfront.NodeWorkerJournal
	group := j.Recipient.Group
	cm, err := store.readNodeWorkerRecordObject(ctx, group, NodeWorkerRetainedName(group, j.Recipient.Node), retainedDrainKind, "journal.json", true, &stored)
	if err != nil || cm == nil || stored != j {
		return RetainedDrain{}, errors.Join(errors.New("retained Worker guard changed"), err)
	}
	return RetainedDrain{Journal: j, uid: cm.UID, rv: cm.ResourceVersion}, nil
}

func (store *AuthorityStore) retainedGrant(ctx context.Context, j edgegroupfront.NodeWorkerJournal, result NodeWorkerResult) (edgegroupfront.WorkerDrainGrant, error) {
	var grant edgegroupfront.WorkerDrainGrant
	group, node := j.Recipient.Group, j.Recipient.Node
	cm, err := store.client.CoreV1().ConfigMaps(store.namespace).Get(ctx, NodeWorkerDrainName(group, node), metav1.GetOptions{})
	if err != nil {
		return grant, err
	}
	grant, err = readDrainGrant(cm, group, node)
	if err != nil || result.Outcome != "verified" || result.DrainStart == nil || grant.FrontUID != j.Recipient.PodUID ||
		grant.Serving != result.Activation || grant.Previous != j.Expected || !grant.Start.Equal(*result.DrainStart) || !grant.HealthyAt.Equal(grant.Start) {
		return grant, errors.Join(errors.New("missing exact non-renewing Worker drain projection"), err)
	}
	return grant, nil
}

// Inspect one pending node per tick. The continuation is only a fairness
// cursor. Never use a list result as authority to write a receipt.
func (store *AuthorityStore) NextRetainedDrain(ctx context.Context, group, cursor string) (*RetainedDrain, string, error) {
	if !groupPattern.MatchString(group) {
		return nil, "", errors.New("invalid retained drain group")
	}
	selector := labels.Set{"fugue.pro/group": group, "fugue.pro/authority-kind": retainedDrainKind}.AsSelector().String()
	items, err := store.client.CoreV1().ConfigMaps(store.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 1, Continue: cursor})
	if err != nil || len(items.Items) == 0 {
		return nil, "", err
	}
	cm := items.Items[0]
	next := items.Continue
	j, err := ReadArchivedNodeWorkerJournal([]byte(cm.Data["journal.json"]))
	if err != nil || j.Recipient.Group != group || cm.Name != NodeWorkerRetainedName(group, j.Recipient.Node) {
		return nil, next, errors.New("invalid retained Worker journal")
	}
	pending, err := store.retainedGuard(ctx, j)
	if err != nil || cm.UID != pending.uid || cm.ResourceVersion != pending.rv {
		return nil, next, errors.Join(errors.New("retained Worker changed during lookup"), err)
	}
	status, err := store.ReadNodeWorkerStatus(ctx, group, j.Digest)
	if err != nil || status.Journal == nil || *status.Journal != j || status.Plan == nil || status.Plan.ProbeProtocol != NodeWorkerProbeIndependent || status.Result == nil {
		return nil, next, errors.Join(errors.New("retained Worker lost its archive or plan"), err)
	}
	if err := store.requireRetainedHead(ctx, j, *status.Result); err != nil {
		return nil, next, err
	}
	pending.Result = *status.Result
	pending.Grant, err = store.retainedGrant(ctx, j, pending.Result)
	if err != nil {
		return nil, next, err
	}
	pending.receipt = status.FrontDrain
	return &pending, next, nil
}

func (d RetainedDrain) Recorded() bool { return d.receipt != nil }

// Called under the lease after verifying the live processes and both public
// listeners, the selected generation and the Front's quiet completion.
func (store *AuthorityStore) CompleteRetainedDrain(ctx context.Context, d RetainedDrain, forced uint64, observed time.Time) error {
	j := d.Journal
	live, err := store.retainedGuard(ctx, j)
	if err != nil || live.uid != d.uid || live.rv != d.rv {
		return errors.Join(errors.New("retained Worker guard replaced before completion"), err)
	}
	if err := store.requireRetainedHead(ctx, j, d.Result); err != nil {
		return err
	}
	if d.receipt == nil {
		grant, err := store.retainedGrant(ctx, j, d.Result)
		if err != nil || grant != d.Grant {
			return errors.Join(errors.New("retained drain projection changed"), err)
		}
		if err := store.recordFrontDrain(ctx, j, d.Grant, forced, observed); err != nil {
			return err
		}
	}
	receipt, ok, err := store.ReadNodeWorkerFrontDrain(ctx, j, d.Result)
	if err != nil || !ok || (d.receipt != nil && receipt != *d.receipt) {
		return errors.Join(errors.New("missing or changed Front drain receipt"), err)
	}
	return store.client.CoreV1().ConfigMaps(store.namespace).Delete(ctx, NodeWorkerRetainedName(j.Recipient.Group, j.Recipient.Node),
		metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &d.uid, ResourceVersion: &d.rv}})
}

func (store *AuthorityStore) requireRetainedHead(ctx context.Context, j edgegroupfront.NodeWorkerJournal, result NodeWorkerResult) error {
	group := j.Recipient.Group
	cm, err := store.client.CoreV1().ConfigMaps(store.namespace).Get(ctx, NodeWorkerIndexName(group), metav1.GetOptions{})
	if err != nil {
		return err
	}
	index, err := ReadNodeWorkerIndex(cm, group)
	want := NodeWorkerIndexHead{JournalDigest: j.Digest, Generation: result.Activation.Generation}
	if err != nil || index.Nodes[j.NodeUID] != want {
		return errors.Join(errors.New("retained drain no longer names the committed Worker"), err)
	}
	return nil
}
