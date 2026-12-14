package releaseguardian

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/edgegroupfront"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const nodeWorkerDrainKind = "node-worker-drain"

func NodeWorkerDrainName(group, node string) string {
	return "fugue-node-worker-drain-" + drainIdentity(group, node)
}

func NodeWorkerRetainedName(group, node string) string {
	return "fugue-node-worker-retained-" + drainIdentity(group, node)
}

func drainIdentity(group, node string) string {
	sum := sha256.Sum256([]byte(group + "\n" + node))
	return fmt.Sprintf("%x", sum[:16])
}

// ProjectNodeWorkerDrain mirrors the immutable cutover checkpoint. Callers
// must hold the group lease and obtain a new serving witness immediately
// before calling this method. Time alone does not renew the serving witness.
func (store *AuthorityStore) ProjectNodeWorkerDrain(ctx context.Context, fence NodeWorkerFence, healthyAt time.Time) (edgegroupfront.WorkerDrainGrant, error) {
	j := fence.Journal
	empty := edgegroupfront.WorkerDrainGrant{}
	if err := store.requireNodeWorkerFence(ctx, fence); err != nil {
		return empty, err
	}
	result, found, err := store.ReadNodeWorkerResult(ctx, j)
	if err != nil || !found || result.Outcome != "verified" || result.DrainStart == nil {
		return empty, errors.Join(errors.New("bounded Worker drain lacks a durable verified cutover"), err)
	}
	plan, _, err := store.RequireNodeWorkerPlan(ctx, fence)
	if err != nil {
		return empty, err
	}
	group, node := j.Recipient.Group, j.Recipient.Node
	grant := edgegroupfront.WorkerDrainGrant{
		Schema: edgegroupfront.WorkerDrainSchema, FrontUID: j.Recipient.PodUID, Node: node,
		Previous: j.Expected, Serving: result.Activation, Start: result.DrainStart.UTC(),
		Deadline: result.DrainStart.Add(edgegroupfront.WorkerDrainLimit).UTC(), HealthyAt: healthyAt.UTC(),
	}
	if err := grant.ValidateFor(j.Recipient.PodUID, node, group); err != nil {
		return empty, err
	}
	// A verified independent handoff retains its predecessor. Project the
	// immutable two-ingress witness for counting and quiet completion only.
	// Later serving checks remain mandatory but must not renew the legacy
	// Front's permission to interrupt streams at the drain deadline.
	retained := plan.ProbeProtocol == NodeWorkerProbeIndependent
	if retained {
		grant.HealthyAt = grant.Start
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		return empty, err
	}
	configs := store.client.CoreV1().ConfigMaps(store.namespace)
	name := NodeWorkerDrainName(group, node)
	current, err := configs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		labels := authorityLabels(group)
		labels["fugue.pro/authority-kind"] = nodeWorkerDrainKind
		_, err = configs.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: store.namespace, Labels: labels,
			Annotations: map[string]string{"fugue.io/edge-node": node},
		}, Data: map[string]string{"grant.json": string(raw)}}, metav1.CreateOptions{})
		return grant, err
	}
	if err != nil {
		return empty, err
	}
	old, err := readDrainGrant(current, group, node)
	if err != nil {
		return empty, err
	}
	if old.Serving.Generation == grant.Serving.Generation {
		// A rollout can encounter a projection already renewed by an
		// older Guardian. Preserve that exact observation without renewal.
		same := grant
		same.HealthyAt = old.HealthyAt
		if same != old {
			return empty, errors.New("bounded Worker drain cutover changed at the same generation")
		}
		if retained && !old.HealthyAt.After(healthyAt) {
			return old, nil
		}
	}
	if old.Serving.Generation > grant.Serving.Generation || old.HealthyAt.After(grant.HealthyAt) {
		return empty, errors.New("bounded Worker drain projection would regress")
	}
	if current.Data["grant.json"] == string(raw) {
		return grant, nil
	}
	// Keep the read UID/resourceVersion so an update cannot overwrite a
	// concurrently created or replaced projection even if a reply was lost.
	next := current.DeepCopy()
	next.Data["grant.json"] = string(raw)
	_, err = configs.Update(ctx, next, metav1.UpdateOptions{})
	return grant, err
}

func readDrainGrant(current *corev1.ConfigMap, group, node string) (edgegroupfront.WorkerDrainGrant, error) {
	if current.UID == "" || current.ResourceVersion == "" || current.DeletionTimestamp != nil ||
		current.Immutable != nil && *current.Immutable || len(current.BinaryData) != 0 || len(current.Data) != 1 ||
		current.Labels["fugue.pro/group"] != group || current.Labels["fugue.pro/authority-kind"] != nodeWorkerDrainKind ||
		current.Labels["fugue.pro/authority-store"] != "true" ||
		current.Labels["app.kubernetes.io/managed-by"] != "fugue-release-guardian" ||
		current.Annotations["fugue.io/edge-node"] != node {
		return edgegroupfront.WorkerDrainGrant{}, errors.New("bounded Worker drain projection has unexpected metadata")
	}
	var old edgegroupfront.WorkerDrainGrant
	if err := decodeStrict([]byte(current.Data["grant.json"]), &old); err != nil {
		return edgegroupfront.WorkerDrainGrant{}, err
	}
	if err := old.ValidateFor(old.FrontUID, node, group); err != nil {
		return edgegroupfront.WorkerDrainGrant{}, err
	}
	return old, nil
}
