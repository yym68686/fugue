package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

func (cluster *kubectlCluster) bindServingEdgeDeclaration(plan declarativerelease.Plan, release declarativerelease.PlanRelease, state edgeGroupState, rendered declarativerelease.RenderedManifests) (declarativerelease.RenderedManifests, error) {
	cluster.retainedIdentity = nil
	bound, err := declarativerelease.BindEdgeCandidateForward(plan, release.ComponentID, state.ActiveSlot, rendered)
	if err != nil {
		return bound, err
	}
	transition := *release.Transition.EdgeGroupAB
	name := edgeWorkerName(transition, state.ActiveSlot)
	declared, err := declaredEdgeDaemonSetTarget(bound.Forward, release, name, transition.WorkerContainer)
	if err != nil {
		return bound, err
	}
	if edgePodsMatchTarget(edgeWorkerPods(state, state.ActiveSlot), declared) {
		identity := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: release.Workload.Namespace, Name: name}
		return cluster.retainAppliedIdentityArgs(identity, rendered.Forward, bound)
	}
	if release.SupersedesFailedConfigSHA == "" {
		return bound, errors.New("retained active Worker differs from the verified LKG declaration")
	}
	config, err := loadComponentLeaseClientConfig()
	if err != nil {
		return bound, err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return bound, err
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return bound, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	runtime := &kubectlEdgeGroupRuntime{cluster: cluster, client: dynamicClient, release: release, transition: transition}
	current, authority, err := runtime.readCurrentAuthority(ctx)
	if err != nil || current.Validate() != nil || current.CurrentWorkerSourceSHA != release.SupersedesFailedConfigSHA || string(current.CurrentWorkerSlot) != state.ActiveSlot {
		return bound, errors.New("retained Worker recovery lacks the exact committed superseded authority")
	}
	target := declarativerelease.TargetIdentity{Present: true, ConfigSHA: current.CurrentWorkerSourceSHA, ManifestSHA: current.CurrentWorkerSourceSHA,
		OCIRevision: current.CurrentWorkerSourceSHA, ImageRef: release.Artifact.Repository + "@" + current.CurrentWorkerImageDigest}
	if !edgePodsMatchTarget(edgeWorkerPods(state, state.ActiveSlot), target) {
		return bound, errors.New("retained Worker runtime differs from committed authority")
	}
	for _, front := range state.FrontHealth {
		if !edgeFrontHealthMatchesServingAuthority(front, current) {
			return bound, errors.New("retained Worker is not selected by the exact Front authority")
		}
	}
	identity := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: release.Workload.Namespace, Name: name}
	liveRaw, err := cluster.getResource(ctx, identity)
	if err != nil {
		return bound, err
	}
	live, err := decodeJSONObject(liveRaw)
	if err != nil {
		return bound, err
	}
	key := releaseguardian.Key{Component: release.ComponentID, Group: release.Delivery.Group}
	selector := labels.Set{"app.kubernetes.io/managed-by": "fugue-release-guardian", "fugue.pro/component": key.Component, "fugue.pro/group": key.Group}.AsSelector().String()
	records, err := client.CoreV1().ConfigMaps(release.Workload.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 128})
	if err != nil || records.Continue != "" {
		return bound, errors.New("retained Worker immutable declarations unavailable")
	}
	var retained map[string]any
	for _, object := range records.Items {
		if object.Immutable == nil || !*object.Immutable || object.Data["guardian-record.json"] == "" {
			continue
		}
		var record releaseguardian.ReleaseRecord
		if decodeStrictJSON([]byte(object.Data["guardian-record.json"]), &record) != nil || record.Validate() != nil || record.Key() != key || record.ConfigSHA != target.ConfigSHA || record.ImageDigest != current.CurrentWorkerImageDigest {
			continue
		}
		files := map[string][]byte{}
		for _, filename := range []string{"artifact-receipt.json", "execution-plan.json", "forward.json", "lkg.json", "release-plan.json"} {
			files[filename] = []byte(object.Data[filename])
		}
		bundle, decodeErr := releaseguardian.DecodeExecutionBundle(files, key)
		if decodeErr != nil {
			continue
		}
		expected, recordErr := bundle.ReleaseRecord(key, record.LKGRecordDigest)
		candidate, itemErr := declarativerelease.ResourceSetItem(bundle.Forward, identity)
		candidateTarget, targetErr := declaredEdgeDaemonSetTarget(bundle.Forward, release, name, transition.WorkerContainer)
		if recordErr != nil || expected != record || itemErr != nil || targetErr != nil || !retainedWorkerDeclarationMatches(candidateTarget, target, candidate, live) {
			continue
		}
		if verifyNoEmergencyOwnership(release, identity, candidate, live) != nil {
			continue
		}
		if retained != nil && digestJSON(retained) != digestJSON(candidate) {
			return bound, errors.New("retained Worker has ambiguous immutable declarations")
		}
		retained = candidate
	}
	if retained == nil {
		return bound, errors.New("retained Worker lacks an exact immutable release declaration")
	}
	latest, latestAuthority, err := runtime.readCurrentAuthority(ctx)
	if err != nil || latest != current || latestAuthority.GetUID() != authority.GetUID() || latestAuthority.GetResourceVersion() != authority.GetResourceVersion() {
		return bound, errors.New("retained Worker authority changed during declaration binding")
	}
	forward, err := declarativerelease.DecodeResourceSet(bytes.NewReader(bound.Forward))
	if err != nil {
		return bound, err
	}
	for index, item := range forward.Items {
		if strings.TrimSpace(stringValue(mapField(item, "metadata")["name"])) == name && item["kind"] == "DaemonSet" {
			forward.Items[index] = retained
		}
	}
	bound.Forward, err = declarativerelease.CanonicalJSON(forward)
	bound.ForwardDigest = digestBytesLocal(bound.Forward)
	return bound, err
}

func workerIdentityInit(item map[string]any) map[string]any {
	template := mapField(mapField(item, "spec"), "template")
	containers, _ := mapField(template, "spec")["initContainers"].([]any)
	for _, entry := range containers {
		container, _ := entry.(map[string]any)
		if container["name"] == "edge-workload-identity" {
			return container
		}
	}
	return nil
}

type retainedIdentityArgs struct {
	id           declarativerelease.ResourceIdentity
	uid, version string
	old, applied []any
}

// The retained DaemonSet is not rewritten by the candidate slot transition.
// Preview its witnessed initializer without changing the recorded LKG bytes.
func (r *retainedIdentityArgs) bindPreview(item map[string]any) error {
	meta := mapField(item, "metadata")
	if r.uid == "" || r.version == "" || meta["uid"] != r.uid || meta["resourceVersion"] != r.version {
		return errors.New("retained Worker changed before identity preview")
	}
	init := workerIdentityInit(item)
	if init == nil || (!reflect.DeepEqual(init["args"], r.old) && !reflect.DeepEqual(init["args"], r.applied)) {
		return errors.New("unexpected retained Worker identity arguments")
	}
	init["args"] = r.applied
	return nil
}

// Preserve only a reviewed identity script already installed on the serving slot.
func (cluster *kubectlCluster) retainAppliedIdentityArgs(id declarativerelease.ResourceIdentity, candidate []byte, bound declarativerelease.RenderedManifests) (declarativerelease.RenderedManifests, error) {
	next, err := declarativerelease.ResourceSetItem(candidate, id)
	if err != nil {
		return bound, err
	}
	previous, err := declarativerelease.ResourceSetItem(bound.LKG, id)
	if err != nil {
		return bound, err
	}
	args, _ := workerIdentityInit(next)["args"].([]any)
	old := workerIdentityInit(previous)
	if len(args) == 0 || old == nil || reflect.DeepEqual(args, old["args"]) {
		return bound, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	raw, err := cluster.getResource(ctx, id)
	if err != nil {
		return bound, err
	}
	live, err := decodeJSONObject(raw)
	if err != nil {
		return bound, err
	}
	if !reflect.DeepEqual(workerIdentityInit(live)["args"], args) {
		return bound, nil
	}
	// Guardian binds the original LKG bytes to the stable release record.
	set, err := declarativerelease.DecodeResourceSet(bytes.NewReader(bound.Forward))
	if err != nil {
		return bound, err
	}
	for _, item := range set.Items {
		metadata := mapField(item, "metadata")
		if item["kind"] != id.Kind || metadata["name"] != id.Name || metadata["namespace"] != id.Namespace {
			continue
		}
		init := workerIdentityInit(item)
		if init == nil || !reflect.DeepEqual(init["args"], old["args"]) {
			return bound, errors.New("serving identity initializer differs from predecessor")
		}
		init["args"] = args
	}
	bound.Forward, err = declarativerelease.CanonicalJSON(set)
	if err != nil {
		return bound, err
	}
	bound.ForwardDigest = digestBytesLocal(bound.Forward)
	meta := mapField(live, "metadata")
	oldArgs, _ := old["args"].([]any)
	cluster.retainedIdentity = &retainedIdentityArgs{id: id, uid: stringValue(meta["uid"]), version: stringValue(meta["resourceVersion"]), old: oldArgs, applied: args}
	return bound, nil
}

func retainedWorkerDeclarationMatches(candidate, target declarativerelease.TargetIdentity, declared, live map[string]any) bool {
	return candidate.Present && target.Present && candidate.ConfigSHA == target.ConfigSHA && candidate.ManifestSHA == target.ManifestSHA &&
		candidate.OCIRevision == target.OCIRevision && candidate.ImageRef == target.ImageRef && declarativerelease.ResourceDesiredSubset(declared, live)
}
