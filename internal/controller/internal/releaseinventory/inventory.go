// Package releaseinventory owns Kubernetes discovery for release draining and retirement.
package releaseinventory

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"
)

// Reader is limited to Kubernetes reads. Returned list objects belong to the inventory.
type Reader interface {
	ListReleaseObjects(context.Context, string, bool) (objects []map[string]any, continued bool, err error)
	ReadReleaseObject(context.Context, string) (object map[string]any, found bool, err error)
}

type Inventory struct {
	namespace            string
	replicasByDeployment map[string][]map[string]any
	podsByReplica        map[string][]map[string]any
	podsByRelease        map[string][]map[string]any
	podsByWorkload       map[string][]map[string]any
	err                  error
}

func Fetch(ctx context.Context, client Reader, ns string, fullPods bool) (*Inventory, error) {
	namespace := url.PathEscape(ns)
	replicas, moreReplicas, err := client.ListReleaseObjects(ctx, "/apis/apps/v1/namespaces/"+namespace+"/replicasets", false)
	if err != nil {
		return nil, err
	}
	// Fresh proof reads only metadata for unrelated Pods. The selected Pods
	// are hydrated again against the exact UID and resource version.
	pods, morePods, err := client.ListReleaseObjects(ctx, "/api/v1/namespaces/"+namespace+"/pods", fullPods)
	if err != nil {
		return nil, err
	}
	if moreReplicas || morePods {
		return nil, errors.New("release ownership inventory is incomplete (continued list)")
	}
	return index(ns, replicas, pods), nil
}

func HydratePod(ctx context.Context, client Reader, ns string, pod map[string]any) (map[string]any, error) {
	if pod["spec"] != nil {
		return pod, nil
	} // Servers may choose the full Accept fallback.
	meta := metadata(pod)
	name, uid, version := field(meta, "name"), field(meta, "uid"), field(meta, "resourceVersion")
	if name == "" || uid == "" || version == "" {
		return nil, errors.New("release Pod metadata identity is incomplete")
	}
	full, found, err := client.ReadReleaseObject(ctx, "/api/v1/namespaces/"+url.PathEscape(ns)+"/pods/"+url.PathEscape(name))
	if err != nil {
		return nil, fmt.Errorf("owned release Pod is unavailable: %w", err)
	}
	if !found {
		return nil, errors.New("owned release Pod disappeared after ownership snapshot")
	}
	current := metadata(full)
	if field(current, "uid") != uid || field(current, "resourceVersion") != version {
		return nil, errors.New("release Pod changed after ownership snapshot")
	}
	return full, nil
}

func index(namespace string, replicas, pods []map[string]any) *Inventory {
	inv := &Inventory{
		namespace:            namespace,
		replicasByDeployment: make(map[string][]map[string]any),
		podsByReplica:        make(map[string][]map[string]any),
		podsByRelease:        make(map[string][]map[string]any),
		podsByWorkload:       make(map[string][]map[string]any),
	}
	for _, rs := range replicas {
		for _, owner := range ownerReferences(metadata(rs)) {
			if owner["kind"] == "Deployment" {
				uid := field(owner, "uid")
				inv.replicasByDeployment[uid] = append(inv.replicasByDeployment[uid], rs)
			}
		}
	}
	names := make(map[string]bool)
	for _, pod := range pods {
		meta := metadata(pod)
		name := field(meta, "name")
		if name == "" || names[name] {
			inv.err = errors.New("ambiguous Pod in release ownership inventory")
		}
		names[name] = true
		release := label(meta, runtime.FugueLabelAppReleaseID)
		workload := label(meta, runtime.FugueLabelAppWorkload)
		inv.podsByRelease[release] = append(inv.podsByRelease[release], pod)
		inv.podsByWorkload[workload] = append(inv.podsByWorkload[workload], pod)
		for _, owner := range ownerReferences(meta) {
			// A reference to an owned UID must be visible even when its kind,
			// controller bit, name or labels no longer match.
			if uid := field(owner, "uid"); uid != "" {
				inv.podsByReplica[uid] = append(inv.podsByReplica[uid], pod)
			}
		}
	}
	return inv
}

func (inv *Inventory) Err() error { return inv.err }

func (inv *Inventory) ReplicasForDeployment(uid string) []map[string]any {
	return copyObjects(inv.replicasByDeployment[uid])
}

func (inv *Inventory) HasScheduledReleasePod(release model.AppRelease) bool {
	if inv == nil || release.RevisionWorkload == nil {
		return false
	}
	binding := release.RevisionWorkload
	owned := make(map[string]string)
	for _, rs := range inv.replicasByDeployment[binding.DeploymentUID] {
		meta := metadata(rs)
		owned[field(meta, "name")] = field(meta, "uid")
	}
	for _, pod := range inv.podsForRelease(release.ID, binding.DeploymentName, false, owned) {
		spec, _ := pod["spec"].(map[string]any)
		if field(spec, "nodeName") != "" {
			return true
		}
	}
	return false
}

func (inv *Inventory) PodsForRelease(releaseID, workload string, canonical bool, owned map[string]string) []map[string]any {
	return copyObjects(inv.podsForRelease(releaseID, workload, canonical, owned))
}

func (inv *Inventory) podsForRelease(releaseID, workload string, canonical bool, owned map[string]string) []map[string]any {
	byName := make(map[string]map[string]any)
	add := func(pods []map[string]any) {
		for _, pod := range pods {
			byName[field(metadata(pod), "name")] = pod
		}
	}
	if canonical {
		add(inv.podsByWorkload[workload])
	} else if releaseID != "" {
		add(inv.podsByRelease[releaseID])
	}
	for _, uid := range owned {
		add(inv.podsByReplica[uid])
	}
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	pods := make([]map[string]any, 0, len(names))
	for _, name := range names {
		pods = append(pods, byName[name])
	}
	return pods
}

func metadata(obj map[string]any) map[string]any {
	meta, _ := obj["metadata"].(map[string]any)
	return meta
}

func field(obj map[string]any, key string) string {
	value, _ := obj[key].(string)
	return strings.TrimSpace(value)
}

func label(meta map[string]any, key string) string {
	if labels, ok := meta["labels"].(map[string]string); ok {
		return labels[key]
	}
	labels, _ := meta["labels"].(map[string]any)
	value, _ := labels[key].(string)
	return value
}

func ownerReferences(meta map[string]any) []map[string]any {
	if refs, ok := meta["ownerReferences"].([]map[string]any); ok {
		return refs
	}
	refs, _ := meta["ownerReferences"].([]any)
	result := make([]map[string]any, 0, len(refs))
	for _, value := range refs {
		if ref, ok := value.(map[string]any); ok {
			result = append(result, ref)
		}
	}
	return result
}

func copyObjects(objects []map[string]any) []map[string]any {
	result := make([]map[string]any, len(objects))
	for i, object := range objects {
		result[i] = k8sruntime.DeepCopyJSON(object)
	}
	return result
}
