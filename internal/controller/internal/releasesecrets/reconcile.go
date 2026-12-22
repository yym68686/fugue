package releasesecrets

import (
	"context"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

type Cluster struct {
	GetDeployment func(context.Context, string) (map[string]any, bool, error)
	ListPods      func(context.Context, string) ([]map[string]any, bool, error)
	SecretExists  func(context.Context, string) (bool, error)
	CreateSecret  func(context.Context, map[string]any) (int, error)
}

type ReadRelease func(context.Context, string) (model.AppRelease, error)

// A retained revision keeps its dependencies as well as its Deployment and
// Service. Read the executable references instead of the current App spec:
// canonical alignment and subsequent edits can both change that spec.
func Preserve(ctx context.Context, cluster Cluster, readRelease ReadRelease, namespace string, app model.App, deployments, secrets, podSelectors []string, desiredDeployments, retainedDeployments, protected map[string]struct{}) error {
	known := make(map[string]struct{}, len(secrets))
	for _, name := range secrets {
		known[name] = struct{}{}
	}
	// Current canonical objects have already been applied. Only retained
	// independent revisions need additional Deployment reads.
	for _, name := range deployments {
		if _, retained := retainedDeployments[name]; !retained {
			continue
		}
		if _, current := desiredDeployments[name]; current {
			continue
		}
		dep, found, err := cluster.GetDeployment(ctx, name)
		if err != nil {
			return fmt.Errorf("read retained workload Secret references: %w", err)
		}
		if !found {
			continue
		}
		podSpec := objectMapField(objectMapField(objectMapField(dep, "spec"), "template"), "spec")
		protectPodSpecSecrets(podSpec, protected)
		if err := restoreAppReleaseFileSecrets(ctx, cluster, readRelease, namespace, app, dep, known); err != nil {
			return err
		}
	}
	// A Deployment can be gone while its old or terminating Pods still use a
	// Secret. Only pay for this inventory when a deletion is actually possible.
	needsPodInventory := false
	for _, name := range secrets {
		if _, keep := protected[name]; !keep {
			needsPodInventory = true
			break
		}
	}
	if needsPodInventory {
		for _, selector := range podSelectors {
			pods, complete, err := cluster.ListPods(ctx, selector)
			if err != nil {
				return fmt.Errorf("read Pod Secret references before pruning: %w", err)
			}
			// Fail closed on an incomplete inventory; ordinary reconciliation
			// can retry without deleting dependencies from unseen Pods.
			if !complete {
				return fmt.Errorf("Pod Secret reference inventory is incomplete")
			}
			for _, pod := range pods {
				protectPodSpecSecrets(objectMapField(pod, "spec"), protected)
			}
		}
	}
	return nil
}

func protectPodSpecSecrets(spec map[string]any, names map[string]struct{}) {
	add := func(value any) {
		if name, ok := value.(string); ok && strings.TrimSpace(name) != "" {
			names[name] = struct{}{}
		}
	}
	for _, volume := range mapSlice(spec["volumes"]) {
		add(objectMapField(volume, "secret")["secretName"])
		for _, source := range mapSlice(objectMapField(volume, "projected")["sources"]) {
			add(objectMapField(source, "secret")["name"])
		}
	}
	for _, ref := range mapSlice(spec["imagePullSecrets"]) {
		add(ref["name"])
	}
	for _, field := range []string{"containers", "initContainers", "ephemeralContainers"} {
		for _, container := range mapSlice(spec[field]) {
			for _, env := range mapSlice(container["env"]) {
				add(objectMapField(objectMapField(env, "valueFrom"), "secretKeyRef")["name"])
			}
			for _, env := range mapSlice(container["envFrom"]) {
				add(objectMapField(env, "secretRef")["name"])
			}
		}
	}
}

func restoreAppReleaseFileSecrets(ctx context.Context, cluster Cluster, readRelease ReadRelease, namespace string, app model.App, dep map[string]any, known map[string]struct{}) error {
	if readRelease == nil {
		return nil
	}
	volumes := mapSlice(nestedObjectValue(dep, "spec", "template", "spec", "volumes"))
	missing := make(map[string]struct{})
	for _, volume := range volumes {
		name := FileSecretName(volume)
		if _, exists := known[name]; !exists && name != "" {
			missing[name] = struct{}{}
		}
	}
	if len(missing) == 0 {
		return nil // No configuration reads or writes on the normal path.
	}
	meta := objectMapField(dep, "metadata")
	releaseID := objectStringMapValue(meta["labels"])[runtime.FugueLabelAppReleaseID]
	if releaseID == "" {
		return nil // Legacy/unbound resources cannot authorize reconstruction.
	}
	release, err := readRelease(ctx, releaseID)
	if err != nil {
		return fmt.Errorf("read release for file Secret recovery: %w", err)
	}
	if !releaseFileSecretRecoveryAllowed(app, namespace, release, dep) {
		return nil
	}
	snapshot := app
	snapshot.Spec = *release.SpecSnapshot
	objects := runtime.BuildAppFilesSecretObjects(snapshot, release.RevisionWorkload.DeploymentName)
	// Verify the file layout too: never substitute today's chunk assignment
	// for a differently rendered historical volume.
	verified := 0
	for index, obj := range objects {
		name := objectStringField(objectMapField(obj, "metadata"), "name")
		if _, needed := missing[name]; !needed {
			continue
		}
		volumeName := runtime.AppFilesVolumeName
		if index > 0 {
			volumeName = fmt.Sprintf("%s-%d", volumeName, index)
		}
		if !releaseFileSecretVolumeMatches(volumes, volumeName, name, objectStringMapValue(obj["stringData"])) {
			return fmt.Errorf("release file Secret volume layout differs from immutable snapshot")
		}
		verified++
	}
	if verified != len(missing) {
		return fmt.Errorf("release file Secret references differ from immutable snapshot")
	}
	for _, obj := range objects {
		m := objectMapField(obj, "metadata")
		name := objectStringField(m, "name")
		if _, needed := missing[name]; !needed {
			continue
		}
		if found, err := cluster.SecretExists(ctx, name); err != nil {
			return err
		} else if found {
			continue // Never overwrite an existing or concurrently created Secret.
		}
		// Recheck both lifecycle and exact executable identity immediately before
		// creating. An owner reference also makes a concurrent retirement safe.
		latest, err := readRelease(ctx, release.ID)
		if err != nil {
			return err
		}
		current, found, err := cluster.GetDeployment(ctx, release.RevisionWorkload.DeploymentName)
		if err != nil {
			return err
		}
		if !found || !releaseFileSecretRecoveryAllowed(app, namespace, latest, current) || !latest.UpdatedAt.Equal(release.UpdatedAt) {
			return fmt.Errorf("release workload changed during file Secret recovery")
		}
		labels := objectStringMapValue(m["labels"])
		labels[runtime.FugueLabelAppReleaseID] = release.ID
		labels[runtime.FugueLabelAppReleaseRole] = objectStringMapValue(meta["labels"])[runtime.FugueLabelAppReleaseRole]
		m["labels"] = labels
		m["ownerReferences"] = []map[string]any{{"apiVersion": "apps/v1", "kind": "Deployment", "name": release.RevisionWorkload.DeploymentName, "uid": release.RevisionWorkload.DeploymentUID}}
		if status, err := cluster.CreateSecret(ctx, obj); err != nil {
			return fmt.Errorf("restore release file Secret (status %d); retry after refreshing ownership: %w", status, err)
		}
	}
	return nil
}

func releaseFileSecretRecoveryAllowed(app model.App, namespace string, release model.AppRelease, dep map[string]any) bool {
	b := release.RevisionWorkload
	if app.Spec.Replicas <= 0 || b == nil || release.SpecSnapshot == nil || len(release.SpecSnapshot.Files) == 0 || release.AppID != app.ID || release.TenantID != app.TenantID ||
		(release.Status != model.AppReleaseStatusReady && release.Status != model.AppReleaseStatusServing) || release.Role == model.AppReleaseRoleRetired ||
		b.Namespace != namespace || namespace != runtime.NamespaceForTenant(app.TenantID) || b.DeploymentUID == "" || b.DeploymentGeneration < 1 || b.ReleaseKey == "" ||
		b.RuntimeID != release.RuntimeID || b.ImageRef != release.ResolvedImageRef {
		return false
	}
	m := objectMapField(dep, "metadata")
	generation, _ := m["generation"].(float64)
	labels := objectStringMapValue(m["labels"])
	return objectStringField(m, "name") == b.DeploymentName && objectStringField(m, "namespace") == namespace && objectStringField(m, "uid") == b.DeploymentUID &&
		objectStringField(m, "deletionTimestamp") == "" && generation == float64(b.DeploymentGeneration) &&
		app.ID != "" && labels[runtime.FugueLabelAppID] == app.ID && app.TenantID != "" && labels[runtime.FugueLabelTenantID] == app.TenantID &&
		labels[runtime.FugueLabelManagedBy] == runtime.FugueLabelManagedByValue && labels[runtime.FugueLabelAppReleaseID] == release.ID &&
		objectStringMapValue(m["annotations"])[runtime.FugueAnnotationReleaseKey] == b.ReleaseKey &&
		objectStringMapValue(nestedObjectValue(dep, "spec", "template", "metadata", "annotations"))[runtime.FugueAnnotationReleaseKey] == b.ReleaseKey
}

// FileSecretName identifies a declarative file projection by the workload's
// actual volume, including secondary chunks. Other Secret volumes stay separate.
func FileSecretName(volume map[string]any) string {
	name := objectStringField(volume, "name")
	if name != runtime.AppFilesVolumeName && !strings.HasPrefix(name, runtime.AppFilesVolumeName+"-") {
		return ""
	}
	return objectStringField(objectMapField(volume, "secret"), "secretName")
}

func releaseFileSecretVolumeMatches(volumes []map[string]any, volumeName, secretName string, data map[string]string) bool {
	for _, volume := range volumes {
		if volume["name"] == volumeName {
			return FileVolumeMatches(volume, secretName, data)
		}
	}
	return false
}

// FileVolumeMatches checks that a file Secret supplies exactly the rendered
// projection. Both ordinary reconciliation and retained revisions use it.
func FileVolumeMatches(volume map[string]any, secretName string, data map[string]string) bool {
	secret := objectMapField(volume, "secret")
	items := mapSlice(secret["items"])
	if secret["secretName"] != secretName || len(items) != len(data) {
		return false
	}
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		key := objectStringField(item, "key")
		if _, ok := data[key]; !ok || seen[key] || item["path"] != key {
			return false
		}
		seen[key] = true
	}
	return true
}
