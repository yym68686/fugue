package controller

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strconv"

	"fugue/internal/kubestatus"
	"fugue/internal/runtime"
)

func deploymentCauses(err error, path, name string) []kubestatus.Cause {
	return kubestatus.InvalidFields(err, http.MethodPatch, path, "apps", "Deployment", name)
}

func selectorRejected(causes []kubestatus.Cause) bool {
	return len(causes) == 1 && causes[0].Reason == "FieldValueInvalid" && causes[0].Field == "spec.selector"
}

// Admission identifies an invalid field, never the owner or the object to
// remove. Verify the current managed identity before constructing any write.
func ownedDeployment(live, desired map[string]any, namespace string) bool {
	version := objectMapField(desired, "metadata")["resourceVersion"]
	if version != nil && objectMapField(live, "metadata")["resourceVersion"] != version {
		return false
	}
	return sameDeploymentOwner(live, desired, namespace)
}

func sameDeploymentOwner(live, desired map[string]any, namespace string) bool {
	name, ns := objectNameAndNamespace(namespace, desired)
	meta, want := objectMapField(live, "metadata"), objectMapField(desired, "metadata")
	if !isDeploymentObject(live) || name == "" || ns == "" || meta["name"] != name || meta["namespace"] != ns ||
		meta["deletionTimestamp"] != nil || !normalizedKubeValueEqual(meta["ownerReferences"], want["ownerReferences"]) {
		return false
	}
	if objectStringField(meta, "uid") == "" || objectStringField(meta, "resourceVersion") == "" ||
		(want["uid"] != nil && meta["uid"] != want["uid"]) {
		return false
	}
	have, need := objectStringMapValue(meta["labels"]), objectStringMapValue(want["labels"])
	if need[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue ||
		need[runtime.FugueLabelTenantID] == "" || need[runtime.FugueLabelAppID] == "" {
		return false
	}
	for _, key := range []string{runtime.FugueLabelManagedBy, runtime.FugueLabelTenantID, runtime.FugueLabelAppID,
		runtime.FugueLabelOwnerAppID, runtime.FugueLabelAppReleaseID, runtime.FugueLabelAppReleaseRole,
		runtime.FugueLabelAppWorkload, runtime.FugueLabelFenceEpoch} {
		if have[key] != need[key] {
			return false
		}
	}
	return true
}

// A malformed new selector is also FieldValueInvalid. Only an actual
// change between two well-formed, app-scoped selectors allows recreation.
func deploymentSelectorChanged(live, desired map[string]any) bool {
	for _, obj := range []map[string]any{live, desired} {
		selector := objectMapValue(nestedObjectValue(obj, "spec", "selector"))
		labels := objectStringMapValue(selector["matchLabels"])
		meta := objectStringMapValue(nestedObjectValue(obj, "metadata", "labels"))
		template := objectStringMapValue(nestedObjectValue(obj, "spec", "template", "metadata", "labels"))
		if len(selector) != 1 || labels[runtime.FugueLabelAppID] == "" || labels[runtime.FugueLabelTenantID] == "" ||
			labels[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue {
			return false
		}
		for key, value := range labels {
			if key == "" || value == "" || template[key] != value {
				return false
			}
			if key != runtime.FugueLabelProjectID && meta[key] != "" && meta[key] != value {
				return false
			}
		}
	}
	return !normalizedKubeValueEqual(nestedObjectValue(live, "spec", "selector"), nestedObjectValue(desired, "spec", "selector"))
}

var missingMount = regexp.MustCompile(`^spec\.template\.spec\.(containers|initContainers)\[([0-9]+)\]\.volumeMounts\[([0-9]+)\]\.name$`)

func staleAppFileMounts(causes []kubestatus.Cause, live, desired map[string]any) bool {
	if len(causes) == 0 || len(deploymentVolumeReferenceRemoveOps(desired, runtime.AppFilesVolumeName)) != 0 {
		return false
	}
	spec, _ := nestedMap(live, "spec", "template", "spec")
	for _, cause := range causes {
		field := missingMount.FindStringSubmatch(cause.Field)
		if cause.Reason != "FieldValueNotFound" || field == nil {
			return false
		}
		c, err := strconv.Atoi(field[2])
		containers := mapSlice(spec[field[1]])
		if err != nil || c >= len(containers) {
			return false
		}
		m, err := strconv.Atoi(field[3])
		mounts := mapSlice(containers[c]["volumeMounts"])
		if err != nil || m >= len(mounts) || mounts[m]["name"] != runtime.AppFilesVolumeName {
			return false
		}
	}
	return true
}

func (c *kubeClient) repairDeployment(ctx context.Context, path string, desired map[string]any, out any, rejected error) error {
	name, ns := objectNameAndNamespace(c.namespace, desired)
	causes := deploymentCauses(rejected, path, name)
	selector := selectorRejected(causes)
	if !selector {
		if len(causes) == 0 || causes[0].Reason != "FieldValueNotFound" || !missingMount.MatchString(causes[0].Field) {
			return rejected
		}
		if deploymentRequiresZeroDowntimeForApply(ctx, desired) {
			return fmt.Errorf("refusing destructive deployment volume repair because zero downtime is required: %w", rejected)
		}
	}
	live, found, err := c.getRawObject(ctx, path)
	if err != nil {
		return fmt.Errorf("observe rejected Deployment: %w", err)
	}
	if !found || !ownedDeployment(live, desired, c.namespace) {
		return rejected
	}
	meta := objectMapField(live, "metadata")
	uid, version := objectStringField(meta, "uid"), objectStringField(meta, "resourceVersion")
	if selector && preserveMovedProjectDeploymentSelectorFromLive(live, desired) {
		return c.applyObservedDeployment(ctx, path, desired, out, uid, version)
	}
	if deploymentRequiresZeroDowntimeForApply(ctx, desired) || deploymentRequiresZeroDowntimeForApply(ctx, live) {
		return fmt.Errorf("refusing deployment delete/recreate or volume repair because zero downtime is required: %w", rejected)
	}
	if !selector {
		if !staleAppFileMounts(causes, live, desired) {
			return rejected
		}
		ops := []map[string]string{
			{"op": "test", "path": "/metadata/uid", "value": uid},
			{"op": "test", "path": "/metadata/resourceVersion", "value": version},
		}
		ops = append(ops, deploymentVolumeReferenceRemoveOps(live, runtime.AppFilesVolumeName)...)
		var cleaned kubeDeployment
		if _, err := c.doRequest(ctx, http.MethodPatch, path, "application/json-patch+json", ops, &cleaned); err != nil {
			return fmt.Errorf("remove stale app file references: %w", err)
		}
		if cleaned.Metadata.UID != uid || cleaned.Metadata.ResourceVersion == "" {
			return errKubeConflict
		}
		return c.applyObservedDeployment(ctx, path, desired, out, uid, cleaned.Metadata.ResourceVersion)
	}
	if !deploymentSelectorChanged(live, desired) {
		return rejected
	}
	if err := c.deleteObjectWithUID(ctx, path, uid, version); err != nil {
		return err
	}
	if err := c.waitForDeploymentDeleted(ctx, ns, name, uid); err != nil {
		return err
	}
	// Create only. An intervening same-name replacement must win the race.
	fresh := normalizeKubeMap(desired)
	delete(objectMapField(fresh, "metadata"), "uid")
	delete(objectMapField(fresh, "metadata"), "resourceVersion")
	_, err = c.doJSON(ctx, http.MethodPost, deploymentCollectionAPIPath(ns), fresh, out)
	return err
}

func (c *kubeClient) applyObservedDeployment(ctx context.Context, path string, desired map[string]any, out any, uid, rv string) error {
	pinned := normalizeKubeMap(desired)
	meta := objectMapField(pinned, "metadata")
	meta["uid"], meta["resourceVersion"] = uid, rv
	return c.applyObjectAtPathWithRetry(ctx, path, pinned, out)
}
