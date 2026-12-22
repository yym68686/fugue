package controller

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"regexp"

	"fugue/internal/controller/internal/releasesecrets"
	"fugue/internal/kubestatus"
	"fugue/internal/runtime"
)

// Only the Deployment's file volumes authorize replacement. Never infer
// ownership from a Secret name, or from a Kubernetes rejection.
type fileProjection struct {
	volume map[string]any
	labels map[string]string
}

type fileProjections map[string]fileProjection

func appFileProjections(objects []map[string]any) (fileProjections, error) {
	files := make(fileProjections)
	for _, dep := range objects {
		if !isDeploymentObject(dep) {
			continue
		}
		meta := objectMapField(dep, "metadata")
		ns := objectStringField(meta, "namespace")
		labels := objectStringMapValue(meta["labels"])
		for _, vol := range mapSlice(nestedObjectValue(dep, "spec", "template", "spec", "volumes")) {
			name := releasesecrets.FileSecretName(vol)
			if name == "" {
				continue
			}
			key := ns + "/" + name
			if _, ok := files[key]; ok {
				return nil, fmt.Errorf("ambiguous app file Secret projection %s", key)
			}
			files[key] = fileProjection{volume: vol, labels: labels}
		}
	}
	return files, nil
}

func (c *kubeClient) applyChildObject(ctx context.Context, obj map[string]any, files fileProjections) error {
	if obj["apiVersion"] == "v1" && obj["kind"] == "Secret" {
		name, ns := objectNameAndNamespace(c.namespace, obj)
		if projection, ok := files[ns+"/"+name]; ok {
			return c.applyAppFileSecret(ctx, obj, projection)
		}
	}
	return c.applyObject(ctx, obj, nil)
}

func (p fileProjection) owns(obj map[string]any) bool {
	meta := objectMapField(obj, "metadata")
	labels := objectStringMapValue(meta["labels"])
	if obj["type"] != "Opaque" || !appWorkloadOwnerMatches(meta, p.labels) {
		return false
	}
	if labels[runtime.FugueLabelBackingServiceType] != "" || labels[runtime.FugueLabelBackingServiceID] != "" {
		return false
	}
	return labels[runtime.FugueLabelOwnerAppID] == p.labels[runtime.FugueLabelAppID] &&
		labels[runtime.FugueLabelAppReleaseID] == p.labels[runtime.FugueLabelAppReleaseID]
}

var fileItemKey = regexp.MustCompile(`^file-(0|[1-9][0-9]*)$`)

// Kubernetes validation errors can echo submitted data. Keep the structured
// status for the reconciler without including the server's response body.
func fileSecretError(err error) error {
	status := kubestatus.Code(err)
	if status == 0 {
		return err
	}
	return kubestatus.New(status, fmt.Errorf("app file Secret request failed (status %d)", status))
}

// Moving an item to the next chunk must remove its old bytes in the same
// write. Server-side apply of write-only stringData leaves those bytes
// unowned. Even a first apply of data cannot prune them. Update the observed
// object with its UID and resourceVersion, or create it if absent. Let the
// outer reconcile re-read desired state on conflict.
func (c *kubeClient) applyAppFileSecret(ctx context.Context, desired map[string]any, p fileProjection) error {
	meta := objectMapField(desired, "metadata")
	ns, name := objectStringField(meta, "namespace"), objectStringField(meta, "name")
	files := objectStringMapValue(desired["stringData"])
	if ns == "" || name == "" || !p.owns(desired) {
		return fmt.Errorf("missing app file Secret identity")
	}
	if len(files) == 0 || desired["data"] != nil || !releasesecrets.FileVolumeMatches(p.volume, name, files) {
		return fmt.Errorf("app file Secret %s/%s differs from rendered projection", ns, name)
	}
	for key := range files {
		if !fileItemKey.MatchString(key) {
			return fmt.Errorf("unexpected app file key in Secret %s/%s", ns, name)
		}
	}
	collection := "/api/v1/namespaces/" + url.PathEscape(ns) + "/secrets"
	path := collection + "/" + url.PathEscape(name)
	live, found, err := c.getRawObject(ctx, path)
	if err != nil {
		return fileSecretError(err)
	}
	if !found {
		c.recordWrite(ctx, "create_attempted", desired)
		_, err = c.doRequest(ctx, http.MethodPost, collection, "application/json", desired, nil)
		return fileSecretError(err)
	}
	current := objectMapField(live, "metadata")
	if current["name"] != name || current["namespace"] != ns || !p.owns(live) {
		return fmt.Errorf("resource_ownership_conflict: refusing to replace app file Secret %s/%s", ns, name)
	}
	if current["deletionTimestamp"] != nil || objectStringField(current, "uid") == "" || objectStringField(current, "resourceVersion") == "" {
		return errKubeConflict
	}
	data := credentialSecretData(desired)
	// Entries outside the generated file index belong to their own writers.
	old := objectMapField(live, "data")
	for k, v := range old {
		if !fileItemKey.MatchString(k) {
			data[k] = v
		}
	}
	changed := !reflect.DeepEqual(data, old)
	for _, k := range []string{"labels", "annotations"} {
		wanted := objectStringMapValue(meta[k])
		if len(wanted) == 0 {
			continue
		}
		have := objectStringMapValue(current[k])
		merged := maps.Clone(have)
		if merged == nil {
			merged = map[string]string{}
		}
		maps.Copy(merged, wanted)
		if !maps.Equal(merged, have) {
			current[k] = merged
			changed = true
		}
	}
	if refs := meta["ownerReferences"]; !normalizedKubeValueEqual(current["ownerReferences"], refs) {
		if len(mapSlice(current["ownerReferences"])) != 0 {
			return fmt.Errorf("app file Secret %s/%s has a different owner reference", ns, name)
		}
		current["ownerReferences"] = refs
		changed = true
	}
	if !changed {
		c.recordWrite(ctx, "apply_skipped_noop", desired)
		return nil
	}
	live["data"] = data
	c.recordWrite(ctx, "apply_attempted", desired)
	_, err = c.doRequest(ctx, http.MethodPut, path, "application/json", live, nil)
	return fileSecretError(err)
}
