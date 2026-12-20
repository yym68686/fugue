package backuprestore

import (
	"context"
	"reflect"
)

// The operator pre-provisions one dedicated namespace, a default-deny
// network policy and an immutable verifier image. The controller never
// creates a namespace, routes traffic or supplies an application secret.
func (e Environment) isolated(ctx context.Context) error {
	var ns, policies object
	if err := e.Cluster.GetJSON(ctx, "/api/v1/namespaces/"+e.Namespace, &ns); err != nil {
		return ErrIsolation
	}
	meta := nested(ns, "metadata")
	if meta["uid"] != e.NamespaceUID || meta["deletionTimestamp"] != nil || nested(meta, "labels")["fugue.pro/isolated-restore"] != "true" {
		return ErrIsolation
	}
	if err := e.Cluster.GetJSON(ctx, "/apis/networking.k8s.io/v1/namespaces/"+e.Namespace+"/networkpolicies?limit=2", &policies); err != nil {
		return ErrIsolation
	}
	items, _ := policies["items"].([]any)
	if len(items) != 1 || nested(policies, "metadata")["continue"] != nil && nested(policies, "metadata")["continue"] != "" {
		return ErrIsolation
	}
	policy, _ := items[0].(object)
	spec := nested(policy, "spec")
	types, _ := spec["policyTypes"].([]any)
	ingress, egress := false, false
	for _, t := range types {
		ingress = ingress || t == "Ingress"
		egress = egress || t == "Egress"
	}
	if !ingress || !egress || nested(policy, "metadata")["deletionTimestamp"] != nil ||
		nested(spec, "podSelector") == nil || len(nested(spec, "podSelector")) != 0 ||
		spec["ingress"] != nil || spec["egress"] != nil {
		return ErrIsolation
	}
	return nil
}

func (e Environment) objects(c *Claim) []resource {
	owner := digest(c.Run.ID, c.Run.PlanID, c.Run.ArtifactID, c.Plan.PlanDigest)[:32]
	name := "drill-" + owner
	labels := object{"fugue.pro/drill": owner}
	api := "/api/v1/namespaces/" + e.Namespace
	makeResource := func(path, version, kind, namespace string, spec object) resource {
		meta := object{"name": name, "labels": labels}
		if namespace != "" {
			meta["namespace"] = namespace
		}
		return resource{path, name, object{"apiVersion": version, "kind": kind, "metadata": meta, "spec": spec}}
	}
	proof := c.Receipt.Proof
	size := number(c.Artifact.LogicalBytes)
	m := c.Artifact.Manifest.Metadata
	volume := makeResource("/apis/longhorn.io/v1beta2/namespaces/"+e.LonghornNamespace+"/volumes", "longhorn.io/v1beta2", "Volume", e.LonghornNamespace, object{
		"size": size, "fromBackup": m["longhorn_backup_url"], "backupTargetName": m["backup_target_name"],
		"frontend": "blockdev", "dataEngine": "v1", "numberOfReplicas": 1, "accessMode": "rwo",
	})
	pv := makeResource("/api/v1/persistentvolumes", "v1", "PersistentVolume", "", object{
		"volumeMode": "Block", "accessModes": []any{"ReadWriteOnce"}, "capacity": object{"storage": size},
		"storageClassName": "", "persistentVolumeReclaimPolicy": "Retain",
		"claimRef": object{"name": name, "namespace": e.Namespace},
		"csi":      object{"driver": "driver.longhorn.io", "volumeHandle": name, "readOnly": true},
	})
	pvc := makeResource(api+"/persistentvolumeclaims", "v1", "PersistentVolumeClaim", e.Namespace, object{
		"volumeName": name, "volumeMode": "Block", "accessModes": []any{"ReadWriteOnce"}, "storageClassName": "",
		"resources": object{"requests": object{"storage": size}},
	})
	verify := object{
		"name": "verify", "image": e.Image, "command": []any{"/usr/local/bin/fugue-controller"},
		"args":            []any{"--verify-recovery-blocks", size, number(proof.BlockSize), proof.Digest},
		"volumeDevices":   []any{object{"name": "recovery", "devicePath": "/dev/restore"}},
		"resources":       object{"requests": object{"cpu": "100m", "memory": "96Mi"}, "limits": object{"cpu": "1", "memory": "256Mi"}},
		"securityContext": object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []any{"ALL"}}},
	}
	pod := object{
		"restartPolicy": "Never", "automountServiceAccountToken": false, "enableServiceLinks": false,
		"securityContext": object{"seccompProfile": object{"type": "RuntimeDefault"}},
		"containers":      []any{verify},
		"volumes":         []any{object{"name": "recovery", "persistentVolumeClaim": object{"claimName": name, "readOnly": true}}},
	}
	job := makeResource("/apis/batch/v1/namespaces/"+e.Namespace+"/jobs", "batch/v1", "Job", e.Namespace, object{
		"activeDeadlineSeconds": 2700, "backoffLimit": 0,
		"template": object{"metadata": object{"labels": labels}, "spec": pod},
	})
	return []resource{volume, pv, pvc, job}
}

// Match ownership and the fields which determine where bytes come from
// and what will run. Never adopt a same-name replacement, including on GC.
func (r resource) matches(got object) bool {
	want := nested(r.body, "metadata")
	meta := nested(got, "metadata")
	if meta["name"] != r.name || meta["namespace"] != want["namespace"] || got["kind"] != r.body["kind"] ||
		nested(meta, "labels")["fugue.pro/drill"] != nested(want, "labels")["fugue.pro/drill"] {
		return false
	}
	spec := nested(got, "spec")
	expected := nested(r.body, "spec")
	switch r.body["kind"] {
	case "Volume":
		return spec["frontend"] == expected["frontend"] && spec["accessMode"] == expected["accessMode"] &&
			spec["dataEngine"] == expected["dataEngine"] && spec["size"] == expected["size"] && spec["fromBackup"] == expected["fromBackup"] &&
			spec["backupTargetName"] == expected["backupTargetName"]
	case "PersistentVolume":
		csi, ref := nested(spec, "csi"), nested(spec, "claimRef")
		return spec["persistentVolumeReclaimPolicy"] == "Retain" && spec["volumeMode"] == "Block" &&
			csi["volumeHandle"] == r.name && csi["driver"] == "driver.longhorn.io" && csi["readOnly"] == true &&
			ref["namespace"] == nested(expected, "claimRef")["namespace"] && ref["name"] == r.name
	case "PersistentVolumeClaim":
		return spec["volumeMode"] == "Block" && spec["volumeName"] == r.name
	case "Job":
		pod := nested(nested(spec, "template"), "spec")
		base := nested(nested(expected, "template"), "spec")
		containers, _ := pod["containers"].([]any)
		if len(containers) != 1 || pod["automountServiceAccountToken"] != false || pod["initContainers"] != nil ||
			pod["hostNetwork"] == true || pod["hostIPC"] == true || pod["hostPID"] == true ||
			pod["enableServiceLinks"] != false || pod["restartPolicy"] != "Never" ||
			!reflect.DeepEqual(pod["securityContext"], base["securityContext"]) ||
			!reflect.DeepEqual(pod["volumes"], base["volumes"]) {
			return false
		}
		container, _ := containers[0].(object)
		desired := base["containers"].([]any)[0].(object)
		return container["env"] == nil && container["envFrom"] == nil && container["volumeMounts"] == nil && container["lifecycle"] == nil &&
			reflect.DeepEqual(container["securityContext"], desired["securityContext"]) &&
			container["image"] == desired["image"] && reflect.DeepEqual(container["command"], desired["command"]) &&
			reflect.DeepEqual(container["args"], desired["args"]) && reflect.DeepEqual(container["volumeDevices"], desired["volumeDevices"])
	}
	return false
}

func (e Environment) get(ctx context.Context, c *Claim, r resource) (object, error) {
	var current object
	if err := e.Cluster.GetJSON(ctx, r.path(), &current); err != nil {
		return nil, err
	}
	if !r.matches(current) {
		return nil, ErrOwnership
	}
	meta := nested(current, "metadata")
	uid, _ := meta["uid"].(string)
	version, _ := meta["resourceVersion"].(string)
	if uid == "" || version == "" || c.Receipt.UIDs[r.collection] != "" && c.Receipt.UIDs[r.collection] != uid {
		return nil, ErrOwnership
	}
	c.Receipt.UIDs[r.collection] = uid
	return current, nil
}

func (e Environment) ensure(ctx context.Context, c *Claim, r resource, guard Guard) (object, error) {
	got, err := e.get(ctx, c, r)
	if err == nil && nested(got, "metadata")["deletionTimestamp"] != nil {
		return nil, ErrOwnership
	}
	if !e.Cluster.IsNotFound(err) {
		return got, err
	}
	if c.Receipt.UIDs[r.collection] != "" {
		return nil, ErrOwnership
	}
	if err = guard(ctx); err != nil {
		return nil, err
	}
	var created object
	if err = e.Cluster.CreateJSON(ctx, r.collection, r.body, &created); err != nil {
		return nil, err
	}
	if !r.matches(created) {
		return nil, ErrOwnership
	}
	uid, _ := nested(created, "metadata")["uid"].(string)
	if uid == "" {
		return nil, ErrOwnership
	}
	c.Receipt.UIDs[r.collection] = uid
	return nil, ErrPending
}
