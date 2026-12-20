package backupworker

import (
	"context"
	"net/url"

	"fugue/internal/runtime"
	corev1 "k8s.io/api/core/v1"
)

// Resolve a CNPG-managed data set with the worker's existing PVC list and
// PV get permissions. Listing only the "primary" label would miss WAL and
// tablespace claims. A second data PVC for a different replica is allowed.
type postgresSource struct {
	clusterUID, instance, claimUID, pvUID, volume, class string
}

func postgresVolume(ctx context.Context, c LonghornClient, ns, cluster string) (postgresSource, error) {
	var src postgresSource
	if !longhornRecoveryResourceName.MatchString(cluster) {
		return src, sourceUnverified()
	}
	var claims corev1.PersistentVolumeClaimList
	query := url.Values{"labelSelector": {"cnpg.io/cluster=" + cluster}, "limit": {"64"}}
	if err := c.GetJSON(ctx, "/api/v1/namespaces/"+url.PathEscape(ns)+"/persistentvolumeclaims?"+query.Encode(), &claims); err != nil ||
		claims.Continue != "" || len(claims.Items) == 0 {
		return src, sourceUnverified()
	}
	var primary *corev1.PersistentVolumeClaim
	seen := map[string]bool{}
	for i := range claims.Items {
		pvc := &claims.Items[i]
		labels := pvc.Labels
		instance := labels["cnpg.io/instanceName"]
		if pvc.UID == "" || pvc.Namespace != ns || pvc.DeletionTimestamp != nil || pvc.Name != instance || instance == "" || seen[instance] ||
			labels["cnpg.io/cluster"] != cluster || labels["cnpg.io/pvcRole"] != "PG_DATA" {
			return src, sourceUnverified()
		}
		seen[instance] = true
		uid := ""
		for _, ref := range pvc.OwnerReferences {
			if ref.Kind == "Cluster" && ref.Name == cluster && ref.APIVersion == runtime.CloudNativePGAPIVersion {
				uid = string(ref.UID)
			}
		}
		if uid == "" || src.clusterUID != "" && src.clusterUID != uid {
			return src, sourceUnverified()
		}
		src.clusterUID = uid
		switch labels["cnpg.io/instanceRole"] {
		case "primary":
			if primary != nil {
				return src, sourceUnverified()
			}
			primary = pvc
		case "replica":
		default:
			return src, sourceUnverified()
		}
	}
	if primary == nil || primary.Spec.VolumeName == "" || primary.Status.Phase != corev1.ClaimBound || primary.Spec.StorageClassName == nil {
		return src, sourceUnverified()
	}
	var pv corev1.PersistentVolume
	if err := c.GetJSON(ctx, "/api/v1/persistentvolumes/"+url.PathEscape(primary.Spec.VolumeName), &pv); err != nil {
		return src, sourceUnverified()
	}
	ref, csi := pv.Spec.ClaimRef, pv.Spec.CSI
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Name != primary.Spec.VolumeName || pv.Status.Phase != corev1.VolumeBound ||
		ref == nil || ref.Name != primary.Name || ref.UID != primary.UID || ref.Namespace != ns ||
		csi == nil || csi.Driver != "driver.longhorn.io" || !longhornRecoveryResourceName.MatchString(csi.VolumeHandle) ||
		pv.Spec.StorageClassName != *primary.Spec.StorageClassName {
		return src, sourceUnverified()
	}
	src.claimUID, src.pvUID, src.volume, src.instance, src.class = string(primary.UID), string(pv.UID), csi.VolumeHandle, primary.Name, pv.Spec.StorageClassName
	return src, nil
}

func (p postgresSource) stable(ctx context.Context, c LonghornClient, ns, cluster string) error {
	current, err := postgresVolume(ctx, c, ns, cluster)
	if err != nil {
		return err
	}
	if current != p {
		return SourceChanged()
	}
	return nil
}
