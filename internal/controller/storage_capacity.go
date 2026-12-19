package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"sigs.k8s.io/yaml"
)

const (
	capacityVolumeLabel     = "fugue.pro/capacity-volume"
	capacityGenerationLabel = "fugue.pro/capacity-generation"
	capacityBasePath        = "/var/lib/fugue/pools/elastic/volumes/"
)

func pinStorageScheduling(app model.App, p sc.Policy, base runtime.SchedulingConstraints) (runtime.SchedulingConstraints, error) {
	if app.Spec.RuntimeID != p.Runtime || app.TenantID != p.Tenant || p.Node == "" {
		return base, sc.RevisionChanged()
	}
	base = cloneControllerSchedulingConstraints(base)
	if base.NodeSelector == nil {
		base.NodeSelector = map[string]string{}
	}
	if selected := base.NodeSelector[kubeHostnameLabelKey]; selected != "" && selected != p.Node {
		return base, sc.RevisionChanged()
	}
	base.NodeSelector[kubeHostnameLabelKey] = p.Node
	return base, nil
}

func capacityNode(ctx context.Context, c *kubeClient, policy sc.Policy, scheduling runtime.SchedulingConstraints) (kubeNode, error) {
	var node kubeNode
	if _, err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(policy.Node), nil, &node); err != nil {
		return node, err
	}
	if node.Metadata.UID != policy.NodeUID || node.Metadata.Name != policy.Node || scheduling.NodeSelector[kubeHostnameLabelKey] != policy.Node ||
		!nodeLabelsMatchSelector(node.Metadata.Labels, scheduling.NodeSelector) || !kubeNodeReady(node) || node.Spec.Unschedulable ||
		kubeNodeConditionTrue(node.Status.Conditions, "DiskPressure") || !kubeTaintsTolerated(node.Spec.Taints, scheduling.Tolerations) {
		return node, fmt.Errorf("enrolled storage node identity, readiness or placement changed")
	}
	return node, nil
}

func capacityBindingFor(app model.App, pool sc.Pool, opID string) (sc.Binding, error) {
	ps := app.Spec.PersistentStorage
	if ps == nil || app.TenantID != pool.Policy.Tenant || app.Spec.RuntimeID != pool.Policy.Runtime || app.Spec.Replicas > 1 {
		return sc.Binding{}, sc.RevisionChanged()
	}
	a, err := sc.Parse(sc.Spec{Size: ps.StorageSize, Reservation: ps.StorageReservation})
	if err != nil {
		return sc.Binding{}, err
	}
	for _, b := range pool.Bindings {
		if b.AppID != app.ID || b.Claim != runtime.PersistentStoragePVCName(app, *ps) || a != b.Amount() || b.Class() != ps.StorageClassName {
			continue
		}
		if opID == "" && b.State == "preparing" && b.Generation == 1 && b.Operation != "" {
			if _, active := pool.Active(app.ID); !active {
				return b, nil
			}
		}
		if opID == "" && b.State == "active" || opID != "" && b.State == "preparing" && b.Operation == opID {
			return b, nil
		}
	}
	return sc.Binding{}, sc.RevisionChanged()
}

func capacityIdentity(app model.App, b sc.Binding) map[string]string {
	labels := movableRWOAppLabels(app)
	labels[capacityVolumeLabel] = b.ID
	labels[capacityGenerationLabel] = strconv.FormatInt(b.Generation, 10)
	return labels
}

func checkCapacityPVC(pvc corev1.PersistentVolumeClaim, app model.App, b sc.Binding, node string) error {
	if pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Name != b.Claim || pvc.Namespace != runtime.NamespaceForTenant(app.TenantID) ||
		b.PVC != "" && b.PVC != string(pvc.UID) || pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != b.Class() ||
		pvc.Spec.Resources.Requests.Storage().CmpInt64(b.Limit) != 0 || len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce ||
		len(pvc.OwnerReferences) > 0 || pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return sc.RevisionChanged()
	}
	if selected := pvc.Annotations[pvcSelectedNodeAnnotation]; selected != "" && selected != node {
		return sc.RevisionChanged()
	}
	labels := capacityIdentity(app, b)
	for _, k := range []string{runtime.FugueLabelAppID, runtime.FugueLabelTenantID, capacityVolumeLabel, capacityGenerationLabel} {
		if labels[k] == "" || labels[k] != pvc.Labels[k] {
			return sc.RevisionChanged()
		}
	}
	return nil
}

func checkCapacityPV(pvc corev1.PersistentVolumeClaim, pv corev1.PersistentVolume, node kubeNode, b sc.Binding) error {
	ref := pv.Spec.ClaimRef
	affinity := pv.Spec.NodeAffinity
	if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" || pvc.Status.Capacity.Storage().CmpInt64(b.Limit) < 0 ||
		pv.Name != pvc.Spec.VolumeName || pv.UID == "" || b.PV != "" && string(pv.UID) != b.PV || pv.DeletionTimestamp != nil ||
		pv.Status.Phase != corev1.VolumeBound || pv.Spec.StorageClassName != b.Class() || pv.Spec.Capacity.Storage().CmpInt64(b.Limit) < 0 ||
		pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || ref == nil || ref.UID != pvc.UID || ref.Namespace != pvc.Namespace || ref.Name != pvc.Name ||
		affinity == nil || affinity.Required == nil || !storageNodeSelectorMatches(node, *affinity.Required) {
		return sc.RevisionChanged()
	}
	handle := "pvc-" + string(pvc.UID)
	if b.Reserved == 0 {
		if pv.Spec.Local == nil || pv.Spec.Local.Path != capacityPath(b)+handle {
			return sc.RevisionChanged()
		}
	} else if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != "local.csi.openebs.io" || pv.Spec.CSI.VolumeHandle != handle {
		return sc.RevisionChanged()
	}
	return nil
}

func (s *Service) ensureCapacityClaim(ctx context.Context, c *kubeClient, app model.App, scheduling runtime.SchedulingConstraints, opID string) (sc.Binding, error) {
	pool, err := s.Store.AppStoragePool(ctx, app)
	if err != nil {
		return sc.Binding{}, err
	}
	b, err := capacityBindingFor(app, pool, opID)
	if err != nil {
		return b, err
	}
	if pool.Node != nil && b.Placement.Domain == "" {
		selected := scheduling.NodeSelector[kubeHostnameLabelKey]
		if selected == "" {
			return b, sc.RevisionChanged()
		}
		choices, err := s.Store.StoragePlacementCandidates(ctx, app, b)
		if err != nil {
			return b, err
		}
		var chosen sc.Policy
		for _, p := range choices {
			if p.Device.Node == selected {
				chosen = p.LegacyPolicy()
				break
			}
		}
		if chosen.Node == "" {
			return b, sc.RevisionChanged()
		}
		if _, err = capacityNode(ctx, c, chosen, scheduling); err != nil {
			return b, err
		}
		if err = s.Store.AssignStorage(ctx, app, b, selected, chosen.NodeUID); err != nil {
			return b, err
		}
		pool, err = s.Store.AppStoragePool(ctx, app)
		if err != nil {
			return b, err
		}
		b, err = capacityBindingFor(app, pool, opID)
		if err != nil {
			return b, err
		}
	}
	node, err := capacityNode(ctx, c, pool.Policy, scheduling)
	if err != nil {
		return b, err
	}
	ns := runtime.NamespaceForTenant(app.TenantID)
	collection := "/api/v1/namespaces/" + url.PathEscape(ns) + "/persistentvolumeclaims"
	path := collection + "/" + url.PathEscape(b.Claim)
	var pvc corev1.PersistentVolumeClaim
	status, err := c.doJSON(ctx, http.MethodGet, path, nil, &pvc)
	if err != nil && status != http.StatusNotFound {
		return b, err
	}
	if status == http.StatusNotFound && b.PVC != "" {
		return b, fmt.Errorf("recorded PVC is missing, refusing to provision empty storage")
	}
	if b.PV == "" {
		if err := checkCapacityClass(ctx, c, b); err != nil {
			return b, err
		}
		if status == http.StatusNotFound {
			if _, err = s.Store.RecordStorageClaim(ctx, app.TenantID, b, "", ""); err != nil {
				return b, err
			}
			obj := buildMovableRWOTargetPVC(ns, app, b.Claim)
			obj["metadata"].(map[string]any)["labels"] = capacityIdentity(app, b)
			status, err = c.doJSON(ctx, http.MethodPost, collection, obj, &pvc)
			if status == http.StatusConflict {
				_, err = c.doJSON(ctx, http.MethodGet, path, nil, &pvc)
			}
			if status == http.StatusForbidden {
				return b, sc.Reject("storage_pvc_forbidden", "Kubernetes denied the PVC request", "check namespace ResourceQuota, StorageClass policy and controller permissions")
			}
			if err != nil {
				return b, fmt.Errorf("create capacity PVC: %w", err)
			}
		}
		if err := checkCapacityPVC(pvc, app, b, pool.Policy.Node); err != nil {
			return b, err
		}
		b, err = s.Store.RecordStorageClaim(ctx, app.TenantID, b, string(pvc.UID), "")
		if err != nil {
			return b, err
		}
		// Only the read-only platform consumer may trigger WaitForFirstConsumer.
		if err := prepareCapacityMount(ctx, c, app, b, scheduling); err != nil {
			return b, err
		}
		if _, err = c.doJSON(ctx, http.MethodGet, path, nil, &pvc); err != nil {
			return b, err
		}
	}
	if err := checkCapacityPVC(pvc, app, b, pool.Policy.Node); err != nil {
		return b, err
	}
	if pvc.Spec.VolumeName == "" {
		return b, sc.RevisionChanged()
	}
	var pv corev1.PersistentVolume
	if _, err = c.doJSON(ctx, http.MethodGet, "/api/v1/persistentvolumes/"+url.PathEscape(pvc.Spec.VolumeName), nil, &pv); err != nil {
		return b, err
	}
	if err := checkCapacityPV(pvc, pv, node, b); err != nil {
		return b, err
	}
	if b.PV != "" {
		_, err = pool.VerifyBinding(b, time.Now().UTC())
		return b, err
	}
	wait, cancel := context.WithTimeout(ctx, 2*sc.FreshFor)
	defer cancel()
	for {
		verified, err := s.Store.RecordStorageClaim(wait, app.TenantID, b, string(pvc.UID), string(pv.UID))
		var blocker *sc.Blocker
		if !errors.As(err, &blocker) || blocker.Code != "storage_evidence_stale" {
			return verified, err
		}
		select {
		case <-wait.Done():
			return b, fmt.Errorf("waiting for verified physical allocation or project limits: %w", err)
		case <-time.After(3 * time.Second):
		}
	}
}

func capacityPath(b sc.Binding) string {
	if b.Class() == sc.NodeElasticClass {
		return sc.NodeRoot + "/"
	}
	return capacityBasePath
}

func checkCapacityClass(ctx context.Context, c *kubeClient, b sc.Binding) error {
	var class storagev1.StorageClass
	name := b.Class()
	if _, err := c.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/storageclasses/"+url.PathEscape(name), nil, &class); err != nil {
		return err
	}
	if class.Name != name || class.ReclaimPolicy == nil || *class.ReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		class.VolumeBindingMode == nil || *class.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer {
		return sc.RevisionChanged()
	}
	if b.Reserved == 0 {
		var entries []struct {
			Name    string            `json:"name"`
			Value   string            `json:"value"`
			Enabled string            `json:"enabled"`
			Data    map[string]string `json:"data"`
		}
		if err := yaml.Unmarshal([]byte(class.Annotations["cas.openebs.io/config"]), &entries); err != nil {
			return err
		}
		valid := map[string]bool{}
		for _, entry := range entries {
			switch entry.Name {
			case "StorageType":
				valid[entry.Name] = entry.Value == "hostpath"
			case "BasePath":
				valid[entry.Name] = entry.Value+"/" == capacityPath(b)
			case "EXT4Quota":
				valid[entry.Name] = entry.Enabled == "true" && entry.Data["hardLimitGrace"] == "0%" && entry.Data["softLimitGrace"] == "0%"
			}
		}
		if name == sc.NodeElasticClass {
			if len(entries) != 2 || class.AllowVolumeExpansion != nil && *class.AllowVolumeExpansion {
				return sc.RevisionChanged()
			}
		} else if !valid["EXT4Quota"] {
			return sc.RevisionChanged()
		}
		if class.Provisioner != "openebs.io/local" || !valid["BasePath"] || !valid["StorageType"] {
			return sc.RevisionChanged()
		}
	} else if class.Provisioner != "local.csi.openebs.io" || class.Parameters["thinProvision"] != "no" || class.Parameters["storage"] != "lvm" || name == sc.NodeFullClass && (class.Parameters["volgroup"] != sc.NodeVG || class.AllowVolumeExpansion != nil && *class.AllowVolumeExpansion) {
		return sc.RevisionChanged()
	}
	return nil
}
