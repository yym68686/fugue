package api

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/kubestatus"
	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (s *Server) checkAccountPlacement(ctx context.Context, c sc.AccountChange, confirm bool) error {
	rt, err := s.store.GetRuntime(c.Runtime)
	if err != nil {
		return err
	}
	if rt.Type != model.RuntimeTypeManagedShared || rt.AccessMode != model.RuntimeAccessModePlatformShared || rt.Status != model.RuntimeStatusActive {
		return sc.AccountUnavailable("workspace storage requires an active managed shared runtime")
	}
	factory := s.newClusterNodeClient
	if factory == nil {
		factory = newClusterNodeClient
	}
	client, err := factory()
	if err != nil {
		return sc.AccountUnavailable("cannot verify the managed cluster")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return client.verifyAccountLocation(ctx, c, runtime.SchedulingForRuntime(rt), confirm)
}

func (client *clusterNodeClient) verifyAccountLocation(ctx context.Context, c sc.AccountChange, scheduling runtime.SchedulingConstraints, confirm bool) error {
	var node corev1.Node
	if err := client.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(c.Node), &node); err != nil || !accountNodeReady(node, c, scheduling) {
		return sc.Reject("storage_account_placement_unavailable", "the selected storage location is unavailable for this runtime", "verify the node identity, placement and readiness")
	}
	var class storagev1.StorageClass
	b := sc.Binding{Placement: sc.Placement{Class: sc.AccountClass}}
	if err := client.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/storageclasses/"+sc.AccountClass, &class); err != nil || storagekube.ValidateClass(class, b) != nil {
		return sc.AccountUnavailable("the cluster does not provide the verified workspace storage class")
	}
	// Growing a quota never creates a PVC.
	if c.Previous != 0 {
		return nil
	}
	// Unlike an existing workspace, an unused tenant may not yet have a
	// namespace. In preview only dry-run the ordinary namespace request.
	// On approval prepare the namespace, then enforce its real volume policy
	// before accepting an order. Never change an existing namespace.
	ns := runtime.NamespaceForTenant(c.Tenant)
	var current corev1.Namespace
	err := client.doJSON(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(ns), &current)
	if kubestatus.Code(err) == http.StatusNotFound {
		path := "/api/v1/namespaces"
		if !confirm {
			path += "?dryRun=All"
		}
		req := corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: ns}}
		err = client.doJSONWithBody(ctx, http.MethodPost, path, &req, &current)
		if err == nil && current.Name == ns && !confirm {
			return nil
		}
		if confirm && kubestatus.Code(err) == http.StatusConflict {
			return client.dryRunAccountClaim(ctx, c.Tenant)
		}
	}
	if err != nil || current.Name != ns || current.DeletionTimestamp != nil {
		return sc.AccountUnavailable("cannot verify the workspace namespace")
	}
	return client.dryRunAccountClaim(ctx, c.Tenant)
}

func accountNodeReady(n corev1.Node, c sc.AccountChange, scheduling runtime.SchedulingConstraints) bool {
	if c.NodeUID == "" || string(n.UID) != c.NodeUID || n.Name != c.Node || n.Labels[corev1.LabelHostname] != c.Node || n.DeletionTimestamp != nil || n.Spec.Unschedulable {
		return false
	}
	for k, v := range scheduling.NodeSelector {
		if n.Labels[k] != v {
			return false
		}
	}
	for _, taint := range n.Spec.Taints {
		if taint.Effect != corev1.TaintEffectNoSchedule && taint.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		allowed := false
		for _, t := range scheduling.Tolerations {
			tol := corev1.Toleration{Key: t.Key, Operator: corev1.TolerationOperator(t.Operator), Value: t.Value, Effect: corev1.TaintEffect(t.Effect)}
			if tol.ToleratesTaint(&taint) {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	ready := false
	for _, cond := range n.Status.Conditions {
		switch cond.Type {
		case corev1.NodeReady:
			ready = cond.Status == corev1.ConditionTrue
		case corev1.NodeDiskPressure, corev1.NodeMemoryPressure, corev1.NodePIDPressure, corev1.NodeNetworkUnavailable:
			if cond.Status != corev1.ConditionFalse {
				return false
			}
		}
	}
	return ready
}

// Admission evaluates LimitRange, ResourceQuota (including counts), RBAC and
// the controller's claim policy. Never retry this call as a real create.
func (client *clusterNodeClient) dryRunAccountClaim(ctx context.Context, tenant string) error {
	ns := runtime.NamespaceForTenant(tenant)
	id := model.NewID("vol")
	name := "capacity-vol-a3-" + sc.Digest([]any{id, 1})[:32]
	class := sc.AccountClass
	req := corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{
			"fugue.pro/capacity-volume": id, "fugue.pro/capacity-generation": "1",
			runtime.FugueLabelAccountClaim: name, runtime.FugueLabelTenantID: tenant,
		}},
		Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: &class, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(model.AccountMemberPVCSize)}}},
	}
	var pvc corev1.PersistentVolumeClaim
	path := "/api/v1/namespaces/" + url.PathEscape(ns) + "/persistentvolumeclaims?dryRun=All"
	if err := client.doJSONWithBody(ctx, http.MethodPost, path, &req, &pvc); err != nil ||
		pvc.Namespace != ns || pvc.Name != name || pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != class ||
		pvc.Spec.Resources.Requests.Storage().CmpInt64(sc.AccountRequestBytes) != 0 || pvc.Spec.VolumeName != "" || pvc.Spec.DataSource != nil || pvc.Spec.DataSourceRef != nil ||
		pvc.Spec.Selector != nil || pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem ||
		len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce || pvc.Labels[runtime.FugueLabelAccountClaim] != name {
		return sc.Reject("storage_pvc_forbidden", "the workspace cannot admit a new application volume", "check the workspace namespace, quotas, limits and storage policies")
	}
	return nil
}
