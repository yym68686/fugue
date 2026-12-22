package api

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"fugue/internal/store"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Apply the same placement and class checks on preview and confirmation.
// An emergency freeze, disabled policy or withdrawal needs no live cluster.
func (s *Server) checkRootPilot(ctx context.Context, policy sc.RuntimePolicy) error {
	pools, err := s.store.ListStorageNodePools(ctx, store.PoolFilter{Runtime: policy.Runtime, NodeUID: policy.RootNodeUID, State: "ready"})
	if err != nil {
		return err
	}
	if len(pools.Items) != 1 || pools.Items[0].Device.Root == nil {
		return sc.Detached()
	}
	rt, err := s.store.GetRuntime(policy.Runtime)
	if err != nil {
		return err
	}
	c, err := s.requireClusterNodeClient()
	if err != nil {
		return sc.Detached()
	}
	defer c.closeIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.verifyRootLocation(ctx, pools.Items[0].Device, runtime.SchedulingForRuntime(rt))
}

func (c *clusterNodeClient) verifyRootLocation(ctx context.Context, d sc.Device, scheduling runtime.SchedulingConstraints) error {
	var node corev1.Node
	if d.Root == nil || c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(d.Node), &node) != nil ||
		!storageNodeReady(node, d.Node, d.NodeUID, scheduling) || !d.Root.MatchesHost(node.Status.NodeInfo.SystemUUID) {
		return sc.Detached()
	}
	var class storagev1.StorageClass
	if c.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/storageclasses/"+sc.NodeElasticClass, &class) != nil ||
		storagekube.ValidateRootClass(class, d.Node) != nil {
		return sc.Reject("storage_class_unverified", "the directory storage class is unavailable or inconsistent", "verify the quota class and directory provisioner")
	}
	return nil
}

func (s *Server) handleAdminSetStorageDelegation(w http.ResponseWriter, r *http.Request) {
	actor, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var body store.StorageDelegation
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if httpx.DecodeJSON(r, &body) != nil || len(validation.IsDNS1123Subdomain(body.Device.Node)) != 0 {
		httpx.WriteError(w, 400, "invalid device delegation")
		return
	}
	if body.State == "approved" {
		c, err := s.requireClusterNodeClient()
		if err != nil {
			writeCapacityError(w, sc.Detached())
			return
		}
		defer c.closeIdleConnections()
		var node corev1.Node
		if c.doJSON(r.Context(), http.MethodGet, "/api/v1/nodes/"+url.PathEscape(body.Device.Node), &node) != nil || node.Name != body.Device.Node ||
			node.UID == "" || string(node.UID) != body.Device.NodeUID || !body.Device.Root.MatchesHost(node.Status.NodeInfo.SystemUUID) ||
			!storagekube.NodeAvailable(node) {
			writeCapacityError(w, sc.Detached())
			return
		}
	}
	result, err := s.store.SetStorageDelegation(r.Context(), r.PathValue("updater_id"), body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(actor, "storage.delegation."+result.State, "node_updater", result.Updater, body.Tenant, map[string]string{"device_digest": result.Digest, "review_digest": sc.Digest(body)})
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminSettleStorageAdoption(w http.ResponseWriter, r *http.Request) {
	actor, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var body store.AdoptionSettlement
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if httpx.DecodeJSON(r, &body) != nil || body.Validate() != nil {
		httpx.WriteError(w, 400, "invalid settlement confirmation")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	op := r.PathValue("operation_id")
	src, err := s.store.RetainedAdoptionSource(ctx, op, body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	c, err := s.requireClusterNodeClient()
	if err != nil {
		writeCapacityError(w, sc.Detached())
		return
	}
	defer c.closeIdleConnections()
	if !verifyLegacyDisposition(ctx, c, src, body.Stage == "baseline") {
		writeCapacityError(w, sc.Reject("storage_reclaim_unverified", "the source disposition, node identity or absence of writers is unverified", "inspect the exact legacy PV, attachments, claims and snapshots"))
		return
	}
	receipt, err := s.store.SettleStorageAdoption(ctx, op, body, src)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(actor, "storage.legacy."+receipt.State, "operation", op, "", map[string]string{"plan_digest": body.Digest, "evidence_digest": sc.Digest(body)})
	httpx.WriteJSON(w, 200, receipt)
}

// A missing object or a failed GET alone proves nothing. Require complete
// inventories with neither name reuse, handle aliases nor outstanding readers.
func verifyLegacyDisposition(ctx context.Context, c *clusterNodeClient, s sc.LegacySource, present bool) bool {
	var node corev1.Node
	var pods corev1.PodList
	var claims corev1.PersistentVolumeClaimList
	var pvs corev1.PersistentVolumeList
	var attachments storagev1.VolumeAttachmentList
	ns := "/api/v1/namespaces/" + url.PathEscape(s.Namespace)
	if c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/"+url.PathEscape(s.Node), &node) != nil || node.Name != s.Node || string(node.UID) != s.UID || !storagekube.NodeAvailable(node) ||
		c.doJSON(ctx, http.MethodGet, ns+"/pods", &pods) != nil || pods.Items == nil || pods.Continue != "" ||
		c.doJSON(ctx, http.MethodGet, ns+"/persistentvolumeclaims", &claims) != nil || claims.Items == nil || claims.Continue != "" ||
		c.doJSON(ctx, http.MethodGet, "/api/v1/persistentvolumes", &pvs) != nil || pvs.Items == nil || pvs.Continue != "" ||
		c.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/volumeattachments", &attachments) != nil || attachments.Items == nil || attachments.Continue != "" {
		return false
	}
	for _, pod := range pods.Items {
		for _, v := range pod.Spec.Volumes {
			if ref := v.PersistentVolumeClaim; ref != nil && ref.ClaimName == s.Claim {
				return false
			}
		}
	}
	for _, a := range attachments.Items {
		if p := a.Spec.Source.PersistentVolumeName; p != nil && *p == s.PVName {
			return false
		}
	}
	var foundPVC, foundPV bool
	for _, claim := range claims.Items {
		if claim.Name == s.Claim || string(claim.UID) == s.PVC || claim.Spec.VolumeName == s.PVName {
			if !present || foundPVC || claim.Namespace != s.Namespace || claim.Name != s.Claim || string(claim.UID) != s.PVC || claim.Spec.VolumeName != s.PVName || claim.DeletionTimestamp != nil || claim.Status.Phase != corev1.ClaimBound {
				return false
			}
			foundPVC = true
		}
	}
	for _, pv := range pvs.Items {
		csi := pv.Spec.CSI
		ref := pv.Spec.ClaimRef
		if pv.Name == s.PVName || string(pv.UID) == s.PV || csi != nil && csi.Driver == s.Driver && csi.VolumeHandle == s.Handle || ref != nil && string(ref.UID) == s.PVC {
			if !present || foundPV || pv.Name != s.PVName || string(pv.UID) != s.PV || csi == nil || csi.Driver != s.Driver || csi.VolumeHandle != s.Handle ||
				ref == nil || string(ref.UID) != s.PVC || ref.Namespace != s.Namespace || ref.Name != s.Claim || pv.Status.Phase != corev1.VolumeBound || pv.DeletionTimestamp != nil || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return false
			}
			foundPV = true
		}
	}
	return foundPVC == present && foundPV == present
}
