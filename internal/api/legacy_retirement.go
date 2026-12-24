package api

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"fugue/internal/store"

	corev1 "k8s.io/api/core/v1"
)

// Recheck boot and consumers on both sides of the updater queue. In the
// detached phase a CLI interrupted between deletes may inspect the exact
// remaining pair. Delivery of an irreversible task requires complete absence.
func (s *Server) verifyRetirement(ctx context.Context, v *sc.LegacyRetirement, action string) error {
	c, err := s.requireClusterNodeClient()
	if err != nil {
		return sc.Detached()
	}
	defer c.closeIdleConnections()
	get := func(ctx context.Context, path string, dst any) error { return c.doJSON(ctx, http.MethodGet, path, dst) }
	d := v.Pool.Device
	var node corev1.Node
	var ns corev1.Namespace
	if get(ctx, "/api/v1/namespaces/kube-system", &ns) != nil || string(ns.UID) != d.Cluster ||
		get(ctx, "/api/v1/nodes/"+url.PathEscape(d.Node), &node) != nil || string(node.UID) != d.NodeUID || !storagekube.NodeAvailable(node) ||
		!d.Root.MatchesHost(node.Status.NodeInfo.SystemUUID) || node.Status.NodeInfo.BootID == "" || v.Boot != "" && v.Boot != node.Status.NodeInfo.BootID {
		return sc.Detached()
	}
	v.Boot = node.Status.NodeInfo.BootID
	for _, copy := range v.Plan.Volumes {
		pair, err := storagekube.InspectRetained(ctx, get, copy.Source, &copy)
		if err != nil {
			return err
		}
		switch {
		case action == "retire" || action == "settle" || v.Phase == "retired" || v.Phase == "released":
			if !pair.Gone() {
				return sc.Reject("storage_binding_retained", "a legacy binding remains", "verify the exact claim and retained PV have both disappeared")
			}
		case action == "detach" || v.Phase != "detached":
			if !pair.Bound() {
				return sc.RevisionChanged()
			}
		}
	}
	return nil
}

func (s *Server) handleAdminGetLegacyRetirement(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := s.store.LegacyRetirement(ctx, r.PathValue("id"))
	if err == nil {
		err = s.verifyRetirement(ctx, &v, "")
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, v)
}

func (s *Server) handleAdminAdvanceLegacyRetirement(w http.ResponseWriter, r *http.Request) {
	actor, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var req sc.RetirementRequest
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if httpx.DecodeJSON(r, &req) != nil || req.Boot == "" || len(req.Digest) != 64 ||
		req.Action != "detach" && req.Action != "retire" && req.Action != "settle" {
		httpx.WriteError(w, 400, "exact retirement phase, boot and plan digest required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	id := r.PathValue("id")
	v, err := s.store.LegacyRetirement(ctx, id)
	if err == nil && v.Digest != req.Digest {
		err = sc.RevisionChanged()
	}
	if err == nil {
		v.Boot = req.Boot
		err = s.verifyRetirement(ctx, &v, req.Action)
	}
	if err == nil {
		err = s.store.AdvanceLegacyRetirement(ctx, id, req)
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(actor, "storage.legacy."+req.Action, "storage_node_pool", id, "", map[string]string{"plan_sha256": req.Digest, "boot_id": req.Boot})
	v, err = s.store.LegacyRetirement(ctx, id)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	v.Boot = req.Boot
	if req.Action == "settle" {
		p := v.Pool
		if p.State != "ready" {
			v.Pool, err = s.store.ConfigureStorageNodePool(ctx, id, sc.PoolUpdate{Revision: p.Revision, State: "ready", Fingerprint: p.Fingerprint, Limits: p.Limits, Evidence: "retired:" + v.Digest})
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
		}
	} else {
		task, e := s.store.CreateNodeUpdateTask(actor, v.Pool.Updater, "", "", model.NodeUpdateTaskTypeReconcileRootStorage, store.RetirementPayload(v, req))
		if e != nil {
			s.writeNodeUpdateTaskAdmissionError(w, e)
			return
		}
		v.Task = task.ID
		s.appendAudit(actor, "node_update_task.create", "node_update_task", task.ID, task.TenantID, map[string]string{"type": task.Type, "node_updater_id": task.NodeUpdaterID, "plan_sha256": v.Digest})
	}
	httpx.WriteJSON(w, http.StatusOK, v)
}
