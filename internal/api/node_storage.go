package api

import (
	"net/http"
	"strconv"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/store"
)

func storageAdmin(w http.ResponseWriter, r *http.Request, write bool) (model.Principal, bool) {
	p, ok := requirePlatformAdmin(w, r)
	if !ok {
		return p, false
	}
	if p.ActorType == model.ActorTypeWorkload || write && !p.HasExplicitScope("storage.configure") {
		httpx.WriteError(w, http.StatusForbidden, "platform storage configuration scope required")
		return p, false
	}
	w.Header().Set("Cache-Control", "no-store")
	return p, true
}
func (s *Server) handleAdminListStorageNodePools(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	q := r.URL.Query()
	f := store.PoolFilter{Runtime: q.Get("runtime_id"), NodeUID: q.Get("node_uid"), State: q.Get("state"), Cursor: q.Get("cursor")}
	if q.Has("limit") {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > 100 {
			httpx.WriteError(w, 400, "limit must be from 1 through 100")
			return
		}
		f.Limit = n
	}
	result, err := s.store.ListStorageNodePools(r.Context(), f)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminGetStorageNodePool(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	result, err := s.store.StorageNodePool(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminUpdateStorageNodePool(w http.ResponseWriter, r *http.Request) {
	p, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var body sc.PoolUpdate
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if httpx.DecodeJSON(r, &body) != nil {
		httpx.WriteError(w, 400, "invalid device or approval")
		return
	}
	result, err := s.store.ConfigureStorageNodePool(r.Context(), r.PathValue("id"), body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "storage.node_pool.configure", "storage_node_pool", result.ID, "", map[string]string{"state": result.State, "device_digest": result.Fingerprint, "approval_digest": sc.Digest(body)})
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminGetStoragePolicy(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	result, err := s.store.ReviewStoragePolicy(r.Context(), r.PathValue("runtime_id"), nil)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminUpdateStoragePolicy(w http.ResponseWriter, r *http.Request) {
	p, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var body sc.PolicyUpdate
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if httpx.DecodeJSON(r, &body) != nil {
		httpx.WriteError(w, 400, "invalid policy update")
		return
	}
	if body.Policy.RootNodeUID != "" && body.Policy.AdmitsNew() {
		if body.Policy.Runtime != r.PathValue("runtime_id") || body.Policy.Validate() != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid directory pilot scope")
			return
		}
		if err := s.checkRootPilot(r.Context(), body.Policy); err != nil {
			s.writeStoreError(w, err)
			return
		}
	}
	result, err := s.store.ReviewStoragePolicy(r.Context(), r.PathValue("runtime_id"), &body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !body.Preview {
		s.appendAudit(p, "storage.policy.configure", "runtime", body.Policy.Runtime, "", map[string]string{"review_digest": result.Digest, "policy_digest": sc.Digest(result.Current)})
	}
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminGetTenantStorageCapacity(w http.ResponseWriter, r *http.Request) {
	if _, ok := storageAdmin(w, r, false); !ok {
		return
	}
	result, err := s.store.TenantStorageCapacity(r.Context(), r.PathValue("tenant_id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminReleaseNodeStorageVolume(w http.ResponseWriter, r *http.Request) {
	p, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	var body store.ReleaseNodeVolume
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	generation, err := strconv.ParseInt(r.PathValue("generation"), 10, 64)
	if err != nil || generation < 1 || httpx.DecodeJSON(r, &body) != nil || body.Confirmation.ID != r.PathValue("volume_id") || body.Confirmation.Generation != generation {
		httpx.WriteError(w, 400, "confirmation must identify the requested generation")
		return
	}
	result, err := s.store.ReleaseStorageGeneration(r.Context(), body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "storage.generation.release", "storage_binding", body.Confirmation.ID, body.Tenant, map[string]string{"generation": r.PathValue("generation"), "confirmation_digest": sc.Digest(body)})
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleNodeUpdaterStorageInventory(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if p.ActorType != model.ActorTypeNodeUpdater {
		httpx.WriteError(w, 403, "node updater credentials required")
		return
	}
	var body sc.InventoryPart
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if httpx.DecodeJSON(r, &body) != nil {
		httpx.WriteError(w, 400, "invalid inventory part")
		return
	}
	result, err := s.store.ReportStorageInventory(r.Context(), p.ActorID, body)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if result.Published == body.Sequence && (result.State == "ready" || result.State == "draining") {
		reconcile := s.store.ReconcileStorageGrants
		if body.Device.AccountOnly() {
			reconcile = s.store.ReconcileAccountStorage
		}
		if err = reconcile(r.Context(), result.Domain, result.Published); err != nil && s.log != nil {
			s.log.Printf("storage grant reconciliation for %s: %v", result.Domain, err)
		}
	}
	httpx.WriteJSON(w, 200, result)
}
