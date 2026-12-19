package api

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/store"
)

func writeCapacityError(w http.ResponseWriter, err error) bool {
	var b *sc.Blocker
	if !errors.As(err, &b) {
		return false
	}
	status := http.StatusConflict
	switch b.Code {
	case "invalid_storage_quantity", "storage_shrink_unsupported":
		status = http.StatusBadRequest
	case "storage_reservation_forbidden":
		status = http.StatusForbidden
	case "storage_class_incompatible", "storage_reservation_unsupported":
		status = http.StatusUnprocessableEntity
	case "storage_evidence_stale", "storage_backend_unverified", "storage_pool_quarantined":
		status = http.StatusServiceUnavailable
	case "storage_revision_mismatch":
		status = http.StatusPreconditionFailed
	}
	// Error responses also reach app-only keys through create, deploy and
	// import. Tenant totals belong only in the authorized allocation view.
	details := *b
	details.Available = nil
	httpx.WriteJSON(w, status, map[string]any{"error": b.Reason, "category": "storage", "code": b.Code, "retryable": b.Retryable, "details": details})
	return true
}

// A full-spec update may echo an existing reservation. Only an actual
// increase in guaranteed backing requires the resource reservation scope.
func authorizeStorageReservation(p model.Principal, current, next *model.AppPersistentStorageSpec) error {
	if next.AccountStorage() && p.ActorType == model.ActorTypeWorkload && !current.AccountStorage() {
		return sc.Reject("storage_reservation_forbidden", "workload access to workspace storage has not been delegated", "ask the workspace owner to create this volume")
	}
	if next == nil {
		return nil
	}
	reservation := next.StorageReservation
	class := strings.TrimSpace(next.StorageClassName)
	if reservation == "" && (class == sc.FullClass || class == sc.NodeFullClass) {
		size := next.StorageSize
		if size == "" {
			size = model.DefaultManagedWorkspaceStorageSize
		}
		reservation = sc.Quantity(size)
	}
	if reservation == "" || reservation == "0" {
		return nil
	}
	requested, err := sc.Bytes(string(reservation))
	if err != nil {
		return err
	}
	var prior int64
	if current != nil && current.StorageReservation != "" {
		prior, err = sc.Bytes(string(current.StorageReservation))
		if err != nil {
			return err
		}
	}
	if requested <= prior || p.ActorType != model.ActorTypeWorkload && p.HasScope("runtime.reserve") {
		return nil
	}
	return sc.Reject("storage_reservation_forbidden", "new guaranteed capacity requires runtime.reserve", "ask a tenant resource administrator to review the reservation")
}

func acceptStorageReservation(w http.ResponseWriter, p model.Principal, current, next *model.AppPersistentStorageSpec) bool {
	err := authorizeStorageReservation(p, current, next)
	if err != nil {
		writeCapacityError(w, err)
		return false
	}
	return true
}

func (s *Server) handleGetAppStorageCapacity(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !p.IsPlatformAdmin() && !p.HasScope("app.read") && !p.HasScope("app.deploy") {
		httpx.WriteError(w, 403, "missing app.read or app.deploy scope")
		return
	}
	app, ok := s.loadAuthorizedApp(w, r, p)
	if !ok {
		return
	}
	if app.Spec.PersistentStorage.AccountStorage() {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Link", `</v1/storage/capacity>; rel="up"`)
		writeCapacityError(w, sc.AccountScoped())
		return
	}
	var change sc.Request
	allocation := false
	for key, values := range r.URL.Query() {
		if key == "view" && len(values) == 1 && values[0] == "allocation" {
			allocation = true
			continue
		}
		if (key != "storage_reservation" && key != "storage_size") || len(values) != 1 {
			writeCapacityError(w, sc.Invalid("expected one value per storage parameter"))
			return
		}
		n, err := sc.Bytes(values[0])
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if key == "storage_size" {
			change.Size = sc.Canonical(n)
		} else {
			change.Reservation = sc.Canonical(n)
		}
	}
	view, err := s.store.StorageCapacity(r.Context(), app, change)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !p.HasScope("runtime.reserve") || p.ActorType == model.ActorTypeWorkload {
		view.Capabilities.Choices = slices.DeleteFunc(view.Capabilities.Choices, func(choice string) bool { return choice == "full" })
		if view.Plan != nil {
			target := &model.AppPersistentStorageSpec{StorageReservation: view.Plan.Target.Reservation}
			if err := authorizeStorageReservation(p, app.Spec.PersistentStorage, target); err != nil {
				writeCapacityError(w, err)
				return
			}
		}
	}
	canReadBudget := allocation && p.ActorType != model.ActorTypeWorkload && (p.IsPlatformAdmin() || p.TenantID == app.TenantID && p.AppID == "" && p.ProjectID == "" && p.HasExplicitScope("storage.read"))
	if !canReadBudget {
		view.Budget = nil
		if view.Plan != nil {
			view.Plan.Projection = nil
			for _, blocker := range view.Plan.Blockers {
				blocker.Available = nil
			}
		}
	}
	if !allocation {
		view.Policy = nil
		view.Effective.PendingWriteLimit = nil
		view.Effective.WriteHeadroom = nil
		view.Effective.SharedPressure = ""
	}
	if view.Effective.State == "legacy_unverified" {
		// PVC and filesystem measurements can describe different capacities.
		// Neither of them is evidence that a storage reservation was allocated.
		if u := s.overlayCurrentResourceUsageOnApp(r.Context(), app).CurrentResourceUsage; u != nil {
			view.Effective.Used = u.PersistentStorageUsedBytes
			view.Effective.Filesystem = u.PersistentStorageCapacityBytes
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("ETag", `"`+view.SpecHash+`"`)
	httpx.WriteJSON(w, http.StatusOK, view)
}

func (s *Server) handleExecuteAppStorageCapacity(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if p.ActorType == model.ActorTypeWorkload || !p.IsPlatformAdmin() && !p.HasScope("app.deploy") {
		writeCapacityError(w, sc.Reject("storage_reservation_forbidden", "missing resource management permission", "use an authorized tenant identity"))
		return
	}
	app, ok := s.loadAuthorizedApp(w, r, p)
	if !ok {
		return
	}
	if app.Spec.PersistentStorage.AccountStorage() {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Link", `</v1/storage/capacity>; rel="up"`)
		writeCapacityError(w, sc.AccountScoped())
		return
	}
	expected, ok := appSpecPrecondition(w, r)
	if !ok {
		return
	}
	key, err := resolveIdempotencyKey(r, "")
	if err != nil || key == "" || len(r.Header.Values("Idempotency-Key")) != 1 || expected == "" || len(r.Header.Values("If-Match")) != 1 {
		httpx.WriteError(w, 400, "quoted If-Match and Idempotency-Key required")
		return
	}
	var req sc.Request
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if err := httpx.DecodeJSON(r, &req); err != nil || req.Revision == nil || *req.Revision < 0 || req.Digest == "" || req.Reservation == "" && req.Size == "" {
		writeCapacityError(w, sc.Invalid("supply valid capacity quantities, plan_digest and expected_binding_revision"))
		return
	}
	requested := &model.AppPersistentStorageSpec{StorageReservation: req.Reservation}
	if !acceptStorageReservation(w, p, app.Spec.PersistentStorage, requested) {
		return
	}
	scope := "app-action:" + app.ID + ":" + p.ActorType + ":" + p.ActorID
	hash := sc.Digest([]any{r.Method, r.URL.Path, expected, req})
	op, err := s.store.CreateStorageCapacityAction(model.Operation{Type: model.OperationTypeAppStorageCapacity, TenantID: app.TenantID, AppID: app.ID, RequestedByType: p.ActorType, RequestedByID: p.ActorID}, req, expected, scope, key, hash)
	switch {
	case errors.Is(err, store.ErrIdempotencyMismatch):
		writeCapacityError(w, sc.Reject("idempotency_mismatch", "key already used with different input", "use the original request or a new key"))
		return
	case errors.Is(err, store.ErrConflict):
		writeCapacityError(w, sc.Reject("storage_operation_active", "application operation in flight", "wait for the current operation and refresh the preview"))
		return
	case err != nil:
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "app.storage.capacity", "operation", op.ID, app.TenantID, map[string]string{"app_id": app.ID, "plan_digest": req.Digest})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"operation": sanitizeOperationForAPI(op)})
}

func (s *Server) handleAdminConfirmStorageRelease(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}
	tenant := r.PathValue("id")
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	var req store.StorageReleaseConfirmation
	if httpx.DecodeJSON(r, &req) != nil {
		httpx.WriteError(w, 400, "invalid release confirmation")
		return
	}
	result, err := s.store.ConfirmStorageRelease(r.Context(), tenant, req)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "storage.pool.release", "storage_binding", req.ID, tenant, map[string]string{"confirmation_digest": sc.Digest(req)})
	httpx.WriteJSON(w, 200, result)
}

func (s *Server) handleAdminGetStorageCapacityPool(w http.ResponseWriter, r *http.Request) {
	if _, ok := requirePlatformAdmin(w, r); !ok {
		return
	}
	pool, err := s.store.StoragePool(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, pool)
}
func (s *Server) handleAdminConfigureStorageCapacityPool(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	var p sc.Policy
	if err := httpx.DecodeJSON(r, &p); err != nil || p.Tenant != strings.TrimSpace(r.PathValue("id")) {
		httpx.WriteError(w, 400, "pool identity must match the tenant path")
		return
	}
	result, err := s.store.ConfigureStoragePool(r.Context(), p)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "storage.pool.configure", "storage_pool", p.Tenant, p.Tenant, map[string]string{"runtime_id": p.Runtime, "policy_digest": sc.Digest(result.Policy)})
	httpx.WriteJSON(w, 200, result)
}
func (s *Server) handleNodeUpdaterReportStorageCapacity(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if principal.ActorType != model.ActorTypeNodeUpdater {
		httpx.WriteError(w, 403, "node updater credentials required")
		return
	}
	u, err := s.nodeUpdaterByPrincipal(principal)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	var evidence sc.Observation
	if err := httpx.DecodeJSON(r, &evidence); err != nil {
		httpx.WriteError(w, 400, "invalid storage pool observation")
		return
	}
	if err := s.store.ReportStoragePool(r.Context(), u, evidence); err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, evidence)
}
