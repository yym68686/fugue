package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"fugue/internal/store"
)

func (s *Server) inspectAdoptionSource(ctx context.Context, app model.App) (sc.LegacySource, *sc.Blocker) {
	c, err := s.requireClusterNodeClient()
	if err != nil {
		return storagekube.InspectLegacy(ctx, nil, app, "", "")
	}
	defer c.closeIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	return storagekube.InspectLegacy(ctx, func(ctx context.Context, path string, out any) error {
		return c.doJSON(ctx, http.MethodGet, path, out)
	}, app, "", "")
}

func (s *Server) handleAdminPreviewStorageAdoption(w http.ResponseWriter, r *http.Request) {
	p, ok := storageAdmin(w, r, false)
	if !ok {
		return
	}
	app, ok := s.loadAuthorizedApp(w, r, p)
	if !ok {
		return
	}
	q := r.URL.Query()
	id := q.Get("target_pool_id")
	if len(q["target_pool_id"]) > 1 || q.Has("target_pool_id") && (len(id) > 128 || id == "") {
		httpx.WriteError(w, 400, "one target_pool_id is required when selected")
		return
	}
	var peak int64
	if q.Has("copy_peak_bytes") {
		n, err := strconv.ParseInt(q.Get("copy_peak_bytes"), 10, 64)
		if err != nil || n < sc.BlockUnit || n > sc.MaxCapacity || len(q["copy_peak_bytes"]) != 1 {
			httpx.WriteError(w, 400, "invalid copy_peak_bytes")
			return
		}
		peak = n
	}
	src, blocked := s.inspectAdoptionSource(r.Context(), app)
	plan, err := s.store.PreviewStorageAdoption(r.Context(), app, src, id, peak)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if blocked != nil {
		plan.Block(blocked)
	}
	w.Header().Set("ETag", strconv.Quote(plan.Hash))
	httpx.WriteJSON(w, 200, plan)
}

func (s *Server) handleAdminExecuteStorageAdoption(w http.ResponseWriter, r *http.Request) {
	p, ok := storageAdmin(w, r, true)
	if !ok {
		return
	}
	app, ok := s.loadAuthorizedApp(w, r, p)
	if !ok {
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
	var approval sc.AdoptionConfirmation
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if httpx.DecodeJSON(r, &approval) != nil {
		httpx.WriteError(w, 400, "invalid adoption confirmation")
		return
	}
	scope := "storage-adoption:" + app.ID + ":" + p.ActorType + ":" + p.ActorID
	hash := sc.Digest([]any{expected, approval})
	review := sc.Adoption{Approval: approval}
	// A receipt must remain usable after cutover, when the original legacy PVC
	// is no longer the app's current claim. Store checks the request hash again.
	if _, err = s.store.GetIdempotencyRecord(scope, app.TenantID, key); errors.Is(err, store.ErrNotFound) {
		if err = approval.Validate(time.Now().UTC()); err != nil {
			writeCapacityError(w, err)
			return
		}
		var blocked *sc.Blocker
		review.Source, blocked = s.inspectAdoptionSource(r.Context(), app)
		if blocked != nil {
			writeCapacityError(w, blocked)
			return
		}
	} else if err != nil {
		s.writeStoreError(w, err)
		return
	}
	op, err := s.store.CreateStorageCapacityAction(model.Operation{Type: sc.Action, TenantID: app.TenantID, AppID: app.ID, RequestedByType: p.ActorType, RequestedByID: p.ActorID}, sc.Request{Adoption: &review}, expected, scope, key, hash)
	if err != nil {
		if errors.Is(err, store.ErrIdempotencyMismatch) {
			writeCapacityError(w, sc.Reject("idempotency_mismatch", "key already used with different input", "use the original request or a new key"))
			return
		}
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "storage.legacy.adopt", "operation", op.ID, app.TenantID, map[string]string{"app_id": app.ID, "plan_digest": approval.Digest, "approval_digest": hash})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"operation": sanitizeOperationForAPI(op)})
}
