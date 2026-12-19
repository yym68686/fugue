package api

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/imagebilling"
	"fugue/internal/model"
	"fugue/internal/store"
)

func (s *Server) handleGetBilling(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	tenantID, ok := s.resolveTenantID(principal, r.URL.Query().Get("tenant_id"))
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot view billing for another tenant")
		return
	}
	if strings.TrimSpace(tenantID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "tenant_id is required")
		return
	}
	includeCurrentUsage, err := readBoolQuery(r, "include_current_usage", true)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.scheduleTenantBillingImageStorageRefresh(tenantID)
	timings := serverTimingFromContext(r.Context())
	started := time.Now()
	snapshot, err := s.store.GetTenantBillingSnapshot(r.Context(), []string{tenantID})
	timings.Add("billing_summary", time.Since(started))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if len(snapshot.Billings) != 1 {
		s.writeStoreError(w, store.ErrNotFound)
		return
	}
	summary := snapshot.Billings[0]
	summary.PausedWorkloads, err = s.store.BillingWorkloadPauses(r.Context(), tenantID, principal.ProjectID, principal.AppID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if includeCurrentUsage {
		started = time.Now()
		runtimeTypes := make(map[string]string, len(snapshot.Runtimes))
		for _, runtime := range snapshot.Runtimes {
			runtimeTypes[strings.TrimSpace(runtime.ID)] = runtime.Type
		}
		apps := s.overlayCurrentResourceUsageOnApps(r.Context(), snapshot.Apps)
		summary.CurrentUsage = tenantManagedUsageFromSnapshot(tenantID, apps, runtimeTypes)
		timings.Add("billing_current_usage", time.Since(started))
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"billing": summary,
	})
}

func (s *Server) handleResumeBillingWorkload(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	tenantID, ok := s.resolveTenantID(principal, r.URL.Query().Get("tenant_id"))
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot resume a workload for another tenant")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if tenantID == "" || id == "" {
		s.writeStoreError(w, store.ErrInvalidInput)
		return
	}
	err := s.store.ResumeBillingWorkload(r.Context(), tenantID, id, principal)
	switch {
	case errors.Is(err, store.ErrBillingResumeForbidden):
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	case err != nil:
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(principal, "billing.workload.resume", "billing-workload", id, tenantID, nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUpdateBilling(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "platform administrator required")
	if !ok {
		return
	}

	var req struct {
		TenantID        string                    `json:"tenant_id"`
		ManagedCap      model.BillingResourceSpec `json:"managed_cap"`
		PreserveStorage bool                      `json:"preserve_storage"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	tenantID, ok := s.resolveTenantID(principal, req.TenantID)
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot update billing for another tenant")
		return
	}
	if strings.TrimSpace(tenantID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "tenant_id is required")
		return
	}

	s.scheduleTenantBillingImageStorageRefresh(tenantID)
	update := s.store.UpdateTenantBilling
	if req.PreserveStorage {
		update = s.store.UpdateTenantComputeCap
	}
	summary, err := update(tenantID, req.ManagedCap)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	summary.CurrentUsage = s.currentTenantManagedUsage(r.Context(), tenantID, principal.IsPlatformAdmin())
	s.appendAudit(principal, "billing.update", "tenant", tenantID, tenantID, map[string]string{
		"cpu_millicores":    strings.TrimSpace(httpxValue(req.ManagedCap.CPUMilliCores)),
		"memory_mebibytes":  strings.TrimSpace(httpxValue(req.ManagedCap.MemoryMebibytes)),
		"storage_gibibytes": strings.TrimSpace(httpxValue(summary.ManagedCap.StorageGibibytes)),
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"billing": summary,
	})
}

func (s *Server) handleTopUpBilling(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "platform administrator required")
	if !ok {
		return
	}

	var req struct {
		TenantID         string `json:"tenant_id"`
		AmountCents      int64  `json:"amount_cents"`
		PaymentReference string `json:"payment_reference"`
		Note             string `json:"note"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	tenantID, ok := s.resolveTenantID(principal, req.TenantID)
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot top up billing for another tenant")
		return
	}
	if strings.TrimSpace(tenantID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "tenant_id is required")
		return
	}

	s.scheduleTenantBillingImageStorageRefresh(tenantID)
	summary, err := s.store.SettleTenantBilling(tenantID, req.AmountCents, req.Note, req.PaymentReference)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	summary.CurrentUsage = s.currentTenantManagedUsage(r.Context(), tenantID, principal.IsPlatformAdmin())
	s.appendAudit(principal, "billing.top_up", "tenant", tenantID, tenantID, map[string]string{
		"amount_cents":      httpxValue(req.AmountCents),
		"note":              strings.TrimSpace(req.Note),
		"payment_reference": strings.TrimSpace(req.PaymentReference),
	})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{
		"billing": summary,
	})
}

func (s *Server) handleSetBillingBalance(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdminMessage(w, r, "platform admin access required")
	if !ok {
		return
	}

	var req struct {
		TenantID     string `json:"tenant_id"`
		BalanceCents int64  `json:"balance_cents"`
		Note         string `json:"note"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	tenantID, ok := s.resolveTenantID(principal, req.TenantID)
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot update billing for another tenant")
		return
	}
	if strings.TrimSpace(tenantID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "tenant_id is required")
		return
	}

	metadata := map[string]string{
		"source":     "platform-admin",
		"actor_type": principal.ActorType,
		"actor_id":   principal.ActorID,
	}
	if note := strings.TrimSpace(req.Note); note != "" {
		metadata["note"] = note
	}

	s.scheduleTenantBillingImageStorageRefresh(tenantID)
	summary, err := s.store.SetTenantBillingBalance(tenantID, req.BalanceCents, metadata)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	summary.CurrentUsage = s.currentTenantManagedUsage(r.Context(), tenantID, true)
	s.appendAudit(principal, "billing.balance.set", "tenant", tenantID, tenantID, map[string]string{
		"balance_cents": httpxValue(req.BalanceCents),
		"note":          strings.TrimSpace(req.Note),
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"billing": summary,
	})
}

func (s *Server) scheduleTenantBillingImageStorageRefresh(tenantID string) {
	if !s.appImageInventoryConfigured() {
		return
	}
	s.billingImageStorageRefresh.Schedule(tenantID, s.log, s.refreshTenantBillingImageStorage)
}

func (s *Server) refreshTenantBillingImageStorage(ctx context.Context, tenantID string) error {
	if !s.appImageInventoryConfigured() {
		return nil
	}
	return imagebilling.Refresh(ctx, s.store.ImageStorageBilling(tenantID), func(ctx context.Context, imageRef string) (bool, map[string]int64, error) {
		result, err := s.appImageRegistry.InspectImage(ctx, imageRef)
		if err != nil {
			return false, nil, err
		}
		if len(result.BlobSizes) == 0 {
			return result.Exists, nil, nil
		}
		return result.Exists, maps.Clone(result.BlobSizes), nil
	}, s.registryPushBase, s.registryPullBase)
}

func (s *Server) currentTenantManagedUsage(ctx context.Context, tenantID string, platformAdmin bool) *model.ResourceUsage {
	timings := serverTimingFromContext(ctx)
	started := time.Now()
	apps, err := s.store.ListApps(tenantID, platformAdmin)
	timings.Add("billing_usage_apps", time.Since(started))
	if err != nil {
		return nil
	}
	if platformAdmin {
		filtered := make([]model.App, 0, len(apps))
		for _, app := range apps {
			if app.TenantID == tenantID {
				filtered = append(filtered, app)
			}
		}
		apps = filtered
	}

	started = time.Now()
	runtimes, err := s.store.ListRuntimes(tenantID, platformAdmin)
	timings.Add("billing_usage_runtimes", time.Since(started))
	if err != nil {
		return nil
	}
	runtimeTypes := make(map[string]string, len(runtimes))
	for _, runtime := range runtimes {
		runtimeTypes[strings.TrimSpace(runtime.ID)] = runtime.Type
	}

	started = time.Now()
	apps = s.overlayCurrentResourceUsageOnApps(ctx, apps)
	timings.Add("billing_usage_inventory", time.Since(started))
	return tenantManagedUsageFromSnapshot(tenantID, apps, runtimeTypes)
}

func tenantManagedUsageFromSnapshot(tenantID string, apps []model.App, runtimeTypes map[string]string) *model.ResourceUsage {
	accumulator := resourceUsageAccumulator{}
	for _, app := range apps {
		if app.TenantID != tenantID || app.Status.CurrentReplicas <= 0 {
			continue
		}
		appRuntimeID := strings.TrimSpace(app.Status.CurrentRuntimeID)
		if isManagedBillingRuntimeType(runtimeTypes[appRuntimeID]) {
			addCurrentResourceUsage(&accumulator, app.CurrentResourceUsage)
		}
		seenServices := map[string]struct{}{}
		for _, service := range app.BackingServices {
			serviceID := strings.TrimSpace(service.ID)
			if serviceID == "" {
				continue
			}
			if _, exists := seenServices[serviceID]; exists {
				continue
			}
			seenServices[serviceID] = struct{}{}
			if !isManagedBillingBackingService(service) {
				continue
			}
			if !isManagedBillingRuntimeType(runtimeTypes[billingServiceRuntimeID(service, appRuntimeID)]) {
				continue
			}
			addCurrentResourceUsage(&accumulator, service.CurrentResourceUsage)
		}
	}
	usage, ok := accumulator.resourceUsage()
	if !ok {
		return nil
	}
	return &usage
}

func addCurrentResourceUsage(accumulator *resourceUsageAccumulator, usage *model.ResourceUsage) {
	if accumulator == nil || usage == nil {
		return
	}
	if usage.CPUMilliCores != nil {
		accumulator.cpuMilliCores += *usage.CPUMilliCores
		accumulator.hasCPU = true
	}
	if usage.MemoryBytes != nil {
		accumulator.memoryBytes += *usage.MemoryBytes
		accumulator.hasMemory = true
	}
	if usage.EphemeralStorageBytes != nil {
		accumulator.ephemeralStorageBytes += *usage.EphemeralStorageBytes
		accumulator.hasEphemeralStorage = true
	}
}

func isManagedBillingRuntimeType(runtimeType string) bool {
	switch strings.TrimSpace(runtimeType) {
	case model.RuntimeTypeManagedShared:
		return true
	default:
		return false
	}
}

func billingServiceRuntimeID(service model.BackingService, fallbackRuntimeID string) string {
	if service.Spec.Postgres != nil {
		if runtimeID := strings.TrimSpace(service.Spec.Postgres.RuntimeID); runtimeID != "" {
			return runtimeID
		}
	}
	return strings.TrimSpace(fallbackRuntimeID)
}

func isManagedBillingBackingService(service model.BackingService) bool {
	if !strings.EqualFold(strings.TrimSpace(service.Type), model.BackingServiceTypePostgres) {
		return false
	}
	provisioner := strings.TrimSpace(strings.ToLower(service.Provisioner))
	return provisioner == "" || provisioner == model.BackingServiceProvisionerManaged
}

func httpxValue[T ~int64 | ~int](value T) string {
	return strconv.FormatInt(int64(value), 10)
}
