package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/storagecapacity"
	"fugue/internal/storagerecovery"
	"sort"
	"strings"
	"time"
)

func (s *Store) ListBackingServices(tenantID string, platformAdmin bool) ([]model.BackingService, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.BackingService, error) {

		query := `
SELECT id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at
FROM fugue_backing_services
`
		args := make([]any, 0, 1)
		if !platformAdmin {
			query += ` WHERE tenant_id = $1`
			args = append(args, tenantID)
		}
		query += ` ORDER BY created_at ASC`

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("list backing services: %w", err)
		}
		defer rows.Close()

		services := make([]model.BackingService, 0)
		for rows.Next() {
			service, err := scanBackingService(rows)
			if err != nil {
				return nil, err
			}
			if isDeletedBackingService(service) {
				continue
			}
			services = append(services, service)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate backing services: %w", err)
		}
		return services, nil
	})
}

func (s *Store) GetBackingService(id string) (model.BackingService, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.BackingService, error) {

		service, err := scanBackingService(s.db.QueryRowContext(ctx, `
SELECT id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at
FROM fugue_backing_services
WHERE id = $1
`, id))
		if err != nil {
			return model.BackingService{}, mapDBErr(err)
		}
		if isDeletedBackingService(service) {
			return model.BackingService{}, ErrNotFound
		}
		return service, nil
	})
}

func (s *Store) CreateBackingService(tenantID, projectID, name, description string, spec model.BackingServiceSpec) (model.BackingService, error) {
	if tenantID == "" || projectID == "" || strings.TrimSpace(name) == "" {
		return model.BackingService{}, ErrInvalidInput
	}
	if err := reconcileManagedPostgresRuntimeResources(spec.Postgres, nil); err != nil {
		return model.BackingService{}, err
	}
	if spec.Postgres != nil && spec.Postgres.Suspended {
		return model.BackingService{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.BackingService, error) {

		exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
		if err != nil {
			return model.BackingService{}, err
		}
		if !exists {
			return model.BackingService{}, ErrNotFound
		}
		project, err := scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects
WHERE id = $1 AND tenant_id = $2
FOR KEY SHARE
`, projectID, tenantID))
		if err != nil {
			return model.BackingService{}, mapDBErr(err)
		}
		deleteRequested, err := s.pgProjectDeleteRequestedTx(ctx, tx, projectID)
		if err != nil {
			return model.BackingService{}, err
		}
		if deleteRequested {
			return model.BackingService{}, ErrConflict
		}
		if err := rejectProjectTransferTx(ctx, tx, projectID); err != nil {
			return model.BackingService{}, err
		}
		spec = defaultBackingServiceRuntimeForProject(spec, project)

		now := time.Now().UTC()
		billing, billingState, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
		if err != nil {
			return model.BackingService{}, err
		}
		service := model.BackingService{
			ID:          model.NewID("service"),
			TenantID:    tenantID,
			ProjectID:   projectID,
			Name:        strings.TrimSpace(name),
			Description: strings.TrimSpace(description),
			Type:        backingServiceTypeFromSpec(spec),
			Provisioner: model.BackingServiceProvisionerManaged,
			Status:      model.BackingServiceStatusActive,
			Spec:        cloneBackingServiceSpec(spec),
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if pg := service.Spec.Postgres; pg != nil {
			pg.ServiceName = appmanageddb.NewPostgresServiceName(service.Name, pg.ServiceName)
		}
		if err := normalizeBackingServiceForPersist(&service, nil); err != nil {
			return model.BackingService{}, err
		}
		if err := pgValidateBackingServiceSpecRuntimeReservationsTx(ctx, tx, projectID, service.Spec); err != nil {
			return model.BackingService{}, err
		}
		service.Name = s.pgNextAvailableBackingServiceNameTx(ctx, tx, tenantID, projectID, service.Name)
		if err := validateTenantManagedCapacityProjection(&billingState, billing, func(projection *storeProjection) {
			projection.BackingServices = append(projection.BackingServices, cloneBackingService(service))
		}); err != nil {
			return model.BackingService{}, err
		}
		if err := s.pgInsertBackingServiceTx(ctx, tx, service); err != nil {
			return model.BackingService{}, err
		}

		return service, nil
	})
}

func (s *Store) DeleteBackingService(id string) (model.BackingService, error) {
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.BackingService, error) {

		service, err := s.pgGetBackingServiceTx(ctx, tx, id, true)
		if err != nil {
			return model.BackingService{}, mapDBErr(err)
		}
		if isDeletedBackingService(service) {
			return model.BackingService{}, ErrNotFound
		}
		activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, "", service.ID)
		if err != nil {
			return model.BackingService{}, err
		}
		if activeDatabaseMutation {
			return model.BackingService{}, ErrConflict
		}
		bindingCount, err := s.pgCountBindingsForServiceTx(ctx, tx, id)
		if err != nil {
			return model.BackingService{}, err
		}
		if bindingCount > 0 {
			return model.BackingService{}, ErrConflict
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_backing_services WHERE id = $1`, id); err != nil {
			return model.BackingService{}, fmt.Errorf("delete backing service %s: %w", id, err)
		}
		if err := s.pgTryFinalizeRequestedProjectDeleteTx(ctx, tx, service.ProjectID); err != nil {
			return model.BackingService{}, err
		}
		return service, nil
	})
}

func (s *Store) UpdateBackingServiceSpec(id string, spec model.BackingServiceSpec) (model.BackingService, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.BackingService{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.BackingService, error) {

		service, err := s.pgGetBackingServiceTx(ctx, tx, id, true)
		if err != nil {
			return model.BackingService{}, mapDBErr(err)
		}
		return s.updateBackingServiceSpecTx(ctx, tx, service, spec)
	})
}

func (s *Store) updateBackingServiceSpecTx(ctx context.Context, tx *sql.Tx, service model.BackingService, spec model.BackingServiceSpec) (model.BackingService, error) {
	if isDeletedBackingService(service) {
		return model.BackingService{}, ErrNotFound
	}
	activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, "", service.ID)
	if err != nil {
		return model.BackingService{}, err
	}
	if activeDatabaseMutation {
		return model.BackingService{}, ErrConflict
	}
	if err := validateManagedPostgresSuspensionTransition(spec.Postgres, service.Spec.Postgres); err != nil {
		return model.BackingService{}, err
	}
	if err := reconcileManagedPostgresRuntimeResources(spec.Postgres, service.Spec.Postgres); err != nil {
		return model.BackingService{}, err
	}
	if current := service.Spec.Postgres; current != nil && current.StorageClassName == storagecapacity.NodeElasticClass {
		return model.BackingService{}, storagecapacity.Unsupported("an adopted database requires a guarded lifecycle operation")
	}
	beforeRuntimeID := backingServiceSpecRuntimeID(service)
	service.Spec = cloneBackingServiceSpec(spec)
	service.UpdatedAt = time.Now().UTC()
	if err := normalizeBackingServiceForPersist(&service, nil); err != nil {
		return model.BackingService{}, err
	}
	if err := pgValidateBackingServiceSpecRuntimeReservationsTx(ctx, tx, service.ProjectID, service.Spec); err != nil {
		return model.BackingService{}, err
	}
	if backingServiceSpecRuntimeID(service) != beforeRuntimeID {
		service.CurrentRuntimeStartedAt = nil
		service.CurrentRuntimeReadyAt = nil
	}
	if err := s.pgUpdateBackingServiceTx(ctx, tx, service); err != nil {
		return model.BackingService{}, err
	}
	return service, nil
}

func (s *Store) BindBackingService(tenantID, appID, serviceID, alias string, env map[string]string) (model.ServiceBinding, error) {
	if tenantID == "" || appID == "" || serviceID == "" {
		return model.ServiceBinding{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ServiceBinding, error) {

		app, err := s.pgGetAppTx(ctx, tx, appID, true)
		if err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		if app.TenantID != tenantID || isDeletedApp(app) {
			return model.ServiceBinding{}, ErrNotFound
		}

		service, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, true)
		if err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		if isDeletedBackingService(service) || service.TenantID != tenantID {
			return model.ServiceBinding{}, ErrNotFound
		}
		if managedPostgresServiceIsSuspended(service) {
			return model.ServiceBinding{}, ErrConflict
		}
		activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, "", serviceID)
		if err != nil {
			return model.ServiceBinding{}, err
		}
		if activeDatabaseMutation {
			return model.ServiceBinding{}, ErrConflict
		}
		activeDatabaseMutation, err = s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, appID, "")
		if err != nil {
			return model.ServiceBinding{}, err
		}
		if activeDatabaseMutation {
			return model.ServiceBinding{}, ErrConflict
		}

		if _, exists, err := s.pgGetServiceBindingByAppAndServiceTx(ctx, tx, appID, serviceID); err != nil {
			return model.ServiceBinding{}, err
		} else if exists {
			return model.ServiceBinding{}, ErrConflict
		}
		if requiresExclusiveBinding(service) {
			bindingCount, err := s.pgCountBindingsForServiceTx(ctx, tx, serviceID)
			if err != nil {
				return model.ServiceBinding{}, err
			}
			if bindingCount > 0 {
				return model.ServiceBinding{}, ErrConflict
			}
		}

		now := time.Now().UTC()
		binding := model.ServiceBinding{
			ID:        model.NewID("binding"),
			TenantID:  tenantID,
			AppID:     appID,
			ServiceID: serviceID,
			Alias:     alias,
			Env:       cloneMap(env),
			CreatedAt: now,
			UpdatedAt: now,
		}
		if err := normalizeBindingForPersist(&binding, service); err != nil {
			return model.ServiceBinding{}, err
		}
		billing, billingState, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
		if err != nil {
			return model.ServiceBinding{}, err
		}
		if err := validateTenantManagedCapacityProjection(&billingState, billing, func(projection *storeProjection) {
			projection.ServiceBindings = append(projection.ServiceBindings, cloneServiceBinding(binding))
		}); err != nil {
			return model.ServiceBinding{}, err
		}
		if err := s.pgInsertServiceBindingTx(ctx, tx, binding); err != nil {
			return model.ServiceBinding{}, err
		}

		return binding, nil
	})
}

func (s *Store) UnbindBackingService(bindingID string) (model.ServiceBinding, error) {
	if strings.TrimSpace(bindingID) == "" {
		return model.ServiceBinding{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ServiceBinding, error) {

		binding, err := s.pgGetServiceBindingTx(ctx, tx, bindingID, false)
		if err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		if _, err := s.pgGetAppTx(ctx, tx, binding.AppID, true); err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		service, err := s.pgGetBackingServiceTx(ctx, tx, binding.ServiceID, true)
		if err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		if managedPostgresServiceIsSuspended(service) {
			return model.ServiceBinding{}, ErrConflict
		}
		activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, binding.AppID, binding.ServiceID)
		if err != nil {
			return model.ServiceBinding{}, err
		}
		if activeDatabaseMutation {
			return model.ServiceBinding{}, ErrConflict
		}
		lockedBinding, err := s.pgGetServiceBindingTx(ctx, tx, bindingID, true)
		if err != nil {
			return model.ServiceBinding{}, mapDBErr(err)
		}
		if lockedBinding.AppID != binding.AppID || lockedBinding.ServiceID != binding.ServiceID {
			return model.ServiceBinding{}, ErrConflict
		}
		binding = lockedBinding
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_service_bindings WHERE id = $1`, bindingID); err != nil {
			return model.ServiceBinding{}, fmt.Errorf("delete service binding %s: %w", bindingID, err)
		}
		return binding, nil
	})
}

func hydrateAppBackingServices(state *storeProjection, app *model.App) {
	hydrateAppBackingServicesWithIndex(newAppBackingServiceIndex(state), app)
}

func applyDesiredSpecBackingServicesState(state *storeProjection, app *model.App, desiredSpec *model.AppSpec) error {
	if state == nil || app == nil || desiredSpec == nil || desiredSpec.Postgres == nil {
		return nil
	}
	if serviceIndex := findManagedBackingServiceByAppAndType(state, app.ID, model.BackingServiceTypePostgres); serviceIndex >= 0 {
		now := time.Now().UTC()
		service := cloneBackingService(state.BackingServices[serviceIndex])
		if err := reconcileManagedPostgresRuntimeResources(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := ensureManagedPostgresPasswordWithExisting(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := validateManagedPostgresSuspensionTransition(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := validateManagedPostgresSpecForAppName(app.Name, desiredSpec.Postgres); err != nil {
			return err
		}
		normalized := normalizeManagedPostgresSpec(appNameForService(&service, app), app.Spec.RuntimeID, *desiredSpec.Postgres)
		service.Type = model.BackingServiceTypePostgres
		service.Provisioner = model.BackingServiceProvisionerManaged
		service.Status = model.BackingServiceStatusActive
		service.Spec.Postgres = &normalized
		service.UpdatedAt = now
		state.BackingServices[serviceIndex] = service
		ensureAppServiceBindingState(state, *app, service, defaultPostgresBindingEnv(normalized), now)
		desiredSpec.Postgres = nil
		return nil
	}

	if appHasBindingToServiceType(state, app.ID, model.BackingServiceTypePostgres) {
		desiredSpec.Postgres = nil
		return nil
	}

	if err := reconcileManagedPostgresRuntimeResources(desiredSpec.Postgres, nil); err != nil {
		return err
	}
	if err := ensureManagedPostgresPassword(desiredSpec.Postgres); err != nil {
		return err
	}
	if desiredSpec.Postgres.Suspended {
		return ErrInvalidInput
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, desiredSpec.Postgres); err != nil {
		return err
	}

	appCopy := *app
	if cloned := cloneAppSpec(desiredSpec); cloned != nil {
		appCopy.Spec = *cloned
	}
	appCopy.Spec.Postgres.ServiceName = appmanageddb.NewPostgresServiceName(appCopy.Name, appCopy.Spec.Postgres.ServiceName)
	service, binding := ownedManagedPostgresResources(appCopy)
	service.Name = nextAvailableBackingServiceName(state, app.TenantID, app.ProjectID, service.Name)
	state.BackingServices = append(state.BackingServices, service)
	state.ServiceBindings = append(state.ServiceBindings, binding)
	desiredSpec.Postgres = nil
	return nil
}

func applyManagedPostgresLifecycleState(state *storeProjection, app *model.App, op *model.Operation) error {
	if state == nil || app == nil || op == nil || op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		return ErrInvalidInput
	}
	serviceID := strings.TrimSpace(op.ServiceID)
	serviceIndex := findBackingService(state, serviceID)
	if serviceID == "" || serviceIndex < 0 {
		return ErrInvalidInput
	}
	service := cloneBackingService(state.BackingServices[serviceIndex])
	if service.TenantID != app.TenantID || service.ProjectID != app.ProjectID || !isManagedPostgresService(service) || service.Spec.Postgres == nil {
		return ErrInvalidInput
	}
	ownerAppID := strings.TrimSpace(service.OwnerAppID)
	if ownerAppID != strings.TrimSpace(app.ID) {
		if ownerAppID != "" || findServiceBindingByAppAndService(state, app.ID, service.ID) < 0 {
			return ErrInvalidInput
		}
	}
	wantSuspended := op.Type == model.OperationTypeDatabaseSuspend
	if op.Type != model.OperationTypeDatabaseSuspend && op.Type != model.OperationTypeDatabaseResume {
		return ErrInvalidInput
	}
	if op.DesiredSpec.Postgres.Suspended != wantSuspended {
		return ErrInvalidInput
	}
	postgres := *model.CloneAppPostgresSpec(service.Spec.Postgres)
	postgres.Suspended = wantSuspended
	service.Spec.Postgres = &postgres
	service.UpdatedAt = time.Now().UTC()
	state.BackingServices[serviceIndex] = service
	// PostgreSQL remains externalized from AppSpec. Only the exact backing
	// service selected by ServiceID is changed by this operation.
	op.DesiredSpec.Postgres = nil
	return nil
}

func OverlayDesiredManagedPostgres(app model.App) (model.App, error) {
	if app.Spec.Postgres == nil {
		return app, nil
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, app.Spec.Postgres); err != nil {
		return model.App{}, err
	}

	out := app
	normalized := normalizeManagedPostgresSpec(out.Name, out.Spec.RuntimeID, *out.Spec.Postgres)

	if index := findAppManagedBackingServiceByType(out, model.BackingServiceTypePostgres); index >= 0 {
		service := out.BackingServices[index]
		serviceCopy := cloneBackingService(service)
		serviceCopy.Spec.Postgres = &normalized
		out.BackingServices[index] = serviceCopy
		ensureBoundPostgresViewBinding(&out, serviceCopy, normalized)
		out.Spec.Postgres = nil
		return out, nil
	}

	if appHasBoundServiceType(out, model.BackingServiceTypePostgres) {
		out.Spec.Postgres = nil
		return out, nil
	}

	out.Spec.Postgres = &normalized
	service, binding := appManagedPostgresResources(out)
	out.BackingServices = append(out.BackingServices, service)
	out.Bindings = append(out.Bindings, binding)
	sortBackingServices(out.BackingServices)
	sortServiceBindings(out.Bindings)
	out.Spec.Postgres = nil
	return out, nil
}

// findAppManagedBackingServiceByType keeps the app projection compatible with
// legacy backing-service rows that have no owner_app_id. A valid binding is
// the relationship of record in that case, so desired Postgres changes must
// update the bound service instead of being silently discarded.
func findAppManagedBackingServiceByType(app model.App, serviceType string) int {
	for index, service := range app.BackingServices {
		if isDeletedBackingService(service) || service.Spec.Postgres == nil && serviceType == model.BackingServiceTypePostgres {
			continue
		}
		if strings.EqualFold(service.Type, serviceType) && strings.TrimSpace(service.OwnerAppID) == strings.TrimSpace(app.ID) {
			return index
		}
	}
	for _, binding := range app.Bindings {
		if strings.TrimSpace(binding.AppID) != strings.TrimSpace(app.ID) {
			continue
		}
		for index, service := range app.BackingServices {
			if service.ID != binding.ServiceID || isDeletedBackingService(service) {
				continue
			}
			if serviceType == model.BackingServiceTypePostgres && service.Spec.Postgres == nil {
				continue
			}
			if strings.EqualFold(service.Type, serviceType) {
				return index
			}
		}
	}
	return -1
}

func isDeletedBackingService(service model.BackingService) bool {
	return strings.EqualFold(strings.TrimSpace(service.Status), model.BackingServiceStatusDeleted)
}

func cloneBackingService(service model.BackingService) model.BackingService {
	out := service
	out.Spec = cloneBackingServiceSpec(service.Spec)
	if service.RuntimeStatus != nil {
		status := *service.RuntimeStatus
		out.RuntimeStatus = &status
	}
	return out
}

func cloneBackingServiceSpec(spec model.BackingServiceSpec) model.BackingServiceSpec {
	out := spec
	out.Postgres = model.CloneAppPostgresSpec(spec.Postgres)
	return out
}

func backingServiceSpecRuntimeID(service model.BackingService) string {
	if service.Spec.Postgres != nil {
		return strings.TrimSpace(service.Spec.Postgres.RuntimeID)
	}
	return ""
}

func cloneServiceBinding(binding model.ServiceBinding) model.ServiceBinding {
	out := binding
	out.Env = cloneMap(binding.Env)
	return out
}

func backingServiceTypeFromSpec(spec model.BackingServiceSpec) string {
	switch {
	case spec.Postgres != nil:
		return model.BackingServiceTypePostgres
	default:
		return ""
	}
}

func normalizeBackingServiceForPersist(service *model.BackingService, app *model.App) error {
	if service == nil {
		return ErrInvalidInput
	}
	service.Name = model.Slugify(service.Name)
	if service.Name == "" {
		service.Name = "service"
	}
	if service.Provisioner == "" {
		service.Provisioner = model.BackingServiceProvisionerManaged
	}
	if service.Status == "" {
		service.Status = model.BackingServiceStatusActive
	}
	if service.Type == "" {
		service.Type = backingServiceTypeFromSpec(service.Spec)
	}
	switch service.Type {
	case model.BackingServiceTypePostgres:
		if service.Spec.Postgres == nil {
			return ErrInvalidInput
		}
		if err := ensureManagedPostgresPassword(service.Spec.Postgres); err != nil {
			return err
		}
		if err := normalizePostgresSpecResources(service.Spec.Postgres); err != nil {
			return err
		}
		if err := validateManagedPostgresSpecForAppName(appNameForService(service, app), service.Spec.Postgres); err != nil {
			return err
		}
		runtimeID := ""
		if app != nil {
			runtimeID = app.Spec.RuntimeID
		}
		normalized := normalizeManagedPostgresSpec(appNameForService(service, app), runtimeID, *service.Spec.Postgres)
		service.Spec.Postgres = &normalized
		if strings.TrimSpace(service.Description) == "" {
			service.Description = "Managed postgres service"
			if app != nil {
				service.Description = "Managed postgres for " + app.Name
			}
		}
	default:
		return ErrInvalidInput
	}
	return nil
}

func ensureManagedPostgresPassword(spec *model.AppPostgresSpec) error {
	if spec == nil || strings.TrimSpace(spec.Password) != "" {
		return nil
	}
	password, err := randomHexString(24)
	if err != nil {
		return fmt.Errorf("generate managed postgres password: %w", err)
	}
	spec.Password = password
	return nil
}

func ensureManagedPostgresPasswordWithExisting(spec *model.AppPostgresSpec, existing *model.AppPostgresSpec) error {
	if spec == nil || strings.TrimSpace(spec.Password) != "" {
		return nil
	}
	if existing != nil && strings.TrimSpace(existing.Password) != "" {
		spec.Password = existing.Password
		return nil
	}
	return ensureManagedPostgresPassword(spec)
}

func randomHexString(numBytes int) (string, error) {
	if numBytes <= 0 {
		numBytes = 16
	}
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func validateManagedPostgresSpecForAppName(appName string, spec *model.AppPostgresSpec) error {
	if spec == nil {
		return nil
	}
	if storagecapacity.ManagedClass(strings.TrimSpace(spec.StorageClassName)) {
		return storagecapacity.Unsupported("database replicas require a dedicated database storage class")
	}
	if err := model.ValidateManagedPostgresUser(appName, *spec); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return nil
}

// reconcileManagedPostgresRuntimeResources makes RuntimeResources a
// server-owned field for every ordinary app and backing-service mutation. A
// caller may round-trip the exact current value, but cannot create or change
// it. Omitting the read-only field preserves the persisted target. The
// dedicated in-place resize operation updates it through a narrower store
// transaction instead of this helper.
func reconcileManagedPostgresRuntimeResources(desired, current *model.AppPostgresSpec) error {
	if desired == nil {
		return nil
	}
	if desired.EndpointServiceName != "" && (current == nil || desired.EndpointServiceName != current.EndpointServiceName) {
		return ErrInvalidInput
	}
	if current != nil {
		desired.EndpointServiceName = current.EndpointServiceName
	}
	if desired.CredentialSecretName != "" && (current == nil || desired.CredentialSecretName != current.CredentialSecretName) {
		return ErrInvalidInput
	}
	if current != nil {
		desired.CredentialSecretName = current.CredentialSecretName
	}
	if desired.RuntimeResources != nil {
		if current == nil || current.RuntimeResources == nil || *desired.RuntimeResources != *current.RuntimeResources {
			return ErrInvalidInput
		}
	}
	if current == nil {
		desired.RuntimeResources = nil
		return nil
	}
	desired.RuntimeResources = model.CloneResourceSpec(current.RuntimeResources)
	return nil
}

func normalizeBindingForPersist(binding *model.ServiceBinding, service model.BackingService) error {
	if binding == nil {
		return ErrInvalidInput
	}
	binding.Alias = defaultServiceBindingAlias(binding.Alias, service)
	if len(binding.Env) == 0 {
		switch service.Type {
		case model.BackingServiceTypePostgres:
			if service.Spec.Postgres == nil {
				return ErrInvalidInput
			}
			binding.Env = defaultPostgresBindingEnv(*service.Spec.Postgres)
		default:
			return ErrInvalidInput
		}
	}
	return nil
}

func normalizeManagedPostgresSpec(appName, appRuntimeID string, spec model.AppPostgresSpec) model.AppPostgresSpec {
	return appmanageddb.NormalizePostgresSpec(appName, appRuntimeID, spec)
}

func ownedManagedPostgresResources(app model.App) (model.BackingService, model.ServiceBinding) {
	service, binding := appManagedPostgresResources(app)
	now := time.Now().UTC()
	service.TenantID = app.TenantID
	service.ProjectID = app.ProjectID
	service.OwnerAppID = app.ID
	service.Name = defaultOwnedBackingServiceName(app.Name, service.Type)
	service.Description = "Managed postgres for " + app.Name
	service.Provisioner = model.BackingServiceProvisionerManaged
	service.Status = model.BackingServiceStatusActive
	service.CreatedAt = now
	service.UpdatedAt = now

	binding.TenantID = app.TenantID
	binding.AppID = app.ID
	binding.ServiceID = service.ID
	binding.Alias = defaultServiceBindingAlias("", service)
	binding.CreatedAt = now
	binding.UpdatedAt = now
	return service, binding
}

func appManagedPostgresResources(app model.App) (model.BackingService, model.ServiceBinding) {
	spec := normalizeManagedPostgresSpec(app.Name, app.Spec.RuntimeID, *app.Spec.Postgres)
	service := model.BackingService{
		ID:          "app-postgres-" + app.ID,
		TenantID:    app.TenantID,
		ProjectID:   app.ProjectID,
		OwnerAppID:  app.ID,
		Name:        defaultOwnedBackingServiceName(app.Name, model.BackingServiceTypePostgres),
		Description: "Managed postgres for " + app.Name,
		Type:        model.BackingServiceTypePostgres,
		Provisioner: model.BackingServiceProvisionerManaged,
		Status:      model.BackingServiceStatusActive,
		Spec: model.BackingServiceSpec{
			Postgres: &spec,
		},
	}
	binding := model.ServiceBinding{
		ID:        "app-postgres-binding-" + app.ID,
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ServiceID: service.ID,
		Alias:     "postgres",
		Env:       defaultPostgresBindingEnv(spec),
	}
	return service, binding
}

func appHasBoundServiceType(app model.App, serviceType string) bool {
	servicesByID := make(map[string]model.BackingService, len(app.BackingServices))
	for _, service := range app.BackingServices {
		servicesByID[service.ID] = service
	}

	for _, binding := range app.Bindings {
		service, ok := servicesByID[binding.ServiceID]
		if !ok {
			continue
		}
		if service.Type == serviceType && !isDeletedBackingService(service) {
			return true
		}
	}
	return false
}

func appHasManagedPostgresService(app model.App) bool {
	if app.Spec.Postgres != nil {
		return true
	}

	servicesByID := make(map[string]model.BackingService, len(app.BackingServices))
	for _, service := range app.BackingServices {
		servicesByID[service.ID] = service
	}

	for _, binding := range app.Bindings {
		service, ok := servicesByID[binding.ServiceID]
		if !ok {
			continue
		}
		if isManagedPostgresService(service) {
			return true
		}
	}

	for _, service := range app.BackingServices {
		if strings.TrimSpace(service.OwnerAppID) == strings.TrimSpace(app.ID) && isManagedPostgresService(service) {
			return true
		}
	}

	return false
}

func OwnedManagedPostgresSpec(app model.App) *model.AppPostgresSpec {
	return appmanageddb.OwnedPostgresSpec(app)
}

func prepareManagedPostgresLifecycleOperation(app model.App, op *model.Operation, suspended bool) error {
	if op == nil {
		return ErrInvalidInput
	}
	target, err := ManagedPostgresOperationTargetForApp(app, op.ServiceID)
	if err != nil || target == nil || target.Service == nil || strings.TrimSpace(target.ServiceID) == "" {
		return ErrInvalidInput
	}
	ownerAppID := strings.TrimSpace(target.Service.OwnerAppID)
	if ownerAppID != "" && ownerAppID != strings.TrimSpace(app.ID) {
		return ErrInvalidInput
	}
	// Lifecycle operations are deliberately narrow. Ignore a caller-supplied
	// app spec so suspend/resume cannot smuggle unrelated workload changes into
	// the completion transaction.
	op.DesiredSpec = cloneAppSpec(&app.Spec)
	if op.DesiredSpec == nil {
		return ErrInvalidInput
	}
	postgresCopy := *model.CloneAppPostgresSpec(&target.Postgres)
	postgresCopy.Suspended = suspended
	op.DesiredSpec.Postgres = &postgresCopy
	op.ServiceID = strings.TrimSpace(target.ServiceID)
	runtimeID := strings.TrimSpace(postgresCopy.RuntimeID)
	if runtimeID == "" {
		runtimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	op.SourceRuntimeID = runtimeID
	op.TargetRuntimeID = runtimeID
	// This spec is reconstructed from the persisted service above. Never
	// accept a caller-selected elastic class or a placement change here.
	if target.Postgres.StorageClassName == storagecapacity.NodeElasticClass {
		if ownerAppID != "" || target.Postgres.Instances != 1 || target.Postgres.PrimaryNodeName == "" {
			return storagecapacity.RevisionChanged()
		}
		return model.ValidateManagedPostgresUser(app.Name, postgresCopy)
	}
	return validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres)
}

func validateManagedPostgresSuspensionTransition(desired, current *model.AppPostgresSpec) error {
	if desired == nil {
		return nil
	}
	if current == nil {
		if desired.Suspended {
			return ErrInvalidInput
		}
		return nil
	}
	if desired.Suspended != current.Suspended {
		return ErrInvalidInput
	}
	return nil
}

func validateManagedPostgresSuspensionForOperation(operationType string, desired, current *model.AppPostgresSpec) error {
	if operationType == model.OperationTypeDatabaseSuspend || operationType == model.OperationTypeDatabaseResume {
		return nil
	}
	return validateManagedPostgresSuspensionTransition(desired, current)
}

func managedPostgresServiceIsSuspended(service model.BackingService) bool {
	return isManagedPostgresService(service) && service.Spec.Postgres != nil && service.Spec.Postgres.Suspended
}

func appHasSuspendedManagedPostgres(app model.App) bool {
	if app.Spec.Postgres != nil && app.Spec.Postgres.Suspended {
		return true
	}
	for _, service := range app.BackingServices {
		if managedPostgresServiceIsSuspended(service) {
			return true
		}
	}
	return false
}

func appHasDesiredOrCurrentReplicas(app model.App) bool {
	return app.Spec.Replicas > 0 || app.Status.CurrentReplicas > 0
}

func operationWouldRunApp(app model.App, op model.Operation) bool {
	switch op.Type {
	case model.OperationTypeImport, model.OperationTypeDeploy:
		return op.DesiredSpec != nil && op.DesiredSpec.Replicas > 0
	case model.OperationTypeScale:
		return op.DesiredReplicas != nil && *op.DesiredReplicas > 0
	case model.OperationTypeMigrate, model.OperationTypeFailover:
		if op.DesiredSpec != nil {
			return op.DesiredSpec.Replicas > 0
		}
		return app.Spec.Replicas > 0 || app.Status.CurrentReplicas > 0
	default:
		return false
	}
}

func validateManagedPostgresActiveForOperation(app model.App, op model.Operation) error {
	switch op.Type {
	case model.OperationTypeMigrate,
		model.OperationTypeFailover,
		model.OperationTypeDatabaseSwitchover,
		model.OperationTypeDatabaseLocalize, storagerecovery.OperationType:
	default:
		return nil
	}
	postgres := ManagedPostgresSpecForOperation(app, op.ServiceID)
	if postgres != nil && postgres.Suspended {
		return ErrConflict
	}
	return nil
}

type ManagedPostgresOperationTarget struct {
	ServiceID string
	Service   *model.BackingService
	Postgres  model.AppPostgresSpec
	AppOwned  bool
}

func ManagedPostgresOperationTargetForApp(app model.App, serviceID string) (*ManagedPostgresOperationTarget, error) {
	serviceID = strings.TrimSpace(serviceID)
	if serviceID == "" {
		if app.Spec.Postgres != nil {
			normalized := normalizeManagedPostgresSpec(app.Name, app.Spec.RuntimeID, *app.Spec.Postgres)
			return &ManagedPostgresOperationTarget{
				Postgres: normalized,
				AppOwned: true,
			}, nil
		}
		for _, service := range app.BackingServices {
			if strings.TrimSpace(service.OwnerAppID) != strings.TrimSpace(app.ID) {
				continue
			}
			if !isManagedPostgresService(service) || service.Spec.Postgres == nil {
				continue
			}
			serviceCopy := cloneBackingService(service)
			normalized := normalizeManagedPostgresSpec(appNameForService(&serviceCopy, &app), app.Spec.RuntimeID, *serviceCopy.Spec.Postgres)
			serviceCopy.Spec.Postgres = &normalized
			return &ManagedPostgresOperationTarget{
				ServiceID: serviceCopy.ID,
				Service:   &serviceCopy,
				Postgres:  normalized,
				AppOwned:  true,
			}, nil
		}
		for _, service := range app.BackingServices {
			ownerAppID := strings.TrimSpace(service.OwnerAppID)
			if ownerAppID != "" && ownerAppID != strings.TrimSpace(app.ID) {
				continue
			}
			if !app.HasServiceBinding(service.ID) {
				continue
			}
			if !isManagedPostgresService(service) || service.Spec.Postgres == nil {
				continue
			}
			serviceCopy := cloneBackingService(service)
			normalized := normalizeManagedPostgresSpec(appNameForService(&serviceCopy, &app), app.Spec.RuntimeID, *serviceCopy.Spec.Postgres)
			serviceCopy.Spec.Postgres = &normalized
			return &ManagedPostgresOperationTarget{
				ServiceID: serviceCopy.ID,
				Service:   &serviceCopy,
				Postgres:  normalized,
				AppOwned:  strings.TrimSpace(serviceCopy.OwnerAppID) == strings.TrimSpace(app.ID),
			}, nil
		}
		return nil, nil
	}

	for _, service := range app.BackingServices {
		if strings.TrimSpace(service.ID) != serviceID {
			continue
		}
		if !isManagedPostgresService(service) || service.Spec.Postgres == nil {
			return nil, ErrInvalidInput
		}
		appOwned := strings.TrimSpace(service.OwnerAppID) == strings.TrimSpace(app.ID)
		if !appOwned && !app.HasServiceBinding(serviceID) {
			return nil, ErrInvalidInput
		}
		serviceCopy := cloneBackingService(service)
		normalized := normalizeManagedPostgresSpec(appNameForService(&serviceCopy, &app), app.Spec.RuntimeID, *serviceCopy.Spec.Postgres)
		serviceCopy.Spec.Postgres = &normalized
		return &ManagedPostgresOperationTarget{
			ServiceID: serviceCopy.ID,
			Service:   &serviceCopy,
			Postgres:  normalized,
			AppOwned:  appOwned,
		}, nil
	}
	return nil, ErrInvalidInput
}

func ManagedPostgresSpecForOperation(app model.App, serviceID string) *model.AppPostgresSpec {
	target, err := ManagedPostgresOperationTargetForApp(app, serviceID)
	if err != nil || target == nil {
		return nil
	}
	return model.CloneAppPostgresSpec(&target.Postgres)
}

func ensureBoundPostgresViewBinding(app *model.App, service model.BackingService, spec model.AppPostgresSpec) {
	if app == nil {
		return
	}
	for index, binding := range app.Bindings {
		if binding.ServiceID != service.ID {
			continue
		}
		bindingCopy := cloneServiceBinding(binding)
		bindingCopy.Alias = defaultServiceBindingAlias(bindingCopy.Alias, service)
		bindingCopy.Env = defaultPostgresBindingEnv(spec)
		app.Bindings[index] = bindingCopy
		return
	}

	app.Bindings = append(app.Bindings, model.ServiceBinding{
		ID:        "app-postgres-binding-" + app.ID,
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ServiceID: service.ID,
		Alias:     defaultServiceBindingAlias("", service),
		Env:       defaultPostgresBindingEnv(spec),
	})
	sortServiceBindings(app.Bindings)
}

func defaultOwnedBackingServiceName(appName, serviceType string) string {
	switch serviceType {
	case model.BackingServiceTypePostgres:
		return serviceResourceName(appName)
	default:
		return serviceResourceName(appName) + "-service"
	}
}

func defaultServiceBindingAlias(alias string, service model.BackingService) string {
	alias = strings.TrimSpace(alias)
	if alias != "" {
		return alias
	}
	switch service.Type {
	case model.BackingServiceTypePostgres:
		return "postgres"
	default:
		return service.Name
	}
}

func defaultPostgresBindingEnv(spec model.AppPostgresSpec) map[string]string {
	return map[string]string{
		"DB_TYPE":     "postgres",
		"DB_HOST":     model.PostgresEndpointName(spec),
		"DB_PORT":     "5432",
		"DB_USER":     spec.User,
		"DB_PASSWORD": spec.Password,
		"DB_NAME":     spec.Database,
	}
}

func serviceResourceName(name string) string {
	return appmanageddb.ServiceResourceName(name)
}

func appNameForService(service *model.BackingService, app *model.App) string {
	if app != nil {
		return app.Name
	}
	if strings.TrimSpace(service.Name) != "" {
		name := service.Name
		if strings.HasSuffix(name, "-postgres") {
			return strings.TrimSuffix(name, "-postgres")
		}
		return name
	}
	return "service"
}

func sortBackingServices(services []model.BackingService) {
	sort.Slice(services, func(i, j int) bool {
		if services[i].CreatedAt.Equal(services[j].CreatedAt) {
			return services[i].ID < services[j].ID
		}
		return services[i].CreatedAt.Before(services[j].CreatedAt)
	})
}

func sortServiceBindings(bindings []model.ServiceBinding) {
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].CreatedAt.Equal(bindings[j].CreatedAt) {
			return bindings[i].ID < bindings[j].ID
		}
		return bindings[i].CreatedAt.Before(bindings[j].CreatedAt)
	})
}

func backingServiceNameExists(state *storeProjection, tenantID, projectID, name, exceptID string) bool {
	for _, service := range state.BackingServices {
		if service.ID == exceptID || isDeletedBackingService(service) {
			continue
		}
		if service.TenantID == tenantID && service.ProjectID == projectID && strings.EqualFold(service.Name, name) {
			return true
		}
	}
	return false
}

func nextAvailableBackingServiceName(state *storeProjection, tenantID, projectID, base string) string {
	base = model.Slugify(base)
	if base == "" {
		base = "service"
	}
	candidate := base
	for attempt := 1; backingServiceNameExists(state, tenantID, projectID, candidate, ""); attempt++ {
		candidate = fmt.Sprintf("%s-%d", base, attempt+1)
	}
	return candidate
}

func hasServiceBindings(state *storeProjection, serviceID string) bool {
	for _, binding := range state.ServiceBindings {
		if binding.ServiceID == serviceID {
			return true
		}
	}
	return false
}

func appHasBindingToServiceType(state *storeProjection, appID, serviceType string) bool {
	for _, binding := range state.ServiceBindings {
		if binding.AppID != appID {
			continue
		}
		serviceIndex := findBackingService(state, binding.ServiceID)
		if serviceIndex < 0 {
			continue
		}
		if state.BackingServices[serviceIndex].Type == serviceType && !isDeletedBackingService(state.BackingServices[serviceIndex]) {
			return true
		}
	}
	return false
}

func ensureAppServiceBindingState(state *storeProjection, app model.App, service model.BackingService, env map[string]string, now time.Time) {
	index := findServiceBindingByAppAndService(state, app.ID, service.ID)
	if index >= 0 {
		state.ServiceBindings[index].Alias = defaultServiceBindingAlias(state.ServiceBindings[index].Alias, service)
		state.ServiceBindings[index].Env = cloneMap(env)
		state.ServiceBindings[index].UpdatedAt = now
		return
	}

	state.ServiceBindings = append(state.ServiceBindings, model.ServiceBinding{
		ID:        model.NewID("binding"),
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ServiceID: service.ID,
		Alias:     defaultServiceBindingAlias("", service),
		Env:       cloneMap(env),
		CreatedAt: now,
		UpdatedAt: now,
	})
}

func deleteServiceBindingsByApp(bindings []model.ServiceBinding, appID string) []model.ServiceBinding {
	filtered := bindings[:0]
	for _, binding := range bindings {
		if binding.AppID == appID {
			continue
		}
		filtered = append(filtered, binding)
	}
	return filtered
}

func deleteOwnedBackingServicesByApp(services []model.BackingService, appID string) []model.BackingService {
	filtered := services[:0]
	for _, service := range services {
		if service.OwnerAppID == appID {
			continue
		}
		filtered = append(filtered, service)
	}
	return filtered
}

func findBackingService(state *storeProjection, id string) int {
	for index, service := range state.BackingServices {
		if service.ID == id {
			return index
		}
	}
	return -1
}

func findOwnedBackingServiceByAppAndType(state *storeProjection, appID, serviceType string) int {
	for index, service := range state.BackingServices {
		if service.OwnerAppID != appID {
			continue
		}
		if isDeletedBackingService(service) {
			continue
		}
		if strings.EqualFold(service.Type, serviceType) {
			return index
		}
	}
	return -1
}

// findManagedBackingServiceByAppAndType also accepts a valid service binding
// for legacy rows that predate owner_app_id. The binding is the relationship
// of record for those rows; silently discarding a desired update would leave
// the app and its backing service permanently divergent.
func findManagedBackingServiceByAppAndType(state *storeProjection, appID, serviceType string) int {
	if index := findOwnedBackingServiceByAppAndType(state, appID, serviceType); index >= 0 {
		return index
	}
	for _, binding := range state.ServiceBindings {
		if binding.AppID != appID {
			continue
		}
		index := findBackingService(state, binding.ServiceID)
		if index < 0 {
			continue
		}
		service := state.BackingServices[index]
		if isDeletedBackingService(service) || !strings.EqualFold(service.Type, serviceType) {
			continue
		}
		return index
	}
	return -1
}

func findServiceBinding(state *storeProjection, id string) int {
	for index, binding := range state.ServiceBindings {
		if binding.ID == id {
			return index
		}
	}
	return -1
}

func findServiceBindingByAppAndService(state *storeProjection, appID, serviceID string) int {
	for index, binding := range state.ServiceBindings {
		if binding.AppID == appID && binding.ServiceID == serviceID {
			return index
		}
	}
	return -1
}

func requiresExclusiveBinding(service model.BackingService) bool {
	return isManagedPostgresService(service)
}

func isManagedPostgresService(service model.BackingService) bool {
	return appmanageddb.IsActiveManagedPostgres(service)
}

func (s *Store) pgHasInFlightManagedPostgresExclusiveMutationTx(ctx context.Context, tx *sql.Tx, appID, serviceID string) (bool, error) {
	appID = strings.TrimSpace(appID)
	serviceID = strings.TrimSpace(serviceID)
	if appID == "" && serviceID == "" {
		return false, ErrInvalidInput
	}
	query := `
SELECT EXISTS (
	SELECT 1
	FROM fugue_operations
	WHERE (type IN ($1, $2, $3, 'database-recover', 'database-image-migrate', 'database-replica-retire', 'database-source-retire')
		 OR (type='app_storage_capacity' AND coalesce(service_id,'') <> ''))
	  AND status IN ($4, $5, $6)
`
	args := []any{
		model.OperationTypeDatabaseSuspend,
		model.OperationTypeDatabaseResume,
		model.OperationTypeDatabaseResize,
		model.OperationStatusPending,
		model.OperationStatusRunning,
		model.OperationStatusWaitingAgent,
	}
	if appID != "" {
		query += fmt.Sprintf("\t  AND app_id = $%d\n", len(args)+1)
		args = append(args, appID)
	}
	if serviceID != "" {
		query += fmt.Sprintf("\t  AND service_id = $%d\n", len(args)+1)
		args = append(args, serviceID)
	}
	// Transfers own every service and app in the approved plan. The queue's
	// anchor alone cannot fence a secondary app or its independent database.
	query += ") OR EXISTS (SELECT 1 FROM fugue_operations WHERE type='project-transfer' AND status IN ($4, $5, $6) AND ("
	var affected []string
	if appID != "" {
		affected = append(affected, "desired_source_json->'project_transfer'->'app_ids' ? $7")
	}
	if serviceID != "" {
		affected = append(affected, fmt.Sprintf("desired_source_json->'project_transfer'->'service_ids' ? $%d", len(args)))
	}
	query += strings.Join(affected, " OR ") + ")"
	query += ")\n"
	var active bool
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&active); err != nil {
		return false, fmt.Errorf("check active managed postgres exclusive mutation: %w", err)
	}
	return active, nil
}

func (s *Store) pgHydrateAppBackingServices(ctx context.Context, app *model.App) error {
	return s.pgHydrateAppBackingServicesWithQueryer(ctx, s.db, app)
}

func (s *Store) pgHydrateAppsBackingServices(ctx context.Context, apps []model.App) error {
	return s.pgHydrateAppsBackingServicesWithQueryer(ctx, s.db, apps)
}

func (s *Store) pgHydrateAppBackingServicesWithQueryer(ctx context.Context, queryer sqlQueryer, app *model.App) error {
	if app == nil {
		return nil
	}
	rows, err := queryer.QueryContext(ctx, `
	SELECT b.id, b.tenant_id, b.app_id, b.service_id, b.alias, b.env_json, b.created_at, b.updated_at,
	       s.id, s.tenant_id, s.project_id, s.owner_app_id, s.name, s.description, s.type, s.provisioner, s.status, s.spec_json, s.current_runtime_started_at, s.current_runtime_ready_at, s.created_at, s.updated_at
	FROM fugue_service_bindings AS b
	JOIN fugue_backing_services AS s ON s.id = b.service_id
WHERE b.app_id = $1
ORDER BY b.created_at ASC, s.created_at ASC
`, app.ID)
	if err != nil {
		return fmt.Errorf("query app backing services: %w", err)
	}
	defer rows.Close()

	bindings := make([]model.ServiceBinding, 0)
	servicesByID := make(map[string]model.BackingService)
	for rows.Next() {
		binding, service, err := scanBoundBackingService(rows)
		if err != nil {
			return err
		}
		if isDeletedBackingService(service) {
			continue
		}
		bindings = append(bindings, binding)
		servicesByID[service.ID] = service
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate app backing services: %w", err)
	}

	services := make([]model.BackingService, 0, len(servicesByID))
	for _, service := range servicesByID {
		services = append(services, service)
	}
	sortBackingServices(services)
	sortServiceBindings(bindings)

	app.Bindings = bindings
	app.BackingServices = services
	return nil
}

func (s *Store) pgHydrateAppsBackingServicesWithQueryer(
	ctx context.Context,
	queryer sqlQueryer,
	apps []model.App,
) error {
	if len(apps) == 0 {
		return nil
	}

	appIDs := make([]string, 0, len(apps))
	appsByID := make(map[string]*model.App, len(apps))
	for index := range apps {
		appID := strings.TrimSpace(apps[index].ID)
		if appID == "" {
			continue
		}
		apps[index].Bindings = nil
		apps[index].BackingServices = nil
		appIDs = append(appIDs, appID)
		appsByID[appID] = &apps[index]
	}

	appIDs = sortedTrimmedStringKeys(trimmedStringSet(appIDs))
	if len(appIDs) == 0 {
		return nil
	}

	args := make([]any, 0, len(appIDs))
	for _, appID := range appIDs {
		args = append(args, appID)
	}

	rows, err := queryer.QueryContext(ctx, fmt.Sprintf(`
	SELECT b.id, b.tenant_id, b.app_id, b.service_id, b.alias, b.env_json, b.created_at, b.updated_at,
	       s.id, s.tenant_id, s.project_id, s.owner_app_id, s.name, s.description, s.type, s.provisioner, s.status, s.spec_json, s.current_runtime_started_at, s.current_runtime_ready_at, s.created_at, s.updated_at
	FROM fugue_service_bindings AS b
	JOIN fugue_backing_services AS s ON s.id = b.service_id
	WHERE b.app_id IN (%s)
	ORDER BY b.app_id ASC, b.created_at ASC, s.created_at ASC
`, sqlPlaceholderList(1, len(appIDs))), args...)
	if err != nil {
		return fmt.Errorf("query app backing services: %w", err)
	}
	defer rows.Close()

	bindingsByAppID := make(map[string][]model.ServiceBinding, len(appIDs))
	servicesByAppID := make(map[string]map[string]model.BackingService, len(appIDs))
	for rows.Next() {
		binding, service, err := scanBoundBackingService(rows)
		if err != nil {
			return err
		}
		if isDeletedBackingService(service) {
			continue
		}

		appID := strings.TrimSpace(binding.AppID)
		if appID == "" {
			continue
		}

		bindingsByAppID[appID] = append(bindingsByAppID[appID], binding)
		if _, ok := servicesByAppID[appID]; !ok {
			servicesByAppID[appID] = make(map[string]model.BackingService)
		}
		servicesByAppID[appID][service.ID] = service
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate app backing services: %w", err)
	}

	for appID, app := range appsByID {
		if bindings := bindingsByAppID[appID]; len(bindings) > 0 {
			app.Bindings = sortAndNormalizeBindings(bindings)
		}

		if serviceMap := servicesByAppID[appID]; len(serviceMap) > 0 {
			services := make([]model.BackingService, 0, len(serviceMap))
			for _, service := range serviceMap {
				services = append(services, service)
			}
			app.BackingServices = sortAndNormalizeServices(services)
		}
	}

	return nil
}

func (s *Store) pgApplyDesiredSpecBackingServicesTx(ctx context.Context, tx *sql.Tx, app *model.App, desiredSpec *model.AppSpec) error {
	if app == nil || desiredSpec == nil || desiredSpec.Postgres == nil {
		return nil
	}

	// Resolve ownership first, then fall back to a valid binding for legacy rows.
	service, found, err := s.pgGetOwnedBackingServiceByAppAndTypeTx(ctx, tx, app.ID, model.BackingServiceTypePostgres, true)
	if err != nil {
		return err
	}
	if !found {
		// Legacy binding fallback keeps persisted-service updates convergent across release revisions.
		// Older managed services may have a valid app binding but no
		// owner_app_id. Treat the binding as the relationship of record so a
		// deploy can still update the backing service instead of silently
		// discarding the requested Postgres spec.
		service, found, err = s.pgGetBoundBackingServiceByAppAndTypeTx(ctx, tx, app.ID, model.BackingServiceTypePostgres, true)
		if err != nil {
			return err
		}
	}
	if found {
		now := time.Now().UTC()
		if err := reconcileManagedPostgresRuntimeResources(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := ensureManagedPostgresPasswordWithExisting(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := validateManagedPostgresSuspensionTransition(desiredSpec.Postgres, service.Spec.Postgres); err != nil {
			return err
		}
		if err := validateManagedPostgresSpecForAppName(app.Name, desiredSpec.Postgres); err != nil {
			return err
		}
		normalized := normalizeManagedPostgresSpec(appNameForService(&service, app), app.Spec.RuntimeID, *desiredSpec.Postgres)
		service.Type = model.BackingServiceTypePostgres
		service.Provisioner = model.BackingServiceProvisionerManaged
		service.Status = model.BackingServiceStatusActive
		service.Spec.Postgres = &normalized
		service.UpdatedAt = now
		if err := s.pgUpdateBackingServiceTx(ctx, tx, service); err != nil {
			return err
		}
		if err := s.pgEnsureAppServiceBindingTx(ctx, tx, *app, service, defaultPostgresBindingEnv(normalized), now); err != nil {
			return err
		}
		desiredSpec.Postgres = nil
		return nil
	}

	if bound, err := s.pgAppHasBindingToServiceTypeTx(ctx, tx, app.ID, model.BackingServiceTypePostgres); err != nil {
		return err
	} else if bound {
		desiredSpec.Postgres = nil
		return nil
	}

	if err := reconcileManagedPostgresRuntimeResources(desiredSpec.Postgres, nil); err != nil {
		return err
	}
	if err := ensureManagedPostgresPassword(desiredSpec.Postgres); err != nil {
		return err
	}
	if desiredSpec.Postgres.Suspended {
		return ErrInvalidInput
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, desiredSpec.Postgres); err != nil {
		return err
	}

	appCopy := *app
	if cloned := cloneAppSpec(desiredSpec); cloned != nil {
		appCopy.Spec = *cloned
	}
	service, binding := ownedManagedPostgresResources(appCopy)
	service.Name = s.pgNextAvailableBackingServiceNameTx(ctx, tx, app.TenantID, app.ProjectID, service.Name)
	if err := s.pgInsertBackingServiceTx(ctx, tx, service); err != nil {
		return err
	}
	if err := s.pgInsertServiceBindingTx(ctx, tx, binding); err != nil {
		return err
	}
	desiredSpec.Postgres = nil
	return nil
}

func (s *Store) pgGetBoundBackingServiceByAppAndTypeTx(ctx context.Context, tx *sql.Tx, appID, serviceType string, forUpdate bool) (model.BackingService, bool, error) {
	query := `
SELECT s.id
FROM fugue_service_bindings AS b
JOIN fugue_backing_services AS s ON s.id = b.service_id
WHERE b.app_id = $1
  AND s.type = $2
  AND s.status <> $3
ORDER BY s.created_at ASC, s.id ASC
LIMIT 1
`
	if forUpdate {
		query += ` FOR UPDATE OF s`
	}
	var serviceID string
	if err := tx.QueryRowContext(ctx, query, appID, serviceType, model.BackingServiceStatusDeleted).Scan(&serviceID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.BackingService{}, false, nil
		}
		return model.BackingService{}, false, err
	}
	service, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, forUpdate)
	if err != nil {
		return model.BackingService{}, false, err
	}
	return service, true, nil
}

func (s *Store) pgApplyManagedPostgresLifecycleTx(ctx context.Context, tx *sql.Tx, app *model.App, op *model.Operation) error {
	if app == nil || op == nil || op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		return ErrInvalidInput
	}
	serviceID := strings.TrimSpace(op.ServiceID)
	if serviceID == "" {
		return ErrInvalidInput
	}
	service, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, true)
	if err != nil {
		return mapDBErr(err)
	}
	if service.TenantID != app.TenantID || service.ProjectID != app.ProjectID || !isManagedPostgresService(service) || service.Spec.Postgres == nil {
		return ErrInvalidInput
	}
	ownerAppID := strings.TrimSpace(service.OwnerAppID)
	if ownerAppID != strings.TrimSpace(app.ID) {
		if ownerAppID != "" {
			return ErrInvalidInput
		}
		binding, found, err := s.pgGetServiceBindingByAppAndServiceTx(ctx, tx, app.ID, service.ID)
		if err != nil {
			return err
		}
		if !found || binding.TenantID != app.TenantID {
			return ErrInvalidInput
		}
	}
	wantSuspended := op.Type == model.OperationTypeDatabaseSuspend
	if op.Type != model.OperationTypeDatabaseSuspend && op.Type != model.OperationTypeDatabaseResume {
		return ErrInvalidInput
	}
	if op.DesiredSpec.Postgres.Suspended != wantSuspended {
		return ErrInvalidInput
	}
	postgres := *model.CloneAppPostgresSpec(service.Spec.Postgres)
	postgres.Suspended = wantSuspended
	service.Spec.Postgres = &postgres
	service.UpdatedAt = time.Now().UTC()
	if err := s.pgUpdateBackingServiceTx(ctx, tx, service); err != nil {
		return err
	}
	op.DesiredSpec.Postgres = nil
	return nil
}

func (s *Store) pgValidateManagedPostgresLifecycleTargetTx(ctx context.Context, tx *sql.Tx, app *model.App, serviceID string) error {
	if app == nil {
		return ErrInvalidInput
	}
	serviceID = strings.TrimSpace(serviceID)
	if serviceID == "" {
		return ErrInvalidInput
	}
	service, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, true)
	if err != nil {
		return mapDBErr(err)
	}
	if service.TenantID != app.TenantID || service.ProjectID != app.ProjectID || !isManagedPostgresService(service) || service.Spec.Postgres == nil {
		return ErrInvalidInput
	}
	ownerAppID := strings.TrimSpace(service.OwnerAppID)
	if ownerAppID != "" && ownerAppID != strings.TrimSpace(app.ID) {
		return ErrConflict
	}
	rows, err := tx.QueryContext(ctx, `
SELECT tenant_id, app_id
FROM fugue_service_bindings
WHERE service_id = $1
FOR UPDATE
`, serviceID)
	if err != nil {
		return fmt.Errorf("list lifecycle target bindings: %w", err)
	}
	defer rows.Close()
	bindingCount := 0
	for rows.Next() {
		var tenantID, appID string
		if err := rows.Scan(&tenantID, &appID); err != nil {
			return fmt.Errorf("scan lifecycle target binding: %w", err)
		}
		bindingCount++
		if tenantID != app.TenantID || strings.TrimSpace(appID) != strings.TrimSpace(app.ID) {
			return ErrConflict
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate lifecycle target bindings: %w", err)
	}
	if bindingCount != 1 {
		return ErrConflict
	}
	serviceFound := false
	for index := range app.BackingServices {
		if strings.TrimSpace(app.BackingServices[index].ID) != serviceID {
			continue
		}
		app.BackingServices[index] = cloneBackingService(service)
		serviceFound = true
		break
	}
	if !serviceFound {
		return ErrConflict
	}
	return nil
}

func (s *Store) pgInsertBackingServiceTx(ctx context.Context, tx *sql.Tx, service model.BackingService) error {
	specJSON, err := marshalJSON(service.Spec)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_backing_services (id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
`, service.ID, nullIfEmpty(service.TenantID), service.ProjectID, nullIfEmpty(service.OwnerAppID), service.Name, service.Description, service.Type, service.Provisioner, service.Status, specJSON, service.CurrentRuntimeStartedAt, service.CurrentRuntimeReadyAt, service.CreatedAt, service.UpdatedAt); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func (s *Store) pgInsertServiceBindingTx(ctx context.Context, tx *sql.Tx, binding model.ServiceBinding) error {
	envJSON, err := marshalNullableJSON(binding.Env)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_service_bindings (id, tenant_id, app_id, service_id, alias, env_json, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
`, binding.ID, nullIfEmpty(binding.TenantID), binding.AppID, binding.ServiceID, binding.Alias, envJSON, binding.CreatedAt, binding.UpdatedAt); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func (s *Store) pgUpdateBackingServiceTx(ctx context.Context, tx *sql.Tx, service model.BackingService) error {
	specJSON, err := marshalJSON(service.Spec)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_backing_services
SET tenant_id = $2,
	project_id = $3,
	owner_app_id = $4,
	name = $5,
	description = $6,
	type = $7,
	provisioner = $8,
	status = $9,
	spec_json = $10,
	current_runtime_started_at = $11,
	current_runtime_ready_at = $12,
	created_at = $13,
	updated_at = $14
WHERE id = $1
`, service.ID, nullIfEmpty(service.TenantID), service.ProjectID, nullIfEmpty(service.OwnerAppID), service.Name, service.Description, service.Type, service.Provisioner, service.Status, specJSON, service.CurrentRuntimeStartedAt, service.CurrentRuntimeReadyAt, service.CreatedAt, service.UpdatedAt); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func (s *Store) pgUpdateServiceBindingTx(ctx context.Context, tx *sql.Tx, binding model.ServiceBinding) error {
	envJSON, err := marshalNullableJSON(binding.Env)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_service_bindings
SET tenant_id = $2,
	app_id = $3,
	service_id = $4,
	alias = $5,
	env_json = $6,
	created_at = $7,
	updated_at = $8
WHERE id = $1
`, binding.ID, nullIfEmpty(binding.TenantID), binding.AppID, binding.ServiceID, binding.Alias, envJSON, binding.CreatedAt, binding.UpdatedAt); err != nil {
		return mapDBErr(err)
	}
	return nil
}

func (s *Store) pgGetBackingServiceTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.BackingService, error) {
	query := `
SELECT id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at
FROM fugue_backing_services
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	service, err := scanBackingService(tx.QueryRowContext(ctx, query, id))
	if err != nil {
		return model.BackingService{}, err
	}
	return service, nil
}

func (s *Store) pgGetServiceBindingTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.ServiceBinding, error) {
	query := `
SELECT id, tenant_id, app_id, service_id, alias, env_json, created_at, updated_at
FROM fugue_service_bindings
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	binding, err := scanServiceBinding(tx.QueryRowContext(ctx, query, id))
	if err != nil {
		return model.ServiceBinding{}, err
	}
	return binding, nil
}

func (s *Store) pgGetServiceBindingByAppAndServiceTx(ctx context.Context, tx *sql.Tx, appID, serviceID string) (model.ServiceBinding, bool, error) {
	binding, err := scanServiceBinding(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, app_id, service_id, alias, env_json, created_at, updated_at
FROM fugue_service_bindings
WHERE app_id = $1
  AND service_id = $2
FOR UPDATE
`, appID, serviceID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.ServiceBinding{}, false, nil
		}
		return model.ServiceBinding{}, false, err
	}
	return binding, true, nil
}

func (s *Store) pgGetOwnedBackingServiceByAppAndTypeTx(ctx context.Context, tx *sql.Tx, appID, serviceType string, forUpdate bool) (model.BackingService, bool, error) {
	query := `
SELECT id, tenant_id, project_id, owner_app_id, name, description, type, provisioner, status, spec_json, current_runtime_started_at, current_runtime_ready_at, created_at, updated_at
FROM fugue_backing_services
WHERE owner_app_id = $1
  AND type = $2
ORDER BY created_at ASC
LIMIT 1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	service, err := scanBackingService(tx.QueryRowContext(ctx, query, appID, serviceType))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return model.BackingService{}, false, nil
		}
		return model.BackingService{}, false, err
	}
	return service, true, nil
}

func (s *Store) pgCountBindingsForServiceTx(ctx context.Context, tx *sql.Tx, serviceID string) (int, error) {
	var count int
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1)
FROM fugue_service_bindings
WHERE service_id = $1
`, serviceID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count bindings for service %s: %w", serviceID, err)
	}
	return count, nil
}

func (s *Store) pgEnsureAppServiceBindingTx(ctx context.Context, tx *sql.Tx, app model.App, service model.BackingService, env map[string]string, now time.Time) error {
	binding, exists, err := s.pgGetServiceBindingByAppAndServiceTx(ctx, tx, app.ID, service.ID)
	if err != nil {
		return err
	}
	if exists {
		binding.Alias = defaultServiceBindingAlias(binding.Alias, service)
		binding.Env = cloneMap(env)
		binding.UpdatedAt = now
		return s.pgUpdateServiceBindingTx(ctx, tx, binding)
	}

	return s.pgInsertServiceBindingTx(ctx, tx, model.ServiceBinding{
		ID:        model.NewID("binding"),
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ServiceID: service.ID,
		Alias:     defaultServiceBindingAlias("", service),
		Env:       cloneMap(env),
		CreatedAt: now,
		UpdatedAt: now,
	})
}

func (s *Store) pgDeleteServiceBindingsByAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_service_bindings WHERE app_id = $1`, appID); err != nil {
		return fmt.Errorf("delete bindings for app %s: %w", appID, err)
	}
	return nil
}

func (s *Store) pgDeleteOwnedBackingServicesByAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_backing_services WHERE owner_app_id = $1`, appID); err != nil {
		return fmt.Errorf("delete owned backing services for app %s: %w", appID, err)
	}
	return nil
}

func (s *Store) pgAppHasBindingToServiceTypeTx(ctx context.Context, tx *sql.Tx, appID, serviceType string) (bool, error) {
	var exists bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_service_bindings AS b
	JOIN fugue_backing_services AS s ON s.id = b.service_id
	WHERE b.app_id = $1
	  AND s.type = $2
)
`, appID, serviceType).Scan(&exists); err != nil {
		return false, fmt.Errorf("check service binding for app %s: %w", appID, err)
	}
	return exists, nil
}

func (s *Store) pgNextAvailableBackingServiceNameTx(ctx context.Context, tx *sql.Tx, tenantID, projectID, base string) string {
	base = model.Slugify(base)
	if base == "" {
		base = "service"
	}
	candidate := base
	for attempt := 1; ; attempt++ {
		var exists bool
		err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_backing_services
	WHERE tenant_id = $1
	  AND project_id = $2
	  AND lower(name) = lower($3)
)
`, tenantID, projectID, candidate).Scan(&exists)
		if err != nil || !exists {
			return candidate
		}
		candidate = fmt.Sprintf("%s-%d", base, attempt+1)
	}
}

func scanBackingService(scanner sqlScanner) (model.BackingService, error) {
	var service model.BackingService
	var tenantID sql.NullString
	var ownerAppID sql.NullString
	var specRaw []byte
	if err := scanner.Scan(&service.ID, &tenantID, &service.ProjectID, &ownerAppID, &service.Name, &service.Description, &service.Type, &service.Provisioner, &service.Status, &specRaw, &service.CurrentRuntimeStartedAt, &service.CurrentRuntimeReadyAt, &service.CreatedAt, &service.UpdatedAt); err != nil {
		return model.BackingService{}, err
	}
	service.TenantID = tenantID.String
	service.OwnerAppID = ownerAppID.String
	spec, err := decodeJSONValue[model.BackingServiceSpec](specRaw)
	if err != nil {
		return model.BackingService{}, err
	}
	service.Spec = spec
	return service, nil
}

func scanServiceBinding(scanner sqlScanner) (model.ServiceBinding, error) {
	var binding model.ServiceBinding
	var tenantID sql.NullString
	var envRaw []byte
	if err := scanner.Scan(&binding.ID, &tenantID, &binding.AppID, &binding.ServiceID, &binding.Alias, &envRaw, &binding.CreatedAt, &binding.UpdatedAt); err != nil {
		return model.ServiceBinding{}, err
	}
	binding.TenantID = tenantID.String
	env, err := decodeJSONValue[map[string]string](envRaw)
	if err != nil {
		return model.ServiceBinding{}, err
	}
	binding.Env = env
	return binding, nil
}

func scanBoundBackingService(scanner sqlScanner) (model.ServiceBinding, model.BackingService, error) {
	var binding model.ServiceBinding
	var service model.BackingService
	var bindingTenantID sql.NullString
	var bindingEnvRaw []byte
	var serviceTenantID sql.NullString
	var ownerAppID sql.NullString
	var specRaw []byte
	if err := scanner.Scan(
		&binding.ID,
		&bindingTenantID,
		&binding.AppID,
		&binding.ServiceID,
		&binding.Alias,
		&bindingEnvRaw,
		&binding.CreatedAt,
		&binding.UpdatedAt,
		&service.ID,
		&serviceTenantID,
		&service.ProjectID,
		&ownerAppID,
		&service.Name,
		&service.Description,
		&service.Type,
		&service.Provisioner,
		&service.Status,
		&specRaw,
		&service.CurrentRuntimeStartedAt,
		&service.CurrentRuntimeReadyAt,
		&service.CreatedAt,
		&service.UpdatedAt,
	); err != nil {
		return model.ServiceBinding{}, model.BackingService{}, err
	}
	binding.TenantID = bindingTenantID.String
	env, err := decodeJSONValue[map[string]string](bindingEnvRaw)
	if err != nil {
		return model.ServiceBinding{}, model.BackingService{}, err
	}
	binding.Env = env
	service.TenantID = serviceTenantID.String
	service.OwnerAppID = ownerAppID.String
	spec, err := decodeJSONValue[model.BackingServiceSpec](specRaw)
	if err != nil {
		return model.ServiceBinding{}, model.BackingService{}, err
	}
	service.Spec = spec
	return binding, service, nil
}

func sortAndNormalizeBindings(bindings []model.ServiceBinding) []model.ServiceBinding {
	out := make([]model.ServiceBinding, len(bindings))
	for index, binding := range bindings {
		out[index] = cloneServiceBinding(binding)
	}
	sortServiceBindings(out)
	return out
}

func sortAndNormalizeServices(services []model.BackingService) []model.BackingService {
	out := make([]model.BackingService, len(services))
	for index, service := range services {
		out[index] = cloneBackingService(service)
	}
	sortBackingServices(out)
	return out
}
