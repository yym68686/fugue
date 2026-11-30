package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"fugue/internal/model"
)

func (s *Store) pgGetTenantBillingSummary(tenantID string) (model.TenantBillingSummary, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("begin billing summary transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if !exists {
		return model.TenantBillingSummary{}, ErrNotFound
	}

	now := time.Now().UTC()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	summary := buildTenantBillingSummaryWithIndex(&state, index, record)

	if err := tx.Commit(); err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("commit billing summary transaction: %w", err)
	}
	return summary, nil
}

func (s *Store) pgUpdateTenantBilling(tenantID string, managedCap model.BillingResourceSpec) (model.TenantBillingSummary, error) {
	normalizedCap, err := normalizeBillingCap(managedCap)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("begin billing update transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if !exists {
		return model.TenantBillingSummary{}, ErrNotFound
	}

	now := time.Now().UTC()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	committed := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&state, index, record), tenantRecoveryReservedResources(&state, tenantID))
	if err := validateCommittedManagedCapacity(normalizedCap, committed); err != nil {
		return model.TenantBillingSummary{}, err
	}
	record.ManagedCap = normalizedCap
	record.UpdatedAt = now
	if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBillingSummary{}, err
	}
	if err := s.pgInsertTenantBillingEventTx(ctx, tx, newTenantBillingConfigUpdatedEvent(
		tenantID,
		normalizedCap,
		record.BalanceMicroCents,
		now,
		nil,
	)); err != nil {
		return model.TenantBillingSummary{}, err
	}

	summary := buildTenantBillingSummaryWithIndex(&state, index, record)

	if err := tx.Commit(); err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("commit billing update transaction: %w", err)
	}
	return summary, nil
}

func (s *Store) pgTopUpTenantBilling(tenantID string, amountCents int64, note, eventID, reference string) (model.TenantBillingSummary, error) {
	if amountCents <= 0 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("begin billing top-up transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if !exists {
		return model.TenantBillingSummary{}, ErrNotFound
	}

	now := time.Now().UTC()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if reference != "" {
		var owner string
		var amount int64
		err := tx.QueryRowContext(ctx, "SELECT tenant_id, amount_microcents FROM fugue_billing_events WHERE id=$1", eventID).Scan(&owner, &amount)
		if err == nil {
			if owner != tenantID || amount != amountCents*microCentsPerCent {
				return model.TenantBillingSummary{}, ErrConflict
			}
			return buildTenantBillingSummaryWithIndex(&state, index, record), tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.TenantBillingSummary{}, err
		}
	}
	if record.BalanceMicroCents > math.MaxInt64-amountCents*microCentsPerCent {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	record.BalanceMicroCents += amountCents * microCentsPerCent
	record.UpdatedAt = now
	if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBillingSummary{}, err
	}

	metadata := map[string]string{}
	if note = strings.TrimSpace(note); note != "" {
		metadata["note"] = note
	}
	if err := s.pgInsertTenantBillingEventTx(ctx, tx, model.TenantBillingEvent{
		ID:                     eventID,
		TenantID:               tenantID,
		Type:                   model.BillingEventTypeTopUp,
		AmountMicroCents:       amountCents * microCentsPerCent,
		BalanceAfterMicroCents: record.BalanceMicroCents,
		Metadata:               metadata,
		CreatedAt:              now,
	}); err != nil {
		return model.TenantBillingSummary{}, err
	}

	summary := buildTenantBillingSummaryWithIndex(&state, index, record)

	if err := tx.Commit(); err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("commit billing top-up transaction: %w", err)
	}
	return summary, nil
}

func (s *Store) pgSetTenantBillingBalance(tenantID string, balanceCents int64, metadata map[string]string) (model.TenantBillingSummary, error) {
	if balanceCents < 0 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("begin billing balance transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if !exists {
		return model.TenantBillingSummary{}, ErrNotFound
	}

	now := time.Now().UTC()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	previousBalanceMicroCents := record.BalanceMicroCents
	targetBalanceMicroCents := balanceCents * microCentsPerCent
	if previousBalanceMicroCents != targetBalanceMicroCents {
		record.BalanceMicroCents = targetBalanceMicroCents
		record.UpdatedAt = now
	}
	if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBillingSummary{}, err
	}
	if previousBalanceMicroCents != targetBalanceMicroCents {
		event := newTenantBillingBalanceAdjustedEvent(
			tenantID,
			targetBalanceMicroCents-previousBalanceMicroCents,
			record.BalanceMicroCents,
			now,
			metadata,
		)
		if err := s.pgInsertTenantBillingEventTx(ctx, tx, event); err != nil {
			return model.TenantBillingSummary{}, err
		}
		state.BillingEvents = append(state.BillingEvents, event)
	}

	summary := buildTenantBillingSummaryWithIndex(&state, index, record)

	if err := tx.Commit(); err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("commit billing balance transaction: %w", err)
	}
	return summary, nil
}

func (s *Store) pgSyncTenantBillingImageStorage(tenantID string, storageGibibytes int64) (model.TenantBillingSummary, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("begin billing image sync transaction: %w", err)
	}
	defer tx.Rollback()

	exists, err := s.pgTenantExistsTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if !exists {
		return model.TenantBillingSummary{}, ErrNotFound
	}

	now := time.Now().UTC()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, now)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}
	if record.ManagedImageStorageGibibytes != storageGibibytes {
		record.ManagedImageStorageGibibytes = storageGibibytes
		record.UpdatedAt = now
	}
	if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBillingSummary{}, err
	}
	summary := buildTenantBillingSummaryWithIndex(&state, index, record)

	if err := tx.Commit(); err != nil {
		return model.TenantBillingSummary{}, fmt.Errorf("commit billing image sync transaction: %w", err)
	}
	return summary, nil
}

func (s *Store) ensureTenantBillingRecordsTx(ctx context.Context, tx *sql.Tx) error {
	now := time.Now().UTC()
	defaultRecord := defaultTenantBilling("", now)
	managedCapJSON, err := marshalJSON(defaultRecord.ManagedCap)
	if err != nil {
		return err
	}
	priceBookJSON, err := marshalJSON(defaultRecord.PriceBook)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_tenant_billing (tenant_id, managed_cap_json, managed_image_storage_gibibytes, balance_microcents, price_book_json, last_accrued_at, created_at, updated_at)
SELECT t.id, $1, $2, $3, $4, $5, $5, $5
FROM fugue_tenants AS t
LEFT JOIN fugue_tenant_billing AS b
	ON b.tenant_id = t.id
WHERE b.tenant_id IS NULL
`, managedCapJSON, defaultRecord.ManagedImageStorageGibibytes, defaultRecord.BalanceMicroCents, priceBookJSON, now); err != nil {
		return fmt.Errorf("ensure tenant billing defaults: %w", err)
	}
	return nil
}

func (s *Store) pgLoadTenantBillingStateTx(ctx context.Context, tx *sql.Tx, tenantID string) (storeProjection, error) {
	return s.pgLoadBillingStateTx(ctx, tx, []string{tenantID})
}

func (s *Store) pgLoadBillingStateTx(ctx context.Context, tx *sql.Tx, tenantIDs []string) (storeProjection, error) {
	predicate := "tenant_id = ANY($1::text[])"
	var tenantArg any = tenantIDs
	if len(tenantIDs) == 1 {
		predicate = "tenant_id = $1"
		tenantArg = tenantIDs[0]
	}
	appRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, project_id, name, description, source_json, route_json, spec_json,
status_json || jsonb_build_object('recovery_capacity_reserved', EXISTS(SELECT 1 FROM fugue_app_recoveries r WHERE r.app_id=fugue_apps.id AND r.active)), created_at, updated_at
FROM fugue_apps
WHERE `+predicate+`
ORDER BY created_at ASC
`, tenantArg)
	if err != nil {
		return storeProjection{}, fmt.Errorf("list billing apps: %w", err)
	}
	defer appRows.Close()

	apps := make([]model.App, 0)
	for appRows.Next() {
		app, err := scanApp(appRows)
		if err != nil {
			return storeProjection{}, err
		}
		apps = append(apps, app)
	}
	if err := appRows.Err(); err != nil {
		return storeProjection{}, fmt.Errorf("iterate billing apps: %w", err)
	}

	serviceRows, err := tx.QueryContext(ctx, `
SELECT b.id, b.tenant_id, b.project_id, b.owner_app_id, b.name, b.description, b.type, b.provisioner, b.status,
  CASE WHEN p.stopped_at IS NOT NULL AND b.spec_json ? 'postgres'
    THEN jsonb_set(b.spec_json,'{postgres,suspended}','true'::jsonb)
    ELSE b.spec_json END,
  b.current_runtime_started_at, b.current_runtime_ready_at, b.created_at, b.updated_at
FROM fugue_backing_services b
LEFT JOIN fugue_billing_workload_pauses p ON p.workload_id=b.id AND p.tenant_id=b.tenant_id AND p.kind='postgres'
WHERE b.`+predicate+`
ORDER BY b.created_at ASC
`, tenantArg)
	if err != nil {
		return storeProjection{}, fmt.Errorf("list billing services: %w", err)
	}
	defer serviceRows.Close()

	services := make([]model.BackingService, 0)
	for serviceRows.Next() {
		service, err := scanBackingService(serviceRows)
		if err != nil {
			return storeProjection{}, err
		}
		services = append(services, service)
	}
	if err := serviceRows.Err(); err != nil {
		return storeProjection{}, fmt.Errorf("iterate billing services: %w", err)
	}

	bindingRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, app_id, service_id, alias, env_json, created_at, updated_at
FROM fugue_service_bindings
WHERE `+predicate+`
ORDER BY created_at ASC
`, tenantArg)
	if err != nil {
		return storeProjection{}, fmt.Errorf("list billing bindings: %w", err)
	}
	defer bindingRows.Close()

	bindings := make([]model.ServiceBinding, 0)
	for bindingRows.Next() {
		binding, err := scanServiceBinding(bindingRows)
		if err != nil {
			return storeProjection{}, err
		}
		bindings = append(bindings, binding)
	}
	if err := bindingRows.Err(); err != nil {
		return storeProjection{}, fmt.Errorf("iterate billing bindings: %w", err)
	}

	runtimeRows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
ORDER BY created_at ASC
`)
	if err != nil {
		return storeProjection{}, fmt.Errorf("list billing runtimes: %w", err)
	}
	defer runtimeRows.Close()

	runtimes := make([]model.Runtime, 0)
	for runtimeRows.Next() {
		runtime, err := scanRuntime(runtimeRows)
		if err != nil {
			return storeProjection{}, err
		}
		runtimes = append(runtimes, runtime)
	}
	if err := runtimeRows.Err(); err != nil {
		return storeProjection{}, fmt.Errorf("iterate billing runtimes: %w", err)
	}

	events, err := s.pgLoadBillingEventsTx(ctx, tx, tenantIDs)
	if err != nil {
		return storeProjection{}, err
	}
	return storeProjection{
		Apps:            apps,
		BackingServices: services,
		ServiceBindings: bindings,
		Runtimes:        runtimes,
		BillingEvents:   events,
	}, nil
}

func (s *Store) pgLoadBillingEventsTx(ctx context.Context, tx *sql.Tx, tenantIDs []string) ([]model.TenantBillingEvent, error) {
	query := `
SELECT e.id, e.tenant_id, e.type, e.amount_microcents, e.balance_after_microcents, e.metadata_json, e.created_at
FROM unnest($1::text[]) AS requested(tenant_id)
CROSS JOIN LATERAL (
	SELECT id, tenant_id, type, amount_microcents, balance_after_microcents, metadata_json, created_at
	FROM fugue_billing_events
	WHERE tenant_id = requested.tenant_id
	ORDER BY created_at DESC, id DESC
	LIMIT $2
) AS e
`
	var tenantArg any = tenantIDs
	if len(tenantIDs) == 1 {
		query = `
SELECT id, tenant_id, type, amount_microcents, balance_after_microcents, metadata_json, created_at
FROM fugue_billing_events
WHERE tenant_id = $1
ORDER BY created_at DESC, id DESC
LIMIT $2
`
		tenantArg = tenantIDs[0]
	}
	eventRows, err := tx.QueryContext(ctx, query, tenantArg, billingHistoryLimit)
	if err != nil {
		return nil, fmt.Errorf("list billing events: %w", err)
	}
	defer eventRows.Close()

	events := make([]model.TenantBillingEvent, 0)
	for eventRows.Next() {
		event, err := scanTenantBillingEvent(eventRows)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := eventRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate billing events: %w", err)
	}
	return events, nil
}

func (s *Store) pgAccrueTenantBillingTx(ctx context.Context, tx *sql.Tx, tenantID string, now time.Time) (model.TenantBilling, storeProjection, billingStateIndex, error) {
	record, err := s.pgEnsureTenantBillingRecordTx(ctx, tx, tenantID, true, now)
	if err != nil {
		return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
	}
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, tenantID)
	if err != nil {
		return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
	}
	index := newBillingStateIndex(&state)

	lastAccruedAt := record.LastAccruedAt
	committed := tenantManagedCommittedResourcesForBillingWithIndex(&state, index, record)
	accrueTenantBillingWithCommittedResources(&record, committed, now)
	if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
	}
	if !now.After(lastAccruedAt) {
		return record, state, index, nil
	}

	elapsedNanos := now.Sub(lastAccruedAt).Nanoseconds()
	if elapsedNanos <= 0 {
		return record, state, index, nil
	}

	for _, component := range tenantPublicRuntimeChargeComponentsWithIndex(&state, index, tenantID) {
		if component.HourlyRateMicroCents <= 0 {
			continue
		}
		amountMicroCents := component.HourlyRateMicroCents * elapsedNanos / int64(time.Hour)
		if amountMicroCents <= 0 {
			continue
		}

		record.BalanceMicroCents -= amountMicroCents
		record.UpdatedAt = now
		if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
			return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
		}
		debitEvent := newTenantBillingPublicRuntimeEvent(
			tenantID,
			model.BillingEventTypePublicRuntimeDebit,
			-amountMicroCents,
			record.BalanceMicroCents,
			now,
			map[string]string{
				"counterparty_tenant_id": component.OwnerTenantID,
				"runtime_id":             component.RuntimeID,
				"runtime_name":           component.RuntimeName,
			},
		)
		if err := s.pgInsertTenantBillingEventTx(ctx, tx, debitEvent); err != nil {
			return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
		}
		state.BillingEvents = append(state.BillingEvents, debitEvent)

		ownerRecord, err := s.pgEnsureTenantBillingRecordTx(ctx, tx, component.OwnerTenantID, true, now)
		if err != nil {
			return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
		}
		ownerRecord.BalanceMicroCents += amountMicroCents
		ownerRecord.UpdatedAt = now
		if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, ownerRecord); err != nil {
			return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
		}
		creditEvent := newTenantBillingPublicRuntimeEvent(
			component.OwnerTenantID,
			model.BillingEventTypePublicRuntimeCredit,
			amountMicroCents,
			ownerRecord.BalanceMicroCents,
			now,
			map[string]string{
				"counterparty_tenant_id": tenantID,
				"runtime_id":             component.RuntimeID,
				"runtime_name":           component.RuntimeName,
			},
		)
		if err := s.pgInsertTenantBillingEventTx(ctx, tx, creditEvent); err != nil {
			return model.TenantBilling{}, storeProjection{}, billingStateIndex{}, err
		}
	}

	return record, state, index, nil
}

func (s *Store) pgEnsureTenantBillingRecordTx(ctx context.Context, tx *sql.Tx, tenantID string, forUpdate bool, now time.Time) (model.TenantBilling, error) {
	record, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenantID, forUpdate)
	if err == nil {
		normalizeTenantBillingRecord(&record, now)
		changed := false
		if shouldRecalibrateTenantBillingPriceBook(record) {
			recalibrateTenantBillingPriceBook(&record, now)
			changed = true
		}
		if shouldBackfillLegacyTenantBillingRecord(record) {
			hasEvents, err := s.pgTenantHasBillingEventsTx(ctx, tx, tenantID)
			if err != nil {
				return model.TenantBilling{}, err
			}
			if !hasEvents {
				backfillLegacyTenantBillingRecord(&record, now)
				changed = true
			}
		}
		if changed {
			if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
				return model.TenantBilling{}, err
			}
		}
		return record, nil
	}
	if !errors.Is(mapDBErr(err), ErrNotFound) {
		return model.TenantBilling{}, mapDBErr(err)
	}

	record = defaultTenantBilling(tenantID, now)
	if err := s.pgInsertTenantBillingRecordTx(ctx, tx, record); err != nil {
		return model.TenantBilling{}, err
	}
	if forUpdate {
		record, err = s.pgGetTenantBillingRecordTx(ctx, tx, tenantID, true)
		if err != nil {
			return model.TenantBilling{}, mapDBErr(err)
		}
	}
	normalizeTenantBillingRecord(&record, now)
	return record, nil
}

func (s *Store) pgGetTenantBillingRecordTx(ctx context.Context, tx *sql.Tx, tenantID string, forUpdate bool) (model.TenantBilling, error) {
	query := `
SELECT tenant_id, managed_cap_json, managed_image_storage_gibibytes, balance_microcents, price_book_json, last_accrued_at, created_at, updated_at
FROM fugue_tenant_billing
WHERE tenant_id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	record, err := scanTenantBilling(tx.QueryRowContext(ctx, query, tenantID))
	if err != nil {
		return model.TenantBilling{}, err
	}
	return record, nil
}

func (s *Store) pgTenantHasBillingEventsTx(ctx context.Context, tx *sql.Tx, tenantID string) (bool, error) {
	var exists bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_billing_events
	WHERE tenant_id = $1
)
`, tenantID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check tenant billing events %s: %w", tenantID, err)
	}
	return exists, nil
}

func (s *Store) pgInsertTenantBillingRecordTx(ctx context.Context, tx *sql.Tx, record model.TenantBilling) error {
	managedCapJSON, err := marshalJSON(record.ManagedCap)
	if err != nil {
		return err
	}
	priceBookJSON, err := marshalJSON(record.PriceBook)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_tenant_billing (tenant_id, managed_cap_json, managed_image_storage_gibibytes, balance_microcents, price_book_json, last_accrued_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (tenant_id) DO NOTHING
`, record.TenantID, managedCapJSON, record.ManagedImageStorageGibibytes, record.BalanceMicroCents, priceBookJSON, record.LastAccruedAt, record.CreatedAt, record.UpdatedAt); err != nil {
		return fmt.Errorf("insert tenant billing %s: %w", record.TenantID, err)
	}
	return nil
}

func (s *Store) pgUpdateTenantBillingRecordTx(ctx context.Context, tx *sql.Tx, record model.TenantBilling) error {
	managedCapJSON, err := marshalJSON(record.ManagedCap)
	if err != nil {
		return err
	}
	priceBookJSON, err := marshalJSON(record.PriceBook)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_tenant_billing
SET managed_cap_json = $2,
	managed_image_storage_gibibytes = $3,
	balance_microcents = $4,
	price_book_json = $5,
	last_accrued_at = $6,
	created_at = $7,
	updated_at = $8
WHERE tenant_id = $1
`, record.TenantID, managedCapJSON, record.ManagedImageStorageGibibytes, record.BalanceMicroCents, priceBookJSON, record.LastAccruedAt, record.CreatedAt, record.UpdatedAt); err != nil {
		return fmt.Errorf("update tenant billing %s: %w", record.TenantID, err)
	}
	return nil
}

func (s *Store) pgInsertTenantBillingEventTx(ctx context.Context, tx *sql.Tx, event model.TenantBillingEvent) error {
	metadataJSON, err := marshalNullableJSON(event.Metadata)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_billing_events (id, tenant_id, type, amount_microcents, balance_after_microcents, metadata_json, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
`, event.ID, event.TenantID, event.Type, event.AmountMicroCents, event.BalanceAfterMicroCents, metadataJSON, event.CreatedAt); err != nil {
		return fmt.Errorf("insert tenant billing event %s: %w", event.ID, err)
	}
	return nil
}

func scanTenantBilling(scanner sqlScanner) (model.TenantBilling, error) {
	var record model.TenantBilling
	var managedCapRaw []byte
	var priceBookRaw []byte
	if err := scanner.Scan(&record.TenantID, &managedCapRaw, &record.ManagedImageStorageGibibytes, &record.BalanceMicroCents, &priceBookRaw, &record.LastAccruedAt, &record.CreatedAt, &record.UpdatedAt); err != nil {
		return model.TenantBilling{}, err
	}
	managedCap, err := decodeJSONValue[model.BillingResourceSpec](managedCapRaw)
	if err != nil {
		return model.TenantBilling{}, err
	}
	priceBook, err := decodeJSONValue[model.BillingPriceBook](priceBookRaw)
	if err != nil {
		return model.TenantBilling{}, err
	}
	record.ManagedCap = managedCap
	record.PriceBook = priceBook
	return record, nil
}

func scanTenantBillingEvent(scanner sqlScanner) (model.TenantBillingEvent, error) {
	var event model.TenantBillingEvent
	var metadataRaw []byte
	if err := scanner.Scan(&event.ID, &event.TenantID, &event.Type, &event.AmountMicroCents, &event.BalanceAfterMicroCents, &metadataRaw, &event.CreatedAt); err != nil {
		return model.TenantBillingEvent{}, err
	}
	metadata, err := decodeJSONValue[map[string]string](metadataRaw)
	if err != nil {
		return model.TenantBillingEvent{}, err
	}
	event.Metadata = metadata
	return event, nil
}
