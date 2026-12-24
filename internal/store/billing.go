package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/runtimepg"
	"log/slog"
	"math"
	"math/bits"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	ErrBillingCapExceeded     = errors.New("billing cap exceeded")
	ErrBillingBalanceDepleted = contract.ErrBillingBalanceDepleted

	billingQuantityPattern = regexp.MustCompile(`^([+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?)([a-zA-Z]{0,2})$`)
)

const (
	billingHistoryLimit       = 12
	microCentsPerCent   int64 = 1_000_000
	bytesPerGiB         int64 = 1 << 30
)

func (s *Store) GetTenantBillingSummary(tenantID string) (model.TenantBillingSummary, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.TenantBillingSummary, error) {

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

		return summary, nil
	})
}

func (s *Store) UpdateTenantBilling(tenantID string, managedCap model.BillingResourceSpec) (model.TenantBillingSummary, error) {
	return s.updateTenantBilling(tenantID, managedCap, false)
}

// UpdateTenantComputeCap reads the latest storage total under the billing lock.
// A tab opened before a storage order completed cannot write the old total back.
func (s *Store) UpdateTenantComputeCap(tenantID string, managedCap model.BillingResourceSpec) (model.TenantBillingSummary, error) {
	return s.updateTenantBilling(tenantID, managedCap, true)
}

func (s *Store) updateTenantBilling(tenantID string, managedCap model.BillingResourceSpec, preserveStorage bool) (model.TenantBillingSummary, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	normalizedCap, err := normalizeBillingCap(managedCap)
	if err != nil {
		return model.TenantBillingSummary{}, err
	}

	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.TenantBillingSummary, error) {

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
		if preserveStorage {
			normalizedCap.StorageGibibytes = record.ManagedCap.StorageGibibytes
		}
		if err := validateCommittedManagedCapacity(normalizedCap, committed); err != nil {
			return model.TenantBillingSummary{}, err
		}
		if record.ManagedCap != normalizedCap {
			var pending bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_storage_account_changes WHERE tenant_id=$1 AND completed_at IS NULL)`, tenantID).Scan(&pending); err != nil {
				return model.TenantBillingSummary{}, err
			}
			if pending {
				return model.TenantBillingSummary{}, fmt.Errorf("%w: wait for the workspace storage change before editing the resource envelope", ErrConflict)
			}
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

		return summary, nil
	})
}

func (s *Store) TopUpTenantBilling(tenantID string, amountCents int64, note string) (model.TenantBillingSummary, error) {
	return s.SettleTenantBilling(tenantID, amountCents, note, "")
}

func (s *Store) SettleTenantBilling(tenantID string, amountCents int64, note, reference string) (model.TenantBillingSummary, error) {
	tenantID = strings.TrimSpace(tenantID)
	note = strings.TrimSpace(note)
	reference = strings.TrimSpace(reference)
	if tenantID == "" || amountCents <= 0 || amountCents > math.MaxInt64/microCentsPerCent || len(reference) > 256 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	eventID := model.NewID("billingevt")
	if reference != "" {
		eventID = fmt.Sprintf("payment_%x", sha256.Sum256([]byte(reference)))
	}
	if amountCents <= 0 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}

	return withTimeoutValue(s, 15*time.Second, func(ctx context.Context) (model.TenantBillingSummary, error) {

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
	})
}

func (s *Store) SetTenantBillingBalance(tenantID string, balanceCents int64, metadata map[string]string) (model.TenantBillingSummary, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" || balanceCents < 0 || balanceCents > math.MaxInt64/microCentsPerCent {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	if balanceCents < 0 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}

	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.TenantBillingSummary, error) {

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

		return summary, nil
	})
}

func (s *Store) syncTenantBillingImageStorage(tenantID string, storageGibibytes int64) (model.TenantBillingSummary, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" || storageGibibytes < 0 {
		return model.TenantBillingSummary{}, ErrInvalidInput
	}
	return withTxValue(s, 15*time.Second, func(ctx context.Context, tx *sql.Tx) (model.TenantBillingSummary, error) {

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
			if storageGibibytes > 0 && state.ResourceLedger[tenantID].Account {
				slog.Warn("unexpected managed image usage for workspace storage", "tenant_id", tenantID, "image_gibibytes", storageGibibytes, "previous_image_gibibytes", record.ManagedImageStorageGibibytes)
			}
			record.ManagedImageStorageGibibytes = storageGibibytes
			record.UpdatedAt = now
		}
		if err := s.pgUpdateTenantBillingRecordTx(ctx, tx, record); err != nil {
			return model.TenantBillingSummary{}, err
		}
		summary := buildTenantBillingSummaryWithIndex(&state, index, record)

		return summary, nil
	})
}

func normalizeAppSpecResources(spec *model.AppSpec) error {
	if spec == nil {
		return ErrInvalidInput
	}
	if err := model.ValidateAppNodeLossPolicy(spec.NodeLoss); err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidInput, err)
	}
	if err := model.ValidateAppStorageWriterPolicy(*spec); err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidInput, err)
	}
	if spec.ImageMirrorLimit < 0 {
		return ErrInvalidInput
	}
	if strings.TrimSpace(spec.WorkloadClass) != "" && model.NormalizeWorkloadClass(spec.WorkloadClass) == "" {
		return ErrInvalidInput
	}
	if spec.RightSizing != nil && strings.TrimSpace(spec.RightSizing.Mode) != "" && model.NormalizeAppRightSizingMode(spec.RightSizing.Mode) == "" {
		return ErrInvalidInput
	}
	if spec.Continuity != nil {
		if err := model.ValidateAppZeroDowntimePolicy(spec.Continuity.ZeroDowntime); err != nil {
			return err
		}
	}
	model.ApplyAppSpecDefaults(spec)
	if model.NormalizeWorkloadClass(spec.WorkloadClass) == "" {
		return ErrInvalidInput
	}
	if spec.RightSizing != nil && model.NormalizeAppRightSizingMode(spec.RightSizing.Mode) == "" {
		return ErrInvalidInput
	}
	// Persist a small CPU scheduling guarantee for new or explicitly changed
	// app specs. Keeping this normalization out of the renderer avoids silently
	// changing the Pod template of every legacy app during a code release.
	if spec.Resources == nil {
		spec.Resources = &model.ResourceSpec{
			CPUMilliCores: model.DefaultAppCPURequestMilliCores(spec.WorkloadClass),
		}
	} else if spec.Resources.CPUMilliCores == 0 && spec.Resources.CPULimitMilliCores == 0 {
		resources := *spec.Resources
		resources.CPUMilliCores = model.DefaultAppCPURequestMilliCores(spec.WorkloadClass)
		spec.Resources = &resources
	}
	resources, err := normalizeOptionalWorkloadResources(spec.Resources)
	if err != nil {
		return err
	}
	spec.Resources = resources
	if spec.Postgres != nil {
		if err := normalizePostgresSpecResources(spec.Postgres); err != nil {
			return err
		}
	}
	return nil
}

func normalizeOptionalWorkloadResources(spec *model.ResourceSpec) (*model.ResourceSpec, error) {
	if spec == nil {
		return nil, nil
	}
	out := *spec
	if out.CPUMilliCores < 0 || out.MemoryMebibytes < 0 || out.CPULimitMilliCores < 0 || out.MemoryLimitMebibytes < 0 {
		return nil, ErrInvalidInput
	}
	if out.CPUMilliCores == 0 && out.MemoryMebibytes == 0 && out.CPULimitMilliCores == 0 && out.MemoryLimitMebibytes == 0 {
		return nil, nil
	}
	if out.CPULimitMilliCores > 0 && out.CPUMilliCores == 0 {
		return nil, ErrInvalidInput
	}
	if out.MemoryLimitMebibytes > 0 && out.MemoryMebibytes == 0 {
		return nil, ErrInvalidInput
	}
	if out.CPULimitMilliCores > 0 && out.CPUMilliCores > 0 && out.CPULimitMilliCores < out.CPUMilliCores {
		return nil, ErrInvalidInput
	}
	if out.MemoryLimitMebibytes > 0 && out.MemoryMebibytes > 0 && out.MemoryLimitMebibytes < out.MemoryMebibytes {
		return nil, ErrInvalidInput
	}
	return &out, nil
}

func normalizePostgresSpecResources(spec *model.AppPostgresSpec) error {
	if spec == nil {
		return nil
	}
	resources, err := normalizeWorkloadResources(spec.Resources, model.DefaultManagedPostgresResources())
	if err != nil {
		return err
	}
	if resources.MemoryLimitMebibytes == 0 {
		resources.MemoryLimitMebibytes = model.DefaultPostgresMemoryLimitMebibytes(resources.MemoryMebibytes)
	}
	spec.Resources = resources
	if spec.RuntimeResources != nil {
		runtimeResources, err := normalizeWorkloadResources(spec.RuntimeResources, *resources)
		if err != nil {
			return err
		}
		spec.RuntimeResources = runtimeResources
	}
	return nil
}

func normalizeWorkloadResources(spec *model.ResourceSpec, defaults model.ResourceSpec) (*model.ResourceSpec, error) {
	out, valid := appmanageddb.NormalizePostgresResources(spec, defaults)
	if !valid {
		return nil, ErrInvalidInput
	}
	return out, nil
}

func normalizeBillingCap(cap model.BillingResourceSpec) (model.BillingResourceSpec, error) {
	if cap.CPUMilliCores < 0 || cap.MemoryMebibytes < 0 || cap.StorageGibibytes < 0 {
		return model.BillingResourceSpec{}, ErrInvalidInput
	}
	return cap, nil
}

func defaultTenantBilling(tenantID string, now time.Time) model.TenantBilling {
	record := model.TenantBilling{
		TenantID:      tenantID,
		ManagedCap:    model.DefaultTenantFreeManagedCap(),
		PriceBook:     model.DefaultBillingPriceBook(),
		LastAccruedAt: now,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	normalizeTenantBillingRecord(&record, now)
	record.BalanceMicroCents = billingMonthlyEstimateMicroCents(record)
	return record
}

func ensureTenantBillingRecord(state *storeProjection, tenantID string, now time.Time) *model.TenantBilling {
	index := findTenantBillingRecord(state, tenantID)
	if index >= 0 {
		record := &state.TenantBilling[index]
		normalizeTenantBillingRecord(record, now)
		if shouldRecalibrateTenantBillingPriceBook(*record) {
			recalibrateTenantBillingPriceBook(record, now)
		}
		if shouldBackfillLegacyTenantBillingRecord(*record) && !tenantHasBillingEvents(state, tenantID) {
			backfillLegacyTenantBillingRecord(record, now)
		}
		return record
	}
	record := defaultTenantBilling(tenantID, now)
	state.TenantBilling = append(state.TenantBilling, record)
	return &state.TenantBilling[len(state.TenantBilling)-1]
}

func normalizeTenantBillingRecord(record *model.TenantBilling, now time.Time) {
	if record == nil {
		return
	}
	record.TenantID = strings.TrimSpace(record.TenantID)
	if record.ManagedImageStorageGibibytes < 0 {
		record.ManagedImageStorageGibibytes = 0
	}
	record.PriceBook = normalizeBillingPriceBook(record.PriceBook)
	if record.CreatedAt.IsZero() {
		record.CreatedAt = now
	}
	if record.LastAccruedAt.IsZero() {
		record.LastAccruedAt = now
	}
	if record.UpdatedAt.IsZero() {
		record.UpdatedAt = record.CreatedAt
	}
}

func shouldBackfillLegacyTenantBillingRecord(record model.TenantBilling) bool {
	return record.ManagedCap.CPUMilliCores == 0 &&
		record.ManagedCap.MemoryMebibytes == 0 &&
		record.ManagedCap.StorageGibibytes == 0 &&
		record.ManagedImageStorageGibibytes == 0 &&
		record.BalanceMicroCents == 0
}

func shouldRecalibrateTenantBillingPriceBook(record model.TenantBilling) bool {
	return normalizeBillingPriceBook(record.PriceBook) != model.DefaultBillingPriceBook()
}

func recalibrateTenantBillingPriceBook(record *model.TenantBilling, now time.Time) {
	if record == nil {
		return
	}
	accrueTenantBilling(record, now)
	record.PriceBook = model.DefaultBillingPriceBook()
	record.UpdatedAt = now
}

func backfillLegacyTenantBillingRecord(record *model.TenantBilling, now time.Time) {
	if record == nil {
		return
	}
	record.PriceBook = model.DefaultBillingPriceBook()
	record.ManagedCap = model.DefaultTenantFreeManagedCap()
	record.BalanceMicroCents = billingMonthlyEstimateMicroCents(*record)
	record.LastAccruedAt = now
	record.UpdatedAt = now
}

func normalizeBillingPriceBook(priceBook model.BillingPriceBook) model.BillingPriceBook {
	defaults := model.DefaultBillingPriceBook()
	if strings.TrimSpace(priceBook.Currency) == "" {
		priceBook.Currency = defaults.Currency
	}
	if priceBook.HoursPerMonth <= 0 {
		priceBook.HoursPerMonth = defaults.HoursPerMonth
	}
	if priceBook.CPUMicroCentsPerMilliCoreHour <= 0 {
		priceBook.CPUMicroCentsPerMilliCoreHour = defaults.CPUMicroCentsPerMilliCoreHour
	}
	if priceBook.MemoryMicroCentsPerMiBHour <= 0 {
		priceBook.MemoryMicroCentsPerMiBHour = defaults.MemoryMicroCentsPerMiBHour
	}
	if priceBook.StorageMicroCentsPerGiBHour <= 0 {
		priceBook.StorageMicroCentsPerGiBHour = defaults.StorageMicroCentsPerGiBHour
	}
	return priceBook
}

func cloneRuntimePublicOffer(offer *model.RuntimePublicOffer) *model.RuntimePublicOffer {
	if offer == nil {
		return nil
	}
	out := *offer
	return &out
}

func normalizeRuntimePublicOfferPriceBook(priceBook model.BillingPriceBook) model.BillingPriceBook {
	return runtimepg.NormalizePublicOfferPriceBook(priceBook)
}

func normalizeRuntimePublicOffer(offer model.RuntimePublicOffer) (model.RuntimePublicOffer, error) {
	if offer.ReferenceBundle.CPUMilliCores < 0 ||
		offer.ReferenceBundle.MemoryMebibytes < 0 ||
		offer.ReferenceBundle.StorageGibibytes < 0 ||
		offer.ReferenceMonthlyPriceMicroCents < 0 {
		return model.RuntimePublicOffer{}, ErrInvalidInput
	}

	offer.PriceBook = normalizeRuntimePublicOfferPriceBook(offer.PriceBook)
	offer.ReferenceBundle = model.BillingResourceSpec{
		CPUMilliCores:    maxInt64(0, offer.ReferenceBundle.CPUMilliCores),
		MemoryMebibytes:  maxInt64(0, offer.ReferenceBundle.MemoryMebibytes),
		StorageGibibytes: maxInt64(0, offer.ReferenceBundle.StorageGibibytes),
	}

	chargeCPU := !offer.Free && !offer.FreeCPU
	chargeMemory := !offer.Free && !offer.FreeMemory
	chargeStorage := !offer.Free && !offer.FreeStorage
	if chargeCPU && offer.ReferenceBundle.CPUMilliCores <= 0 {
		return model.RuntimePublicOffer{}, ErrInvalidInput
	}
	if chargeMemory && offer.ReferenceBundle.MemoryMebibytes <= 0 {
		return model.RuntimePublicOffer{}, ErrInvalidInput
	}
	if chargeStorage && offer.ReferenceBundle.StorageGibibytes <= 0 {
		return model.RuntimePublicOffer{}, ErrInvalidInput
	}

	offer.PriceBook = deriveRuntimePublicOfferPriceBook(offer)
	if offer.UpdatedAt.IsZero() {
		offer.UpdatedAt = time.Now().UTC()
	}
	return offer, nil
}

func deriveRuntimePublicOfferPriceBook(offer model.RuntimePublicOffer) model.BillingPriceBook {
	priceBook := normalizeRuntimePublicOfferPriceBook(offer.PriceBook)
	if offer.Free || offer.ReferenceMonthlyPriceMicroCents <= 0 {
		priceBook.CPUMicroCentsPerMilliCoreHour = 0
		priceBook.MemoryMicroCentsPerMiBHour = 0
		priceBook.StorageMicroCentsPerGiBHour = 0
		return priceBook
	}

	defaults := model.DefaultBillingPriceBook()
	cpuWeight := int64(0)
	if !offer.FreeCPU {
		cpuWeight = offer.ReferenceBundle.CPUMilliCores * defaults.CPUMicroCentsPerMilliCoreHour
	}
	memoryWeight := int64(0)
	if !offer.FreeMemory {
		memoryWeight = offer.ReferenceBundle.MemoryMebibytes * defaults.MemoryMicroCentsPerMiBHour
	}
	storageWeight := int64(0)
	if !offer.FreeStorage {
		storageWeight = offer.ReferenceBundle.StorageGibibytes * defaults.StorageMicroCentsPerGiBHour
	}
	totalWeight := cpuWeight + memoryWeight + storageWeight
	if totalWeight <= 0 || priceBook.HoursPerMonth <= 0 {
		priceBook.CPUMicroCentsPerMilliCoreHour = 0
		priceBook.MemoryMicroCentsPerMiBHour = 0
		priceBook.StorageMicroCentsPerGiBHour = 0
		return priceBook
	}

	scaleNumerator := offer.ReferenceMonthlyPriceMicroCents
	scaleDenominator := totalWeight * priceBook.HoursPerMonth
	priceBook.CPUMicroCentsPerMilliCoreHour = 0
	priceBook.MemoryMicroCentsPerMiBHour = 0
	priceBook.StorageMicroCentsPerGiBHour = 0
	if !offer.FreeCPU {
		priceBook.CPUMicroCentsPerMilliCoreHour = int64(math.Round(
			float64(defaults.CPUMicroCentsPerMilliCoreHour*scaleNumerator) / float64(scaleDenominator),
		))
	}
	if !offer.FreeMemory {
		priceBook.MemoryMicroCentsPerMiBHour = int64(math.Round(
			float64(defaults.MemoryMicroCentsPerMiBHour*scaleNumerator) / float64(scaleDenominator),
		))
	}
	if !offer.FreeStorage {
		priceBook.StorageMicroCentsPerGiBHour = int64(math.Round(
			float64(defaults.StorageMicroCentsPerGiBHour*scaleNumerator) / float64(scaleDenominator),
		))
	}
	return priceBook
}

type publicRuntimeChargeComponent struct {
	OwnerTenantID        string
	RuntimeID            string
	RuntimeName          string
	HourlyRateMicroCents int64
}

func findTenantBillingRecord(state *storeProjection, tenantID string) int {
	if state == nil {
		return -1
	}
	for index, billing := range state.TenantBilling {
		if billing.TenantID == tenantID {
			return index
		}
	}
	return -1
}

func appendTenantBillingEvent(state *storeProjection, event model.TenantBillingEvent) {
	if state == nil {
		return
	}
	if state.BillingEvents == nil {
		state.BillingEvents = []model.TenantBillingEvent{}
	}
	state.BillingEvents = append(state.BillingEvents, event)
}

func newTenantBillingConfigUpdatedEvent(
	tenantID string,
	managedCap model.BillingResourceSpec,
	balanceMicroCents int64,
	now time.Time,
	metadata map[string]string,
) model.TenantBillingEvent {
	eventMetadata := map[string]string{
		"cpu_millicores":    strconv.FormatInt(managedCap.CPUMilliCores, 10),
		"memory_mebibytes":  strconv.FormatInt(managedCap.MemoryMebibytes, 10),
		"storage_gibibytes": strconv.FormatInt(managedCap.StorageGibibytes, 10),
	}
	for key, value := range metadata {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		eventMetadata[key] = value
	}
	return model.TenantBillingEvent{
		ID:                     model.NewID("billingevt"),
		TenantID:               tenantID,
		Type:                   model.BillingEventTypeConfigUpdated,
		AmountMicroCents:       0,
		BalanceAfterMicroCents: balanceMicroCents,
		Metadata:               eventMetadata,
		CreatedAt:              now,
	}
}

func newTenantBillingBalanceAdjustedEvent(
	tenantID string,
	amountMicroCents int64,
	balanceAfterMicroCents int64,
	now time.Time,
	metadata map[string]string,
) model.TenantBillingEvent {
	eventMetadata := map[string]string{}
	for key, value := range metadata {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		eventMetadata[key] = value
	}
	return model.TenantBillingEvent{
		ID:                     model.NewID("billingevt"),
		TenantID:               tenantID,
		Type:                   model.BillingEventTypeBalanceAdjusted,
		AmountMicroCents:       amountMicroCents,
		BalanceAfterMicroCents: balanceAfterMicroCents,
		Metadata:               eventMetadata,
		CreatedAt:              now,
	}
}

func newTenantBillingPublicRuntimeEvent(
	tenantID string,
	eventType string,
	amountMicroCents int64,
	balanceAfterMicroCents int64,
	now time.Time,
	metadata map[string]string,
) model.TenantBillingEvent {
	eventMetadata := map[string]string{}
	for key, value := range metadata {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		eventMetadata[key] = value
	}
	return model.TenantBillingEvent{
		ID:                     model.NewID("billingevt"),
		TenantID:               tenantID,
		Type:                   eventType,
		AmountMicroCents:       amountMicroCents,
		BalanceAfterMicroCents: balanceAfterMicroCents,
		Metadata:               eventMetadata,
		CreatedAt:              now,
	}
}

func tenantHasBillingEvents(state *storeProjection, tenantID string) bool {
	if state == nil {
		return false
	}
	for _, event := range state.BillingEvents {
		if event.TenantID == tenantID {
			return true
		}
	}
	return false
}

func accrueTenantBilling(record *model.TenantBilling, now time.Time) {
	accrueTenantBillingWithCommittedResources(record, record.ManagedCap, now)
}

// Compute the prorated charge with a full-width product. At typical rates
// even one hour of nanoseconds can overflow a signed 64-bit intermediate.
func elapsedCharge(rate, nanos int64) int64 {
	if rate <= 0 || nanos <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(rate), uint64(nanos))
	if hi >= uint64(time.Hour) {
		return math.MaxInt64
	}
	charge, _ := bits.Div64(hi, lo, uint64(time.Hour))
	return int64(min(uint64(math.MaxInt64), charge))
}

func accrueTenantBillingWithCommittedResources(
	record *model.TenantBilling,
	committed model.BillingResourceSpec,
	now time.Time,
) {
	if record == nil {
		return
	}
	normalizeTenantBillingRecord(record, now)
	if !now.After(record.LastAccruedAt) {
		return
	}
	hourlyRate := activatedManagedHourlyRateMicroCents(*record, committed)
	if hourlyRate > 0 {
		charge := elapsedCharge(hourlyRate, now.Sub(record.LastAccruedAt).Nanoseconds())
		if record.BalanceMicroCents < math.MinInt64+charge {
			record.BalanceMicroCents = math.MinInt64
		} else {
			record.BalanceMicroCents -= charge
		}
	}
	record.LastAccruedAt = now
	record.UpdatedAt = now
}

func accrueTenantBillingLedger(state *storeProjection, tenantID string, now time.Time) *model.TenantBilling {
	return accrueTenantBillingLedgerWithIndex(state, newBillingStateIndex(state), tenantID, now)
}

func accrueTenantBillingLedgerWithIndex(state *storeProjection, index billingStateIndex, tenantID string, now time.Time) *model.TenantBilling {
	if state == nil || strings.TrimSpace(tenantID) == "" {
		return nil
	}
	record := ensureTenantBillingRecord(state, tenantID, now)
	if record == nil {
		return nil
	}

	lastAccruedAt := record.LastAccruedAt
	committed := tenantManagedCommittedResourcesForBillingWithIndex(state, index, *record)
	accrueTenantBillingWithCommittedResources(record, deliveredResources(state, tenantID, committed), now)
	if !now.After(lastAccruedAt) {
		return record
	}

	elapsedNanos := now.Sub(lastAccruedAt).Nanoseconds()
	if elapsedNanos <= 0 {
		return record
	}

	for _, component := range tenantPublicRuntimeChargeComponentsWithIndex(state, index, tenantID) {
		if component.HourlyRateMicroCents <= 0 {
			continue
		}
		amountMicroCents := component.HourlyRateMicroCents * elapsedNanos / int64(time.Hour)
		if amountMicroCents <= 0 {
			continue
		}

		consumerIndex := findTenantBillingRecord(state, tenantID)
		if consumerIndex < 0 {
			continue
		}
		state.TenantBilling[consumerIndex].BalanceMicroCents -= amountMicroCents
		state.TenantBilling[consumerIndex].UpdatedAt = now
		appendTenantBillingEvent(state, newTenantBillingPublicRuntimeEvent(
			tenantID,
			model.BillingEventTypePublicRuntimeDebit,
			-amountMicroCents,
			state.TenantBilling[consumerIndex].BalanceMicroCents,
			now,
			map[string]string{
				"counterparty_tenant_id": component.OwnerTenantID,
				"runtime_id":             component.RuntimeID,
				"runtime_name":           component.RuntimeName,
			},
		))

		ownerRecord := ensureTenantBillingRecord(state, component.OwnerTenantID, now)
		ownerRecord.BalanceMicroCents += amountMicroCents
		ownerRecord.UpdatedAt = now
		appendTenantBillingEvent(state, newTenantBillingPublicRuntimeEvent(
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
		))
	}

	recordIndex := findTenantBillingRecord(state, tenantID)
	if recordIndex < 0 {
		return nil
	}
	return &state.TenantBilling[recordIndex]
}

func publicRuntimeOfferHourlyRateMicroCents(offer model.RuntimePublicOffer, resources model.BillingResourceSpec) int64 {
	priceBook := normalizeRuntimePublicOfferPriceBook(offer.PriceBook)
	if offer.Free {
		return 0
	}
	return resources.CPUMilliCores*priceBook.CPUMicroCentsPerMilliCoreHour +
		resources.MemoryMebibytes*priceBook.MemoryMicroCentsPerMiBHour +
		resources.StorageGibibytes*priceBook.StorageMicroCentsPerGiBHour
}

func mergePublicRuntimeChargeComponent(components map[string]publicRuntimeChargeComponent, component publicRuntimeChargeComponent) {
	if components == nil || component.HourlyRateMicroCents <= 0 {
		return
	}
	key := component.OwnerTenantID + ":" + component.RuntimeID
	if existing, ok := components[key]; ok {
		existing.HourlyRateMicroCents += component.HourlyRateMicroCents
		components[key] = existing
		return
	}
	components[key] = component
}

func hasBillableManagedEnvelope(spec model.BillingResourceSpec) bool {
	return spec.CPUMilliCores > 0 || spec.MemoryMebibytes > 0 || spec.StorageGibibytes > 0
}

func billingHourlyRateMicroCents(record model.TenantBilling) int64 {
	return billingHourlyRateMicroCentsWithCommittedStorage(record, record.ManagedCap.StorageGibibytes)
}

func billingHourlyRateMicroCentsWithCommittedStorage(record model.TenantBilling, committedStorageGibibytes int64) int64 {
	_ = committedStorageGibibytes
	if !hasBillableManagedEnvelope(record.ManagedCap) {
		return 0
	}
	priceBook := normalizeBillingPriceBook(record.PriceBook)
	return record.ManagedCap.CPUMilliCores*priceBook.CPUMicroCentsPerMilliCoreHour +
		record.ManagedCap.MemoryMebibytes*priceBook.MemoryMicroCentsPerMiBHour +
		record.ManagedCap.StorageGibibytes*priceBook.StorageMicroCentsPerGiBHour
}

func billingMonthlyEstimateMicroCents(record model.TenantBilling) int64 {
	return billingMonthlyEstimateMicroCentsWithCommittedStorage(record, record.ManagedCap.StorageGibibytes)
}

func billingMonthlyEstimateMicroCentsWithCommittedStorage(record model.TenantBilling, committedStorageGibibytes int64) int64 {
	priceBook := normalizeBillingPriceBook(record.PriceBook)
	return billingHourlyRateMicroCentsWithCommittedStorage(record, committedStorageGibibytes) * priceBook.HoursPerMonth
}

func activatedManagedHourlyRateMicroCents(
	record model.TenantBilling,
	committed model.BillingResourceSpec,
) int64 {
	if !hasBillableManagedEnvelope(committed) {
		return 0
	}
	return billingHourlyRateMicroCents(record)
}

func billingRunwayHoursForHourlyRate(record model.TenantBilling, hourlyRate int64) *float64 {
	if hourlyRate <= 0 || record.BalanceMicroCents <= 0 {
		return nil
	}
	hours := float64(record.BalanceMicroCents) / float64(hourlyRate)
	return &hours
}

func buildTenantBillingSummary(state *storeProjection, record model.TenantBilling) model.TenantBillingSummary {
	return buildTenantBillingSummaryWithIndex(state, newBillingStateIndex(state), record)
}

func buildTenantBillingSummaryWithIndex(state *storeProjection, index billingStateIndex, record model.TenantBilling) model.TenantBillingSummary {
	appCount := 0
	if state != nil {
		for _, app := range state.Apps {
			if app.TenantID == record.TenantID && !isDeletedApp(app) {
				appCount++
			}
		}
	}
	committed := tenantManagedCommittedResourcesForBillingWithIndex(state, index, record)
	reserved := tenantRecoveryReservedResources(state, record.TenantID)
	capacity := addResourceSpec(committed, reserved)
	available := clampResourceSpecSub(record.ManagedCap, capacity)
	managedHourlyRate := activatedManagedHourlyRateMicroCents(record, deliveredResources(state, record.TenantID, committed))
	publicHourlyRate := tenantPublicRuntimeOutgoingHourlyRateMicroCentsWithIndex(state, index, record.TenantID)
	outgoingHourlyRate := managedHourlyRate + publicHourlyRate
	overCap := resourceSpecExceeds(capacity, record.ManagedCap)
	balanceRestricted := outgoingHourlyRate > 0 && record.BalanceMicroCents <= 0
	status, reason := tenantBillingStatus(record, committed, managedHourlyRate, publicHourlyRate)
	if overCap {
		status, reason = model.BillingStatusOverCap, "Live commitments and authorized recovery reservations exceed the saved capacity envelope."
	}
	events := recentTenantBillingEvents(state, record.TenantID)
	priceBook := normalizeBillingPriceBook(record.PriceBook)

	return model.TenantBillingSummary{
		TenantID:                  record.TenantID,
		AppCount:                  appCount,
		Status:                    status,
		StatusReason:              reason,
		BYOVPSFree:                true,
		OverCap:                   overCap,
		BalanceRestricted:         balanceRestricted,
		ManagedCap:                record.ManagedCap,
		ManagedCommitted:          committed,
		ManagedRecoveryReserved:   reserved,
		ManagedAvailable:          available,
		DefaultAppResources:       model.BillingResourceSpec{},
		DefaultPostgresResources:  model.DefaultManagedPostgresBillingResources(),
		PriceBook:                 priceBook,
		HourlyRateMicroCents:      outgoingHourlyRate,
		MonthlyEstimateMicroCents: outgoingHourlyRate * priceBook.HoursPerMonth,
		BalanceMicroCents:         record.BalanceMicroCents,
		RunwayHours:               billingRunwayHoursForHourlyRate(record, outgoingHourlyRate),
		LastAccruedAt:             record.LastAccruedAt,
		UpdatedAt:                 record.UpdatedAt,
		Events:                    events,
	}
}

func tenantBillingStatus(record model.TenantBilling, committed model.BillingResourceSpec, managedHourlyRate, publicHourlyRate int64) (string, string) {
	totalHourlyRate := managedHourlyRate + publicHourlyRate
	switch {
	case totalHourlyRate <= 0:
		return model.BillingStatusInactive, "Billing is inactive until any managed resource, retained managed image inventory, or paid public server usage becomes active. Your own attached servers remain free unless you publish them for others."
	case resourceSpecExceeds(committed, record.ManagedCap):
		return model.BillingStatusOverCap, "Current live managed capacity is above the saved envelope. Save a higher cap to match what is already committed before adding more managed capacity."
	case totalHourlyRate > 0 && record.BalanceMicroCents <= 0:
		return model.BillingStatusRestricted, "Balance is depleted. Top up before increasing managed capacity or deploying onto paid public servers."
	case publicHourlyRate > 0 && managedHourlyRate <= 0:
		return model.BillingStatusActive, "Deployments placed on paid public servers are metered hourly from your balance. Your own attached servers remain free unless you publish them for others."
	default:
		return model.BillingStatusActive, "Once any managed resource or retained managed image inventory is active, the saved managed envelope is metered hourly from your balance. Paid public-server deployments also deduct credits hourly, while your own attached servers stay free unless you publish them for others."
	}
}

func recentTenantBillingEvents(state *storeProjection, tenantID string) []model.TenantBillingEvent {
	if state == nil || len(state.BillingEvents) == 0 {
		return []model.TenantBillingEvent{}
	}
	events := make([]model.TenantBillingEvent, 0, billingHistoryLimit)
	for _, event := range state.BillingEvents {
		if event.TenantID != tenantID {
			continue
		}
		events = append(events, event)
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].CreatedAt.Equal(events[j].CreatedAt) {
			return events[i].ID > events[j].ID
		}
		return events[i].CreatedAt.After(events[j].CreatedAt)
	})
	if len(events) > billingHistoryLimit {
		events = events[:billingHistoryLimit]
	}
	return events
}

func tenantManagedCommittedResourcesForBilling(state *storeProjection, record model.TenantBilling) model.BillingResourceSpec {
	return tenantManagedCommittedResourcesForBillingWithIndex(state, newBillingStateIndex(state), record)
}

func addManagedImageStorageCommitment(spec model.BillingResourceSpec, imageStorageGibibytes int64) model.BillingResourceSpec {
	spec.StorageGibibytes += maxInt64(0, imageStorageGibibytes)
	return spec
}

func isBillableManagedBackingService(service model.BackingService) bool {
	if isDeletedBackingService(service) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(service.Type), model.BackingServiceTypePostgres) {
		return false
	}
	provisioner := strings.TrimSpace(strings.ToLower(service.Provisioner))
	return provisioner == "" || provisioner == model.BackingServiceProvisionerManaged
}

func backingServiceResources(service model.BackingService) model.BillingResourceSpec {
	if service.Spec.Postgres == nil {
		return model.BillingResourceSpec{}
	}
	return postgresEffectiveResources(*service.Spec.Postgres)
}

func backingServiceRuntimeID(service model.BackingService, fallbackRuntimeID string) string {
	if service.Spec.Postgres != nil {
		if runtimeID := strings.TrimSpace(service.Spec.Postgres.RuntimeID); runtimeID != "" {
			return runtimeID
		}
	}
	return strings.TrimSpace(fallbackRuntimeID)
}

func appEffectiveResources(spec model.AppSpec) model.BillingResourceSpec {
	compute := model.ResourceSpec{}
	if spec.Resources != nil {
		compute = *spec.Resources
	}
	return model.BillingResourceSpec{
		CPUMilliCores:    compute.CPUMilliCores,
		MemoryMebibytes:  compute.MemoryMebibytes,
		StorageGibibytes: appStorageGibibytes(spec),
	}
}

func postgresEffectiveResources(spec model.AppPostgresSpec) model.BillingResourceSpec {
	compute := model.ManagedPostgresRuntimeResources(spec)
	if spec.Suspended {
		compute.CPUMilliCores = 0
		compute.MemoryMebibytes = 0
	}
	return model.BillingResourceSpec{
		CPUMilliCores:    compute.CPUMilliCores,
		MemoryMebibytes:  compute.MemoryMebibytes,
		StorageGibibytes: postgresStorageGibibytes(&spec),
	}
}

func isBillableManagedRuntimeType(runtimeType string) bool {
	switch strings.TrimSpace(runtimeType) {
	case model.RuntimeTypeManagedShared:
		return true
	default:
		return false
	}
}

func validateTenantOperationBilling(
	record model.TenantBilling,
	currentTotal model.BillingResourceSpec,
	nextTotal model.BillingResourceSpec,
	currentPublicHourlyRateMicroCents int64,
	nextPublicHourlyRateMicroCents int64,
) error {
	if err := validateTenantManagedCapacityIncrease(record, currentTotal, nextTotal); err != nil {
		return err
	}
	totalOutgoingNext := activatedManagedHourlyRateMicroCents(record, nextTotal) + nextPublicHourlyRateMicroCents
	if record.BalanceMicroCents <= 0 &&
		(resourceSpecExceeds(nextTotal, currentTotal) || nextPublicHourlyRateMicroCents > currentPublicHourlyRateMicroCents) &&
		totalOutgoingNext > 0 {
		return fmt.Errorf(
			"%w: balance=%d hourly_rate=%d microcents",
			ErrBillingBalanceDepleted,
			record.BalanceMicroCents,
			totalOutgoingNext,
		)
	}
	return nil
}

func projectedAppManagedBundleCommitment(state *storeProjection, app model.App, op model.Operation) (model.BillingResourceSpec, model.BillingResourceSpec, error) {
	index := newBillingStateIndex(state)
	current := appManagedBundleCommitmentWithIndex(index, app, app.Status.CurrentRuntimeID, app.Status.CurrentReplicas)
	// Image-only migration cannot change resource, replica, placement or storage
	// commitments. Billing projection must not execute its runtime-proof gate.
	// Replica retirement only reduces existing capacity after verified settlement.
	if op.Type == model.OperationTypeAppStorageCapacity || op.Type == model.OperationTypeDatabaseSourceRetire || op.Type == model.OperationTypeDatabaseReplicaRetire || op.Type == pgimage.OperationType {
		return current, current, nil
	}
	projection := cloneBillingProjectionState(state, app)
	opCopy := op
	opCopy.DesiredSpec = cloneAppSpec(op.DesiredSpec)
	opCopy.DesiredSource = cloneAppSource(op.DesiredSource)
	if strings.TrimSpace(opCopy.ID) == "" {
		opCopy.ID = "billing-projection"
	}
	if err := applyOperationToApp(&projection, &opCopy); err != nil {
		return model.BillingResourceSpec{}, model.BillingResourceSpec{}, err
	}
	if len(projection.Apps) == 0 {
		return current, model.BillingResourceSpec{}, nil
	}
	projectedApp := projection.Apps[0]
	next := appManagedBundleCommitmentWithIndex(newBillingStateIndex(&projection), projectedApp, projectedApp.Status.CurrentRuntimeID, projectedApp.Status.CurrentReplicas)
	return current, next, nil
}

func cloneBillingProjectionState(state *storeProjection, app model.App) storeProjection {
	index := newBillingStateIndex(state)
	projection := storeProjection{
		Apps:            []model.App{cloneAppForBilling(app)},
		BackingServices: []model.BackingService{},
		ServiceBindings: []model.ServiceBinding{},
		Runtimes:        []model.Runtime{},
	}
	for _, runtime := range state.Runtimes {
		projection.Runtimes = append(projection.Runtimes, runtime)
	}
	for _, binding := range state.ServiceBindings {
		if binding.AppID != app.ID {
			continue
		}
		projection.ServiceBindings = append(projection.ServiceBindings, cloneServiceBinding(binding))
		service, found := index.service(binding.ServiceID)
		if found {
			projection.BackingServices = append(projection.BackingServices, cloneBackingService(service))
		}
	}
	copiedServiceIDs := make(map[string]struct{}, len(projection.BackingServices))
	for _, service := range projection.BackingServices {
		copiedServiceIDs[service.ID] = struct{}{}
	}
	for _, service := range state.BackingServices {
		if service.OwnerAppID != app.ID {
			continue
		}
		if _, exists := copiedServiceIDs[service.ID]; exists {
			continue
		}
		projection.BackingServices = append(projection.BackingServices, cloneBackingService(service))
		copiedServiceIDs[service.ID] = struct{}{}
	}
	return projection
}

func cloneAppForBilling(app model.App) model.App {
	out := app
	out.Source = model.CloneAppSource(app.Source)
	out.OriginSource = model.CloneAppSource(app.OriginSource)
	out.BuildSource = model.CloneAppSource(app.BuildSource)
	model.NormalizeAppSourceState(&out)
	if app.Route != nil {
		route := *app.Route
		route.DNSRouting = model.CloneAppStaticEdgeRouting(app.Route.DNSRouting)
		out.Route = &route
	}
	if cloned := cloneAppSpec(&app.Spec); cloned != nil {
		out.Spec = *cloned
	}
	out.Bindings = nil
	out.BackingServices = nil
	return out
}

func addResourceSpec(left, right model.BillingResourceSpec) model.BillingResourceSpec {
	return model.BillingResourceSpec{
		CPUMilliCores:    left.CPUMilliCores + right.CPUMilliCores,
		MemoryMebibytes:  left.MemoryMebibytes + right.MemoryMebibytes,
		StorageGibibytes: left.StorageGibibytes + right.StorageGibibytes,
	}
}

func subtractResourceSpec(left, right model.BillingResourceSpec) model.BillingResourceSpec {
	return model.BillingResourceSpec{
		CPUMilliCores:    maxInt64(0, left.CPUMilliCores-right.CPUMilliCores),
		MemoryMebibytes:  maxInt64(0, left.MemoryMebibytes-right.MemoryMebibytes),
		StorageGibibytes: maxInt64(0, left.StorageGibibytes-right.StorageGibibytes),
	}
}

func clampResourceSpecSub(left, right model.BillingResourceSpec) model.BillingResourceSpec {
	return subtractResourceSpec(left, right)
}

func multiplyResourceSpec(spec model.BillingResourceSpec, factor int64) model.BillingResourceSpec {
	if factor <= 0 {
		return model.BillingResourceSpec{}
	}
	return model.BillingResourceSpec{
		CPUMilliCores:    spec.CPUMilliCores * factor,
		MemoryMebibytes:  spec.MemoryMebibytes * factor,
		StorageGibibytes: spec.StorageGibibytes * factor,
	}
}

func resourceSpecExceeds(left, right model.BillingResourceSpec) bool {
	return left.CPUMilliCores > right.CPUMilliCores ||
		left.MemoryMebibytes > right.MemoryMebibytes ||
		left.StorageGibibytes > right.StorageGibibytes
}

func validateTenantManagedCapacityIncrease(
	record model.TenantBilling,
	currentTotal model.BillingResourceSpec,
	nextTotal model.BillingResourceSpec,
) error {
	if !resourceSpecExceeds(nextTotal, record.ManagedCap) {
		return nil
	}
	if !resourceSpecExceeds(nextTotal, currentTotal) {
		return nil
	}
	return describeBillingCapExceeded(record, nextTotal)
}

func validateCommittedManagedCapacity(managedCap, committed model.BillingResourceSpec) error {
	if !resourceSpecExceeds(committed, managedCap) {
		return nil
	}
	return fmt.Errorf(
		"%w: committed managed capacity cpu=%dm/%dm memory=%dMi/%dMi storage=%dGi/%dGi",
		ErrBillingCapExceeded,
		committed.CPUMilliCores,
		managedCap.CPUMilliCores,
		committed.MemoryMebibytes,
		managedCap.MemoryMebibytes,
		committed.StorageGibibytes,
		managedCap.StorageGibibytes,
	)
}

func projectedTenantManagedTotals(state *storeProjection, app model.App, op model.Operation) (model.BillingResourceSpec, model.BillingResourceSpec, error) {
	index := newBillingStateIndex(state)
	currentTotal := addResourceSpec(tenantManagedCommittedResourcesWithIndex(state, index, app.TenantID), tenantRecoveryReservedResources(state, app.TenantID))
	currentBundle, nextBundle, err := projectedAppManagedBundleCommitment(state, app, op)
	if err != nil {
		return model.BillingResourceSpec{}, model.BillingResourceSpec{}, err
	}
	nextTotal := addResourceSpec(subtractResourceSpec(currentTotal, currentBundle), nextBundle)
	return currentTotal, nextTotal, nil
}

func projectedTenantManagedTotalsWithBilling(state *storeProjection, app model.App, op model.Operation, record model.TenantBilling) (model.BillingResourceSpec, model.BillingResourceSpec, error) {
	currentTotal, nextTotal, err := projectedTenantManagedTotals(state, app, op)
	if err != nil {
		return model.BillingResourceSpec{}, model.BillingResourceSpec{}, err
	}
	return addManagedImageStorageCommitment(currentTotal, record.ManagedImageStorageGibibytes),
		addManagedImageStorageCommitment(nextTotal, record.ManagedImageStorageGibibytes),
		nil
}

func cloneTenantBillingState(state *storeProjection) storeProjection {
	if state == nil {
		return storeProjection{}
	}
	projection := storeProjection{
		StorageCommitments: state.StorageCommitments,
		ResourceLedger:     state.ResourceLedger,
		AppRecoveries:      append([]model.AppRecoveryRecord(nil), state.AppRecoveries...),
		Apps:               make([]model.App, 0, len(state.Apps)),
		BackingServices:    make([]model.BackingService, 0, len(state.BackingServices)),
		ServiceBindings:    make([]model.ServiceBinding, 0, len(state.ServiceBindings)),
		Runtimes:           make([]model.Runtime, 0, len(state.Runtimes)),
	}
	for _, app := range state.Apps {
		projection.Apps = append(projection.Apps, cloneAppForBilling(app))
	}
	for _, service := range state.BackingServices {
		projection.BackingServices = append(projection.BackingServices, cloneBackingService(service))
	}
	for _, binding := range state.ServiceBindings {
		projection.ServiceBindings = append(projection.ServiceBindings, cloneServiceBinding(binding))
	}
	for _, runtime := range state.Runtimes {
		runtimeCopy := runtime
		runtimeCopy.Labels = cloneMap(runtime.Labels)
		runtimeCopy.PublicOffer = cloneRuntimePublicOffer(runtime.PublicOffer)
		projection.Runtimes = append(projection.Runtimes, runtimeCopy)
	}
	return projection
}

func validateTenantManagedCapacityProjection(
	state *storeProjection, record model.TenantBilling,
	apply func(*storeProjection),
) error {
	currentTotal := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(state, newBillingStateIndex(state), record), tenantRecoveryReservedResources(state, record.TenantID))
	projection := cloneTenantBillingState(state)
	apply(&projection)
	nextTotal := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&projection, newBillingStateIndex(&projection), record), tenantRecoveryReservedResources(&projection, record.TenantID))
	return validateTenantManagedCapacityIncrease(record, currentTotal, nextTotal)
}

func projectedTenantPublicRuntimeHourlyRates(state *storeProjection, app model.App, op model.Operation) (int64, int64, error) {
	currentRate := tenantPublicRuntimeOutgoingHourlyRateMicroCentsWithIndex(state, newBillingStateIndex(state), app.TenantID)
	if op.Type == model.OperationTypeAppStorageCapacity || op.Type == model.OperationTypeDatabaseSourceRetire || op.Type == model.OperationTypeDatabaseReplicaRetire || op.Type == pgimage.OperationType {
		return currentRate, currentRate, nil
	}
	projection := cloneTenantBillingState(state)
	opCopy := op
	opCopy.DesiredSpec = cloneAppSpec(op.DesiredSpec)
	opCopy.DesiredSource = cloneAppSource(op.DesiredSource)
	if strings.TrimSpace(opCopy.ID) == "" {
		opCopy.ID = "billing-public-runtime-projection"
	}
	if err := applyOperationToApp(&projection, &opCopy); err != nil {
		return 0, 0, err
	}
	nextRate := tenantPublicRuntimeOutgoingHourlyRateMicroCentsWithIndex(&projection, newBillingStateIndex(&projection), app.TenantID)
	return currentRate, nextRate, nil
}

func maxInt64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}

func describeBillingCapExceeded(record model.TenantBilling, nextTotal model.BillingResourceSpec) error {
	return fmt.Errorf(
		"%w: requested managed capacity cpu=%dm/%dm memory=%dMi/%dMi storage=%dGi/%dGi",
		ErrBillingCapExceeded,
		nextTotal.CPUMilliCores,
		record.ManagedCap.CPUMilliCores,
		nextTotal.MemoryMebibytes,
		record.ManagedCap.MemoryMebibytes,
		nextTotal.StorageGibibytes,
		record.ManagedCap.StorageGibibytes,
	)
}

func appStorageGibibytes(spec model.AppSpec) int64 {
	if spec.PersistentStorage != nil {
		return persistentStorageGibibytes(spec.PersistentStorage)
	}
	return workspaceStorageGibibytes(spec.Workspace)
}

func persistentStorageGibibytes(spec *model.AppPersistentStorageSpec) int64 {
	if spec == nil {
		return 0
	}
	if spec.AccountStorage() || model.AppPersistentStorageSpecUsesSharedProjectRWX(spec) {
		return 0
	}
	size := strings.TrimSpace(spec.StorageSize)
	if size == "" {
		size = model.DefaultManagedWorkspaceStorageSize
	}
	return storageQuantityGibibytes(size)
}

func workspaceStorageGibibytes(spec *model.AppWorkspaceSpec) int64 {
	if spec == nil {
		return 0
	}
	size := strings.TrimSpace(spec.StorageSize)
	if size == "" {
		size = model.DefaultManagedWorkspaceStorageSize
	}
	return storageQuantityGibibytes(size)
}

func postgresStorageGibibytes(spec *model.AppPostgresSpec) int64 {
	if spec == nil {
		return 0
	}
	size := strings.TrimSpace(spec.StorageSize)
	if size == "" {
		size = model.DefaultManagedPostgresStorageSize
	}
	return storageQuantityGibibytes(size)
}

func storageQuantityGibibytes(value string) int64 {
	bytes, ok := parseStorageQuantityBytes(value)
	if !ok || bytes <= 0 {
		return 0
	}
	return int64(math.Ceil(float64(bytes) / float64(bytesPerGiB)))
}

func parseStorageQuantityBytes(value string) (int64, bool) {
	number, suffix, ok := splitBillingQuantity(value)
	if !ok {
		return 0, false
	}

	multiplier := 0.0
	switch suffix {
	case "":
		multiplier = 1
	case "K":
		multiplier = 1_000
	case "M":
		multiplier = 1_000_000
	case "G":
		multiplier = 1_000_000_000
	case "T":
		multiplier = 1_000_000_000_000
	case "P":
		multiplier = 1_000_000_000_000_000
	case "E":
		multiplier = 1_000_000_000_000_000_000
	case "Ki":
		multiplier = 1 << 10
	case "Mi":
		multiplier = 1 << 20
	case "Gi":
		multiplier = 1 << 30
	case "Ti":
		multiplier = 1 << 40
	case "Pi":
		multiplier = 1 << 50
	case "Ei":
		multiplier = 1 << 60
	default:
		return 0, false
	}

	parsed, err := strconv.ParseFloat(number, 64)
	if err != nil {
		return 0, false
	}
	return int64(math.Round(parsed * multiplier)), true
}

func splitBillingQuantity(value string) (string, string, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", "", false
	}
	matches := billingQuantityPattern.FindStringSubmatch(value)
	if len(matches) != 3 {
		return "", "", false
	}
	return matches[1], matches[2], true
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

	var ledger storeProjection
	if err := ledger.loadResourceLedger(ctx, tx, tenantIDs); err != nil {
		return storeProjection{}, err
	}
	events, err := s.pgLoadBillingEventsTx(ctx, tx, tenantIDs)
	if err != nil {
		return storeProjection{}, err
	}
	return storeProjection{
		StorageCommitments: ledger.StorageCommitments,
		ResourceLedger:     ledger.ResourceLedger,
		Apps:               apps,
		BackingServices:    services,
		ServiceBindings:    bindings,
		Runtimes:           runtimes,
		BillingEvents:      events,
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
	accrueTenantBillingWithCommittedResources(&record, deliveredResources(&state, record.TenantID, committed), now)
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
