package runtimepg

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"fugue/internal/model"
)

// Scanner is the input for decoding PostgreSQL runtime rows.
type Scanner interface{ Scan(...any) error }

func ScanAccessGrant(scanner Scanner) (model.RuntimeAccessGrant, error) {
	var grant model.RuntimeAccessGrant
	if err := scanner.Scan(&grant.RuntimeID, &grant.TenantID, &grant.CreatedAt, &grant.UpdatedAt); err != nil {
		return model.RuntimeAccessGrant{}, err
	}
	return grant, nil
}

func ScanRuntime(scanner Scanner) (model.Runtime, error) {
	var runtime model.Runtime
	var tenantID sql.NullString
	var machineName sql.NullString
	var accessMode sql.NullString
	var publicOfferRaw []byte
	var poolMode sql.NullString
	var connectionMode sql.NullString
	var endpoint sql.NullString
	var labelsRaw []byte
	var nodeKeyID sql.NullString
	var clusterNodeName sql.NullString
	var fingerprintPrefix sql.NullString
	var fingerprintHash sql.NullString
	var agentKeyPrefix sql.NullString
	var agentKeyHash sql.NullString
	var lastSeenAt sql.NullTime
	var lastHeartbeatAt sql.NullTime
	if err := scanner.Scan(
		&runtime.ID,
		&tenantID,
		&runtime.Name,
		&machineName,
		&runtime.Type,
		&accessMode,
		&publicOfferRaw,
		&poolMode,
		&connectionMode,
		&runtime.Status,
		&endpoint,
		&labelsRaw,
		&nodeKeyID,
		&clusterNodeName,
		&fingerprintPrefix,
		&fingerprintHash,
		&agentKeyPrefix,
		&agentKeyHash,
		&lastSeenAt,
		&lastHeartbeatAt,
		&runtime.CreatedAt,
		&runtime.UpdatedAt,
	); err != nil {
		return model.Runtime{}, err
	}
	runtime.TenantID = tenantID.String
	runtime.MachineName = machineName.String
	runtime.AccessMode = NormalizeAccessMode(runtime.Type, accessMode.String)
	publicOffer, err := decodeJSONValue[model.RuntimePublicOffer](publicOfferRaw)
	if err != nil {
		return model.Runtime{}, err
	}
	publicOffer.PriceBook = NormalizePublicOfferPriceBook(publicOffer.PriceBook)
	if !publicOffer.UpdatedAt.IsZero() || publicOffer.ReferenceMonthlyPriceMicroCents != 0 ||
		publicOffer.Free || publicOffer.FreeCPU || publicOffer.FreeMemory || publicOffer.FreeStorage ||
		publicOffer.ReferenceBundle != (model.BillingResourceSpec{}) ||
		publicOffer.PriceBook != (model.BillingPriceBook{}) {
		runtime.PublicOffer = &publicOffer
	}
	runtime.PoolMode = model.NormalizeRuntimePoolMode(runtime.Type, poolMode.String)
	runtime.ApplyNormalizedScope()
	runtime.ConnectionMode = connectionMode.String
	runtime.Endpoint = endpoint.String
	runtime.NodeKeyID = nodeKeyID.String
	runtime.ClusterNodeName = clusterNodeName.String
	runtime.FingerprintPrefix = fingerprintPrefix.String
	runtime.FingerprintHash = fingerprintHash.String
	runtime.AgentKeyPrefix = agentKeyPrefix.String
	runtime.AgentKeyHash = agentKeyHash.String
	labels, err := decodeJSONValue[map[string]string](labelsRaw)
	if err != nil {
		return model.Runtime{}, err
	}
	runtime.Labels = labels
	if lastSeenAt.Valid {
		runtime.LastSeenAt = &lastSeenAt.Time
	}
	if lastHeartbeatAt.Valid {
		runtime.LastHeartbeatAt = &lastHeartbeatAt.Time
	}
	return runtime, nil
}

func NormalizePublicOfferPriceBook(priceBook model.BillingPriceBook) model.BillingPriceBook {
	defaults := model.DefaultBillingPriceBook()
	if strings.TrimSpace(priceBook.Currency) == "" {
		priceBook.Currency = defaults.Currency
	}
	if priceBook.HoursPerMonth <= 0 {
		priceBook.HoursPerMonth = defaults.HoursPerMonth
	}
	if priceBook.CPUMicroCentsPerMilliCoreHour < 0 {
		priceBook.CPUMicroCentsPerMilliCoreHour = 0
	}
	if priceBook.MemoryMicroCentsPerMiBHour < 0 {
		priceBook.MemoryMicroCentsPerMiBHour = 0
	}
	if priceBook.StorageMicroCentsPerGiBHour < 0 {
		priceBook.StorageMicroCentsPerGiBHour = 0
	}
	return priceBook
}

func NormalizeAccessMode(runtimeType, accessMode string) string {
	switch strings.TrimSpace(accessMode) {
	case model.RuntimeAccessModePlatformShared:
		return model.RuntimeAccessModePlatformShared
	case model.RuntimeAccessModePublic:
		if runtimeType == model.RuntimeTypeManagedShared {
			return model.RuntimeAccessModePlatformShared
		}
		return model.RuntimeAccessModePublic
	case model.RuntimeAccessModePrivate:
		if runtimeType == model.RuntimeTypeManagedShared {
			return model.RuntimeAccessModePlatformShared
		}
		return model.RuntimeAccessModePrivate
	default:
		if runtimeType == model.RuntimeTypeManagedShared {
			return model.RuntimeAccessModePlatformShared
		}
		return model.RuntimeAccessModePrivate
	}
}

func decodeJSONValue[T any](raw []byte) (T, error) {
	var out T
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return out, nil
	}
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return out, fmt.Errorf("unmarshal json value: %w", err)
	}
	return out, nil
}
