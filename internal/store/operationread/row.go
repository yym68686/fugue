package operationread

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"

	"fugue/internal/model"
)

type rowScanner interface{ Scan(...any) error }

// Scan decodes the persisted operation projection, including legacy sources.
func Scan(scanner rowScanner) (model.Operation, error) {
	return ScanProjection(scanner, true)
}

// ScanProjection mirrors AliasedColumns. Summary reads deliberately omit both
// payloads. Full rows must still contain a valid intent for a transfer.
func ScanProjection(scanner rowScanner, includeDesired bool) (model.Operation, error) {
	var op model.Operation
	var desiredReplicas sql.NullInt64
	var desiredSpecRaw []byte
	var desiredSourceRaw []byte
	var waitRaw []byte
	var startedAt sql.NullTime
	var completedAt sql.NullTime
	if err := scanner.Scan(&op.ID, &op.TenantID, &op.Type, &op.Status, &op.ExecutionMode, &op.RequestedByType, &op.RequestedByID, &op.AppID, &op.ServiceID, &op.SourceRuntimeID, &op.TargetRuntimeID, &desiredReplicas, &desiredSpecRaw, &desiredSourceRaw, &op.ResultMessage, &op.ManifestPath, &op.AssignedRuntimeID, &op.ErrorMessage, &op.CreatedAt, &op.UpdatedAt, &startedAt, &completedAt, &waitRaw); err != nil {
		return model.Operation{}, err
	}
	if err := readControllerState(&op, waitRaw); err != nil {
		return model.Operation{}, err
	}
	if desiredReplicas.Valid {
		value := int(desiredReplicas.Int64)
		op.DesiredReplicas = &value
	}
	if startedAt.Valid {
		op.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		op.CompletedAt = &completedAt.Time
	}
	if !includeDesired {
		return op, nil
	}
	desiredSpec, err := decodeJSONPointer[model.AppSpec](desiredSpecRaw)
	if err != nil {
		return model.Operation{}, err
	}
	model.ApplyAppSpecDefaults(desiredSpec)
	desiredSource, desiredOriginSource, configBaseSpec, storageUnmount, err := decodeOperationSourceFields(desiredSourceRaw)
	if err != nil {
		return model.Operation{}, err
	}
	op.DesiredSpec = desiredSpec
	op.DesiredSource = desiredSource
	op.DesiredOriginSource = desiredOriginSource
	op.ConfigBaseSpec = configBaseSpec
	op.StorageUnmount = storageUnmount
	if op.Type == model.OperationTypeProjectTransfer {
		var source persistedOperationSourceState
		if err := json.Unmarshal(desiredSourceRaw, &source); err != nil || source.ProjectTransfer == nil {
			return model.Operation{}, fmt.Errorf("missing project transfer intent for %s", op.ID)
		}
		op.ProjectTransfer = source.ProjectTransfer
	}
	return op, nil
}

func decodeJSONPointer[T any](raw []byte) (*T, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var out T
	if err := json.Unmarshal(trimmed, &out); err != nil {
		return nil, fmt.Errorf("unmarshal json pointer: %w", err)
	}
	return &out, nil
}
