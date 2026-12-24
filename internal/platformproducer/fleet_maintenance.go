package platformproducer

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"

	"fugue/internal/model"
)

// A Fleet publisher can add or remove exactly one plain maintenance hold.
// Keep other records as their original JSON, including optional recovery fields.
func MaintenanceHold(content map[string]any, node, group, address string) (string, error) {
	rows, err := maintenanceRows(content)
	if err != nil {
		return "", err
	}
	for _, v := range rows {
		row := v.(map[string]any)
		if row["edge_id"] == node {
			if reflect.DeepEqual(row, plainMaintenance(node, group, address)) {
				return "maintenance", nil
			}
			return "protected", nil
		}
	}
	return "none", nil
}

func plainMaintenance(node, group, address string) map[string]any {
	return map[string]any{"edge_id": node, "edge_group_id": group, "public_ipv4": address, "reason": "maintenance"}
}

func maintenanceRows(content map[string]any) ([]any, error) {
	v, ok := content["offline_edges"]
	if !ok {
		return nil, nil
	}
	rows, ok := v.([]any)
	if !ok || len(rows) > 64 {
		return nil, errors.New("invalid offline edges")
	}
	last := ""
	for _, v := range rows {
		row, _ := v.(map[string]any)
		id, _ := row["edge_id"].(string)
		if id <= last {
			return nil, errors.New("unordered offline edges")
		}
		last = id
	}
	return rows, nil
}

func MaintenanceDNS(previous map[string]any, action, node, group, address, head string) (map[string]any, error) {
	state, err := MaintenanceHold(previous, node, group, address)
	if err != nil {
		return nil, err
	}
	rows, _ := maintenanceRows(previous)
	at, found := slices.BinarySearchFunc(rows, node, func(v any, id string) int { return strings.Compare(v.(map[string]any)["edge_id"].(string), id) })
	rows = slices.Clone(rows)
	switch {
	case action == "exclude" && !found && len(rows) < 64:
		rows = slices.Insert(rows, at, any(plainMaintenance(node, group, address)))
	case action == "restore" && state == "maintenance":
		rows = slices.Delete(rows, at, at+1)
	default:
		return nil, errors.New("maintenance action conflicts with existing hold")
	}
	next := maps.Clone(previous)
	next["generation"] = "fleet-dns-" + head
	if len(rows) == 0 {
		delete(next, "offline_edges")
	} else {
		next["offline_edges"] = rows
	}
	return next, nil
}

func MaintenanceProducer(previous map[string]any, source model.PlatformArtifact, head string) map[string]any {
	next := maps.Clone(previous)
	next["generation"] = "fleet-producer-" + head
	next["dns_policy_artifact_id"] = source.ID
	next["dns_policy_digest"] = source.ContentHash
	return next
}
