// Package recoverygrant defines the permission contract for a restorable control plane.
package recoverygrant

import "strings"

func Defaults() []string {
	return []string{
		"fugue_tenants:select",
		"fugue_projects:select",
		"fugue_apps:select",
		"fugue_runtimes:select",
		"fugue_edge_nodes:select",
		"fugue_dns_nodes:select",
		"fugue_automation_policies:select",
		"fugue_automation_policies:insert",
		"fugue_automation_policies:update",
		"fugue_automation_policies:delete",
		"fugue_automation_action_intents:select",
		"fugue_automation_action_intents:insert",
		"fugue_automation_action_dispatches:select",
		"fugue_automation_action_dispatches:insert",
		"fugue_automation_action_dispatches:update",
		"fugue_automation_action_fencing:select",
		"fugue_automation_action_fencing:insert",
		"fugue_automation_action_fencing:update",
		"fugue_store_promotions:insert",
		"fugue_store_promotions:update",
	}
}

func Parse(raw string) (string, string, bool) {
	tableName, privilege, ok := strings.Cut(strings.TrimSpace(raw), ":")
	tableName = strings.TrimSpace(tableName)
	privilege = strings.ToLower(strings.TrimSpace(privilege))
	switch privilege {
	case "select", "insert", "update", "delete":
	default:
		return "", "", false
	}
	if tableName == "" || strings.ContainsAny(tableName, " ;'\"") {
		return "", "", false
	}
	return tableName, privilege, ok
}
