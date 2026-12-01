package storageaudit

import (
	"encoding/json"
	"os"
	"testing"
)

func TestLegacyProductionPolicyIsAuditOnly(t *testing.T) {
	var production struct {
		Lifecycle json.RawMessage `json:"storageLifecycle"`
	}
	raw, err := os.ReadFile("../../deploy/environments/production/storage-policy/policy.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &production); err != nil {
		t.Fatal(err)
	}
	policy, err := ParsePolicy(production.Lifecycle)
	if err != nil || policy.Mode != "audit" {
		t.Fatalf("production must start audit-only: %v", err)
	}
}
