package controller

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestControllerOperationAppEventFieldsAreRoutedAndRedacted(t *testing.T) {
	t.Parallel()
	op := model.Operation{
		ID:              "op_123",
		TenantID:        "tenant_123",
		Type:            model.OperationTypeDeploy,
		Status:          model.OperationStatusCompleted,
		ExecutionMode:   model.ExecutionModeManaged,
		RequestedByType: "user",
		AppID:           "app_123",
		TargetRuntimeID: "runtime_123",
		CreatedAt:       time.Date(2026, 6, 6, 1, 2, 3, 0, time.UTC),
	}
	app := model.App{
		ID:        "app_123",
		TenantID:  "tenant_123",
		ProjectID: "project_123",
		Status: model.AppStatus{
			CurrentRuntimeID: "runtime_current",
		},
	}
	fields := controllerOperationAppEventFields("completed", "info", op, app, "deployed", map[string]any{
		"token":      "secret",
		"elapsed_ms": int64(1200),
	})
	testkit.Requiref(t, !(fields["event_type"] != "deploy_event" || fields["operation_id"] != "op_123" || fields["project_id"] != "project_123"), "unexpected operation event fields: %+v", fields)
	attrs := fmt.Sprint(fields["attributes_json"])
	testkit.Requiref(t, !(strings.Contains(attrs, "secret") || strings.Contains(attrs, "token")), "attributes leaked secret-like fields: %s", attrs)
	var decoded map[string]any
	mustNoErr(t, json.Unmarshal([]byte(attrs), &decoded))
	testkit.Requiref(t, !(decoded["action"] != "completed" || decoded["operation_type"] != model.OperationTypeDeploy), "unexpected decoded attrs: %+v", decoded)
}
