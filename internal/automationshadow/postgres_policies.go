package automationshadow

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/model"
)

// PostgresPolicies exposes only the evaluator's ordered policy inventory.
type PostgresPolicies struct{ DB *sql.DB }

func (p PostgresPolicies) ListAutomationShadowPolicies(ctx context.Context) ([]model.AutomationPolicy, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := p.DB.QueryContext(ctx, "SELECT * FROM fugue_automation_shadow.list_policies_v1()")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []model.AutomationPolicy
	for rows.Next() {
		var policy model.AutomationPolicy
		var project sql.NullString
		var rules []byte
		if err := rows.Scan(&policy.ID, &policy.TenantID, &project, &policy.Kind, &policy.OwnerType,
			&policy.Scope.Type, &policy.Scope.ID, &policy.Mode, &policy.Managed, &policy.Generation, &rules); err != nil {
			return nil, err
		}
		policy.ProjectID = project.String
		if err := json.Unmarshal(rules, &policy.Rules); err != nil {
			return nil, fmt.Errorf("decode automation policy rules: %w", err)
		}
		result = append(result, policy)
	}
	return result, rows.Err()
}
