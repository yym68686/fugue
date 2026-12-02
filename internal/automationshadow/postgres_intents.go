package automationshadow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/automation"
	"fugue/internal/model"
	"fugue/internal/store/contract"
)

// AppendIntent writes the observe-only intent and its audit record together
// on the same PostgreSQL session that holds worker leadership.
func (s PostgresShadowSession) AppendIntent(ctx context.Context, _ model.AutomationPolicy, candidate model.AutomationActionIntent, layer string) (model.AutomationActionIntent, bool, error) {
	if candidate.Source != model.AutomationIntentSourceControlLoop {
		return model.AutomationActionIntent{}, false, fmt.Errorf("automation worker can only record control-loop evidence")
	}
	candidate.ID = model.NewID("automation_intent")
	candidate.CreatedAt, candidate.UpdatedAt = time.Time{}, time.Time{}
	candidate, err := automation.NormalizeObservedIntent(candidate)
	if err != nil {
		return model.AutomationActionIntent{}, false, err
	}
	payload, err := json.Marshal(candidate)
	if err != nil {
		return model.AutomationActionIntent{}, false, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.conn.BeginTx(ctx, nil)
	if err != nil {
		return model.AutomationActionIntent{}, false, err
	}
	defer tx.Rollback()
	var raw []byte
	var created bool
	if err := tx.QueryRowContext(ctx, `SELECT intent, created FROM fugue_automation_shadow.append_audited_intent_v1($1::jsonb, $2)`, payload, layer).Scan(&raw, &created); err != nil {
		var state interface{ SQLState() string }
		if errors.As(err, &state) && state.SQLState() == "FG001" {
			return model.AutomationActionIntent{}, false, contract.ErrAutomationObservationExpired
		}
		return model.AutomationActionIntent{}, false, fmt.Errorf("append observe-only automation intent: %w", err)
	}
	var stored model.AutomationActionIntent
	if err := json.Unmarshal(raw, &stored); err != nil {
		return model.AutomationActionIntent{}, false, fmt.Errorf("decode stored automation intent: %w", err)
	}
	stored, err = automation.NormalizeObservedIntent(stored)
	if err != nil {
		return model.AutomationActionIntent{}, false, fmt.Errorf("validate stored automation intent: %w", err)
	}
	if stored.ID == "" || stored.CreatedAt.IsZero() || !stored.UpdatedAt.Equal(stored.CreatedAt) || stored.IdempotencyKey != candidate.IdempotencyKey || stored.Source != candidate.Source {
		return model.AutomationActionIntent{}, false, fmt.Errorf("stored automation intent identity did not match the write")
	}
	if err := tx.Commit(); err != nil {
		return model.AutomationActionIntent{}, false, fmt.Errorf("commit observe-only automation intent: %w", err)
	}
	return stored, created, nil
}
