package automationshadow

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/automation"
	"fugue/internal/model"
)

// PostgresEvaluatorStore combines policy reads with intent writes on the
// elected worker session. It has no capability to claim or execute a dispatch.
type PostgresEvaluatorStore struct {
	PostgresPolicies
	Session PostgresShadowSession
	Context context.Context
}

var _ EvaluationStore = PostgresEvaluatorStore{}

func (p PostgresEvaluatorStore) CreateAutomationActionIntent(intent model.AutomationActionIntent) (model.AutomationActionIntent, bool, error) {
	return p.Session.appendIntent(p.Context, intent)
}

func (s PostgresShadowSession) appendIntent(ctx context.Context, candidate model.AutomationActionIntent) (model.AutomationActionIntent, bool, error) {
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
	if err := tx.QueryRowContext(ctx, `SELECT intent, created FROM fugue_automation_shadow.append_intent_v1($1::jsonb)`, payload).Scan(&raw, &created); err != nil {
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
