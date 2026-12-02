package automationshadow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store"
)

// PostgresDispatches prepares held WAL rows on the elected session.
type PostgresDispatches struct {
	Session          PostgresShadowSession
	Context          context.Context
	ObservationLayer string
}

var _ DispatchStore = PostgresDispatches{}

func (p PostgresDispatches) GetAutomationActionDispatchByIntent(id string) (model.AutomationActionDispatch, error) {
	ctx, cancel := context.WithTimeout(p.Context, 5*time.Second)
	defer cancel()
	dispatch, _, err := readDispatchInput(ctx, p.Session.conn, id)
	if err != nil {
		return model.AutomationActionDispatch{}, err
	}
	if dispatch.ID == "" {
		return model.AutomationActionDispatch{}, store.ErrNotFound
	}
	return dispatch, nil
}

func (p PostgresDispatches) CreateAutomationActionDispatch(candidate model.AutomationActionDispatch) (model.AutomationActionDispatch, bool, error) {
	ctx, cancel := context.WithTimeout(p.Context, 10*time.Second)
	defer cancel()
	tx, err := p.Session.conn.BeginTx(ctx, nil)
	if err != nil {
		return model.AutomationActionDispatch{}, false, err
	}
	defer tx.Rollback()
	stored, nextToken, err := readDispatchInput(ctx, tx, candidate.IntentID)
	if err != nil {
		return model.AutomationActionDispatch{}, false, err
	}
	if stored.ID != "" {
		return stored, false, nil
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	candidate.ID = model.NewID("automation_dispatch")
	candidate.CreatedAt, candidate.UpdatedAt = now, now
	candidate.Version, candidate.FencingToken = 1, nextToken
	candidate, err = store.SealHeldAutomationActionDispatch(candidate)
	if err != nil {
		return model.AutomationActionDispatch{}, false, err
	}
	raw, err := json.Marshal(candidate)
	if err != nil {
		return model.AutomationActionDispatch{}, false, err
	}
	var recorded time.Time
	if err := tx.QueryRowContext(ctx, `
SELECT fugue_automation_shadow.append_held_dispatch_v1($1::jsonb, $2)`, raw, p.ObservationLayer).Scan(&recorded); err != nil {
		return model.AutomationActionDispatch{}, false, fmt.Errorf("append held automation dispatch: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return model.AutomationActionDispatch{}, false, err
	}
	candidate.CreatedAt, candidate.UpdatedAt = recorded.UTC(), recorded.UTC()
	return candidate, true, nil
}

func readDispatchInput(ctx context.Context, db postgresQueryer, id string) (model.AutomationActionDispatch, int64, error) {
	var raw []byte
	var nextToken sql.NullInt64
	err := db.QueryRowContext(ctx, `
SELECT dispatch, next_token FROM fugue_automation_shadow.read_dispatch_input_v1($1)`, id).Scan(&raw, &nextToken)
	if errors.Is(err, sql.ErrNoRows) {
		return model.AutomationActionDispatch{}, 0, store.ErrNotFound
	}
	if err != nil {
		return model.AutomationActionDispatch{}, 0, err
	}
	if len(raw) == 0 {
		if !nextToken.Valid || nextToken.Int64 < 1 {
			return model.AutomationActionDispatch{}, 0, store.ErrConflict
		}
		return model.AutomationActionDispatch{}, nextToken.Int64, nil
	}
	var dispatch model.AutomationActionDispatch
	if err := json.Unmarshal(raw, &dispatch); err != nil {
		return model.AutomationActionDispatch{}, 0, err
	}
	dispatch, err = store.ValidatePersistedAutomationActionDispatch(dispatch)
	return dispatch, 0, err
}
