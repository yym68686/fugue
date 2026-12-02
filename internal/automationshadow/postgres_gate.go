package automationshadow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/gatepolicy"
	"fugue/internal/model"
)

var errShadowGateUnavailable = errors.New("verified automation shadow gate projection is unavailable")

func readPostgresShadowGate(ctx context.Context, db postgresQueryer) (model.GatePolicy, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var raw []byte
	err := db.QueryRowContext(ctx, `SELECT fugue_automation_shadow.read_gate_policy_v1()`).Scan(&raw)
	if err != nil {
		return model.GatePolicy{}, fmt.Errorf("read automation shadow gate: %w", err)
	}
	if len(raw) == 0 {
		return model.GatePolicy{}, errShadowGateUnavailable
	}
	var policy model.GatePolicy
	if err := json.Unmarshal(raw, &policy); err != nil {
		return model.GatePolicy{}, err
	}
	policy.Mode = gatepolicy.EffectiveMode(policy)
	return policy, nil
}

func ReadPostgresShadowGate(ctx context.Context, db *sql.DB) (model.GatePolicy, error) {
	return readPostgresShadowGate(ctx, db)
}

func (s PostgresShadowSession) ReadGate(ctx context.Context) (model.GatePolicy, error) {
	return readPostgresShadowGate(ctx, s.conn)
}
