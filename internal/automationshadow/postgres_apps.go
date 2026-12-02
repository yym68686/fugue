package automationshadow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"fugue/internal/store/contract"
)

type PostgresApps struct{ DB *sql.DB }

func (p PostgresApps) ReadApp(ctx context.Context, id string) (AppObservation, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var view AppObservation
	var observed sql.NullTime
	err := p.DB.QueryRowContext(ctx, `SELECT * FROM fugue_automation_shadow.read_app_v1($1)`, id).
		Scan(&view.TenantID, &view.ProjectID, &view.Eligible, &view.Revision, &view.Readiness, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return AppObservation{}, contract.ErrNotFound
	}
	if err != nil {
		return AppObservation{}, fmt.Errorf("read automation app summary: %w", err)
	}
	if observed.Valid {
		view.ReadinessObservedAt = observed.Time.UTC()
	}
	return view, nil
}
