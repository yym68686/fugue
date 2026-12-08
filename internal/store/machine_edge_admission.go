package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/machines"
)

func (s *Store) AdmitMachineEdgeEnrollment(name, id string) (model.Machine, error) {
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.Machine, error) {
		m, found, err := machines.FindByClusterNodeName(ctx, tx, name, true)
		if err != nil {
			return m, err
		}
		if !found {
			return m, ErrNotFound
		}
		if err = machines.ApplyEdgeAdmission(&m, id); err != nil {
			return m, err
		}
		if err = machines.Upsert(ctx, tx, m); err != nil {
			return m, err
		}
		return m, nil
	})
}
