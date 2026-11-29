package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/machines"
)

func (s *Store) AdmitMachineEdgeEnrollment(name, id string) (model.Machine, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Machine{}, err
	}
	defer tx.Rollback()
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
	return m, tx.Commit()
}
