package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"fugue/internal/model"
)

type storageMaintenanceDB interface {
	sqlQueryer
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error) {
	return listStorageMaintenanceJobs(context.Background(), s.db)
}

func listStorageMaintenanceJobs(parent context.Context, db storageMaintenanceDB) ([]model.StorageMaintenanceJob, error) {
	out := []model.StorageMaintenanceJob{}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	// Include every actionable job even when newer history fills the display.
	rows, err := db.QueryContext(ctx, `SELECT body FROM fugue_storage_maintenance_jobs
   WHERE status IN ('queued','running','retrying')
      OR id IN (SELECT id FROM fugue_storage_maintenance_jobs ORDER BY updated_at DESC,id DESC LIMIT 50)
      OR id IN (SELECT DISTINCT ON (kind,scope_id,(body->>'execute')) id FROM fugue_storage_maintenance_jobs ORDER BY kind,scope_id,(body->>'execute'),updated_at DESC,id DESC)
   ORDER BY updated_at DESC,id DESC`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var v model.StorageMaintenanceJob
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, mapDBErr(rows.Err())
}

func (s *Store) GetStorageMaintenanceJob(id string) (model.StorageMaintenanceJob, error) {
	return getStorageMaintenanceJob(context.Background(), s.db, id)
}

func getStorageMaintenanceJob(parent context.Context, db storageMaintenanceDB, id string) (model.StorageMaintenanceJob, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	var raw []byte
	var v model.StorageMaintenanceJob
	if err := db.QueryRowContext(ctx, "SELECT body FROM fugue_storage_maintenance_jobs WHERE id=$1", id).Scan(&raw); err != nil {
		return v, mapDBErr(err)
	}
	err := json.Unmarshal(raw, &v)
	return v, err
}

func (s *Store) CreateStorageMaintenanceJob(v model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	return createStorageMaintenanceJob(context.Background(), s.db, v)
}

func createStorageMaintenanceJob(parent context.Context, db storageMaintenanceDB, v model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	v.ID = model.NewID("storage_job")
	v.Status = "queued"
	v.CreatedAt = time.Now().UTC()
	v.UpdatedAt = v.CreatedAt
	raw, err := json.Marshal(v)
	if err != nil {
		return v, err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, "INSERT INTO fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body) VALUES($1,$2,$3,$4,$5,$6)", v.ID, v.Kind, v.ScopeID, v.Status, v.UpdatedAt, raw)
	return v, mapDBErr(err)
}

// Compare-and-swap protects newer evidence and preserves the original job kind.
func (s *Store) SaveStorageMaintenanceJob(v model.StorageMaintenanceJob, observed time.Time) error {
	return saveStorageMaintenanceJob(context.Background(), s.db, v, observed)
}

func saveStorageMaintenanceJob(parent context.Context, db storageMaintenanceDB, v model.StorageMaintenanceJob, observed time.Time) error {
	v.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	result, err := db.ExecContext(ctx, "UPDATE fugue_storage_maintenance_jobs SET status=$2,updated_at=$3,body=$4 WHERE id=$1 AND updated_at=$5 AND kind=$6", v.ID, v.Status, v.UpdatedAt, raw, observed, v.Kind)
	if err != nil {
		return mapDBErr(err)
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrConflict
	}
	return err
}
