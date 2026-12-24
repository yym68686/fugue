package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	pkg "fugue/internal/packagerelease"
	"fugue/internal/store/internal/apikeypg"
)

func (s *Store) PackageReleases(ctx context.Context, project model.Project) ([]pkg.Release, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT record->'release' FROM fugue_package_releases WHERE project_id=$1 AND tenant_id=$2 ORDER BY id DESC LIMIT 30`, project.ID, project.TenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []pkg.Release{}
	for rows.Next() {
		var data []byte
		var r pkg.Release
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, err
		}
		r.Observe(time.Now().UTC())
		result = append(result, r)
	}
	return result, rows.Err()
}

// Serialize only the selected project's transitions, including the first
// insert. Recheck tenant identity and retirement under the same lock.
func (s *Store) MutatePackageRelease(ctx context.Context, p model.Project, fn func(*pkg.Record, time.Time) (pkg.Assignment, error)) (pkg.Assignment, error) {
	var empty pkg.Assignment
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	var id string
	err = tx.QueryRowContext(ctx, `SELECT id FROM fugue_projects WHERE id=$1 AND tenant_id=$2 AND delete_requested_at IS NULL FOR UPDATE`, p.ID, p.TenantID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, ErrNotFound
	}
	if err != nil {
		return empty, err
	}
	var data []byte
	var rec pkg.Record
	err = tx.QueryRowContext(ctx, `SELECT record FROM fugue_package_releases WHERE project_id=$1 AND tenant_id=$2 ORDER BY id DESC LIMIT 1`, id, p.TenantID).Scan(&data)
	if err == nil {
		if err = json.Unmarshal(data, &rec); err != nil {
			return empty, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}
	previous := rec.Release.Version
	result, err := fn(&rec, time.Now().UTC())
	if err != nil || result.Release == nil {
		return empty, err
	}
	data, err = json.Marshal(rec)
	if err != nil {
		return empty, err
	}
	if previous == rec.Release.Version {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_package_releases SET record=$4 WHERE project_id=$1 AND tenant_id=$2 AND version=$3`, id, p.TenantID, previous, data)
	} else {
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_package_releases(project_id,tenant_id,version,record) VALUES($1,$2,$3,$4)`, id, p.TenantID, rec.Release.Version, data)
	}
	if err != nil {
		return empty, mapDBErr(err)
	}
	return result, tx.Commit()
}

func (s *Store) PackageWorkerContacts(ctx context.Context, p model.Project) ([]apikeypg.PackageWorkerContact, error) {
	return s.apiKeys().PackageWorkerContacts(ctx, p)
}
