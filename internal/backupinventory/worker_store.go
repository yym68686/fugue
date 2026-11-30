package backupinventory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"fugue/internal/backupcredential"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const inventoryRole = "fugue_backup_inventory_worker"

type WorkerStore struct {
	db          *sql.DB
	credentials *backupcredential.Envelope
	lastCommit  atomic.Int64
}

var _ inventoryscan.Store = (*WorkerStore)(nil)

func OpenWorkerStore(ctx context.Context, dsn, key string) (*WorkerStore, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.User != inventoryRole {
		return nil, errors.New("backup inventory requires its dedicated PostgreSQL login")
	}
	credentials, err := backupcredential.New(key)
	if err != nil {
		return nil, err
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(3)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	worker := &WorkerStore{db: db, credentials: credentials}
	if _, err := worker.Owner(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return worker, nil
}

func (s *WorkerStore) Close() error { return s.db.Close() }

func (s *WorkerStore) LastCommit() int64 { return s.lastCommit.Load() }

func (s *WorkerStore) Owner(ctx context.Context) (string, error) {
	var owner string
	err := s.db.QueryRowContext(ctx, `SELECT fugue_backup_inventory.owner_v1()
WHERE session_user = 'fugue_backup_inventory_worker' AND current_user = session_user
    AND NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname=current_user AND
        (NOT r.rolcanlogin OR r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication))
    AND NOT EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles r ON r.oid IN (m.roleid,m.member) WHERE r.rolname=current_user)
    AND NOT has_schema_privilege('public','CREATE') AND NOT has_schema_privilege('fugue_backup_inventory','CREATE')
    AND NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f') AND
        (has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES') OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER')))`).Scan(&owner)
	if err != nil || owner != "api" && owner != "worker" {
		return "", errors.New("backup inventory owner or database role is unavailable")
	}
	return owner, nil
}

func (s *WorkerStore) Backends() ([]model.BackupBackend, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT backend FROM fugue_backup_inventory.backends_v1(NULL)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.BackupBackend
	for rows.Next() {
		var raw []byte
		var backend model.BackupBackend
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &backend); err != nil {
			return nil, err
		}
		out = append(out, model.NormalizeBackupBackend(backend))
	}
	return out, rows.Err()
}

func (s *WorkerStore) BackendForInventory(id string) (model.BackupBackend, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var raw []byte
	var secretID, revision, sealed sql.NullString
	row := s.db.QueryRowContext(ctx, `SELECT backend,secret_id,credential_revision,sealed_credential
FROM fugue_backup_inventory.backends_v1($1)`, id)
	var backend model.BackupBackend
	if err := row.Scan(&raw, &secretID, &revision, &sealed); err != nil {
		return backend, err
	}
	if err := json.Unmarshal(raw, &backend); err != nil {
		return model.BackupBackend{}, err
	}
	backend = model.NormalizeBackupBackend(backend)
	if secretID.Valid {
		if !revision.Valid || !sealed.Valid {
			return model.BackupBackend{}, fmt.Errorf("backup backend %s needs its current credential migrated", id)
		}
		binding := backupcredential.Binding{SecretID: secretID.String, TenantID: backend.TenantID, BackendID: backend.ID, Revision: revision.String}
		var err error
		backend.Credentials, err = s.credentials.Open(binding, sealed.String)
		if err != nil {
			return model.BackupBackend{}, err
		}
		backend.CredentialSecretID = secretID.String
	}
	return backend, nil
}

func (s *WorkerStore) Artifacts() ([]model.BackupArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT backend_id,run_id,kind,object_key,manifest_object_key,backup_target_url
FROM fugue_backup_inventory.artifacts_v1()`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var artifacts []model.BackupArtifact
	for rows.Next() {
		var a model.BackupArtifact
		var targetURL string
		if err := rows.Scan(&a.BackendID, &a.RunID, &a.Kind, &a.ObjectKey, &a.ManifestObjectKey, &targetURL); err != nil {
			return nil, err
		}
		if targetURL != "" {
			a.Manifest.Metadata = map[string]string{"backup_target_url": targetURL}
		}
		artifacts = append(artifacts, model.NormalizeBackupArtifact(a))
	}
	return artifacts, rows.Err()
}

func readCheckpoint(ctx context.Context, tx *sql.Tx, key [sha256.Size]byte, claim bool) (bool, int64, inventoryscan.Pages, []byte, error) {
	var admitted bool
	var revision int64
	var legacy sql.NullString
	var pages inventoryscan.Pages
	if err := tx.QueryRowContext(ctx, `SELECT admitted,revision,metadata,legacy FROM fugue_backup_inventory.checkpoint_v1($1,$2)`,
		key[:], claim).Scan(&admitted, &revision, &pages.Metadata, &legacy); err != nil || !admitted || revision == 0 {
		return admitted, revision, pages, []byte(legacy.String), err
	}
	rows, err := tx.QueryContext(ctx, `SELECT entry_key,value FROM fugue_backup_inventory.pages_v1($1)`, key[:])
	if err != nil {
		return true, 0, inventoryscan.Pages{}, nil, err
	}
	defer rows.Close()
	pages.Pages = make(map[string][]byte)
	total := len(pages.Metadata)
	for rows.Next() {
		var name string
		var body []byte
		if err := rows.Scan(&name, &body); err != nil {
			return true, 0, inventoryscan.Pages{}, nil, err
		}
		total += len(body)
		if total > 16<<20 || len(name) > 4096 || len(body) > 64<<10 {
			return true, 0, inventoryscan.Pages{}, nil, errors.New("backup inventory checkpoint exceeds byte budget")
		}
		pages.Pages[name] = body
	}
	return true, revision, pages, nil, rows.Err()
}

func (s *WorkerStore) ReadPages(ctx context.Context, key [sha256.Size]byte) (inventoryscan.Pages, []byte, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return inventoryscan.Pages{}, nil, err
	}
	defer tx.Rollback()
	_, _, pages, legacy, err := readCheckpoint(ctx, tx, key, false)
	if err != nil {
		return inventoryscan.Pages{}, nil, err
	}
	return pages, legacy, tx.Commit()
}

func (s *WorkerStore) UpdatePages(ctx context.Context, key [sha256.Size]byte, update func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error), _ func([]byte) ([]byte, error)) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	admitted, revision, current, legacy, err := readCheckpoint(ctx, tx, key, true)
	if err != nil || !admitted {
		return admitted, err
	}
	old := make(map[string][sha256.Size]byte, len(current.Pages))
	for name, body := range current.Pages {
		old[name] = sha256.Sum256(body)
	}
	next, err := update(current, legacy)
	if err != nil || next.Metadata == nil {
		return true, err
	}
	upserts := make(map[string]string)
	removals := make([]string, 0)
	for name, body := range next.Pages {
		if previous, exists := old[name]; !exists || previous != sha256.Sum256(body) {
			upserts[name] = hex.EncodeToString(body)
		}
		delete(old, name)
	}
	for name := range old {
		removals = append(removals, name)
	}
	encoded, err := json.Marshal(upserts)
	if err != nil {
		return true, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT fugue_backup_inventory.save_v1($1,$2,$3,$4,$5)`, key[:], revision,
		next.Metadata, encoded, removals).Scan(&admitted); err != nil || !admitted {
		return admitted, err
	}
	if err := tx.Commit(); err != nil {
		return true, err
	}
	if next.Listed {
		s.lastCommit.Store(time.Now().Unix())
	}
	return true, nil
}
