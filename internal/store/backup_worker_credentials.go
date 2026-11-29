package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"

	"fugue/internal/backupcredential"
	"fugue/internal/model"
)

// ConfigureBackupCredentials allows the API to dual-write a backup-specific
// envelope during the rollout. Call before opening the store or starting HTTP.
func (s *Store) ConfigureBackupCredentials(key string) error {
	if strings.TrimSpace(key) == "" {
		return nil
	}
	envelope, err := backupcredential.New(key)
	if err != nil {
		return err
	}
	s.backupCredentialEnvelope = envelope
	return nil
}

// BackfillBackupCredentials opens only the connection required for the
// migration. It leaves schema initialization and default backends to API startup.
func BackfillBackupCredentials(ctx context.Context, databaseURL, key string, limit int) (int, error) {
	s := New(databaseURL)
	if err := s.ConfigureBackupCredentials(key); err != nil {
		return 0, err
	}
	db, err := openPostgresDatabase(databaseURL)
	if err != nil {
		return 0, err
	}
	s.db = db
	defer db.Close()
	return s.BackfillBackupWorkerCredentials(ctx, limit)
}

func (s *Store) writeBackupWorkerCredential(ctx context.Context, tx *sql.Tx, secret model.BackupBackendSecret, credentials model.DataBackendCredentials) error {
	if s.backupCredentialEnvelope == nil {
		return nil
	}
	digest := sha256.Sum256([]byte(secret.Ciphertext))
	revision := hex.EncodeToString(digest[:])
	binding := backupcredential.Binding{SecretID: secret.ID, TenantID: secret.TenantID, BackendID: secret.BackendID, Revision: revision}
	ciphertext, err := s.backupCredentialEnvelope.Seal(binding, credentials)
	if err != nil {
		return err
	}
	// Comparing the original ciphertext binds this write to exactly the
	// credential read under the same transaction, even during backfill.
	result, err := tx.ExecContext(ctx, `UPDATE fugue_backup_backend_secrets
SET worker_ciphertext=$4, worker_source_sha256=$5
WHERE id=$1 AND backend_id=$2 AND ciphertext=$3`, secret.ID, secret.BackendID, secret.Ciphertext, ciphertext, revision)
	if err != nil {
		return mapDBErr(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrConflict
	}
	return nil
}

// BackfillBackupWorkerCredentials converts a bounded batch in the API's
// credential context. Concurrent creates and rotations write both formats.
func (s *Store) BackfillBackupWorkerCredentials(ctx context.Context, limit int) (int, error) {
	if s.backupCredentialEnvelope == nil || limit < 1 || limit > 50 {
		return 0, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id, COALESCE(tenant_id,''), backend_id, ciphertext, key_id
FROM fugue_backup_backend_secrets
WHERE worker_ciphertext='' OR worker_source_sha256<>encode(sha256(convert_to(ciphertext,'UTF8')),'hex')
ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	var secrets []model.BackupBackendSecret
	for rows.Next() {
		var secret model.BackupBackendSecret
		if err := rows.Scan(&secret.ID, &secret.TenantID, &secret.BackendID, &secret.Ciphertext, &secret.KeyID); err != nil {
			rows.Close()
			return 0, err
		}
		secrets = append(secrets, secret)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, secret := range secrets {
		credentials, err := decryptBackupBackendSecret(secret)
		if err != nil {
			return 0, fmt.Errorf("decrypt legacy backup credential %s: %w", secret.ID, err)
		}
		if err := s.writeBackupWorkerCredential(ctx, tx, secret, credentials); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(secrets), nil
}
