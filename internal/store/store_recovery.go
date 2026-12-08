package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/recoverygrant"
)

func (s *Store) CreateProtectiveBackup(targetStore, generation string) (string, error) {
	if s == nil {
		return "", ErrInvalidInput
	}
	targetStore = strings.TrimSpace(targetStore)
	generation = strings.TrimSpace(generation)
	if targetStore == "" || generation == "" {
		return "", ErrInvalidInput
	}
	backupDir := strings.TrimSpace(os.Getenv("FUGUE_STORE_PROMOTION_BACKUP_DIR"))
	if backupDir == "" {
		backupDir = filepath.Join(os.TempDir(), "fugue-store-backups")
	}
	if err := os.MkdirAll(backupDir, 0o700); err != nil {
		return "", err
	}
	stamp := time.Now().UTC().Format("20060102T150405Z")
	name := safeBackupName(targetStore + "-" + generation + "-" + stamp)
	if strings.TrimSpace(s.databaseURL) == "" {
		return "", ErrInvalidInput
	}
	path := filepath.Join(backupDir, name+".dump")
	return withTimeoutValue(s, 2*time.Minute, func(ctx context.Context) (string, error) {
		cmd := exec.CommandContext(ctx, "pg_dump", "--format=custom", "--file", path, s.databaseURL)
		if output, err := cmd.CombinedOutput(); err != nil {
			_ = os.Remove(path)
			return "", fmt.Errorf("pg_dump protective backup failed: %w: %s", err, strings.TrimSpace(string(output)))
		}
		return path, nil
	})
}

func (s *Store) VerifyControlPlanePermissions(requiredGrants []string) ([]model.StoreInvariantCheck, error) {
	if s == nil {
		return nil, ErrInvalidInput
	}

	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.StoreInvariantCheck, error) {
		if err := s.CheckReadiness(ctx); err != nil {
			return []model.StoreInvariantCheck{{
				Name:    "permission_verification",
				Pass:    false,
				Message: err.Error(),
			}}, nil
		}
		if len(requiredGrants) == 0 {
			requiredGrants = recoverygrant.Defaults()
		}
		checks := make([]model.StoreInvariantCheck, 0, len(requiredGrants)+1)
		for _, grant := range requiredGrants {
			tableName, privilege, ok := recoverygrant.Parse(grant)
			if !ok {
				checks = append(checks, model.StoreInvariantCheck{Name: "grant_" + safeBackupName(grant), Pass: false, Message: "required grant must be table:privilege"})
				continue
			}
			var pass bool
			if err := s.db.QueryRowContext(ctx, `SELECT has_table_privilege(current_user, $1, $2)`, tableName, privilege).Scan(&pass); err != nil {
				checks = append(checks, model.StoreInvariantCheck{Name: "grant_" + tableName + "_" + privilege, Pass: false, Message: err.Error()})
				continue
			}
			checks = append(checks, model.StoreInvariantCheck{Name: "grant_" + tableName + "_" + privilege, Pass: pass, Message: "current service account " + privilege + " on " + tableName})
		}
		sequenceCheck := model.StoreInvariantCheck{Name: "grant_sequences_usage", Pass: true, Message: "no database sequences require nextval grants"}
		rows, err := s.db.QueryContext(ctx, `SELECT sequence_schema || '.' || sequence_name FROM information_schema.sequences WHERE sequence_schema = 'public' ORDER BY sequence_name`)
		if err != nil {
			sequenceCheck.Pass = false
			sequenceCheck.Message = err.Error()
			checks = append(checks, sequenceCheck)
			return checks, nil
		}
		defer rows.Close()
		for rows.Next() {
			var sequenceName string
			if err := rows.Scan(&sequenceName); err != nil {
				sequenceCheck.Pass = false
				sequenceCheck.Message = err.Error()
				continue
			}
			var pass bool
			if err := s.db.QueryRowContext(ctx, `SELECT has_sequence_privilege(current_user, $1, 'USAGE')`, sequenceName).Scan(&pass); err != nil || !pass {
				sequenceCheck.Pass = false
				if err != nil {
					sequenceCheck.Message = err.Error()
				} else {
					sequenceCheck.Message = "current service account lacks nextval usage on " + sequenceName
				}
				break
			}
			sequenceCheck.Count++
			sequenceCheck.Message = "current service account can use sequences for nextval"
		}
		if err := rows.Err(); err != nil {
			sequenceCheck.Pass = false
			sequenceCheck.Message = err.Error()
		}
		checks = append(checks, sequenceCheck)
		return checks, nil
	})
}

func safeBackupName(raw string) string {
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" {
		sum := sha256.Sum256([]byte(time.Now().UTC().Format(time.RFC3339Nano)))
		return hex.EncodeToString(sum[:])[:16]
	}
	var b strings.Builder
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-.")
	if out == "" {
		sum := sha256.Sum256([]byte(raw))
		return hex.EncodeToString(sum[:])[:16]
	}
	return out
}
