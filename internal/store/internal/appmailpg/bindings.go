package appmailpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"fugue/internal/appmail/contract"
	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

func (r Repository) GetMailPlatformConfig() (model.MailPlatformConfig, error) {
	var out model.MailPlatformConfig
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var raw []byte
	if err := r.db.QueryRowContext(ctx, "SELECT body FROM fugue_mail_platform_config WHERE id='platform'").Scan(&raw); err != nil {
		return out, r.mapError(err)
	}
	err := json.Unmarshal(raw, &out)
	return out, err
}

func (r Repository) SaveMailPlatformConfig(config model.MailPlatformConfig) error {
	if config.MailflareAppID == "" {
		return storecontract.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := json.Marshal(config)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('fugue-mail-platform',0))"); err != nil {
		return err
	}
	var blocked bool
	if err = tx.QueryRowContext(ctx, `SELECT (EXISTS(SELECT 1 FROM fugue_app_mail_bindings WHERE body->>'state' <> 'revoked') AND $1 = false) OR (EXISTS(SELECT 1 FROM fugue_app_mail_bindings) AND EXISTS(SELECT 1 FROM fugue_mail_platform_config WHERE body->>'mailflare_app_id' <> $2))`, config.Enabled, config.MailflareAppID).Scan(&blocked); err != nil {
		return err
	}
	if blocked {
		return storecontract.ErrConflict
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO fugue_mail_platform_config(id,body) VALUES('platform',$1::jsonb) ON CONFLICT(id) DO UPDATE SET body=EXCLUDED.body", string(raw)); err != nil {
		return r.mapError(err)
	}
	return tx.Commit()
}

// ReadRouteSnapshot keeps the mail projection inside the caller's existing
// repeatable-read transaction with the rest of the route snapshot.
func ReadRouteSnapshot(ctx context.Context, tx *sql.Tx) (*model.MailPlatformConfig, []model.AppMailBinding, error) {
	var config *model.MailPlatformConfig
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT body FROM fugue_mail_platform_config WHERE id='platform'`).Scan(&raw)
	if err == nil {
		config = new(model.MailPlatformConfig)
		if err = json.Unmarshal(raw, config); err != nil {
			return nil, nil, fmt.Errorf("capture mail config: %w", err)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, fmt.Errorf("capture mail config: %w", err)
	}
	bindings := []model.AppMailBinding{}
	rows, err := tx.QueryContext(ctx, `SELECT body FROM fugue_app_mail_bindings`)
	if err != nil {
		return nil, nil, fmt.Errorf("capture mail bindings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var binding model.AppMailBinding
		if err = rows.Scan(&raw); err != nil {
			return nil, nil, fmt.Errorf("capture mail bindings: %w", err)
		}
		if err = json.Unmarshal(raw, &binding); err != nil {
			return nil, nil, fmt.Errorf("capture mail bindings: %w", err)
		}
		bindings = append(bindings, binding)
	}
	if err = rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("capture mail bindings: %w", err)
	}
	return config, bindings, nil
}

func (r Repository) GetAppMailBinding(appID string) (model.AppMailBinding, error) {
	var out model.AppMailBinding
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var raw []byte
	if err := r.db.QueryRowContext(ctx, "SELECT body FROM fugue_app_mail_bindings WHERE app_id=$1", appID).Scan(&raw); err != nil {
		return out, r.mapError(err)
	}
	err := json.Unmarshal(raw, &out)
	return out, err
}

// Exact CAS; retries cannot overwrite a concurrent revocation. Identity fields
// cannot change, so a project transfer needs explicit suspension/migration.
func (r Repository) SaveAppMailBinding(v model.AppMailBinding, expected uint64) (model.AppMailBinding, error) {
	return r.saveAppMailBinding(context.Background(), v, expected, nil)
}

func (r Repository) saveAppMailBinding(parent context.Context, v model.AppMailBinding, expected uint64, lease *contract.AppMailReconcileLease) (model.AppMailBinding, error) {
	if v.AppID == "" || v.TenantID == "" || v.ProjectID == "" || v.Hostname == "" || v.LocalPart == "" || expected >= 9007199254740991 || (v.State != "active" && v.State != "suspended" && v.State != "revoked") {
		return v, storecontract.ErrInvalidInput
	}
	prepare := func(prior *model.AppMailBinding) error {
		if prior != nil {
			if prior.Generation != expected || prior.TenantID != v.TenantID || prior.ProjectID != v.ProjectID || prior.Hostname != v.Hostname || prior.LocalPart != v.LocalPart || (prior.State == "revoked" && v.State != "revoked") {
				return storecontract.ErrConflict
			}
			v.CreatedAt = prior.CreatedAt
			v.ProviderDNSRecords = prior.ProviderDNSRecords
		} else if expected != 0 || v.State != "active" {
			return storecontract.ErrConflict
		}
		v.Generation = expected + 1
		v.UpdatedAt = time.Now().UTC()
		if v.CreatedAt.IsZero() {
			v.CreatedAt = v.UpdatedAt
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return v, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('fugue-mail-platform',0))"); err != nil {
		return v, err
	}
	if v.State == "active" {
		var enabled bool
		if err = tx.QueryRowContext(ctx, "SELECT COALESCE((SELECT (body->>'enabled')::boolean FROM fugue_mail_platform_config WHERE id='platform'),false)").Scan(&enabled); err != nil {
			return v, err
		}
		if !enabled {
			return v, storecontract.ErrConflict
		}
	}
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "fugue-mail:"+v.AppID); err != nil {
		return v, err
	}
	var raw []byte
	err = tx.QueryRowContext(ctx, "SELECT body FROM fugue_app_mail_bindings WHERE app_id=$1 FOR UPDATE", v.AppID).Scan(&raw)
	var prior *model.AppMailBinding
	if err == nil {
		prior = &model.AppMailBinding{}
		if err = json.Unmarshal(raw, prior); err != nil {
			return v, err
		}
	} else if r.mapError(err) != storecontract.ErrNotFound {
		return v, err
	}
	if err = prepare(prior); err != nil {
		return v, err
	}
	if lease != nil {
		if err = lockAppMailReconciliationLease(ctx, tx, *lease); err != nil {
			return v, err
		}
	}
	raw, err = json.Marshal(v)
	if err != nil {
		return v, err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO fugue_app_mail_bindings(app_id,generation,body) VALUES($1,$2,$3::jsonb) ON CONFLICT(app_id) DO UPDATE SET generation=EXCLUDED.generation,body=EXCLUDED.body", v.AppID, v.Generation, string(raw))
	if err != nil {
		return v, r.mapError(err)
	}
	return v, tx.Commit()
}

// SaveAppMailReconciliationDNS stores provider observations only while the current lease is held.
func (r Repository) SaveAppMailReconciliationDNS(parent context.Context, lease contract.AppMailReconcileLease, records []model.AppMailDNSRecord) error {
	binding := lease.Binding
	apply := func(current *model.AppMailBinding) error {
		if current.AppID != binding.AppID || current.TenantID != binding.TenantID || current.ProjectID != binding.ProjectID || current.Hostname != binding.Hostname || current.Generation != binding.Generation || current.State != "active" || binding.State != "active" {
			return storecontract.ErrConflict
		}
		if !reflect.DeepEqual(current.ProviderDNSRecords, binding.ProviderDNSRecords) && !reflect.DeepEqual(current.ProviderDNSRecords, records) {
			return storecontract.ErrConflict
		}
		current.ProviderDNSRecords = records
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "fugue-mail:"+binding.AppID); err != nil {
		return err
	}
	var raw []byte
	if err = tx.QueryRowContext(ctx, "SELECT body FROM fugue_app_mail_bindings WHERE app_id=$1 FOR UPDATE", binding.AppID).Scan(&raw); err != nil {
		return r.mapError(err)
	}
	var current model.AppMailBinding
	if err = json.Unmarshal(raw, &current); err != nil {
		return err
	}
	unchanged := reflect.DeepEqual(current.ProviderDNSRecords, records)
	if err = apply(&current); err != nil {
		return err
	}
	if err = lockAppMailReconciliationLease(ctx, tx, lease); err != nil {
		return err
	}
	if unchanged {
		return tx.Commit()
	}
	raw, err = json.Marshal(current)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE fugue_app_mail_bindings SET body=$2::jsonb WHERE app_id=$1", binding.AppID, string(raw)); err != nil {
		return err
	}
	return tx.Commit()
}
